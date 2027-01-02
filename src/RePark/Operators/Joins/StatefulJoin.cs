using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private enum JoinMode { Inner, Left, Right, Full, Semi, Anti, Cross }

    internal static Relation Join(JsonElement node, Func<JsonElement, Relation> bind, EngineOptions options,
        Relation? projectedProbe = null, IReadOnlySet<string>? probeOutput = null)
    {
        var mode = RequiredText(node.GetProperty("how")) switch
        {
            "inner" => JoinMode.Inner,
            "left" or "left_outer" => JoinMode.Left,
            "right" or "right_outer" => JoinMode.Right,
            "full" or "outer" or "full_outer" => JoinMode.Full,
            "left_semi" => JoinMode.Semi,
            "left_anti" => JoinMode.Anti,
            "cross" => JoinMode.Cross,
            var how => throw new ArgumentException($"Unsupported join type '{how}'.")
        };
        var left = projectedProbe ?? bind(node.GetProperty("left"));
        var keyNames = node.GetProperty("keys");
        if (mode == JoinMode.Cross)
        {
            if (keyNames.GetArrayLength() != 0)
                throw new ArgumentException("A cross join does not accept join keys.");
            return CrossJoin(left, bind(node.GetProperty("right")), options);
        }
        var leftKeys = KeyColumns(left.Schema, keyNames);
        if (leftKeys.Length == 0)
            throw new ArgumentException("An equi-join requires at least one key.");

        // Project before binding so Parquet can skip non-key chunks and the spill
        // path never serializes unused payloads from the build side.
        bool existence = mode is JoinMode.Semi or JoinMode.Anti;
        var input = node.GetProperty("right");
        var right = bind(existence ? ProjectJoinKeys(input, keyNames) : input);
        var rightKeys = KeyColumns(right.Schema, keyNames);
        if (mode == JoinMode.Right) return RightOuterJoin(left, right, leftKeys, rightKeys, options);
        if (mode == JoinMode.Full) return FullOuterJoin(left, right, leftKeys, rightKeys, options);
        var result = BoundJoin(left, right, leftKeys, rightKeys, mode, options, probeOutput);
        if (mode == JoinMode.Left && options.FuseMultiAggregate &&
            (options.SpillDirectory is null || options.AdaptiveAggregation && options.ArrowJoinSpill &&
                left.Schema.FieldsList.Count == 1 && left.Estimate is not null && right.Estimate is not null) &&
            leftKeys.Length == 1 && right.Schema.FieldsList.Count == 2 &&
            left.Schema[leftKeys[0]].DataType is Int32Type or Int64Type &&
            right.Schema[1 - rightKeys[0]].DataType is Int32Type or Int64Type)
            return result with { LeftCount = new(left, leftKeys[0], right, rightKeys[0]) };
        return existence ? result.WithSubsetEstimate(left, mode == JoinMode.Semi ? "left-semi" : "left-anti") : result;
    }

    // Both the input plan and the validated names are already JSON. Construct
    // the projection directly to avoid serializer metadata on the first join.
    private static JsonElement ProjectJoinKeys(JsonElement input, JsonElement names)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer, new JsonWriterOptions { MaxDepth = 256 }))
        {
            writer.WriteStartObject();
            writer.WriteString("op", "project");
            writer.WritePropertyName("input");
            input.WriteTo(writer);
            writer.WriteStartArray("columns");
            foreach (var name in names.EnumerateArray())
            {
                writer.WriteStartObject();
                writer.WritePropertyName("name");
                name.WriteTo(writer);
                writer.WriteStartObject("expr");
                writer.WritePropertyName("col");
                name.WriteTo(writer);
                writer.WriteEndObject();
                writer.WriteEndObject();
            }
            writer.WriteEndArray();
            writer.WriteEndObject();
        }
        return JsonElement.Parse(buffer.WrittenSpan, new JsonDocumentOptions { MaxDepth = 256 });
    }

    internal static Relation JoinPrepared(Relation left, Relation right, int[] leftKeys, int[] rightKeys,
        string how, EngineOptions options)
    {
        var mode = how switch
        {
            "inner" => JoinMode.Inner,
            "left" or "left_outer" => JoinMode.Left,
            "right" or "right_outer" => JoinMode.Right,
            "full" or "outer" or "full_outer" => JoinMode.Full,
            "left_semi" => JoinMode.Semi,
            "left_anti" => JoinMode.Anti,
            "cross" => JoinMode.Cross,
            _ => throw new ArgumentException($"Unsupported join type '{how}'.")
        };
        if (mode == JoinMode.Cross) return CrossJoin(left, right, options);
        if (leftKeys.Length == 0 || leftKeys.Length != rightKeys.Length)
            throw new ArgumentException("An equi-join requires at least one key pair.");
        if (leftKeys.Any(k => !ArrowValues.IsKeySupported(left.Schema[k].DataType)) ||
            rightKeys.Any(k => !ArrowValues.IsKeySupported(right.Schema[k].DataType)))
            throw new NotSupportedException("List/map key operations are not supported.");
        if (mode == JoinMode.Right) return RightOuterJoin(left, right, leftKeys, rightKeys, options);
        if (mode == JoinMode.Full) return FullOuterJoin(left, right, leftKeys, rightKeys, options);
        bool existence = mode is JoinMode.Semi or JoinMode.Anti;
        if (existence)
        {
            right = QueryEngine.ProjectSelectedColumns(right, rightKeys);
            rightKeys = Enumerable.Range(0, rightKeys.Length).ToArray();
        }
        var result = BoundJoin(left, right, leftKeys, rightKeys, mode, options, null);
        return existence ? result.WithSubsetEstimate(left, mode == JoinMode.Semi ? "left-semi" : "left-anti") : result;
    }

    internal static Relation InnerJoin(Relation left, Relation right, string[] keys, EngineOptions options)
    {
        if (keys.Length == 0 || keys.Distinct(StringComparer.Ordinal).Count() != keys.Length)
            throw new ArgumentException("An equi-join requires one or more distinct keys.");
        return BoundJoin(left, right, keys.Select(k => Resolve(left.Schema, k)).ToArray(),
            keys.Select(k => Resolve(right.Schema, k)).ToArray(), JoinMode.Inner, options, null);
    }

    internal static Relation SubqueryJoin(Relation left, Relation right, string[] keys, string how, EngineOptions options)
    {
        var mode = how switch
        {
            "left_semi" => JoinMode.Semi, "left_anti" => JoinMode.Anti, "left" => JoinMode.Left,
            _ => throw new ArgumentException("Unsupported subquery join mode.")
        };
        var joined = BoundJoin(left, right, keys.Select(k => Resolve(left.Schema, k)).ToArray(),
            keys.Select(k => Resolve(right.Schema, k)).ToArray(), mode, options, null);
        return mode is JoinMode.Semi or JoinMode.Anti
            ? joined.WithSubsetEstimate(left, mode == JoinMode.Semi ? "left-semi" : "left-anti") : joined;
    }

    private static Relation BoundJoin(Relation left, Relation right, int[] leftKeys, int[] rightKeys,
        JoinMode mode, EngineOptions options, IReadOnlySet<string>? probeOutput)
    {
        var result = PhysicalJoin(left, right, leftKeys, rightKeys, mode, options, probeOutput);
        if (!options.UniqueJoinBounds) return result;
        int? unique = mode switch
        {
            JoinMode.Inner => JoinedUniqueKey(left, right, leftKeys, rightKeys),
            JoinMode.Left when right.UniqueKey is int key && rightKeys.Contains(key) => left.UniqueKey,
            JoinMode.Semi or JoinMode.Anti when left.UniqueKey is int key =>
                result.Schema.GetFieldIndex(left.Schema[key].Name, StringComparer.Ordinal),
            _ => null
        };
        return unique is >= 0 ? result with { UniqueKey = unique } : result;
    }

    // A key remains unique when the opposite input cannot multiply its rows.
    // USING keeps left columns first and omits matching right key columns.
    internal static int? JoinedUniqueKey(Relation left, Relation right, int[] leftKeys, int[] rightKeys)
    {
        if (left.UniqueKey is not int a || right.UniqueKey is not int b) return null;
        if (rightKeys.Contains(b)) return a;
        if (!leftKeys.Contains(a)) return null;
        return left.Schema.FieldsList.Count + b - rightKeys.Count(index => index < b);
    }

    private static Relation PhysicalJoin(Relation left, Relation right, int[] leftKeys, int[] rightKeys,
        JoinMode mode, EngineOptions options, IReadOnlySet<string>? probeOutput)
    {
        bool existence = mode is JoinMode.Semi or JoinMode.Anti;
        for (int i = 0; i < leftKeys.Length; i++)
        {
            var leftType = left.Schema[leftKeys[i]].DataType;
            var rightType = right.Schema[rightKeys[i]].DataType;
            if (!ArrowValues.IsKeySupported(leftType) || !ArrowValues.IsKeySupported(rightType))
                throw new NotSupportedException("List/map key operations are not supported.");
            if (!ArrowValues.SameKeyType(leftType, rightType))
                throw new ArgumentException($"Join key '{left.Schema[leftKeys[i]].Name}' has different input types.");
        }

        if (existence)
        {
            // USING projects keys first in the order supplied by the caller.
            left = QueryEngine.KeysFirst(left, leftKeys);
            leftKeys = Enumerable.Range(0, leftKeys.Length).ToArray();
            if (options.SpillDirectory is null)
                return ExistenceJoin(left, right, leftKeys, mode, options, new SelectionOutput(left.Schema, probeOutput));
        }

        var rightColumns = Enumerable.Range(0, right.Schema.FieldsList.Count).Except(rightKeys).ToArray();
        var rightFields = rightColumns.Select(i =>
        {
            var field = right.Schema[i];
            return new Field(field.Name, field.DataType, mode == JoinMode.Left || field.IsNullable, field.Metadata);
        });
        var schema = existence ? left.Schema : OutputSchema(left.Schema.FieldsList.Concat(rightFields));
        if (options.SpillDirectory is not null && mode == JoinMode.Inner)
            return SpillInnerJoin(left, right, leftKeys, rightKeys, rightColumns, schema, options);
        if (options.SpillDirectory is not null && mode == JoinMode.Left && options.ArrowJoinSpill &&
            leftKeys.Length == 1 && rightColumns.Length == 1 &&
            right.Schema[rightColumns[0]].DataType is Int32Type or Int64Type)
        {
            if (right.Schema[rightKeys[0]].DataType is Int32Type)
                return BufferedJoin<int>(left, right, leftKeys, rightKeys, rightColumns, schema, mode, options);
            if (right.Schema[rightKeys[0]].DataType is Int64Type)
                return BufferedJoin<long>(left, right, leftKeys, rightKeys, rightColumns, schema, mode, options);
        }
        if (options.SpillDirectory is not null)
            return new Relation(schema, ct => PartitionedJoin(left, right, leftKeys, rightKeys, rightColumns,
                schema, mode, options, ct));
        if (leftKeys.Length == 1)
        {
            if (left.Schema[leftKeys[0]].DataType is Int32Type)
                return HashJoin<int>(left, right, leftKeys, rightKeys, rightColumns, schema, mode, options,
                    null, static _ => 0);
            if (left.Schema[leftKeys[0]].DataType is Int64Type)
                return HashJoin<long>(left, right, leftKeys, rightKeys, rightColumns, schema, mode, options,
                    null, static _ => 0);
        }
        if (options.BatchJoinProbe && leftKeys.Length == 2 &&
            leftKeys.All(key => left.Schema[key].DataType is Int32Type or Int64Type))
            return HashJoin<IntegerJoinPair>(left, right, leftKeys, rightKeys, rightColumns, schema, mode, options,
                null, static _ => 0);
        if (options.BatchJoinProbe && leftKeys.Length == 2 &&
            IsIntegerDecimalPair(left.Schema, leftKeys))
            return HashJoin<IntegerDecimalJoinPair>(left, right, leftKeys, rightKeys, rightColumns, schema, mode, options,
                null, static _ => 0);
        return HashJoin<GroupKey>(left, right, leftKeys, rightKeys, rightColumns, schema, mode, options,
            static (batch, row, keys) =>
            {
                var key = GroupKey.Read(batch, row, keys);
                return key.HasNull ? null : key;
            }, static key => key.PayloadBytes);
    }

    // Unmanaged 12-byte build row node: keeps Dictionary<TKey, int> and direct
    // probe tables free of managed references (zero GC scanning, pooled pages).
    private struct BuildRowEntry(int batch, int row, int next)
    {
        internal int Batch = batch;
        internal int Row = row;
        internal int Next = next;
    }

    // A buffered hash join holds its build for the entire probe. Keep only
    // the existing integer handles until the next output is materialized.
    private sealed class ResidentJoinRows(List<RecordBatch> batches, PooledPages<BuildRowEntry> entries,
        int[] columns, CancellationToken token)
    {
        private readonly long fixedBytes = FixedBytes(batches, columns, token);

        // A later batch may introduce nulls, even for a fixed-width type.
        private static long FixedBytes(List<RecordBatch> batches, int[] columns, CancellationToken token)
        {
            long size = 0;
            foreach (var batch in batches)
            {
                token.ThrowIfCancellationRequested();
                size = 0;
                foreach (int column in columns)
                {
                    int bytes = RetainedSize.FixedValueBytes(batch.Column(column));
                    if (bytes < 0) return -1;
                    size += bytes;
                }
            }
            return size;
        }

        internal long ValueBytes(int id)
        {
            if (fixedBytes >= 0) return fixedBytes;
            ref readonly var entry = ref entries[id];
            var batch = batches[entry.Batch];
            long bytes = 0;
            foreach (int column in columns)
                bytes = checked(bytes + RetainedSize.Value(batch.Column(column), entry.Row, token));
            return bytes;
        }

        internal IArrowArray Gather(IArrowType type, List<int> ids, int column, CancellationToken token) =>
            GatherJoinBuildIds(type, batches, entries, CollectionsMarshal.AsSpan(ids), column, token);
    }

    // One dispatch per batch, and no boxed keys for single integer joins.
    private readonly struct JoinKeyBatch<TKey> where TKey : struct, IEquatable<TKey>
    {
        private readonly RecordBatch batch;
        private readonly int[] keys;
        private readonly PrimitiveArray<TKey>? primitive;
        private readonly IntegerJoinPairColumns pair;
        private readonly IntegerDecimalJoinPairColumns decimalPair;
        private readonly bool nullable;
        private readonly Func<RecordBatch, int, int[], TKey?>? readKey;

        internal JoinKeyBatch(RecordBatch batch, int[] keys, Func<RecordBatch, int, int[], TKey?>? readKey)
        {
            this.batch = batch;
            this.keys = keys;
            this.readKey = readKey;
            pair = typeof(TKey) == typeof(IntegerJoinPair) ? new IntegerJoinPairColumns(batch, keys) : default;
            decimalPair = typeof(TKey) == typeof(IntegerDecimalJoinPair)
                ? new IntegerDecimalJoinPairColumns(batch, keys) : default;
            primitive = readKey is null && typeof(TKey) != typeof(IntegerJoinPair) &&
                typeof(TKey) != typeof(IntegerDecimalJoinPair)
                ? (PrimitiveArray<TKey>)batch.Column(keys[0]) : null;
            nullable = primitive?.NullCount != 0;
        }

        internal bool TryRead(int row, out TKey key)
        {
            if (typeof(TKey) == typeof(IntegerDecimalJoinPair))
            {
                bool found = decimalPair.TryRead(row, out var value);
                key = System.Runtime.CompilerServices.Unsafe.As<IntegerDecimalJoinPair, TKey>(ref value);
                return found;
            }
            if (typeof(TKey) == typeof(IntegerJoinPair))
            {
                bool found = pair.TryRead(row, out var value);
                key = System.Runtime.CompilerServices.Unsafe.As<IntegerJoinPair, TKey>(ref value);
                return found;
            }
            if (primitive is { } array)
            {
                if (!nullable || array.IsValid(row))
                {
                    key = array.Values[row];
                    return true;
                }
            }
            else if (readKey!(batch, row, keys) is { } value)
            {
                key = value;
                return true;
            }
            key = default;
            return false;
        }
    }

    // Unboxed value keys live inline inside Dictionary<TKey, MatchBucket> rather than
    // heap-allocated GroupKey object arrays. Reserve conservatively above 2x table slack.
    private static int HashKeyBytes<TKey>() =>
        typeof(TKey) == typeof(int) || typeof(TKey) == typeof(long) ? 96 :
        typeof(TKey) == typeof(IntegerJoinPair) ? 128 :
        typeof(TKey) == typeof(IntegerDecimalJoinPair) ? 144 : JoinPlanner.KeyBytes;

    private static Relation HashJoin<TKey>(Relation left, Relation right, int[] leftKeys, int[] rightKeys,
        int[] rightColumns, Schema schema, JoinMode mode, EngineOptions options,
        Func<RecordBatch, int, int[], TKey?>? readKey, Func<TKey, long> payloadBytes,
        JoinBuildObserver? onBufferedBuild = null) where TKey : struct, IEquatable<TKey>
    {
        // A buffered build already has its physical side and belongs
        // to the spill planner, including its single completion callback.
        bool plan = mode == JoinMode.Inner && onBufferedBuild is null;
        return new Relation(schema, Read)
        {
            PredictJoin = plan ? ct => Decide(ct, null) : null
        };

        JoinDecision Decide(CancellationToken ct, long? available) =>
            JoinPlanner.Choose(left, right, options, ct, available) with
            {
                Keys = leftKeys.Select(i => left.Schema[i].Name).ToArray()
            };

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Hash join");
            var choice = plan ? Decide(ct, memory.AvailableBytes) : null;
            bool buildLeft = choice?.BuildLeft == true;
            var (build, probe, buildKeys, probeKeys) = buildLeft
                ? (left, right, leftKeys, rightKeys)
                : (right, left, rightKeys, leftKeys);
            var storage = new RetainedSize.BatchTracker();
            var batches = new List<RecordBatch>();
            using var buildEntries = new PooledPages<BuildRowEntry>();
            var lookup = new Dictionary<TKey, int>();
            bool hasDuplicates = false;
            var probeRows = new List<int>();
            var buildMatchIds = new List<int>();
            bool contiguous = true;
            try
            {
                long buildRows = 0;
                bool ordered = plan && options.BatchJoinProbe &&
                    (typeof(TKey) == typeof(int) || typeof(TKey) == typeof(long) || typeof(TKey) == typeof(IntegerJoinPair));
                int orderedRows = 0;
                long firstOrderedKey = 0, lastKey = 0;
                foreach (var batch in build.Read(ct))
                {
                    if (batch.Length == 0)
                    {
                        batch.Dispose();
                        continue;
                    }
                    try
                    {
                        // The row limit still applies to every build input row.
                        buildRows += batch.Length;
                        GuardState("Hash join build", buildRows, options);
                        // No row from this batch can enter the hash table. Do
                        // not pin it (or projected-away IPC payload) in state.
                        if (buildKeys.Any(column => batch.Column(column).NullCount == batch.Length))
                        {
                            batch.Dispose();
                            continue;
                        }
                        memory.Reserve(storage.Add(batch) + 16L); // retained batch list slot and capacity slack
                        batches.Add(batch);
                    }
                    catch
                    {
                        batch.Dispose();
                        throw;
                    }
                    // Charge proven distinct keys immediately. Build their
                    // index once at EOF or before the first unproven batch.
                    if (ordered)
                    {
                        bool isFirstOrdered = orderedRows == 0;
                        if ((!isFirstOrdered || batch.Length >= 512) &&
                            DistinctJoinPage(batch, buildKeys, !isFirstOrdered, ref lastKey, ct))
                        {
                            if (isFirstOrdered)
                            {
                                if (typeof(TKey) == typeof(int))
                                    firstOrderedKey = ((Int32Array)batch.Column(buildKeys[0])).Values[0];
                                else if (typeof(TKey) == typeof(long))
                                    firstOrderedKey = ((Int64Array)batch.Column(buildKeys[0])).Values[0];
                                else if (typeof(TKey) == typeof(IntegerJoinPair))
                                {
                                    var fc = batch.Column(buildKeys[0]);
                                    firstOrderedKey = fc is Int32Array f32 ? f32.Values[0] : ((Int64Array)fc).Values[0];
                                }
                            }
                            memory.Reserve((long)batch.Length * (HashKeyBytes<TKey>() + JoinPlanner.RowBytes));
                            orderedRows = checked(orderedRows + batch.Length);
                            continue;
                        }
                        IndexJoinPrefix(lookup, buildEntries, batches, buildKeys, orderedRows, ct);
                        ordered = false;
                    }
                    int batchIndex = batches.Count - 1;
                    var reader = new JoinKeyBatch<TKey>(batch, buildKeys, readKey);
                    for (int i = 0; i < batch.Length; i++)
                    {
                        if ((i & 1023) == 0)
                            ct.ThrowIfCancellationRequested();
                        if (!reader.TryRead(i, out var key)) continue;
                        ref int tail = ref CollectionsMarshal.GetValueRefOrNullRef(lookup, key);
                        if (Unsafe.IsNullRef(ref tail))
                        {
                            // Includes the hash entry, capacity slack and a
                            // possible overflow link. Unmanaged int handles keep
                            // both the hash table and probe arrays GC-free.
                            memory.Reserve(HashKeyBytes<TKey>() + payloadBytes(key) + JoinPlanner.RowBytes);
                            int id = buildEntries.Append(new BuildRowEntry(batchIndex, i, -1));
                            lookup.Add(key, id);
                        }
                        else
                        {
                            memory.Reserve(JoinPlanner.RowBytes);
                            // A singleton (including an ordered prefix) has Next = -1.
                            // For duplicates the index stores the tail and its link
                            // points back to the first row in build order.
                            int first = buildEntries[tail].Next;
                            int id = buildEntries.Append(new BuildRowEntry(batchIndex, i, first < 0 ? tail : first));
                            buildEntries[tail].Next = id;
                            tail = id;
                            hasDuplicates = true;
                        }
                    }
                }

                using JoinBatchProbe<int>? directOrdered = ordered && orderedRows > 0 && mode == JoinMode.Inner
                    ? (typeof(TKey) == typeof(int) || typeof(TKey) == typeof(long)
                        ? TryCreateDirectOrderedIntProbe<TKey>(batches, buildKeys, buildEntries,
                            firstOrderedKey, lastKey, orderedRows, options, ct)
                        : typeof(TKey) == typeof(IntegerJoinPair)
                            ? TryCreateDirectOrderedPairProbe(batches, buildKeys, buildEntries,
                                firstOrderedKey, lastKey, orderedRows, options, ct)
                            : null)
                    : null;
                if (directOrdered is DirectOrderedPairJoinProbe directPairInit)
                    directPairInit.BindProbeKeys(probeKeys);
                if (ordered && directOrdered is null)
                    IndexJoinPrefix(lookup, buildEntries, batches, buildKeys, orderedRows, ct);

                int distinctKeys = directOrdered is not null ? orderedRows : lookup.Count;
                onBufferedBuild?.Invoke(buildRows, 0);
                if (choice is not null)
                    resources.RecordJoin(choice with
                    {
                        BuildRows = buildRows, DistinctKeys = distinctKeys, BuildStateBytes = memory.HeldBytes
                    });
                // A shared key index also filters an earlier grouped build.
                // Even an empty index must let that build finish evaluating
                // its totals, including any overflow on unmatched keys.
                if (distinctKeys == 0 && mode == JoinMode.Inner && left.ChainFilter is not { FiltersBuild: true })
                    yield break;
                using var output = options.SpillDirectory is not null
                    ? new JoinProbeOutput(schema, rightColumns, options, ct, resident: new ResidentJoinRows(batches, buildEntries, rightColumns, ct)) : null;
                using var fallbackProbe = directOrdered is not null ? null : (mode == JoinMode.Inner && typeof(TKey) == typeof(IntegerJoinPair)
                    ? CreatePairJoinBatchProbe((Dictionary<IntegerJoinPair, int>)(object)lookup, probeKeys, ct)
                    : mode == JoinMode.Inner && readKey is null && typeof(TKey) != typeof(IntegerDecimalJoinPair)
                        ? CreateBatchJoinProbe(lookup, options, ct, requireAccelerated: true) : null);
                var batchProbe = directOrdered ?? fallbackProbe;
                using var bitset = batchProbe is null && mode == JoinMode.Inner && readKey is null
                    ? TryCreateKeyBitsetFilter(lookup, options, ct) : null;
                using var filter = mode == JoinMode.Inner && !buildLeft
                    ? ActivateChainFilter(left.ChainFilter, lookup, batchProbe, bitset) : null;
                bool directFast = mode == JoinMode.Inner && output is null && !hasDuplicates;
                foreach (var batch in probe.Read(ct))
                {
                    using (var owner = new BatchOwner(batch))
                    {
                        if (directFast && batchProbe is DirectIntJoinProbe<TKey> directIntProbe)
                        {
                            var col = (PrimitiveArray<TKey>)batch.Column(probeKeys[0]);
                            int pos = 0;
                            while (pos < batch.Length)
                            {
                                pos = directIntProbe.ProbeDirect(col, pos, options.BatchSize,
                                    probeRows, buildMatchIds, ref contiguous, memory, ct);
                                if (probeRows.Count == options.BatchSize) yield return Emit(owner);
                            }
                            if (probeRows.Count > 0) yield return Emit(owner);
                            continue;
                        }
                        if (directFast && batchProbe is DirectOrderedPairJoinProbe directPairProbe)
                        {
                            int pos = 0;
                            while (pos < batch.Length)
                            {
                                pos = directPairProbe.ProbeDirect(batch, probeKeys, pos, options.BatchSize,
                                    probeRows, buildMatchIds, ref contiguous, memory, ct);
                                if (probeRows.Count == options.BatchSize) yield return Emit(owner);
                            }
                            if (probeRows.Count > 0) yield return Emit(owner);
                            continue;
                        }
                        if (directFast && batchProbe is PrimitiveJoinBatchProbe<TKey, int> { HasDirectIndex: true } primProbe)
                        {
                            var col = (PrimitiveArray<TKey>)batch.Column(probeKeys[0]);
                            int pos = 0;
                            while (pos < batch.Length)
                            {
                                pos = primProbe.ProbeDirectInt(col, pos, options.BatchSize,
                                    probeRows, buildMatchIds, ref contiguous, memory, ct);
                                if (probeRows.Count == options.BatchSize) yield return Emit(owner);
                            }
                            if (probeRows.Count > 0) yield return Emit(owner);
                            continue;
                        }
                        if (directFast && batchProbe is null && bitset is not null)
                        {
                            var col = (PrimitiveArray<TKey>)batch.Column(probeKeys[0]);
                            int pos = 0;
                            while (pos < batch.Length)
                            {
                                pos = bitset.ProbeDirect(col, lookup, pos, options.BatchSize,
                                    probeRows, buildMatchIds, ref contiguous, memory, ct);
                                if (probeRows.Count == options.BatchSize) yield return Emit(owner);
                            }
                            if (probeRows.Count > 0) yield return Emit(owner);
                            continue;
                        }

                        var activeProbe = batchProbe?.CanRead(batch) == true ? batchProbe : null;
                        var reader = new JoinKeyBatch<TKey>(batch, probeKeys, readKey);
                        var bitsetKeys = bitset is null ? null : (PrimitiveArray<TKey>)batch.Column(probeKeys[0]);
                        for (int i = 0; i < batch.Length; i++)
                        {
                            if ((i & 1023) == 0)
                                ct.ThrowIfCancellationRequested();
                            if (activeProbe is not null && (i == 0 || i == activeProbe.End))
                            {
                                activeProbe.Read(batch, probeKeys[0], i);
                                if (activeProbe.AllMisses) { i = activeProbe.End - 1; continue; }
                            }
                            if (bitset is not null)
                            {
                                i = bitset.NextCandidate(bitsetKeys!, i, ct);
                                if (i == batch.Length) break;
                            }
                            int matchId = -1;
                            bool found = activeProbe is not null
                                ? activeProbe.TryGetNextValue(ref i, out matchId)
                                : reader.TryRead(i, out var key) && lookup.TryGetValue(key, out matchId);
                            if (found)
                            {
                                int first = hasDuplicates ? buildEntries[matchId].Next : -1;
                                for (int cur = first < 0 ? matchId : first; ; cur = buildEntries[cur].Next)
                                {
                                    if (AddMatchId(owner, i, cur) is { } ready)
                                        yield return ready;
                                    if (cur == matchId) break;
                                }
                            }
                            else if (mode == JoinMode.Left && AddMatchId(owner, i, -1) is { } miss)
                                yield return miss;
                        }
                        if (output?.Drain(owner) is { } last) yield return last;
                        if (probeRows.Count > 0) yield return Emit(owner);
                    }
                }

                RecordBatch? AddMatchId(BatchOwner owner, int index, int matchId)
                {
                    if (output is not null) return output.AppendIndexed(owner, index, matchId);
                    if (probeRows.Count == probeRows.Capacity)
                        GrowJoinMatchIds(probeRows, buildMatchIds, options.BatchSize, memory);
                    if (contiguous && probeRows.Count != 0 && probeRows[^1] + 1 != index) contiguous = false;
                    probeRows.Add(index);
                    buildMatchIds.Add(matchId);
                    return probeRows.Count == options.BatchSize ? Emit(owner) : null;
                }
            }
            finally
            {
                foreach (var batch in batches)
                    batch.Dispose();
            }

            RecordBatch Emit(BatchOwner owner)
            {
                ct.ThrowIfCancellationRequested();
                int leftWidth = left.Schema.FieldsList.Count;
                // Output stays logical-left-first. Even for a USING key, copy
                // the matched left value rather than substituting the equal
                // right key (e.g. signed zero or a different NaN payload).
                var result = buildLeft
                    ? BatchViews.Build(schema, probeRows.Count, column => column < leftWidth
                        ? GatherJoinBuildIds(schema[column].DataType, batches, buildEntries,
                            CollectionsMarshal.AsSpan(buildMatchIds), column, ct)
                        : ProbeColumn(rightColumns[column - leftWidth]),
                        contiguous && rightColumns.Length != 0 ? owner : null)
                    : BatchViews.Build(schema, probeRows.Count, column => column >= leftWidth
                        ? GatherJoinBuildIds(schema[column].DataType, batches, buildEntries,
                            CollectionsMarshal.AsSpan(buildMatchIds), rightColumns[column - leftWidth], ct)
                        : ProbeColumn(column), contiguous ? owner : null);
                probeRows.Clear();
                buildMatchIds.Clear();
                contiguous = true;
                return result;

                IArrowArray ProbeColumn(int column)
                {
                    var array = owner.Batch.Column(column);
                    return contiguous
                        ? ArrowArrayFactory.SliceShared(array, probeRows[0], probeRows.Count)
                        : ArrowValues.Gather(array, CollectionsMarshal.AsSpan(probeRows), ct);
                }
            }
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void GrowJoinMatchIds(List<int> probeRows, List<int> buildMatchIds, int maxOutput, ResourceAccount memory)
    {
        int capacity = (int)Math.Min(maxOutput, Math.Max(4, probeRows.Capacity * 2L));
        memory.Reserve(16L * (capacity - probeRows.Capacity) + (probeRows.Count == 0 ? 48 : 0));
        probeRows.Capacity = buildMatchIds.Capacity = capacity;
    }

    private static IArrowArray GatherJoinBuildIds(IArrowType type, List<RecordBatch> batches,
        PooledPages<BuildRowEntry> entries, ReadOnlySpan<int> matchIds, int column, CancellationToken ct)
    {
        // IDs follow input order, including duplicates. In a single batch
        // they are row positions if every build row entered the index.
        if (batches.Count == 1 && entries.Count == batches[0].Length && !matchIds.Contains(-1))
            return ArrowValues.Gather(batches[0].Column(column), matchIds, ct);

        return type switch
        {
            Int32Type => GatherJoinFixedIds<int>(batches, entries, matchIds, column, ct, static (values, validity, count, nulls) =>
                new Int32Array(values, validity, count, nulls, 0)),
            Int64Type => GatherJoinFixedIds<long>(batches, entries, matchIds, column, ct, static (values, validity, count, nulls) =>
                new Int64Array(values, validity, count, nulls, 0)),
            FloatType => GatherJoinFixedIds<float>(batches, entries, matchIds, column, ct, static (values, validity, count, nulls) =>
                new FloatArray(values, validity, count, nulls, 0)),
            DoubleType => GatherJoinFixedIds<double>(batches, entries, matchIds, column, ct, static (values, validity, count, nulls) =>
                new DoubleArray(values, validity, count, nulls, 0)),
            Date32Type => GatherJoinFixedIds<int>(batches, entries, matchIds, column, ct, static (values, validity, count, nulls) =>
                new Date32Array(values, validity, count, nulls, 0)),
            TimestampType time => GatherJoinFixedIds<long>(batches, entries, matchIds, column, ct, (values, validity, count, nulls) =>
                new TimestampArray(time, values, validity, count, nulls, 0)),
            Decimal128Type dec => GatherJoinFixedIds<Int128>(batches, entries, matchIds, column, ct, (values, validity, count, nulls) =>
                new Decimal128Array(new ArrayData(dec, count, nulls, 0, [validity, values]))),
            NullType => new NullArray(matchIds.Length),
            StringType => GatherJoinStringsIds(batches, entries, matchIds, column, ct),
            _ => ArrowValues.Build(type, JoinValuesIds(batches, entries, matchIds.ToArray(), column, ct))
        };
    }

    private static StringArray GatherJoinStringsIds(List<RecordBatch> batches, PooledPages<BuildRowEntry> entries,
        ReadOnlySpan<int> matchIds, int column, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        int count = matchIds.Length;
        var offsetsBuffer = new byte[checked((count + 1) * sizeof(int))];
        var offsets = MemoryMarshal.Cast<byte, int>(offsetsBuffer.AsSpan());
        byte[]? validity = null;
        int size = 0, nulls = 0;

        if (batches.Count == 1)
        {
            var sourceArray = (StringArray)batches[0].Column(column);
            bool sourceNullable = sourceArray.NullCount != 0;
            var srcOffsets = sourceArray.ValueOffsets;
            var srcBytes = sourceArray.ValueBuffer.Span;
            for (int i = 0; i < count; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                int id = matchIds[i];
                if (id >= 0)
                {
                    int row = entries[id].Row;
                    if (!sourceNullable || sourceArray.IsValid(row))
                    {
                        if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
                        size = checked(size + (srcOffsets[row + 1] - srcOffsets[row]));
                        offsets[i + 1] = size;
                        continue;
                    }
                }
                if (validity is null)
                {
                    validity = new byte[(int)(((long)count + 7) / 8)];
                    validity.AsSpan(0, i >> 3).Fill(byte.MaxValue);
                    validity[i >> 3] = (byte)((1 << (i & 7)) - 1);
                }
                nulls++;
                offsets[i + 1] = size;
            }
            var singleBytes = new byte[size];
            for (int i = 0; i < count; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                int first = offsets[i];
                int length = offsets[i + 1] - first;
                if (length == 0) continue;
                int row = entries[matchIds[i]].Row;
                srcBytes.Slice(srcOffsets[row], length).CopyTo(singleBytes.AsSpan(first, length));
            }
            return new StringArray(new ArrayData(StringType.Default, count, nulls, 0,
                [validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity), new ArrowBuffer(offsetsBuffer), new ArrowBuffer(singleBytes)]));
        }

        int sourceIdx = -1;
        StringArray? multiArray = null;
        bool multiNullable = false;
        for (int i = 0; i < count; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            int id = matchIds[i];
            if (id >= 0)
            {
                ref readonly var entry = ref entries[id];
                if (entry.Batch != sourceIdx)
                {
                    sourceIdx = entry.Batch;
                    multiArray = (StringArray)batches[sourceIdx].Column(column);
                    multiNullable = multiArray.NullCount != 0;
                }
                if (!multiNullable || multiArray!.IsValid(entry.Row))
                {
                    if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
                    var srcOffsets = multiArray!.ValueOffsets;
                    size = checked(size + (srcOffsets[entry.Row + 1] - srcOffsets[entry.Row]));
                    offsets[i + 1] = size;
                    continue;
                }
            }
            if (validity is null)
            {
                validity = new byte[(int)(((long)count + 7) / 8)];
                validity.AsSpan(0, i >> 3).Fill(byte.MaxValue);
                validity[i >> 3] = (byte)((1 << (i & 7)) - 1);
            }
            nulls++;
            offsets[i + 1] = size;
        }
        var bytes = new byte[size];
        sourceIdx = -1;
        multiArray = null;
        for (int i = 0; i < count; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            int first = offsets[i];
            int length = offsets[i + 1] - first;
            if (length == 0) continue;
            ref readonly var entry = ref entries[matchIds[i]];
            if (entry.Batch != sourceIdx)
            {
                sourceIdx = entry.Batch;
                multiArray = (StringArray)batches[sourceIdx].Column(column);
            }
            multiArray!.GetBytes(entry.Row).CopyTo(bytes.AsSpan(first, length));
        }
        return new StringArray(new ArrayData(StringType.Default, count, nulls, 0,
            [validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity), new ArrowBuffer(offsetsBuffer), new ArrowBuffer(bytes)]));
    }

    private static IEnumerable<object?> JoinValuesIds(List<RecordBatch> batches, PooledPages<BuildRowEntry> entries,
        int[] matchIds, int column, CancellationToken ct)
    {
        for (int i = 0; i < matchIds.Length; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            int id = matchIds[i];
            if (id < 0) yield return null;
            else
            {
                var entry = entries[id];
                yield return StructColumns.ReadPayload(batches[entry.Batch].Column(column), entry.Row);
            }
        }
    }

    private static IArrowArray GatherJoinBuild(IArrowType type, List<RowRef?> rows, int column, CancellationToken ct) =>
        type switch
        {
            Int32Type => GatherJoinFixed<int>(rows, column, ct, static (values, validity, count, nulls) =>
                new Int32Array(values, validity, count, nulls, 0)),
            Int64Type => GatherJoinFixed<long>(rows, column, ct, static (values, validity, count, nulls) =>
                new Int64Array(values, validity, count, nulls, 0)),
            FloatType => GatherJoinFixed<float>(rows, column, ct, static (values, validity, count, nulls) =>
                new FloatArray(values, validity, count, nulls, 0)),
            DoubleType => GatherJoinFixed<double>(rows, column, ct, static (values, validity, count, nulls) =>
                new DoubleArray(values, validity, count, nulls, 0)),
            Date32Type => GatherJoinFixed<int>(rows, column, ct, static (values, validity, count, nulls) =>
                new Date32Array(values, validity, count, nulls, 0)),
            TimestampType time => GatherJoinFixed<long>(rows, column, ct, (values, validity, count, nulls) =>
                new TimestampArray(time, values, validity, count, nulls, 0)),
            Decimal128Type dec => GatherJoinFixed<Int128>(rows, column, ct, (values, validity, count, nulls) =>
                new Decimal128Array(new ArrayData(dec, count, nulls, 0, [validity, values]))),
            NullType => new NullArray(rows.Count),
            StringType => GatherJoinStrings(rows, column, ct),
            _ => ArrowValues.Build(type, JoinValues(rows, column, ct))
        };

    private static StringArray GatherJoinStrings(List<RowRef?> rows, int column, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        int count = rows.Count;
        var offsetsBuffer = new byte[checked((count + 1) * sizeof(int))];
        var offsets = MemoryMarshal.Cast<byte, int>(offsetsBuffer.AsSpan());
        byte[]? validity = null;
        int size = 0, nulls = 0;
        RecordBatch? source = null;
        StringArray? sourceArray = null;
        bool sourceNullable = false;
        for (int i = 0; i < count; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            if (rows[i] is { } row)
            {
                if (!ReferenceEquals(source, row.Batch))
                {
                    source = row.Batch;
                    sourceArray = (StringArray)source.Column(column);
                    sourceNullable = sourceArray.NullCount != 0;
                }
                if (!sourceNullable || sourceArray!.IsValid(row.Index))
                {
                    if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
                    var srcOffsets = sourceArray!.ValueOffsets;
                    size = checked(size + (srcOffsets[row.Index + 1] - srcOffsets[row.Index]));
                    offsets[i + 1] = size;
                    continue;
                }
            }
            if (validity is null)
            {
                validity = new byte[(int)(((long)count + 7) / 8)];
                validity.AsSpan(0, i >> 3).Fill(byte.MaxValue);
                validity[i >> 3] = (byte)((1 << (i & 7)) - 1);
            }
            nulls++;
            offsets[i + 1] = size;
        }
        var bytes = new byte[size];
        source = null;
        sourceArray = null;
        for (int i = 0; i < count; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            int first = offsets[i];
            int length = offsets[i + 1] - first;
            if (length == 0) continue;
            var row = rows[i]!.Value;
            if (!ReferenceEquals(source, row.Batch))
            {
                source = row.Batch;
                sourceArray = (StringArray)source.Column(column);
            }
            sourceArray!.GetBytes(row.Index).CopyTo(bytes.AsSpan(first, length));
        }
        return new StringArray(new ArrayData(StringType.Default, count, nulls, 0,
            [validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity), new ArrowBuffer(offsetsBuffer), new ArrowBuffer(bytes)]));
    }

    private static IEnumerable<object?> JoinValues(List<RowRef?> rows, int column, CancellationToken ct)
    {
        for (int i = 0; i < rows.Count; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            yield return rows[i]?.Get(column);
        }
    }
}
