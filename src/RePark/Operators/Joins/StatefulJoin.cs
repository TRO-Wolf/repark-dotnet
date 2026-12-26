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
        var right = existence ? bind(JsonSerializer.SerializeToElement(new
        {
            op = "project", input,
            columns = keyNames.EnumerateArray().Select(RequiredText).Select(name => new { name, expr = new { col = name } })
        })) : bind(input);
        var rightKeys = KeyColumns(right.Schema, keyNames);
        if (mode == JoinMode.Right) return RightOuterJoin(left, right, leftKeys, rightKeys, options);
        if (mode == JoinMode.Full) return FullOuterJoin(left, right, leftKeys, rightKeys, options);
        var result = BoundJoin(left, right, leftKeys, rightKeys, mode, options, probeOutput);
        return existence ? result.WithSubsetEstimate(left, mode == JoinMode.Semi ? "left-semi" : "left-anti") : result;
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

    private readonly record struct MatchBucket(RowRef First, List<RowRef>? More = null);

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
            var lookup = new Dictionary<TKey, MatchBucket>();
            var probeRows = new List<int>();
            var buildMatches = new List<RowRef?>();
            bool contiguous = true;
            try
            {
                long buildRows = 0;
                bool ordered = plan && options.BatchJoinProbe &&
                    (typeof(TKey) == typeof(int) || typeof(TKey) == typeof(long) || typeof(TKey) == typeof(IntegerJoinPair));
                int orderedRows = 0;
                long lastKey = 0;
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
                        if ((orderedRows != 0 || batch.Length >= 512) &&
                            DistinctJoinPage(batch, buildKeys, orderedRows != 0, ref lastKey, ct))
                        {
                            memory.Reserve((long)batch.Length * (HashKeyBytes<TKey>() + JoinPlanner.RowBytes));
                            orderedRows = checked(orderedRows + batch.Length);
                            continue;
                        }
                        IndexJoinPrefix(lookup, batches, buildKeys, orderedRows, ct);
                        ordered = false;
                    }
                    var reader = new JoinKeyBatch<TKey>(batch, buildKeys, readKey);
                    for (int i = 0; i < batch.Length; i++)
                    {
                        if ((i & 1023) == 0)
                            ct.ThrowIfCancellationRequested();
                        if (!reader.TryRead(i, out var key)) continue;
                        var row = new RowRef(batch, i);
                        if (!lookup.TryGetValue(key, out var bucket))
                        {
                            // Includes the hash entry, capacity slack and a
                            // possible overflow list. The first match lives
                            // in the dictionary entry, rather than a per-key list.
                            memory.Reserve(HashKeyBytes<TKey>() + payloadBytes(key) + JoinPlanner.RowBytes);
                            lookup.Add(key, new MatchBucket(row));
                        }
                        else
                        {
                            memory.Reserve(JoinPlanner.RowBytes); // RowRef and list capacity slack
                            if (bucket.More is { } more) more.Add(row);
                            else lookup[key] = new MatchBucket(bucket.First, [row]);
                        }
                    }
                }

                if (ordered) IndexJoinPrefix(lookup, batches, buildKeys, orderedRows, ct);

                onBufferedBuild?.Invoke(buildRows, 0);
                if (choice is not null)
                    resources.RecordJoin(choice with
                    {
                        BuildRows = buildRows, DistinctKeys = lookup.Count, BuildStateBytes = memory.HeldBytes
                    });
                if (lookup.Count == 0 && mode == JoinMode.Inner) yield break;
                using var output = options.SpillDirectory is not null
                    ? new JoinProbeOutput(schema, rightColumns, options, ct, arrowMatches: true) : null;
                using var batchProbe = mode == JoinMode.Inner && typeof(TKey) == typeof(IntegerJoinPair)
                    ? CreatePairJoinBatchProbe((Dictionary<IntegerJoinPair, MatchBucket>)(object)lookup, probeKeys, ct)
                    : mode == JoinMode.Inner && readKey is null && typeof(TKey) != typeof(IntegerDecimalJoinPair)
                        ? CreateBatchJoinProbe(lookup, options, ct, requireAccelerated: true) : null;
                using var filter = mode == JoinMode.Inner && !buildLeft
                    ? ActivateChainFilter(left.ChainFilter, lookup, batchProbe) : null;
                foreach (var batch in probe.Read(ct))
                {
                    using (var owner = new BatchOwner(batch))
                    {
                        var activeProbe = batchProbe?.CanRead(batch) == true ? batchProbe : null;
                        var reader = new JoinKeyBatch<TKey>(batch, probeKeys, readKey);
                        for (int i = 0; i < batch.Length; i++)
                        {
                            if ((i & 1023) == 0)
                                ct.ThrowIfCancellationRequested();
                            if (activeProbe is not null && (i == 0 || i == activeProbe.End))
                            {
                                activeProbe.Read(batch, probeKeys[0], i);
                                if (activeProbe.AllMisses) { i = activeProbe.End - 1; continue; }
                            }
                            MatchBucket matches = default;
                            bool found = activeProbe is not null ? activeProbe.TryGetNextValue(ref i, out matches)
                                : reader.TryRead(i, out var key) && lookup.TryGetValue(key, out matches);
                            if (found)
                            {
                                if (AddMatch(owner, i, matches.First) is { } first) yield return first;
                                if (matches.More is { } more)
                                    foreach (var match in more)
                                        if (AddMatch(owner, i, match) is { } next) yield return next;
                            }
                            else if (mode == JoinMode.Left && AddMatch(owner, i, null) is { } miss)
                                yield return miss;
                        }
                        if (output?.Drain(owner) is { } last) yield return last;
                        if (probeRows.Count > 0) yield return Emit(owner);
                    }
                }

                RecordBatch? AddMatch(BatchOwner owner, int index, RowRef? match)
                {
                    if (output is not null) return output.AppendReference(owner, index, match);
                    if (probeRows.Count == probeRows.Capacity)
                    {
                        int capacity = (int)Math.Min(options.BatchSize, Math.Max(4, probeRows.Capacity * 2L));
                        memory.Reserve(32L * (capacity - probeRows.Capacity) + (probeRows.Count == 0 ? 48 : 0));
                        probeRows.Capacity = buildMatches.Capacity = capacity;
                    }
                    if (contiguous && probeRows.Count != 0 && probeRows[^1] + 1 != index) contiguous = false;
                    probeRows.Add(index);
                    buildMatches.Add(match);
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
                        ? GatherJoinBuild(schema[column].DataType, buildMatches, column, ct)
                        : ProbeColumn(rightColumns[column - leftWidth]),
                        contiguous && rightColumns.Length != 0 ? owner : null)
                    : BatchViews.Build(schema, probeRows.Count, column => column >= leftWidth
                        ? GatherJoinBuild(schema[column].DataType, buildMatches, rightColumns[column - leftWidth], ct)
                        : ProbeColumn(column), contiguous ? owner : null);
                probeRows.Clear();
                buildMatches.Clear();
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
