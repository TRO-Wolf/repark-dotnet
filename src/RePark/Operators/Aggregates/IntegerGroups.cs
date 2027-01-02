using System.Buffers;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private struct IntegerReductionGroup
    {
        internal long Key;
        internal long Rows, Sum;
        internal bool HasSum, IsNull;
    }

    private readonly record struct IntegerReductionValues(long[] Totals, long[] Counts);

    private static bool CanGroupIntegers(Schema schema, int[] keys, Metric[] metrics) =>
        keys.Length == 1 && metrics.Length > 0 && schema[keys[0]].DataType is Int32Type or Int64Type &&
        metrics.All(m => m.Order < 0 && (m.Kind == AggregateKind.Count ||
            m.Kind == AggregateKind.Sum && schema[m.Input].DataType is Int32Type or Int64Type));

    // For an initial run of consecutive distinct keys, key - firstKey is the
    // first-seen slot. A gap or null freezes that prefix. Later keys use the
    // dictionary without copying or rehashing any part of the prefix.
    private sealed class IntegerReductionStates(ResourceAccount memory, EngineOptions options, int metrics, bool compact)
    {
        internal readonly GroupPages<IntegerReductionGroup> Groups = new();
        internal readonly GroupPages<IntegerReductionValues>? Values = compact ? null : new();
        private readonly Dictionary<long, int> index = [];
        private long firstKey;
        private int prefixLength;
        private int nullIndex = -1;
        private int[]? dense;
        private long denseBase;
        private const int DenseLength = 1024;

        // Shared by serial reduction, batch replay and the parallel preflight.
        // Unsigned offsets keep the full Int64 domain distinct at both extremes.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryDirect(long key, out int slot)
        {
            ulong offset = unchecked((ulong)(key - firstKey));
            if (offset < (uint)prefixLength)
            {
                slot = (int)offset;
                return true;
            }

            offset = unchecked((ulong)(key - denseBase));
            slot = dense is not null && offset < DenseLength ? dense[(int)offset] - 1 : -1;
            return slot >= 0;
        }

        internal bool TryFind(long key, out int slot) =>
            TryDirect(key, out slot) || index.TryGetValue(key, out slot);

        // A staged parallel batch must be able to admit all new keys before
        // changing any totals. Leave room for Find's optional dense cache too.
        internal bool CanAddGroups(int count) => count == 0 ||
            (long)Groups.Count + count <= options.MaxStateRows &&
            (GroupStateBytes(metrics) + 24) * count + (dense is null ? DenseLength * sizeof(int) : 0) <=
                memory.AvailableBytes;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal int Find(long key, bool isNull)
        {
            if (!isNull && TryDirect(key, out int slot)) return slot;
            return FindUncached(key, isNull);
        }

        private int FindUncached(long key, bool isNull)
        {
            if (isNull)
            {
                if (nullIndex >= 0) return nullIndex;
                return nullIndex = Add(null);
            }
            if (prefixLength == Groups.Count && (prefixLength == 0 || key == unchecked(firstKey + prefixLength)))
            {
                if (prefixLength == 0) firstKey = key;
                int next = Add(key);
                prefixLength++;
                return next;
            }

            ulong offset = unchecked((ulong)(key - denseBase));
            if (!index.TryGetValue(key, out int slot))
            {
                slot = Add(key);
                index.Add(key, slot);
            }
            if (dense is null && index.Count == 16 && memory.AvailableBytes > DenseLength * sizeof(int) * 4 &&
                memory.TryReserve(DenseLength * sizeof(int)))
            {
                denseBase = key & ~(DenseLength - 1L);
                dense = new int[DenseLength];
                foreach (var entry in index)
                {
                    ulong at = unchecked((ulong)(entry.Key - denseBase));
                    if (at < DenseLength) dense[(int)at] = entry.Value + 1;
                }
            }
            else if (dense is not null && offset < DenseLength) dense[(int)offset] = slot + 1;
            return slot;
        }

        internal void ReleaseDense()
        {
            if (dense is null) return;
            dense = null;
            memory.Release(DenseLength * sizeof(int));
        }

        // Within a fully selected batch, the index can cover entire runs.
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int ReduceDense<TKey, TValue>(ReadOnlySpan<TKey> keys, ReadOnlySpan<TValue> values,
            CancellationToken ct) where TKey : struct, IBinaryInteger<TKey> where TValue : struct, IBinaryInteger<TValue>
        {
            for (int row = 0; row < keys.Length; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (!TryDirect(long.CreateChecked(keys[row]), out int slot)) return row;
                ref var group = ref Groups[slot];
                group.Rows = checked(group.Rows + 1);
                group.HasSum = true;
                group.Sum = checked(group.Sum + long.CreateChecked(values[row]));
            }
            return keys.Length;
        }

        private int Add(long? key)
        {
            GuardState("Hash aggregate", Groups.Count + 1L, options);
            long bytes = GroupStateBytes(metrics) + (key.HasValue ? 24 : 0);
            if (dense is not null && memory.AvailableBytes < bytes) ReleaseDense();
            memory.Reserve(bytes);
            int slot = Groups.Append(new()
            {
                Key = key.GetValueOrDefault(),
                IsNull = !key.HasValue
            });
            Values?.Append(new(new long[metrics], new long[metrics]));
            return slot;
        }
    }

    private static Relation IntegerGroups(Relation input, int key, Metric[] metrics, Schema schema,
        EngineOptions options, SelectIndices? select = null, Func<RecordBatch, int, bool?>? predicate = null,
        Func<RecordBatch, CancellationToken, bool>? allMatch = null)
    {
        // Keep compact keys and reductions together without per-group references.
        // Other count/sum combinations keep typed arrays at the same slot in Values.
        int sumIndex = System.Array.FindIndex(metrics, m => m.Kind == AggregateKind.Sum);
        bool compact = metrics.All(m => m.Kind == AggregateKind.Count && m.Input < 0 || m.Kind == AggregateKind.Sum) &&
            metrics.Count(m => m.Kind == AggregateKind.Sum) <= 1;
        return new Relation(schema, Read) { UniqueKey = 0 };

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Hash aggregate");
            var states = new IntegerReductionStates(memory, options, metrics.Length, compact);
            using var parallel = compact && options.ExecutionParallelism > 1
                ? new ParallelIntegerGroupReduction(memory, options.ExecutionParallelism) : null;
            var read = select is null ? input.Read : input.ReadGrouped ?? input.Read;
            bool scanOverlaps = select is not null && input.ReadGrouped is not null &&
                options.ParquetParallelism >= options.ExecutionParallelism;
            foreach (var batch in read(ct))
            {
                using (batch)
                {
                    ct.ThrowIfCancellationRequested();
                    int[]? positions = null;
                    long selectionBytes = 0;
                    bool selectionReserved = false;
                    try
                    {
                        int count = batch.Length;
                        // Selection is optional scratch. With a tight budget,
                        // evaluate this total predicate in place instead, leaving
                        // all of the quota available to mandatory group state.
                        bool useSelection = select is not null && memory.AvailableBytes >=
                            (GroupStateBytes(metrics.Length) + 24) * batch.Length +
                            (long)BitOperations.RoundUpToPowerOf2((uint)Math.Max(16, batch.Length)) * sizeof(int);
                        if (useSelection && allMatch?.Invoke(batch, ct) == true)
                            QueryResources.Current.RecordFusedAggregate(batch.Length, count);
                        else if (useSelection)
                        {
                            positions = ArrayPool<int>.Shared.Rent(batch.Length);
                            memory.Reserve(selectionBytes = positions.LongLength * sizeof(int));
                            selectionReserved = true;
                            count = select!(batch, positions, ct);
                            QueryResources.Current.RecordFusedAggregate(batch.Length, count);
                        }
                        var positionsForReduction = count == batch.Length ? null : positions;
                        // Native Parquet readers already occupy this worker
                        // allowance. Cached pages have no decode work in flight.
                        var batchParallel = scanOverlaps && batch is not IntegerPageBatch ? null : parallel;
                        if (batch.Column(key) is Int64Array longs)
                            ReduceIntegerGroups(longs, batch, metrics, states, positionsForReduction, count, compact, sumIndex, ct,
                                batchParallel, useSelection ? null : predicate);
                        else
                            ReduceIntegerGroups((Int32Array)batch.Column(key), batch, metrics, states, positionsForReduction,
                                count, compact, sumIndex, ct, batchParallel, useSelection ? null : predicate);
                    }
                    finally
                    {
                        if (positions is not null) ArrayPool<int>.Shared.Return(positions);
                        // A failed reservation did not acquire this memory.
                        if (selectionReserved) memory.Release(selectionBytes);
                    }
                }
            }
            foreach (var batch in EmitIntegerGroups(states, schema, metrics, options, ct))
                yield return batch;
        }
    }

    private static IEnumerable<RecordBatch> EmitIntegerGroups(IntegerReductionStates states, Schema schema,
        Metric[] metrics, EngineOptions options, CancellationToken ct)
    {
        // Downstream operators share the budget while consuming the output.
        states.ReleaseDense();
        for (int start = 0; start < states.Groups.Count;)
        {
            ct.ThrowIfCancellationRequested();
            int size = Math.Min(options.BatchSize, states.Groups.Count - start);
            yield return BatchViews.Build(schema, size, column =>
                IntegerGroupColumn(states, schema, metrics, column, start, size, ct));
            start += size;
        }
    }

    // Only a key can be Int32. COUNT and integer SUM always produce Int64,
    // including when the input being summed is Int32.
    private static IArrowArray IntegerGroupColumn(IntegerReductionStates states, Schema schema, Metric[] metrics,
        int column, int start, int size, CancellationToken ct)
    {
        if (column == 0 && schema[0].DataType is Int32Type)
        {
            var keys = new Int32Array.Builder().Reserve(size);
            for (int row = 0; row < size; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                ref readonly var group = ref states.Groups[start + row];
                if (group.IsNull) keys.AppendNull();
                else keys.Append(checked((int)group.Key));
            }
            return keys.Build();
        }

        var output = new Int64Array.Builder().Reserve(size);
        int metric = column - 1;
        bool sum = metric >= 0 && metrics[metric].Kind == AggregateKind.Sum;
        for (int row = 0; row < size; row++)
        {
            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
            ref readonly var group = ref states.Groups[start + row];
            if (column == 0)
            {
                if (group.IsNull) output.AppendNull();
                else output.Append(group.Key);
            }
            else if (states.Values is { } values)
            {
                var state = values[start + row];
                if (sum && state.Counts[metric] == 0) output.AppendNull();
                else output.Append(state.Totals[metric]);
            }
            else if (sum && !group.HasSum) output.AppendNull();
            else output.Append(sum ? group.Sum : group.Rows);
        }
        return output.Build();
    }

    private static void ReduceIntegerGroups<T>(PrimitiveArray<T> keys, RecordBatch batch, Metric[] metrics,
        IntegerReductionStates states, int[]? positions, int count, bool compact, int sumIndex, CancellationToken ct,
        ParallelIntegerGroupReduction? parallel, Func<RecordBatch, int, bool?>? predicate = null)
        where T : struct, IBinaryInteger<T>
    {
        if (compact)
        {
            var sum = sumIndex < 0 ? null : batch.Column(metrics[sumIndex].Input);
            if (sum is Int64Array longs)
                ReduceCompactIntegerGroups(keys, longs, states, positions, count, ct, batch, parallel, predicate);
            else if (sum is Int32Array ints)
                ReduceCompactIntegerGroups(keys, ints, states, positions, count, ct, batch, parallel, predicate);
            else ReduceCompactIntegerGroups<T, long>(keys, null, states, positions, count, ct, batch, parallel, predicate);
            return;
        }
        var keyValues = keys.Values;
        for (int n = 0; n < count; n++)
        {
            if ((n & 1023) == 0) ct.ThrowIfCancellationRequested();
            int row = positions is null ? n : positions[n];
            if (predicate is not null && predicate(batch, row) != true) continue;
            int slot = states.Find(long.CreateChecked(keyValues[row]), keys.NullCount != 0 && keys.IsNull(row));
            var group = states.Values![slot];
            for (int i = 0; i < metrics.Length; i++)
            {
                var metric = metrics[i];
                var column = metric.Input < 0 ? null : batch.Column(metric.Input);
                if (column is not null && column.NullCount != 0 && column.IsNull(row)) continue;
                group.Counts[i] = checked(group.Counts[i] + 1);
                long value = metric.Kind == AggregateKind.Count ? 1 : column is Int64Array longs
                    ? longs.Values[row] : ((Int32Array)column!).Values[row];
                group.Totals[i] = checked(group.Totals[i] + value);
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static void ReduceCompactIntegerGroups<TKey, TValue>(PrimitiveArray<TKey> keys, PrimitiveArray<TValue>? values,
        IntegerReductionStates states, int[]? positions, int count, CancellationToken ct,
        RecordBatch batch, ParallelIntegerGroupReduction? parallel, Func<RecordBatch, int, bool?>? predicate)
        where TKey : struct, IBinaryInteger<TKey> where TValue : struct, IBinaryInteger<TValue>
    {
        if (parallel is not null && predicate is null && parallel.TryReduce(keys, values, states, positions, count, ct))
            return;
        var keyValues = keys.Values;
        var input = values is null ? default : values.Values;
        bool nullableKey = keys.NullCount != 0, nullableValue = values is not null && values.NullCount != 0;
        int first = count == keys.Length && predicate is null && !nullableKey && !nullableValue && values is not null
            ? states.ReduceDense(keyValues, input, ct) : 0;
        for (int n = first; n < count; n++)
        {
            if ((n & 1023) == 0) ct.ThrowIfCancellationRequested();
            int row = positions is null ? n : positions[n];
            if (predicate is not null && predicate(batch, row) != true) continue;
            int slot = states.Find(long.CreateChecked(keyValues[row]), nullableKey && keys.IsNull(row));
            ref var group = ref states.Groups[slot];
            group.Rows = checked(group.Rows + 1);
            if (values is null || nullableValue && values.IsNull(row)) continue;
            group.HasSum = true;
            group.Sum = checked(group.Sum + long.CreateChecked(input[row]));
        }
    }

    private static Relation? TryFilteredIntegerGroups(JsonElement aggregate, Relation input, JsonElement predicate,
        EngineOptions options)
    {
        if (!options.FuseMultiAggregate || options.SpillDirectory is not null ||
            aggregate.GetProperty("keys").GetArrayLength() != 1) return null;
        var definitions = aggregate.GetProperty("metrics").EnumerateArray().ToArray();
        if (definitions.Any(m => m.TryGetProperty("expr", out _) || m.TryGetProperty("orderExpr", out _) ||
            m.TryGetProperty("orderBy", out _) || RequiredText(m.GetProperty("fn")) is not ("count" or "sum"))) return null;
        long capacity = 16;
        while (capacity < options.BatchSize) capacity *= 2;
        if (capacity * sizeof(int) * 2 + GroupStateBytes(definitions.Length) * 2 > options.MaxMemoryBytes) return null;
        var select = FilterKernel.BindChecked(predicate, input.Schema, options.BatchPredicates, out bool total, out var bound);
        if (!total) return null;
        // Bind once for validation. Only compile if a batch cannot afford positions.
        var fallback = new Lazy<Func<RecordBatch, int, bool?>>(bound.CompilePredicate);
        Func<RecordBatch, int, bool?> scalar = (batch, row) => fallback.Value(batch, row);
        var keys = KeyColumns(input.Schema, aggregate.GetProperty("keys"));
        var metrics = definitions.Select((m, i) => BindMetric(m, input.Schema,
            m.TryGetProperty("column", out var column) ? Resolve(input.Schema, RequiredText(column)) : -1,
            -1, grouped: true)).ToArray();
        if (!CanGroupIntegers(input.Schema, keys, metrics)) return null;
        var schema = OutputSchema(keys.Select(i => input.Schema[i]).Concat(metrics.Select(m => m.Output)));
        return IntegerGroups(input, keys[0], metrics, schema, options, select, scalar,
            FilterKernel.BindAllMatch(predicate, input.Schema));
    }
}
