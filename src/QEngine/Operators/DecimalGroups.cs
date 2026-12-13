using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    private struct DecimalGroup
    {
        internal long? Key;
        internal DecimalReduction.Total Value;
        internal long Present;
    }

    // Append ordered keys without hashing. On the first out-of-order key, build
    // a complete index before updating the state. No input-order promise is needed.
    private sealed class DecimalStates(ResourceAccount memory, EngineOptions options)
    {
        internal readonly GroupPages<DecimalGroup> Groups = new();
        private Dictionary<long, int>? index;
        private int nullSlot = -1;

        // After disorder, look up the primitive key directly. Reading the
        // last paged group first costs an extra random access on every miss.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal ref DecimalGroup Find(long? key, CancellationToken token)
        {
            if (index is null && Groups.Count != 0)
            {
                ref var last = ref Groups[^1];
                if (key == last.Key) return ref last;
                if (Nullable.Compare(key, last.Key) < 0) BuildIndex(token);
            }
            if (key is long number)
            {
                if (index is not null && index.TryGetValue(number, out int existing))
                    return ref Groups[existing];
            }
            else if (nullSlot >= 0) return ref Groups[nullSlot];
            return ref Append(key);
        }

        private void BuildIndex(CancellationToken token)
        {
            index = new(Groups.Count);
            for (int i = 0; i < Groups.Count; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (Groups[i].Key is long number) index.Add(number, i);
            }
        }

        private ref DecimalGroup Append(long? key)
        {
            GuardState("Hash aggregate", Groups.Count + 1L, options);
            memory.Reserve(GroupStateBytes(1));
            if (key is long number) index?.Add(number, Groups.Count);
            else nullSlot = Groups.Count;
            int slot = Groups.Append(new() { Key = key });
            return ref Groups[slot];
        }
    }

    private static Relation DecimalGroups(Relation input, int key, Metric metric, Schema output, EngineOptions options,
        int countColumn = -1)
    {
        return new Relation(output, Read) { UniqueKey = 0 };

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var memory = QueryResources.Current.MemoryAccount("Hash aggregate");
            var groups = new DecimalStates(memory, options);
            foreach (var batch in input.Read(token))
            {
                using (batch)
                {
                    token.ThrowIfCancellationRequested();
                    var values = (Decimal128Array)batch.Column(metric.Input);
                    var column = batch.Column(key);
                    if (metric.Kind is AggregateKind.Min or AggregateKind.Max)
                    {
                        bool min = metric.Kind == AggregateKind.Min;
                        if (column is Int64Array wideKeys)
                            ReduceDecimalExtremes(wideKeys, values, groups, min, token);
                        else
                            ReduceDecimalExtremes((Int32Array)column, values, groups, min, token);
                        continue;
                    }
                    long scratch = (long)System.Numerics.BitOperations.RoundUpToPowerOf2((uint)batch.Length) * 64 + 32768;
                    if (options.ExecutionParallelism > 1 && batch.Length is >= 4096 and <= 65536 &&
                        values.NullCount == 0 && column.NullCount == 0 &&
                        memory.AvailableBytes >= batch.Length * GroupStateBytes(1) + scratch &&
                        (column is Int64Array keys
                            ? HasDecimalGroupRuns(keys.Values, token)
                            : HasDecimalGroupRuns(((Int32Array)column).Values, token)))
                    {
                        memory.Reserve(scratch);
                        var partials = ArrayPool<DecimalGroup>.Shared.Rent(batch.Length);
                        try
                        {
                            if (column is Int64Array wide)
                                ParallelDecimalGroups(wide, values, groups, partials, options.ExecutionParallelism, token);
                            else
                                ParallelDecimalGroups((Int32Array)column, values, groups, partials,
                                    options.ExecutionParallelism, token);
                        }
                        finally
                        {
                            ArrayPool<DecimalGroup>.Shared.Return(partials);
                            memory.Release(scratch);
                        }
                    }
                    else if (column is Int64Array longs)
                        ReduceDecimalGroups(longs, values, groups, token);
                    else
                        ReduceDecimalGroups((Int32Array)batch.Column(key), values, groups, token);
                }
            }

            var type = (Decimal128Type)metric.Output.DataType;
            bool narrow = output[0].DataType is Int32Type;
            int offset = 0;
            for (int remaining = groups.Groups.Count; remaining > 0;)
            {
                int size = Math.Min(remaining, options.BatchSize);
                var ints = narrow ? new Int32Array.Builder() : null;
                var longs = narrow ? null : new Int64Array.Builder();
                var decimals = new Decimal128Array.Builder(type);
                var counts = countColumn < 0 ? null : new Int64Array.Builder();
                ints?.Reserve(size);
                longs?.Reserve(size);
                decimals.Reserve(size);
                counts?.Reserve(size);
                for (int i = 0; i < size; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    var state = groups.Groups[offset++];
                    if (narrow) ints!.Append((int?)state.Key);
                    else longs!.Append(state.Key);
                    counts?.Append(state.Present);
                    if (state.Present == 0) decimals.AppendNull();
                    else if (metric.Kind != AggregateKind.Sum) DecimalMath.Append(decimals, state.Value.Low);
                    else
                    {
                        var total = state.Value;
                        DecimalMath.Append(decimals, total.IsInt128
                            ? DecimalMath.FinishInt128(total.Low, type.Scale, type, 1)
                            : DecimalMath.Finish(total.ToBigInteger(), type.Scale, type, 1));
                    }
                }
                remaining -= size;
                var columns = new IArrowArray[output.FieldsList.Count];
                columns[0] = narrow ? ints!.Build() : longs!.Build();
                columns[countColumn == 1 ? 2 : 1] = decimals.Build();
                if (counts is not null) columns[countColumn] = counts.Build();
                yield return new RecordBatch(output, columns, size);
            }
        }
    }

    // MIN and MAX preserve the input scale. Compare signed coefficients in
    // place and keep the winning bits in the low limb of the group value.
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static void ReduceDecimalExtremes<T>(PrimitiveArray<T> keys, Decimal128Array values,
        DecimalStates groups, bool min, CancellationToken token) where T : struct, System.Numerics.IBinaryInteger<T>
    {
        var input = keys.Values;
        for (int row = 0; row < input.Length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            long? key = keys.NullCount != 0 && keys.IsNull(row) ? null : long.CreateChecked(input[row]);
            ref var state = ref groups.Find(key, token);
            if (DecimalMath.Read(values, row) is not { } value) continue;
            if (state.Present == 0 || (min ? value < state.Value.Low : value > state.Value.Low))
            {
                state.Value.Low = value;
                state.Present = 1;
            }
        }
    }

    // The driver must merge every partial. When nearly every row starts a
    // run, reduce directly instead of writing and then reading a partial per
    // row. This is a scheduling hint only: a run can span worker boundaries.
    private static bool HasDecimalGroupRuns<T>(ReadOnlySpan<T> keys, CancellationToken token)
        where T : IEquatable<T>
    {
        int needed = keys.Length / 8;
        for (int i = 1; i < keys.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            if (keys[i].Equals(keys[i - 1]) && --needed == 0) return true;
        }
        return false;
    }

    // Worker slices only borrow the Arrow buffers and write into disjoint
    // slots. Merge the exact partials on the driver in first-occurrence order.
    private static void ParallelDecimalGroups<T>(PrimitiveArray<T> keys, Decimal128Array values,
        DecimalStates groups, DecimalGroup[] partials, int workers, CancellationToken token)
        where T : struct, System.Numerics.IBinaryInteger<T>
    {
        workers = Math.Min(workers, keys.Length / 1024);
        var ends = new int[workers];
        var parallel = new ParallelOptions { CancellationToken = token, MaxDegreeOfParallelism = workers };
        Parallel.For(0, workers, parallel, worker =>
        {
            int start = keys.Length * worker / workers;
            int limit = keys.Length * (worker + 1) / workers;
            var input = keys.Values;
            int slot = start;
            for (int i = start; i < limit;)
            {
                token.ThrowIfCancellationRequested();
                var key = input[i];
                int end = i + 1;
                while (end < limit && input[end] == key) end++;
                partials[slot++] = new()
                {
                    Key = long.CreateChecked(key),
                    Present = end - i,
                    Value = DecimalReduction.Sum(values, i, end, 0, 0, token)
                };
                i = end;
            }
            ends[worker] = slot;
        });
        for (int worker = 0; worker < workers; worker++)
            for (int i = keys.Length * worker / workers; i < ends[worker]; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                ref var state = ref groups.Find(partials[i].Key, token);
                state.Present = checked(state.Present + partials[i].Present);
                state.Value.Add(partials[i].Value);
            }
        QueryResources.Current.RecordParallelAggregate(keys.Length, workers);
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static void ReduceDecimalGroups<T>(PrimitiveArray<T> keys, Decimal128Array values,
        DecimalStates groups, CancellationToken token) where T : struct, System.Numerics.IBinaryInteger<T>
    {
        // Singleton runs are common for scattered integer keys. Avoid a run
        // search and a separate reduction call for every coefficient.
        if (BitConverter.IsLittleEndian && keys.NullCount == 0 && values.NullCount == 0 && keys.Length > 0)
        {
            var input = keys.Values;
            var coefficients = MemoryMarshal.Cast<byte, Int128>(values.Data.Buffers[1].Span)
                .Slice(values.Offset, values.Length);
            for (int row = 0; row < input.Length;)
            {
                token.ThrowIfCancellationRequested();
                int end = row + 1;
                var key = input[row];
                while (end < input.Length && input[end] == key)
                {
                    if ((end & 1023) == 0) token.ThrowIfCancellationRequested();
                    end++;
                }
                ref var state = ref groups.Find(long.CreateChecked(key), token);
                state.Present = checked(state.Present + (end - row));
                // Short runs already have a bound coefficient span. Keep the
                // wide accumulator across batches and vectorize longer runs.
                if (end == row + 1) state.Value.Add(coefficients[row]);
                else if (end - row < 32)
                {
                    for (int i = row; i < end; i++) state.Value.Add(coefficients[i]);
                }
                else state.Value = DecimalReduction.Sum(values, row, end, state.Value.Low, state.Value.High, token);
                row = end;
            }
            return;
        }
        for (int row = 0; row < keys.Length;)
        {
            token.ThrowIfCancellationRequested();
            int end = PrimitiveRunEnd(keys, row, token);
            long? key = keys.NullCount != 0 && keys.IsNull(row) ? null : long.CreateChecked(keys.Values[row]);
            ref var state = ref groups.Find(key, token);
            if (values.NullCount == 0)
            {
                state.Present = checked(state.Present + (end - row));
                state.Value = DecimalReduction.Sum(values, row, end, state.Value.Low, state.Value.High, token);
            }
            else
            {
                for (int i = row; i < end; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    if (DecimalMath.Read(values, i) is not { } value) continue;
                    state.Present = checked(state.Present + 1);
                    state.Value.Add(value);
                }
            }
            row = end;
        }
    }
}
