using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private struct DecimalGroup
    {
        internal long Key;
        internal long Present;
        internal DecimalReduction.Total Value;
    }

    // Append ordered keys into pooled unmanaged pages without hashing. On the
    // first out-of-order key, build a complete index (and optional pooled dense
    // fast-path array for bounded integer domains) before updating state.
    private sealed class DecimalStates(ResourceAccount memory, EngineOptions options) : IDisposable
    {
        // A serial worker can exhaust the shared pool's per-core bucket on
        // every high-cardinality query. Only rent the fixed page size here.
        // Retain at most 8 MiB of page payload across all decimal aggregates.
        private static readonly ArrayPool<DecimalGroup> Pages = ArrayPool<DecimalGroup>.Create(
            PooledPages<DecimalGroup>.PageSize,
            (8 << 20) / (PooledPages<DecimalGroup>.PageSize * Unsafe.SizeOf<DecimalGroup>()));
        internal readonly PooledPages<DecimalGroup> Groups = new(Pages);
        private Dictionary<long, int>? index;
        private int[]? dense;
        private long denseBase;
        private int denseLength;
        private long denseReservedBytes;
        private long minKey = long.MaxValue, maxKey = long.MinValue;
        private int scatteredLookups;
        internal int NullSlot { get; private set; } = -1;
        internal long LastNonNullKey;
        internal bool HasLastNonNullKey;
        internal bool IsOrdered => index is null;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal ref DecimalGroup FindNonNull(long number, CancellationToken token)
        {
            if (dense is { } direct)
            {
                ulong slot = unchecked((ulong)number - (ulong)denseBase);
                if (slot < (ulong)denseLength)
                {
                    int entry = direct[(int)slot];
                    if (entry != 0) return ref Groups[entry - 1];
                }
            }
            if (index is null)
            {
                if (HasLastNonNullKey)
                {
                    if (number == LastNonNullKey) return ref Groups[Groups.Count - 1];
                    if (number < LastNonNullKey) BuildIndex(token);
                }
            }
            if (index is not null)
            {
                if (index.TryGetValue(number, out int existing))
                {
                    if (dense is null && ++scatteredLookups is 4096 or 32768)
                        TryBuildDense(token);
                    return ref Groups[existing];
                }
            }
            return ref AppendNonNull(number);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal ref DecimalGroup Find(long? key, CancellationToken token)
        {
            if (key is not long number)
            {
                if (NullSlot >= 0) return ref Groups[NullSlot];
                if (index is null && HasLastNonNullKey) BuildIndex(token);
                return ref AppendNull();
            }
            return ref FindNonNull(number, token);
        }

        private void TryBuildDense(CancellationToken token)
        {
            if (index is null || index.Count < 64 || minKey > maxKey) return;
            ulong range = unchecked((ulong)maxKey - (ulong)minKey);
            if (range >= 524_288UL || range >= 4UL * (ulong)index.Count) return;
            int len = (int)range + 1;
            long bytes = 128L + (long)len * sizeof(int);
            if (bytes > memory.AvailableBytes / 8 || !memory.TryReserve(bytes)) return;
            int[]? arr = null;
            try
            {
                arr = ArrayPool<int>.Shared.Rent(len);
                arr.AsSpan(0, len).Clear();
                int i = 0;
                foreach (var kv in index)
                {
                    if ((i++ & 1023) == 0) token.ThrowIfCancellationRequested();
                    arr[(int)(kv.Key - minKey)] = kv.Value + 1;
                }
                dense = arr;
                denseBase = minKey;
                denseLength = len;
                denseReservedBytes = bytes;
            }
            catch
            {
                if (arr is not null) ArrayPool<int>.Shared.Return(arr, clearArray: false);
                memory.Release(bytes);
                throw;
            }
        }

        private void ReleaseDense()
        {
            if (dense is not { } arr) return;
            dense = null;
            denseLength = 0;
            ArrayPool<int>.Shared.Return(arr, clearArray: false);
            if (denseReservedBytes > 0)
            {
                long bytes = denseReservedBytes;
                denseReservedBytes = 0;
                memory.Release(bytes);
            }
        }

        private void BuildIndex(CancellationToken token)
        {
            index = new(Groups.Count);
            int shift = PooledPages<DecimalGroup>.Shift;
            int mask = PooledPages<DecimalGroup>.Mask;
            for (int i = 0; i < Groups.Count; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (i != NullSlot)
                {
                    long k = Groups.Page(i >> shift)[i & mask].Key;
                    index.Add(k, i);
                    if (k < minKey) minKey = k;
                    if (k > maxKey) maxKey = k;
                }
            }
        }

        private ref DecimalGroup AppendNull()
        {
            GuardState("Hash aggregate", Groups.Count + 1L, options);
            long need = GroupStateBytes(1);
            if (dense is not null && memory.AvailableBytes < need) ReleaseDense();
            memory.Reserve(need);
            NullSlot = Groups.Count;
            int slot = Groups.Append(default);
            return ref Groups[slot];
        }

        private ref DecimalGroup AppendNonNull(long key)
        {
            GuardState("Hash aggregate", Groups.Count + 1L, options);
            long need = GroupStateBytes(1);
            if (dense is not null && memory.AvailableBytes < need) ReleaseDense();
            memory.Reserve(need);
            int slot = Groups.Append(new DecimalGroup { Key = key });
            if (key < minKey) minKey = key;
            if (key > maxKey) maxKey = key;
            if (index is not null)
            {
                index.Add(key, slot);
                if (dense is { } direct)
                {
                    ulong offset = unchecked((ulong)key - (ulong)denseBase);
                    if (offset < (ulong)denseLength) direct[(int)offset] = slot + 1;
                }
            }
            else
            {
                LastNonNullKey = key;
                HasLastNonNullKey = true;
            }
            return ref Groups[slot];
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void AppendOrderedFast(long key, long present, DecimalReduction.Total value)
        {
            Groups.Append(new DecimalGroup { Key = key, Present = present, Value = value });
            if (key < minKey) minKey = key;
            if (key > maxKey) maxKey = key;
            LastNonNullKey = key;
            HasLastNonNullKey = true;
        }

        public void Dispose()
        {
            ReleaseDense();
            Groups.Dispose();
        }
    }

    private static Relation DecimalGroups(Relation input, int key, Metric metric, Schema output, EngineOptions options,
        int countColumn = -1)
    {
        return new Relation(output, Read) { UniqueKey = 0 };

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var memory = QueryResources.Current.MemoryAccount("Hash aggregate");
            using var groups = new DecimalStates(memory, options);
            bool anyZeroPresent = false;
            foreach (var batch in input.Read(token))
            {
                using (batch)
                {
                    token.ThrowIfCancellationRequested();
                    var values = (Decimal128Array)batch.Column(metric.Input);
                    var column = batch.Column(key);
                    if (values.NullCount != 0) anyZeroPresent = true;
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
                            ArrayPool<DecimalGroup>.Shared.Return(partials, clearArray: false);
                            memory.Release(scratch);
                        }
                    }
                    else if (column is Int64Array longs)
                        ReduceDecimalGroups(longs, values, groups, memory, options, token);
                    else
                        ReduceDecimalGroups((Int32Array)column, values, groups, memory, options, token);
                }
            }

            var type = (Decimal128Type)metric.Output.DataType;
            var inputType = metric.DecimalInput!;
            bool narrow = output[0].DataType is Int32Type;
            int totalGroups = groups.Groups.Count;
            int pageShift = PooledPages<DecimalGroup>.Shift;
            int pageMask = PooledPages<DecimalGroup>.Mask;
            bool fastDirect = BitConverter.IsLittleEndian && groups.NullSlot < 0 && !anyZeroPresent;

            if (fastDirect)
            {
                Int128 sumLimit = DecimalMath.PowerOfTen(type.Precision);
                int avgSumPrec = Math.Min(38, inputType.Precision + 10);
                Int128 avgSumLimit = DecimalMath.PowerOfTen(avgSumPrec);
                for (int offset = 0; offset < totalGroups;)
                {
                    token.ThrowIfCancellationRequested();
                    int size = Math.Min(totalGroups - offset, options.BatchSize);
                    byte[] keyBytes = new byte[checked(size * (narrow ? sizeof(int) : sizeof(long)))];
                    byte[] decBytes = new byte[checked(size * 16)];
                    byte[]? countBytes = countColumn < 0 ? null : new byte[checked(size * sizeof(long))];
                    var dstDec = MemoryMarshal.Cast<byte, Int128>(decBytes.AsSpan());
                    var dstCounts = countBytes is null ? default : MemoryMarshal.Cast<byte, long>(countBytes.AsSpan());
                    var dstInt = narrow ? MemoryMarshal.Cast<byte, int>(keyBytes.AsSpan()) : default;
                    var dstLong = narrow ? default : MemoryMarshal.Cast<byte, long>(keyBytes.AsSpan());

                    for (int i = 0; i < size; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        int idx = offset + i;
                        ref readonly var state = ref groups.Groups.Page(idx >> pageShift)[idx & pageMask];
                        if (narrow) dstInt[i] = checked((int)state.Key);
                        else dstLong[i] = state.Key;
                        if (countBytes is not null) dstCounts[i] = state.Present;
                        if (metric.Kind == AggregateKind.Sum)
                        {
                            var total = state.Value;
                            if (total.IsInt128 && total.Low > -sumLimit && total.Low < sumLimit)
                                dstDec[i] = total.Low;
                            else
                                dstDec[i] = total.IsInt128
                                    ? DecimalMath.FinishInt128(total.Low, type.Scale, type, 1)
                                    : DecimalMath.Finish(total.ToBigInteger(), type.Scale, type, 1);
                        }
                        else if (metric.Kind == AggregateKind.Avg)
                        {
                            var total = state.Value;
                            if (total.IsInt128 && total.Low > -avgSumLimit && total.Low < avgSumLimit)
                                dstDec[i] = DecimalMath.FinishInt128(total.Low, inputType.Scale, type, state.Present);
                            else
                                dstDec[i] = DecimalMath.FinishAverage(total.ToBigInteger(), inputType, type, state.Present);
                        }
                        else
                        {
                            dstDec[i] = state.Value.Low;
                        }
                    }

                    offset += size;
                    var columns = new IArrowArray[output.FieldsList.Count];
                    columns[0] = narrow
                        ? new Int32Array(new ArrowBuffer(keyBytes), ArrowBuffer.Empty, size, 0, 0)
                        : new Int64Array(new ArrowBuffer(keyBytes), ArrowBuffer.Empty, size, 0, 0);
                    columns[countColumn == 1 ? 2 : 1] = new Decimal128Array(
                        new ArrayData(type, size, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(decBytes)]));
                    if (countBytes is not null)
                        columns[countColumn] = new Int64Array(new ArrowBuffer(countBytes), ArrowBuffer.Empty, size, 0, 0);
                    yield return new RecordBatch(output, columns, size);
                }
                yield break;
            }

            // General nullable emission path.
            for (int offset = 0; offset < totalGroups;)
            {
                int size = Math.Min(totalGroups - offset, options.BatchSize);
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
                    int idx = offset++;
                    ref readonly var state = ref groups.Groups[idx];
                    long? k = idx == groups.NullSlot ? null : state.Key;
                    if (narrow) ints!.Append((int?)k);
                    else longs!.Append(k);
                    counts?.Append(state.Present);
                    if (state.Present == 0) decimals.AppendNull();
                    else if (metric.Kind == AggregateKind.Sum)
                    {
                        var total = state.Value;
                        DecimalMath.Append(decimals, total.IsInt128
                            ? DecimalMath.FinishInt128(total.Low, type.Scale, type, 1)
                            : DecimalMath.Finish(total.ToBigInteger(), type.Scale, type, 1));
                    }
                    else if (metric.Kind == AggregateKind.Avg)
                    {
                        var total = state.Value;
                        DecimalMath.Append(decimals, DecimalMath.FinishAverage(
                            total.ToBigInteger(), inputType, type, state.Present));
                    }
                    else DecimalMath.Append(decimals, state.Value.Low);
                }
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
        DecimalStates groups, ResourceAccount memory, EngineOptions options, CancellationToken token)
        where T : struct, System.Numerics.IBinaryInteger<T>
    {
        // Non-null little-endian fast path: batch reservations when ample
        // headroom exists and accumulate each run in local registers.
        if (BitConverter.IsLittleEndian && keys.NullCount == 0 && values.NullCount == 0 && keys.Length > 0)
        {
            var input = keys.Values;
            var coefficients = MemoryMarshal.Cast<byte, Int128>(values.Data.Buffers[1].Span)
                .Slice(values.Offset, values.Length);
            long stateBytes = GroupStateBytes(1);
            int row = 0;
            if (groups.IsOrdered &&
                groups.Groups.Count + (long)input.Length <= options.MaxStateRows &&
                memory.AvailableBytes >= input.Length * stateBytes)
            {
                long pendingGroups = 0;
                try
                {
                    while (row < input.Length)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        T rawKey = input[row];
                        int end = row + 1;
                        while (end < input.Length && input[end] == rawKey)
                        {
                            if ((end & 1023) == 0) token.ThrowIfCancellationRequested();
                            end++;
                        }
                        long key = long.CreateChecked(rawKey);
                        int runLen = end - row;
                        DecimalReduction.Total runTotal;
                        if (runLen == 1)
                        {
                            Int128 c = coefficients[row];
                            runTotal = new DecimalReduction.Total(c, c < 0 ? -1L : 0L);
                        }
                        else if (runLen < 32)
                        {
                            Int128 first = coefficients[row];
                            runTotal = new DecimalReduction.Total(first, first < 0 ? -1L : 0L);
                            for (int i = row + 1; i < end; i++) runTotal.Add(coefficients[i]);
                        }
                        else
                        {
                            runTotal = DecimalReduction.Sum(values, row, end, 0, 0, token);
                        }

                        if (!groups.HasLastNonNullKey || key > groups.LastNonNullKey)
                        {
                            groups.AppendOrderedFast(key, runLen, runTotal);
                            pendingGroups++;
                            row = end;
                        }
                        else if (key == groups.LastNonNullKey)
                        {
                            ref var last = ref groups.Groups[groups.Groups.Count - 1];
                            last.Present = checked(last.Present + runLen);
                            last.Value.Add(runTotal);
                            row = end;
                        }
                        else
                        {
                            // Disorder detected: commit pending bytes and fall through.
                            break;
                        }
                    }
                    if (pendingGroups > 0)
                    {
                        long commit = pendingGroups * stateBytes;
                        pendingGroups = 0;
                        memory.Reserve(commit);
                    }
                }
                finally
                {
                    if (pendingGroups > 0) memory.TryReserve(pendingGroups * stateBytes);
                }
            }

            for (; row < input.Length;)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                int end = row + 1;
                var key = input[row];
                while (end < input.Length && input[end] == key)
                {
                    if ((end & 1023) == 0) token.ThrowIfCancellationRequested();
                    end++;
                }
                ref var state = ref groups.FindNonNull(long.CreateChecked(key), token);
                state.Present = checked(state.Present + (end - row));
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
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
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
