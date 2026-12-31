using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private static IEnumerable<RecordBatch> SortDistinctTuples(Relation input, SortKey[] keys, EngineOptions options,
        CancellationToken token)
    {
        // The sort covers the whole tuple. Equal keys have identical payloads,
        // so ties cannot change observable values or require a row ordinal.
        if (!CanSortIntegerPairs(input, keys, options))
            return ExternalSort(input, keys, options, token);
        return new IntegerPairSort(input, keys[0].Column, options, token).Read();
    }

    private static bool CanSortIntegerPairs(Relation input, SortKey[] keys, EngineOptions options) =>
        CoversIntegerPair(input.Schema, keys) && NaturalOrder(keys) && HasPairSortBudget(options);

    private static bool CoversIntegerPair(Schema schema, SortKey[] keys) =>
        keys.Length == 2 && schema.FieldsList.Count == 2 && keys[0].Column != keys[1].Column &&
        schema.FieldsList.All(field => field.DataType is Int32Type or Int64Type);

    private static bool NaturalOrder(SortKey[] keys) =>
        keys.All(key => !key.Descending && key.NullsFirst != false);

    private static bool HasPairSortBudget(EngineOptions options)
    {
        long available = QueryResources.Current.AvailableMemoryBytes;
        if (options.MaxStateRows < 64 || available < 1 << 20) return false;
        // A spilling sorter can flush a full buffer before growing. With no
        // spill directory both arrays must fit during a resize. Keep the
        // reference sort when this cannot be guaranteed at the row cap.
        return options.SpillDirectory is not null ||
            available >= 2L * IntegerPairSort.RowBytes * options.MaxStateRows + (1 << 20);
    }

    // One generation buffer, then at most eight live Arrow readers. Consolidate
    // full levels rather than retaining one descriptor for every input run.
    private sealed partial class IntegerPairSort(Relation input, int first, EngineOptions options, CancellationToken token)
    {
        private const int FanIn = 8;
        internal static readonly int RowBytes = Unsafe.SizeOf<Pair>();
        // Arrow spill frames and output pages keep their own conservative
        // reservation, independent of the managed pair layout.
        private static long PageBytes(int rows) => 1024L + 32L * rows;
        private const int ParallelChunkRows = 32 * 1024;

        // Keep both validity flags together so each pair needs just one
        // alignment gap. All signed values remain available, including zero.
        internal readonly struct Pair(long? key, long? value)
        {
            private readonly long keyData = key.GetValueOrDefault();
            private readonly long valueData = value.GetValueOrDefault();
            private readonly bool hasKey = key.HasValue;
            private readonly bool hasValue = value.HasValue;

            internal long? Key => hasKey ? keyData : null;
            internal long? Value => hasValue ? valueData : null;
            // Nulls store zero, which can always be narrowed.
            internal bool KeyFitsInt32 => keyData is >= int.MinValue and <= int.MaxValue;
            internal bool ValueFitsInt32 => valueData is >= int.MinValue and <= int.MaxValue;
            internal bool ValueAfter(in Pair other) => hasValue && (!other.hasValue || valueData > other.valueData);
            internal bool SameKey(in Pair other) => keyData == other.keyData && hasKey == other.hasKey;
            internal bool SameValue(in Pair other) => valueData == other.valueData && hasValue == other.hasValue;

            // Both slots are always written, including the zero from
            // GetValueOrDefault for nulls. No previous pool contents escape.
            [MethodImpl(MethodImplOptions.AggressiveOptimization)]
            internal static RecordBatch Int32Page(Schema schema, ReadOnlySpan<Pair> pairs, int first, byte[] payload)
            {
                int length = pairs.Length;
                int width = length * sizeof(int);
                var keys = MemoryMarshal.Cast<byte, int>(payload.AsSpan(first * width, width));
                var values = MemoryMarshal.Cast<byte, int>(payload.AsSpan((1 - first) * width, width));
                byte[]? keyMask = null, valueMask = null;
                int keyNulls = 0, valueNulls = 0;
                for (int i = 0; i < length; i++)
                {
                    ref readonly var pair = ref pairs[i];
                    keys[i] = checked((int)pair.keyData);
                    values[i] = checked((int)pair.valueData);
                    if (!pair.hasKey) MarkNull(ref keyMask, ref keyNulls, i, length);
                    if (!pair.hasValue) MarkNull(ref valueMask, ref valueNulls, i, length);
                }
                return BatchViews.Build(schema, length, column =>
                {
                    var mask = column == first ? keyMask : valueMask;
                    var valid = mask is null ? ArrowBuffer.Empty : new ArrowBuffer(mask);
                    return new Int32Array(new ArrowBuffer(payload.AsMemory(column * width, width)),
                        valid, length, column == first ? keyNulls : valueNulls, 0);
                });

                static void MarkNull(ref byte[]? mask, ref int nulls, int index, int length)
                {
                    if (mask is null)
                    {
                        mask = new byte[(length + 7) / 8];
                        mask.AsSpan().Fill(byte.MaxValue);
                        if ((length & 7) != 0) mask[^1] = (byte)((1 << (length & 7)) - 1);
                    }
                    mask[index >> 3] &= (byte)(byte.MaxValue ^ (1 << (index & 7)));
                    nulls++;
                }
            }
        }

        // The same comparison drives run sorting, the merge frontier, binary
        // searches and both merge implementations. Spill pages keep the original
        // signed values and nulls, including both extremes of Int64.
        internal sealed class PairOrder(SortKey key, SortKey value) : IComparer<Pair>
        {
            internal static readonly PairOrder Natural = new(default, default);

            public int Compare(Pair left, Pair right)
            {
                int order = CompareInteger(left.Key, right.Key, key);
                return order != 0 ? order : CompareInteger(left.Value, right.Value, value);
            }

            private static int CompareInteger(long? left, long? right, SortKey order)
            {
                if (!left.HasValue || !right.HasValue)
                    return CompareSortNulls(!left.HasValue, !right.HasValue, order);
                int result = left.GetValueOrDefault().CompareTo(right.GetValueOrDefault());
                return order.Descending ? -result : result;
            }
        }

        internal PairOrder Order { get; init; } = PairOrder.Natural;

        private Pair ReadPair(RecordBatch batch, int index) =>
            new(Value(batch.Column(first), index), Value(batch.Column(1 - first), index));

        private static long? Value(IArrowArray column, int index) => column is Int64Array longs
            ? longs.GetValue(index) : ((Int32Array)column).GetValue(index);

        internal IEnumerable<RecordBatch> Read() => ReadCore(null, null);

        internal IEnumerable<RecordBatch> ReadWithBuffer(ResidentBuffer buffer) => ReadCore(null, buffer);

        internal IEnumerable<RecordBatch> ReadDistinctCount(Func<IntegerDistinctCountReducer> reducer,
            ResidentBuffer? buffer = null) => ReadCore(reducer, buffer);

        private IEnumerable<RecordBatch> ReadCore(Func<IntegerDistinctCountReducer>? reducer, ResidentBuffer? resident)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Integer pair sort");
            using var files = options.SpillDirectory is { } root ? new SpillWorkspace(root, input.Schema, resources) : null;
            var levels = new List<List<SortRun>>();
            Pair[] buffer = resident?.Take(memory, options) ?? [];
            bool reused = buffer.Length > 0;
            int pageRows = Math.Min(Math.Min(options.BatchSize, 8192), options.MaxStateRows);
            pageRows = (int)Math.Min(pageRows, Math.Max(1, ((memory.AvailableBytes + memory.HeldBytes) / 32 - 1024) / 64));
            int count = 0;
            bool checkClustered = Order == PairOrder.Natural &&
                (options.ClusteredPairSort || options.ClusteredDistinctCount && reducer is not null);
            bool clustered = checkClustered, multipleKeys = false;
            using var ordered = files is not null && reducer is not null && Order == PairOrder.Natural &&
                options.ClusteredPairSort && options.ClusteredDistinctCount
                ? new ClusteredPairSpill(files) : null;
            foreach (var batch in input.Read(token))
            {
                using (batch)
                {
                    if (files is null) GuardState("Sort", (long)count + batch.Length, options);
                    // Upstream may have acquired state while producing its first
                    // batch. Do not let idle capacity force a spill under pressure.
                    if (reused && count == 0 && !BufferFits(memory, buffer.Length, options))
                        ReleaseBuffer();
                    if (batch.Length > 0) reused = false;
                    for (int i = 0; i < batch.Length;)
                    {
                        token.ThrowIfCancellationRequested();
                        if (count == buffer.Length && !Grow())
                        {
                            if (files is null) throw new StateLimitException("Sort exceeded maxMemoryBytes.");
                            if (levels.Count == 0 && clustered && multipleKeys && ordered is not null &&
                                TrySpillGroups(ordered, buffer, ref count, pageRows, memory, final: false))
                                multipleKeys = false;
                            else
                            {
                                if (ordered is { Active: true }) AddRun(ordered.Complete());
                                if (count > 0) AddRun(WriteBuffer());
                                if (!Grow()) throw new StateLimitException("Integer pair sort exceeded maxMemoryBytes.");
                            }
                        }
                        int length = Math.Min(batch.Length - i, buffer.Length - count);
                        (clustered, multipleKeys) = AppendPairs(batch, i, buffer, count, length,
                            clustered, multipleKeys);
                        count += length;
                        i += length;
                    }
                    resources.RecordIntegerPairSort(batch.Length);
                }
            }

            if (ordered is { Active: true })
            {
                // Until the very last key is checked the immutable prefix may
                // still need to participate in an ordinary multi-way merge.
                // TrySpillGroups always carried the last key forward. With the
                // entire range checked, replay and resident reduction therefore
                // meet at a group boundary. Keep the charged array only when
                // it can serve later ranges and leaves ample reader headroom.
                if (clustered && resident is not null && BufferFits(memory, buffer.Length, options) &&
                    memory.HeldBytes <= memory.AvailableBytes / 16 && reducer!().CanReduceClustered(first))
                {
                    var prefix = ordered.Complete();
                    foreach (var batch in ReplayClusteredPairs(prefix, memory, reducer())) yield return batch;
                    files!.Delete(prefix);
                    // Fall through to the usual resident reduction of the tail.
                }
                else if (clustered && TrySpillGroups(ordered, buffer, ref count, pageRows, memory, final: true))
                {
                    var run = ordered.Complete();
                    ReleaseBuffer();
                    foreach (var batch in ReplayClusteredPairs(run, memory, reducer!())) yield return batch;
                    yield break;
                }
                else AddRun(ordered.Complete());
            }

            if (levels.Count == 0)
            {
                // A first-key count needs only the number of distinct values
                // within each prefix. Validate every input key before taking
                // this path; a regression in any later batch needs all tuples
                // intact for the ordinary full sort.
                if (options.ClusteredDistinctCount && clustered && reducer is not null && count > 0 &&
                    reducer().CanReduceClustered(first))
                {
                    foreach (var batch in ReduceClusteredPairs(buffer, count, reducer())) yield return batch;
                }
                else
                {
                    Sort();
                    if (reducer is not null && count > 0)
                    {
                        foreach (var batch in ReducePairs(buffer, count, pageRows, reducer())) yield return batch;
                    }
                    else
                        foreach (var page in Pages(buffer, count, pageRows, memory)) yield return page.Batch;
                }
                if (resident is null) Recycle(ref buffer);
                else
                {
                    resident.Keep(buffer, memory, options);
                    buffer = [];
                }
                yield break;
            }

            // The tail is nonempty because flushing occurs only before appending.
            var tail = WriteBuffer();
            foreach (var level in levels)
            {
                if (level.Count == 0) continue;
                level.Add(tail);
                if (level == levels[^1])
                {
                    foreach (var batch in ReadPages(Merge(level, pageRows, memory))) yield return batch;
                    yield break;
                }
                tail = Consolidate(level);
            }

            IEnumerable<RecordBatch> ReadPages(IEnumerable<SortPage> pages)
            {
                foreach (var page in pages)
                {
                    if (reducer is null) yield return page.Batch;
                    else
                        using (page.Batch)
                            foreach (var batch in reducer().ReadSortedBatch(page.Batch, token)) yield return batch;
                }
            }

            bool Grow()
            {
                long available = memory.AvailableBytes + memory.HeldBytes;
                long target = files is null ? options.MaxStateRows
                    : Math.Min(Math.Min(options.MaxStateRows, 1 << 20), available / 3 / RowBytes);
                int size = (int)Math.Min(target, Math.Max(1024L, buffer.Length * 2L));
                if (size <= buffer.Length || !memory.TryReserve(32L + size * RowBytes)) return false;
                int old = buffer.Length;
                var larger = AcquireBuffer(size);
                if (old > 0)
                {
                    buffer.AsSpan(0, count).CopyTo(larger);
                    Recycle(ref buffer);
                    memory.Release(32L + old * RowBytes);
                }
                buffer = larger;
                return true;
            }

            void Sort()
            {
                token.ThrowIfCancellationRequested();
                int workers = Math.Min(options.ExecutionParallelism, count / ParallelChunkRows);
                // Only this generation buffer is known to have ordered keys.
                // A single key still benefits from the existing parallel sort.
                if (options.ClusteredPairSort && clustered && (multipleKeys || workers < 2))
                {
                    SortClustered(buffer, count, token);
                    resources.RecordClusteredPairSort(count);
                    return;
                }
                // Charge the actual second pair array and bounded task/closure state
                // before dispatch. Worker threads never touch the resource accounts.
                long scratchBytes = 32L + count * (long)RowBytes + workers * 8192L;
                if (workers < 2 || !memory.TryReserve(scratchBytes))
                {
                    SortRange(buffer, 0, count, token);
                    return;
                }
                try
                {
                    resources.RecordParallelSort(count, workers);
                    ParallelSort(buffer, new Pair[count], count, workers, token);
                }
                finally { memory.Release(scratchBytes); }
            }

            SortRun WriteBuffer()
            {
                Sort();
                var schema = RunSchema(buffer, count);
                var run = files!.Write(Pages(buffer, count, pageRows, memory, schema), token, schema);
                if (schema != input.Schema) resources.RecordNarrowedPairSpill(count);
                ReleaseBuffer();
                return run;
            }

            void ReleaseBuffer()
            {
                int capacity = buffer.Length;
                Recycle(ref buffer);
                memory.Release(32L + capacity * RowBytes);
                count = 0;
                clustered = checkClustered;
                multipleKeys = false;
            }

            void AddRun(SortRun run)
            {
                for (int depth = 0; ; depth++)
                {
                    if (depth == levels.Count) levels.Add([]);
                    var level = levels[depth];
                    level.Add(run);
                    if (level.Count < FanIn) return;
                    run = Consolidate(level);
                }
            }

            SortRun Consolidate(List<SortRun> group)
            {
                var result = files!.Write(Merge(group, pageRows, memory), token);
                foreach (var run in group) files.Delete(run);
                group.Clear();
                return result;
            }
        }

        private void SortRange(Pair[] values, int start, int length, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            int comparisons = 0;
            try
            {
                values.AsSpan(start, length).Sort((a, b) =>
                {
                    if ((++comparisons & 4095) == 0) token.ThrowIfCancellationRequested();
                    return Order.Compare(a, b);
                });
            }
            catch (InvalidOperationException ex) when (ex.InnerException is OperationCanceledException)
            {
                throw new OperationCanceledException(token);
            }
        }

        private void ParallelSort(Pair[] values, Pair[] scratch, int count, int workers,
            CancellationToken token)
        {
            using var runner = new PairWorkers(workers, token);
            runner.Run(workers, (worker, ct) => SortRange(values, Boundary(worker), Boundary(worker + 1) - Boundary(worker), ct));
            Pair[] source = values, target = scratch;
            for (int width = 1; width < workers; width *= 2)
            {
                int mergeWidth = width;
                // Each worker owns a fixed output stripe. Merge-path searches split
                // even the final two runs across workers without overlapping writes.
                runner.Run(workers, (worker, ct) =>
                {
                    int low = Boundary(worker), high = Boundary(worker + 1);
                    for (int run = 0; run < workers; run += 2 * mergeWidth)
                    {
                        int start = Boundary(run), middle = Boundary(Math.Min(run + mergeWidth, workers));
                        int end = Boundary(Math.Min(run + 2 * mergeWidth, workers));
                        int from = Math.Max(low, start), to = Math.Min(high, end);
                        if (from < to) MergeSpan(source, target, start, middle, end, from, to, ct);
                    }
                });
                (source, target) = (target, source);
            }
            token.ThrowIfCancellationRequested();
            if (!ReferenceEquals(source, values)) source.AsSpan(0, count).CopyTo(values);

            int Boundary(int chunk) => (int)((long)count * chunk / workers);
        }

        private void MergeSpan(Pair[] source, Pair[] target, int start, int middle, int end,
            int from, int to, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            int rank = from - start;
            int low = Math.Max(0, rank - (end - middle)), high = Math.Min(rank, middle - start);
            while (low < high)
            {
                int left = low + (high - low) / 2, right = rank - left;
                // Equal pairs are identical tuples. Prefer the left run at ties,
                // making adjacent stripes choose exactly the same merge boundary.
                if (right > 0 && start + left < middle && Order.Compare(source[start + left], source[middle + right - 1]) <= 0)
                    low = left + 1;
                else high = left;
            }
            int a = start + low, b = middle + rank - low;
            for (int output = from; output < to; output++)
            {
                if ((output & 1023) == 0) token.ThrowIfCancellationRequested();
                target[output] = a < middle && (b == end || Order.Compare(source[a], source[b]) <= 0)
                    ? source[a++] : source[b++];
            }
        }

        private IEnumerable<SortPage> Merge(List<SortRun> runs, int pageRows, ResourceAccount memory)
        {
            long scratch = 1024L + pageRows * RowBytes;
            memory.Reserve(scratch);
            var readers = new List<SortCursor>(runs.Count);
            try
            {
                foreach (var run in runs)
                {
                    var reader = new SortCursor(run, memory);
                    readers.Add(reader);
                    reader.Load(token);
                }

                int capacity = runs.Count * pageRows;
                int workers = Math.Min(options.ExecutionParallelism, capacity / ParallelMergeChunkRows);
                long mergeBytes = 64L + 2L * capacity * RowBytes;
                // Keep room for the independently owned Arrow output page. All
                // reservations and reader movement remain on the query driver.
                long outputBytes = PageBytes(pageRows);
                while (workers >= 2 && mergeBytes + workers * 8192L + outputBytes > memory.AvailableBytes) workers--;
                long parallelBytes = mergeBytes + workers * 8192L;
                if (workers >= 2 && memory.TryReserve(parallelBytes))
                {
                    try
                    {
                        foreach (var page in MergeWindows(readers, pageRows, capacity, workers, memory)) yield return page;
                    }
                    finally { memory.Release(parallelBytes); }
                    yield break;
                }

                var queue = new PriorityQueue<SortCursor, Pair>(runs.Count, Order);
                var output = new Pair[pageRows];
                foreach (var reader in readers)
                    if (reader.Batch is { } batch) queue.Enqueue(reader, ReadPair(batch, 0));
                int count = 0;
                while (queue.TryPeek(out var cursor, out var pair))
                {
                    if ((count & 1023) == 0) token.ThrowIfCancellationRequested();
                    output[count++] = pair;
                    if (++cursor.Index == cursor.Batch!.Length) cursor.Load(token);
                    if (cursor.Batch is null) queue.Dequeue();
                    else queue.DequeueEnqueue(cursor, ReadPair(cursor.Batch, cursor.Index));
                    if (count < pageRows) continue;
                    foreach (var page in Pages(output, count, pageRows, memory)) yield return page;
                    count = 0;
                }
                foreach (var page in Pages(output, count, pageRows, memory)) yield return page;
            }
            finally
            {
                foreach (var reader in readers) reader.Dispose();
                memory.Release(scratch);
            }
        }

        private IEnumerable<SortPage> Pages(Pair[] buffer, int count, int pageRows, ResourceAccount memory,
            Schema? schema = null, bool reuseInt32Payload = false)
        {
            schema ??= input.Schema;
            for (int start = 0; start < count; start += pageRows)
            {
                token.ThrowIfCancellationRequested();
                int length = Math.Min(pageRows, count - start);
                long bytes = PageBytes(length);
                memory.Reserve(bytes);
                byte[]? payload = null;
                try
                {
                    // Two Int32 columns, including pool rounding and validity
                    // maps, fit the existing 32-byte per-row frame reservation.
                    RecordBatch batch;
                    if (reuseInt32Payload && length >= 512)
                    {
                        payload = ArrayPool<byte>.Shared.Rent(2 * length * sizeof(int));
                        batch = Pair.Int32Page(schema, buffer.AsSpan(start, length), first, payload);
                    }
                    else
                    {
                        batch = BatchViews.Build(schema, length, column =>
                            Column(buffer, start, length, column == first, schema[column].DataType is Int64Type));
                    }
                    yield return new SortPage(batch, bytes);
                }
                finally
                {
                    if (payload is not null) ArrayPool<byte>.Shared.Return(payload);
                    memory.Release(bytes);
                }
            }
        }

        private static IArrowArray Column(Pair[] rows, int start, int length, bool key, bool wide)
        {
            var data = new byte[length * (wide ? sizeof(long) : sizeof(int))];
            var mask = new byte[(length + 7) / 8];
            int nulls = 0;
            var longs = MemoryMarshal.Cast<byte, long>(data);
            var ints = MemoryMarshal.Cast<byte, int>(data);
            for (int i = 0; i < length; i++)
            {
                ref var row = ref rows[start + i];
                if ((key ? row.Key : row.Value) is not long value)
                {
                    nulls++;
                    continue;
                }
                mask[i >> 3] |= (byte)(1 << (i & 7));
                if (wide) longs[i] = value;
                else ints[i] = checked((int)value);
            }
            var validity = nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(mask);
            return wide ? new Int64Array(new ArrowBuffer(data), validity, length, nulls, 0)
                : new Int32Array(new ArrowBuffer(data), validity, length, nulls, 0);
        }
    }
}
