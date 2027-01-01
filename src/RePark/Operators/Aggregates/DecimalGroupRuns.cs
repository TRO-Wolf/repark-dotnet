using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // The projected input is either (key, key, decimal) or (key, decimal)
    // for SUM(v) and COUNT(v). CountColumn is the final output ordinal, or
    // zero for two-key SUM. Exact totals make equal-key merge order immaterial.
    private sealed partial class DecimalGroupRuns(Relation input, Schema output, EngineOptions options,
        CancellationToken token, int countColumn = 0)
    {
        private bool WithCount => countColumn != 0;
        private int AmountColumn => WithCount ? 1 : 2;
        private const int FanIn = 8;
        // Each reader reserves its run's largest page for the entire merge.
        // Limit the eight simultaneous reader frames without shrinking output batches.
        private const int MaxSpillPageRows = 2048;
        private static readonly int RowBytes = Unsafe.SizeOf<GroupSum>();

        private struct GroupSum(DecimalPairKey key)
        {
            internal readonly DecimalPairKey Key = key;
            // Use the gap before the Int128-aligned total. On x64 this keeps
            // the row at 64 bytes in both generation and merge buffers.
            internal long Present;
            internal DecimalReduction.Total Total;

            internal void Combine(in GroupSum other)
            {
                Total.Add(other.Total);
                Present = checked(Present + other.Present);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int CompareKeys(in DecimalPairKey x, in DecimalPairKey y)
        {
            if ((x.Valid & y.Valid) == 3)
            {
                int left = x.Left.CompareTo(y.Left);
                return left != 0 ? left : x.Right.CompareTo(y.Right);
            }
            int order = Nullable.Compare(x.First, y.First);
            return order != 0 ? order : Nullable.Compare(x.Second, y.Second);
        }

        private struct RowOrder(CancellationToken ct) : IComparer<GroupSum>
        {
            private int comparisons;
            public int Compare(GroupSum x, GroupSum y)
            {
                if ((++comparisons & 4095) == 0) ct.ThrowIfCancellationRequested();
                return CompareKeys(in x.Key, in y.Key);
            }
        }

        private interface IPositions
        {
            int Length { get; }
            int this[int index] { get; set; }
        }

        private readonly ref struct IntPositions(Span<int> positions) : IPositions
        {
            private readonly Span<int> slots = positions;
            public int Length => slots.Length;
            public int this[int index]
            {
                get => slots[index];
                set => slots[index] = value;
            }
        }

        // order[destination] is a source index. Mark a slot fixed as we
        // walk its cycle so a displaced row is written exactly once.
        private static void ApplyOrder<T>(Span<GroupSum> rows, T order, CancellationToken token)
            where T : struct, IPositions, allows ref struct
        {
            int moves = 0;
            for (int i = 0; i < rows.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (order[i] == i) continue;
                var saved = rows[i];
                int target = i;
                while (true)
                {
                    if ((++moves & 1023) == 0) token.ThrowIfCancellationRequested();
                    int source = order[target];
                    order[target] = target;
                    if (source == i) break;
                    rows[target] = rows[source];
                    target = source;
                }
                rows[target] = saved;
            }
        }

        internal IEnumerable<RecordBatch> Read(Func<DecimalPairKey, RecordBatch, int, bool>? resident = null)
        {
            var resources = QueryResources.Current;
            var operation = WithCount ? "Decimal sum and count" : "Decimal pair sum";
            using var memory = resources.MemoryAccount(operation);
            using var files = new SpillWorkspace(options.SpillDirectory!, wide, resources);
            var levels = new List<List<DecimalRun>>();
            // Keep at most eight reader frames, one output frame and the
            // merge buffer live alongside a generation buffer during carries.
            // Re-evaluate against live headroom in case upstream operators
            // reserve or release memory during input.Read().
            int PageRows() => (int)Math.Max(1L, Math.Min(Math.Min(options.BatchSize, options.MaxStateRows),
                Math.Min(8192L, (memory.AvailableBytes + memory.HeldBytes) / 4096)));
            int SpillRows() => Math.Min(PageRows(), MaxSpillPageRows);
            using var generation = new RowBuffer();
            var buffer = generation.Rows;
            RefillIndex refill = default;
            int count = 0;
            foreach (var batch in input.Read(token))
            {
                using (batch)
                {
                    var left = batch.Column(0);
                    var right = WithCount ? null : batch.Column(1);
                    var amounts = (Decimal128Array)batch.Column(AmountColumn);
                    bool nonNullBatch = BitConverter.IsLittleEndian && left.NullCount == 0 &&
                        (right is null || right.NullCount == 0) && amounts.NullCount == 0;
                    // Arrow's typed Values spans already include each key's offset;
                    // decimal buffers need their own independently sliced view.
                    var left32 = nonNullBatch && left is Int32Array l32 ? l32.Values : default;
                    var left64 = nonNullBatch && left is Int64Array l64 ? l64.Values : default;
                    var right32 = nonNullBatch && right is Int32Array r32 ? r32.Values : default;
                    var right64 = nonNullBatch && right is Int64Array r64 ? r64.Values : default;
                    var coefficients = nonNullBatch
                        ? MemoryMarshal.Cast<byte, Int128>(amounts.Data.Buffers[1].Span)
                            .Slice(amounts.Offset, amounts.Length)
                        : default;
                    int admitted = 0;
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        var key = nonNullBatch
                            ? new DecimalPairKey(left32.IsEmpty ? left64[row] : left32[row],
                                right is null ? 0L : right32.IsEmpty ? right64[row] : right32[row], 3)
                            : new DecimalPairKey(IntegerKey(left, row), right is null ? 0L : IntegerKey(right, row));
                        if (resident is not null && resident(key, batch, row))
                        {
                            admitted++;
                            continue;
                        }
                        if (count == buffer.Length && !Grow())
                        {
                            if (count == 0) throw new StateLimitException($"{operation} exceeded maxMemoryBytes.");
                            if (Compact(allowRefill: true)) AddRun(WriteRun());
                        }
                        int slot = count;
                        if (refill.Active)
                        {
                            slot = refill.Locate(buffer, key, count);
                            if (slot < 0)
                            {
                                // Give the tail back to raw rows. Filling the
                                // index alone must never trigger a spill.
                                refill = default;
                                slot = count;
                            }
                        }
                        ref var item = ref buffer[slot];
                        if (slot == count)
                        {
                            item = new GroupSum(key);
                            count++;
                        }
                        Int128 value;
                        if (nonNullBatch) value = coefficients[row];
                        else if (DecimalMath.Read(amounts, row) is { } present) value = present;
                        else continue;
                        item.Total.Add(value);
                        item.Present = checked(item.Present + 1);
                    }
                    if (!WithCount) resources.RecordOrderedPairDecimal(batch.Length - admitted);
                }
            }

            if (count == 0) yield break;
            if (refill.Active) refill.Order(buffer, count, token);
            else Compact(allowRefill: false);
            if (levels.Count == 0)
            {
                foreach (var page in Pages(buffer, count, PageRows(), output, memory)) yield return page.Batch;
                yield break;
            }

            // Only flush a full run when another input row arrives, so the
            // final run is nonempty even after carrying through all levels.
            var tail = WriteRun();
            generation.Dispose();
            memory.Release(32L + buffer.Length * RowBytes);
            buffer = [];
            // Merge all remaining runs directly once they fit within FanIn
            // instead of rewriting a partial lower-level tail first.
            int remaining = 1;
            foreach (var level in levels) remaining += level.Count;
            for (int depth = 0; depth < levels.Count; depth++)
            {
                if (remaining <= FanIn)
                {
                    var finalRuns = new List<DecimalRun>(remaining);
                    for (int i = depth; i < levels.Count; i++) finalRuns.AddRange(levels[i]);
                    finalRuns.Add(tail);
                    foreach (var page in Merge(finalRuns, PageRows(), output, memory)) yield return page.Batch;
                    yield break;
                }
                var level = levels[depth];
                if (level.Count == 0) continue;
                level.Add(tail);
                remaining -= level.Count - 1;
                tail = Consolidate(level);
            }

            bool Grow()
            {
                long budget = (memory.AvailableBytes + memory.HeldBytes) / 4;
                long capacity = Math.Min(Math.Min(options.MaxStateRows, 1 << 20), (budget - 32) / RowBytes);
                int size = (int)Math.Min(capacity, Math.Max(1024L, buffer.Length * 2L));
                if (size <= buffer.Length || !memory.TryReserve(32L + size * RowBytes)) return false;
                int old = buffer.Length;
                buffer = generation.Grow(size);
                if (old > 0) memory.Release(32L + old * RowBytes);
                return true;
            }

            // True means the prefix is sorted and ready for output. Only skip
            // ordering when enough slots are free to amortize another pass.
            bool Compact(bool allowRefill)
            {
                token.ThrowIfCancellationRequested();
                int refillLimit = allowRefill ? count * 4 / 5 : 0;
                if (WithCount && count >= 1024 &&
                    TryCompactRange(buffer.AsSpan(0, count), memory, refillLimit, ref refill, out int distinct))
                {
                    count = distinct;
                    return count > refillLimit;
                }
                var rows = buffer.AsSpan(0, count);
                if (WithCount || count < 1024 || !TrySortPairs(rows, memory))
                {
                    try { rows.Sort(new RowOrder(token)); }
                    catch (InvalidOperationException ex) when (ex.InnerException is OperationCanceledException)
                    {
                        throw new OperationCanceledException(token);
                    }
                }
                int used = 1;
                for (int i = 1; i < count; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    if (buffer[i].Key == buffer[used - 1].Key) buffer[used - 1].Combine(buffer[i]);
                    else buffer[used++] = buffer[i];
                }
                if (!WithCount) resources.RecordPairDecimalCombined(count - used);
                count = used;
                return true;
            }

            DecimalRun WriteRun()
            {
                var bounds = MeasureBounds(buffer, count);
                var schema = SpillSchema(bounds);
                // The initial run already owns its sorted rows. A packed
                // key/count/sum needs nine bytes per row, so two pages fit
                // the same frame allowance. Keep merge staging unchanged.
                int rows = ReferenceEquals(schema, byteCounts)
                    ? Math.Min(PageRows(), 2 * MaxSpillPageRows) : SpillRows();
                var run = files.Write(Pages(buffer, count, rows, schema, memory), token, schema);
                count = 0;
                return new(run, bounds);
            }

            void AddRun(DecimalRun run)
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

            DecimalRun Consolidate(List<DecimalRun> runs)
            {
                var bounds = MergeBounds(runs);
                var schema = SpillSchema(bounds);
                var result = files.Write(Merge(runs, SpillRows(), schema, memory), token, schema);
                foreach (var run in runs) files.Delete(run.File);
                runs.Clear();
                return new(result, bounds);
            }
        }

        private IEnumerable<SortPage> Merge(List<DecimalRun> runs, int pageRows, Schema schema, ResourceAccount memory)
        {
            long scratch = 1024L + runs.Count * 512L + pageRows * (long)RowBytes;
            memory.Reserve(scratch);
            var readers = new RunCursor[runs.Count];
            int opened = 0;
            try
            {
                for (int i = 0; i < runs.Count; i++)
                {
                    var reader = new RunCursor(runs[i].File, memory, WithCount);
                    readers[opened++] = reader;
                    reader.Load(token);
                }
                using var staging = new RowBuffer(pageRows);
                var outputPages = WithCount
                    ? MergeCounts(readers, staging.Rows, schema, memory)
                    : MergePairs(readers, staging.Rows, schema, memory);
                foreach (var page in outputPages) yield return page;
            }
            finally
            {
                for (int i = 0; i < opened; i++) readers[i].Dispose();
                memory.Release(scratch);
            }
        }

        // The key is implicit in the window offset. Each of at most eight
        // sorted runs contributes one Int32 sum and count, so both totals
        // fit in Int64. Zero means absent, one means a group of only nulls.
        private struct RangeTotal
        {
            internal long Sum;
            internal long CountPlusOne;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private int MergeRange(RunCursor[] readers, Span<GroupSum> slots, ref long first)
        {
            // Keep the smaller accumulators at the end of the existing output
            // space. Expanding left to right can reach the current accumulator,
            // never the next one. Copy both fields before writing a group.
            var totals = MemoryMarshal.Cast<GroupSum, RangeTotal>(slots)[^slots.Length..];
            totals.Clear();
            long next = long.MaxValue;
            foreach (var reader in readers)
            {
                token.ThrowIfCancellationRequested();
                next = Math.Min(next, reader.AddRange(first, totals, token));
            }
            int used = 0;
            for (int i = 0; i < totals.Length; i++)
            {
                var total = totals[i];
                if (total.CountPlusOne == 0) continue;
                slots[used++] = new GroupSum(new DecimalPairKey(first + i, 0, 3))
                {
                    Present = total.CountPlusOne - 1,
                    Total = new DecimalReduction.Total(total.Sum, total.Sum < 0 ? -1 : 0)
                };
            }
            first = next;
            return used;
        }

        // Single-key sums often have one partial in nearly every run.
        // Consume all matching heads and select the next key in one pass.
        private IEnumerable<SortPage> MergeCounts(RunCursor[] readers, GroupSum[] groups, Schema schema,
            ResourceAccount memory)
        {
            int used = 0;
            if (groups.Length >= 512 && readers.All(reader => reader.CanMergeRange))
            {
                long first = long.MaxValue;
                foreach (var reader in readers)
                {
                    reader.ReadSingleKey(out long key);
                    first = Math.Min(first, key);
                }
                while (first != long.MaxValue)
                {
                    token.ThrowIfCancellationRequested();
                    int length = Math.Min(1024, groups.Length - used);
                    int added = MergeRange(readers, groups.AsSpan(used, length), ref first);
                    used += added;
                    if (used == groups.Length)
                    {
                        foreach (var page in Pages(groups, used, used, schema, memory)) yield return page;
                        used = 0;
                    }
                    // Finish sparse tails with the ordinary head comparison.
                    // It appends to any partial page so frame sizes stay fixed.
                    if (length >= 128 && added * 4 < length) break;
                }
                if (first == long.MaxValue)
                {
                    if (used > 0)
                        foreach (var page in Pages(groups, used, groups.Length, schema, memory)) yield return page;
                    yield break;
                }
            }

            int n = readers.Length;
            var states = new byte[n]; // 0 = exhausted, 1 = null key, 2 = non-null key
            var keys = new long[n];
            byte bestState = 0;
            long bestKey = 0;
            for (int i = 0; i < n; i++)
            {
                if (!readers[i].HasBatch) continue;
                byte st = readers[i].ReadSingleKey(out long k);
                states[i] = st;
                keys[i] = k;
                if (bestState == 0 || st < bestState || (st == bestState && k < bestKey))
                {
                    bestState = st;
                    bestKey = k;
                }
            }
            while (bestState != 0)
            {
                if ((used & 1023) == 0) token.ThrowIfCancellationRequested();
                byte curState = bestState;
                long curKey = bestKey;
                var group = new GroupSum(new DecimalPairKey(curKey, 0L, curState == 2 ? (byte)3 : (byte)2));
                long fastSum = 0;
                bool usedTotal = false;
                bestState = 0;
                bestKey = 0;
                for (int i = 0; i < n; i++)
                {
                    byte st = states[i];
                    if (st == 0) continue;
                    long k = keys[i];
                    if (st == curState && k == curKey)
                    {
                        var cursor = readers[i];
                        cursor.AddPartial(ref group, ref fastSum, ref usedTotal);
                        if (++cursor.Index == cursor.Length) cursor.Load(token);
                        if (!cursor.HasBatch)
                        {
                            states[i] = 0;
                            continue;
                        }
                        st = cursor.ReadSingleKey(out k);
                        states[i] = st;
                        keys[i] = k;
                    }
                    if (bestState == 0 || st < bestState || (st == bestState && k < bestKey))
                    {
                        bestState = st;
                        bestKey = k;
                    }
                }
                if (!usedTotal) group.Total = new DecimalReduction.Total(fastSum, fastSum < 0 ? -1L : 0L);
                else if (fastSum != 0) group.Total.Add(fastSum);
                groups[used++] = group;
                if (used < groups.Length) continue;
                foreach (var page in Pages(groups, used, groups.Length, schema, memory)) yield return page;
                used = 0;
            }
            if (used > 0)
                foreach (var page in Pages(groups, used, groups.Length, schema, memory)) yield return page;
        }

        // With two keys, a group may appear in only one run. Advance only
        // those readers tied for the smallest key using a small inline min-heap.
        private IEnumerable<SortPage> MergePairs(RunCursor[] readers, GroupSum[] groups, Schema schema,
            ResourceAccount memory)
        {
            int n = readers.Length;
            var keys = new DecimalPairKey[n];
            var heap = new int[n];
            int heapCount = 0;
            for (int i = 0; i < n; i++)
            {
                if (!readers[i].HasBatch) continue;
                keys[i] = readers[i].ReadPairKey();
                heap[heapCount] = i;
                SiftUp(heap, heapCount, keys);
                heapCount++;
            }
            int used = 0;
            while (heapCount > 0)
            {
                if ((used & 1023) == 0) token.ThrowIfCancellationRequested();
                int top = heap[0];
                var key = keys[top];
                var group = new GroupSum(key);
                long fastSum = 0;
                bool usedTotal = false;
                do
                {
                    var cursor = readers[top];
                    cursor.AddPartial(ref group, ref fastSum, ref usedTotal);
                    if (++cursor.Index == cursor.Length) cursor.Load(token);
                    if (cursor.HasBatch)
                    {
                        keys[top] = cursor.ReadPairKey();
                        SiftDown(heap, heapCount, 0, keys);
                    }
                    else
                    {
                        heap[0] = heap[--heapCount];
                        if (heapCount > 0) SiftDown(heap, heapCount, 0, keys);
                    }
                } while (heapCount > 0 && keys[top = heap[0]] == key);
                if (!usedTotal) group.Total = new DecimalReduction.Total(fastSum, fastSum < 0 ? -1L : 0L);
                else if (fastSum != 0) group.Total.Add(fastSum);
                groups[used++] = group;
                if (used < groups.Length) continue;
                foreach (var page in Pages(groups, used, groups.Length, schema, memory)) yield return page;
                used = 0;
            }
            if (used > 0)
                foreach (var page in Pages(groups, used, groups.Length, schema, memory)) yield return page;
        }

        private static void SiftUp(int[] heap, int index, DecimalPairKey[] keys)
        {
            int item = heap[index];
            ref readonly var itemKey = ref keys[item];
            while (index > 0)
            {
                int parent = (index - 1) >> 1;
                int parentItem = heap[parent];
                if (CompareKeys(in itemKey, in keys[parentItem]) >= 0) break;
                heap[index] = parentItem;
                index = parent;
            }
            heap[index] = item;
        }

        private static void SiftDown(int[] heap, int count, int index, DecimalPairKey[] keys)
        {
            int item = heap[index];
            ref readonly var itemKey = ref keys[item];
            int half = count >> 1;
            while (index < half)
            {
                int child = (index << 1) + 1;
                int right = child + 1;
                int bestItem = heap[child];
                if (right < count && CompareKeys(in keys[heap[right]], in keys[bestItem]) < 0)
                {
                    child = right;
                    bestItem = heap[right];
                }
                if (CompareKeys(in itemKey, in keys[bestItem]) <= 0) break;
                heap[index] = bestItem;
                index = child;
            }
            heap[index] = item;
        }
    }
}
