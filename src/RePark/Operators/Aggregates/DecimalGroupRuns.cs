using System.Runtime.CompilerServices;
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
            internal DecimalReduction.Total Total;
            internal long Present;

            internal void Combine(in GroupSum other)
            {
                Total.Add(other.Total);
                Present = checked(Present + other.Present);
            }
        }

        private sealed class KeyOrder : IComparer<DecimalPairKey>
        {
            internal static readonly KeyOrder Instance = new();

            public int Compare(DecimalPairKey x, DecimalPairKey y)
            {
                if (x.Valid == 3 && y.Valid == 3)
                {
                    int left = x.Left.CompareTo(y.Left);
                    return left != 0 ? left : x.Right.CompareTo(y.Right);
                }
                int order = Nullable.Compare(x.First, y.First);
                return order != 0 ? order : Nullable.Compare(x.Second, y.Second);
            }
        }

        private struct RowOrder(CancellationToken ct) : IComparer<GroupSum>
        {
            private int comparisons;
            public int Compare(GroupSum x, GroupSum y)
            {
                if ((++comparisons & 4095) == 0) ct.ThrowIfCancellationRequested();
                return KeyOrder.Instance.Compare(x.Key, y.Key);
            }
        }

        internal IEnumerable<RecordBatch> Read()
        {
            var resources = QueryResources.Current;
            var operation = WithCount ? "Decimal sum and count" : "Decimal pair sum";
            using var memory = resources.MemoryAccount(operation);
            using var files = new SpillWorkspace(options.SpillDirectory!, wide, resources);
            var levels = new List<List<DecimalRun>>();
            // Keep at most eight reader frames, one output frame and the
            // merge buffer live alongside a generation buffer during carries.
            int pageRows = (int)Math.Min(Math.Min(options.BatchSize, options.MaxStateRows),
                Math.Min(8192, memory.AvailableBytes / 4096));
            int spillRows = Math.Min(pageRows, MaxSpillPageRows);
            GroupSum[] buffer = [];
            RefillIndex refill = default;
            int count = 0;
            foreach (var batch in input.Read(token))
            {
                using (batch)
                {
                    var left = batch.Column(0);
                    var right = WithCount ? null : batch.Column(1);
                    var amounts = (Decimal128Array)batch.Column(AmountColumn);
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        if (count == buffer.Length && !Grow())
                        {
                            if (count == 0) throw new StateLimitException($"{operation} exceeded maxMemoryBytes.");
                            if (Compact(allowRefill: true)) AddRun(WriteRun());
                        }
                        var key = new DecimalPairKey(IntegerKey(left, row), right is null ? 0L : IntegerKey(right, row));
                        int slot = count;
                        if (refill.Active)
                        {
                            slot = refill.Locate(buffer, key, count);
                            if (slot < 0)
                            {
                                // A changing range or a short refill must not
                                // force a spill before the original buffer fills.
                                if (refill.Ready(count))
                                {
                                    refill.Order(buffer, count, token);
                                    AddRun(WriteRun());
                                }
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
                        if (DecimalMath.Read(amounts, row) is { } value)
                        {
                            item.Total.Add(value);
                            item.Present = checked(item.Present + 1);
                        }
                    }
                    if (!WithCount) resources.RecordOrderedPairDecimal(batch.Length);
                }
            }

            if (count == 0) yield break;
            if (refill.Active) refill.Order(buffer, count, token);
            else Compact(allowRefill: false);
            if (levels.Count == 0)
            {
                foreach (var page in Pages(buffer, count, pageRows, output, memory)) yield return page.Batch;
                yield break;
            }

            // Only flush a full run when another input row arrives, so the
            // final run is nonempty even after carrying through all levels.
            var tail = WriteRun();
            memory.Release(32L + buffer.Length * RowBytes);
            buffer = [];
            foreach (var level in levels)
            {
                if (level.Count == 0) continue;
                level.Add(tail);
                if (level == levels[^1])
                {
                    foreach (var page in Merge(level, pageRows, output, memory)) yield return page.Batch;
                    yield break;
                }
                tail = Consolidate(level);
            }

            bool Grow()
            {
                long budget = (memory.AvailableBytes + memory.HeldBytes) / 4;
                long capacity = Math.Min(Math.Min(options.MaxStateRows, 1 << 20), (budget - 32) / RowBytes);
                int size = (int)Math.Min(capacity, Math.Max(1024L, buffer.Length * 2L));
                if (size <= buffer.Length || !memory.TryReserve(32L + size * RowBytes)) return false;
                int old = buffer.Length;
                System.Array.Resize(ref buffer, size);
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
                try { buffer.AsSpan(0, count).Sort(new RowOrder(token)); }
                catch (InvalidOperationException ex) when (ex.InnerException is OperationCanceledException)
                {
                    throw new OperationCanceledException(token);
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
                var run = files.Write(Pages(buffer, count, spillRows, schema, memory), token, schema);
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
                var result = files.Write(Merge(runs, spillRows, schema, memory), token, schema);
                foreach (var run in runs) files.Delete(run.File);
                runs.Clear();
                return new(result, bounds);
            }
        }

        private IEnumerable<SortPage> Merge(List<DecimalRun> runs, int pageRows, Schema schema, ResourceAccount memory)
        {
            long scratch = 1024L + runs.Count * 512L + pageRows * (long)RowBytes;
            memory.Reserve(scratch);
            var readers = new List<SortCursor>(runs.Count);
            try
            {
                foreach (var run in runs)
                {
                    var reader = new SortCursor(run.File, memory);
                    readers.Add(reader);
                    reader.Load(token);
                }
                var outputPages = WithCount
                    ? MergeCounts(readers, pageRows, schema, memory)
                    : MergePairs(readers, pageRows, schema, memory);
                foreach (var page in outputPages) yield return page;
            }
            finally
            {
                foreach (var reader in readers) reader.Dispose();
                memory.Release(scratch);
            }
        }

        // Single-key sums often have one partial in nearly every run.
        // Consume all matching heads and select the next key in one pass.
        private IEnumerable<SortPage> MergeCounts(List<SortCursor> readers, int pageRows, Schema schema,
            ResourceAccount memory)
        {
            var heads = new DecimalPairKey[readers.Count];
            int first = -1;
            for (int i = 0; i < readers.Count; i++)
            {
                if (readers[i].Batch is null) continue;
                heads[i] = ReadKey(readers[i]);
                if (first < 0 || KeyOrder.Instance.Compare(heads[i], heads[first]) < 0) first = i;
            }
            var groups = new GroupSum[pageRows];
            int used = 0;
            while (first >= 0)
            {
                if ((used & 1023) == 0) token.ThrowIfCancellationRequested();
                var key = heads[first];
                var group = new GroupSum(key);
                first = -1;
                for (int i = 0; i < readers.Count; i++)
                {
                    var cursor = readers[i];
                    if (cursor.Batch is null) continue;
                    if (heads[i] == key)
                    {
                        AddPartial(ref group, cursor.Batch, cursor.Index);
                        if (++cursor.Index == cursor.Batch.Length) cursor.Load(token);
                        if (cursor.Batch is null) continue;
                        heads[i] = ReadKey(cursor);
                    }
                    if (first < 0 || KeyOrder.Instance.Compare(heads[i], heads[first]) < 0) first = i;
                }
                groups[used++] = group;
                if (used < groups.Length) continue;
                foreach (var page in Pages(groups, used, pageRows, schema, memory)) yield return page;
                used = 0;
            }
            foreach (var page in Pages(groups, used, pageRows, schema, memory)) yield return page;

            static DecimalPairKey ReadKey(SortCursor cursor) =>
                new(IntegerKey(cursor.Batch!.Column(0), cursor.Index), 0L);
        }

        // With two keys, a group may appear in only one run. Advance only
        // those readers tied for the smallest key.
        private IEnumerable<SortPage> MergePairs(List<SortCursor> readers, int pageRows, Schema schema,
            ResourceAccount memory)
        {
            var queue = new PriorityQueue<SortCursor, DecimalPairKey>(readers.Count, KeyOrder.Instance);
            foreach (var reader in readers)
                if (reader.Batch is not null) queue.Enqueue(reader, ReadKey(reader));
            var groups = new GroupSum[pageRows];
            int used = 0;
            while (queue.TryPeek(out var cursor, out var key))
            {
                if ((used & 1023) == 0) token.ThrowIfCancellationRequested();
                var group = new GroupSum(key);
                do
                {
                    AddPartial(ref group, cursor.Batch!, cursor.Index);
                    if (++cursor.Index == cursor.Batch!.Length) cursor.Load(token);
                    if (cursor.Batch is null) queue.Dequeue();
                    else queue.DequeueEnqueue(cursor, ReadKey(cursor));
                } while (queue.TryPeek(out cursor, out var next) && next == key);
                groups[used++] = group;
                if (used < groups.Length) continue;
                foreach (var page in Pages(groups, used, pageRows, schema, memory)) yield return page;
                used = 0;
            }
            foreach (var page in Pages(groups, used, pageRows, schema, memory)) yield return page;

            static DecimalPairKey ReadKey(SortCursor cursor) => new(
                IntegerKey(cursor.Batch!.Column(0), cursor.Index),
                IntegerKey(cursor.Batch.Column(1), cursor.Index));
        }
    }
}
