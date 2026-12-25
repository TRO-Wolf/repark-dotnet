using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    // The projected input is exactly (integer, integer, decimal). SUM is
    // associative in the 192-bit state, so equal keys need no row ordinal.
    private sealed partial class DecimalPairRuns(Relation input, Schema output, EngineOptions options,
        CancellationToken token)
    {
        private const int FanIn = 8;
        // Each reader reserves its run's largest page for the entire merge.
        // Limit the eight simultaneous reader frames without shrinking output batches.
        private const int MaxSpillPageRows = 2048;
        private static readonly int RowBytes = Unsafe.SizeOf<PairSum>();

        private struct PairSum(DecimalPairKey key)
        {
            internal readonly DecimalPairKey Key = key;
            internal DecimalReduction.Total Total;
            internal bool Present;

            internal void Combine(in PairSum other)
            {
                Total.Add(other.Total);
                Present |= other.Present;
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

        private struct RowOrder(CancellationToken ct) : IComparer<PairSum>
        {
            private int comparisons;
            public int Compare(PairSum x, PairSum y)
            {
                if ((++comparisons & 4095) == 0) ct.ThrowIfCancellationRequested();
                return KeyOrder.Instance.Compare(x.Key, y.Key);
            }
        }

        internal IEnumerable<RecordBatch> Read()
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Decimal pair sum");
            using var files = new SpillWorkspace(options.SpillDirectory!, wide, resources);
            var levels = new List<List<SortRun>>();
            // Keep at most eight reader frames, one output frame and the
            // merge buffer live alongside a generation buffer during carries.
            int pageRows = (int)Math.Min(Math.Min(options.BatchSize, options.MaxStateRows),
                Math.Min(8192, memory.AvailableBytes / 4096));
            int spillRows = Math.Min(pageRows, MaxSpillPageRows);
            PairSum[] buffer = [];
            int count = 0;
            foreach (var batch in input.Read(token))
            {
                using (batch)
                {
                    var left = batch.Column(0);
                    var right = batch.Column(1);
                    var amounts = (Decimal128Array)batch.Column(2);
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        if (count == buffer.Length && !Grow())
                        {
                            if (count == 0) throw new StateLimitException("Decimal pair sum exceeded maxMemoryBytes.");
                            AddRun(WriteRun());
                        }
                        var key = new DecimalPairKey(IntegerKey(left, row), IntegerKey(right, row));
                        ref var item = ref buffer[count++];
                        item = new PairSum(key);
                        if (DecimalMath.Read(amounts, row) is { } value)
                        {
                            item.Total.Add(value);
                            item.Present = true;
                        }
                    }
                    resources.RecordOrderedPairDecimal(batch.Length);
                }
            }

            if (levels.Count == 0)
            {
                if (count == 0) yield break;
                Compact();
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

            void Compact()
            {
                token.ThrowIfCancellationRequested();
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
                resources.RecordPairDecimalCombined(count - used);
                count = used;
            }

            SortRun WriteRun()
            {
                Compact();
                var schema = SpillSchema(buffer, count);
                var run = files.Write(Pages(buffer, count, spillRows, schema, memory), token, schema);
                count = 0;
                return run;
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

            SortRun Consolidate(List<SortRun> runs)
            {
                // Merging narrow inputs can still produce a wide subtotal.
                var result = files.Write(Merge(runs, spillRows, wide, memory), token);
                foreach (var run in runs) files.Delete(run);
                runs.Clear();
                return result;
            }
        }

        private IEnumerable<SortPage> Merge(List<SortRun> runs, int pageRows, Schema schema, ResourceAccount memory)
        {
            long scratch = 1024L + runs.Count * 512L + pageRows * (long)RowBytes;
            memory.Reserve(scratch);
            var readers = new List<SortCursor>(runs.Count);
            try
            {
                var queue = new PriorityQueue<SortCursor, DecimalPairKey>(runs.Count, KeyOrder.Instance);
                foreach (var run in runs)
                {
                    var reader = new SortCursor(run, memory);
                    readers.Add(reader);
                    reader.Load(token);
                    if (reader.Batch is not null) queue.Enqueue(reader, ReadKey(reader));
                }
                var groups = new PairSum[pageRows];
                int used = 0;
                while (queue.TryPeek(out var cursor, out var key))
                {
                    if ((used & 1023) == 0) token.ThrowIfCancellationRequested();
                    var group = new PairSum(key);
                    // Each source run has just one entry per key, including
                    // after consolidation. Consume every tie before emitting.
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
            }
            finally
            {
                foreach (var reader in readers) reader.Dispose();
                memory.Release(scratch);
            }

            static DecimalPairKey ReadKey(SortCursor cursor) => new(
                IntegerKey(cursor.Batch!.Column(0), cursor.Index), IntegerKey(cursor.Batch.Column(1), cursor.Index));
        }
    }
}
