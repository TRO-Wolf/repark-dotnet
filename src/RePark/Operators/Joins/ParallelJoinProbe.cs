using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    private const int MinimumParallelJoinKeys = 16_384;
    private const int ParallelJoinWorkerRows = 16_384;
    private const int MinimumParallelJoinRows = ParallelJoinWorkerRows * 2;
    private const int MaximumParallelJoinRows = 262_144;

    // Only immutable dictionary entries and Arrow buffers cross worker boundaries.
    // Reserve the worst-case scratch before starting workers, but materialize only
    // selected handles. Sparse probes do not allocate or write a handle per miss.
    private sealed class ParallelHashJoinBatchProbe<TKey, TMatch> : JoinBatchProbe<TMatch>
        where TKey : struct, IEquatable<TKey>
    {
        private readonly Dictionary<TKey, TMatch> lookup;
        private readonly CancellationToken token;
        private readonly int maxWorkers;
        private readonly ResourceAccount memory = QueryResources.Current.MemoryAccount("Parallel join probe");
        private readonly ParallelOptions parallelOptions;
        private readonly Action<int> resolveWorker;
        private WorkerHits[] workers = [];
        private PrimitiveArray<TKey>? array;
        private int capacity;
        private int stripe;
        private int activeWorkers;
        private int nextWorker;
        private int nextMatch;
        private int first;
        private int end;
        private bool allMisses;
        internal override int End => end;
        internal override bool AllMisses => allMisses;

        internal ParallelHashJoinBatchProbe(Dictionary<TKey, TMatch> lookup, int maxWorkers, CancellationToken token)
        {
            this.lookup = lookup;
            this.maxWorkers = maxWorkers;
            this.token = token;
            parallelOptions = new ParallelOptions
            {
                MaxDegreeOfParallelism = maxWorkers, CancellationToken = token,
                TaskScheduler = TaskScheduler.Default
            };
            resolveWorker = ResolveWorker;
        }

        internal override bool CanRead(RecordBatch batch)
        {
            if (batch.Length < MinimumParallelJoinRows) return false;
            if (capacity != 0) return true;
            int candidate = Math.Min(batch.Length, MaximumParallelJoinRows);
            while (candidate >= MinimumParallelJoinRows)
            {
                int count = Math.Min(maxWorkers, candidate / ParallelJoinWorkerRows);
                int width = (candidate + count - 1) / count;
                // Includes row selections, match handles, output expansion headroom
                // and bounded task/closure state, matching direct-probe headroom.
                long bytes = 256L + count * (long)width * (Math.Max(Unsafe.SizeOf<TMatch>(), 24) + sizeof(int)) + count * 8448L;
                if (bytes <= memory.AvailableBytes / 16 && memory.TryReserve(bytes))
                {
                    try
                    {
                        workers = new WorkerHits[count];
                        for (int worker = 0; worker < count; worker++) workers[worker] = new WorkerHits(width);
                        capacity = candidate;
                        stripe = width;
                        return true;
                    }
                    catch (OutOfMemoryException)
                    {
                        workers = [];
                        memory.Release(bytes);
                        return false;
                    }
                }
                candidate = (candidate / 2) & ~63;
            }
            return false;
        }

        internal override void Read(RecordBatch batch, int column, int first)
        {
            token.ThrowIfCancellationRequested();
            this.first = first;
            int count = Math.Min(capacity, batch.Length - first);
            end = first + count;
            array = (PrimitiveArray<TKey>)batch.Column(column);
            activeWorkers = (count + stripe - 1) / stripe;
            nextWorker = nextMatch = 0;
            // A short tail reuses the fixed stripes synchronously. Workers never
            // need buffers larger than their reserved stripe, even after a tail.
            if (count < MinimumParallelJoinRows || activeWorkers < 2)
            {
                for (int worker = 0; worker < activeWorkers; worker++) ResolveWorker(worker);
            }
            else
            {
                // Parallel.For joins all workers, including on cancellation or
                // failure, before the input owner or scratch can leave this call.
                System.Threading.Tasks.Parallel.For(0, activeWorkers, parallelOptions, resolveWorker);
                QueryResources.Current.RecordParallelJoinProbe(count, activeWorkers);
            }
            int hits = 0;
            for (int worker = 0; worker < activeWorkers; worker++) hits += workers[worker].Count;
            allMisses = hits == 0;
            array = null;
            QueryResources.Current.RecordBatchJoinProbe(count);
        }

        private void ResolveWorker(int worker)
        {
            var input = array!;
            var values = input.Values;
            var selected = workers[worker];
            selected.Reset();
            int start = worker * stripe;
            int stop = Math.Min(end - first, start + stripe);
            bool nullable = input.NullCount != 0;
            for (int i = start; i < stop; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (nullable && !input.IsValid(first + i) ||
                    !lookup.TryGetValue(values[first + i], out var match)) continue;
                selected.Add(i, match);
            }
        }

        internal override bool TryGetNextValue(ref int row, out TMatch match)
        {
            int slot = row - first;
            while (nextWorker < activeWorkers)
            {
                var selected = workers[nextWorker];
                while (nextMatch < selected.Count)
                {
                    int index = nextMatch++;
                    int selectedRow = selected.Row(index);
                    if (selectedRow < slot) continue;
                    row = first + selectedRow;
                    match = selected.Match(index);
                    return true;
                }
                nextWorker++;
                nextMatch = 0;
            }
            row = end - 1;
            match = default!;
            return false;
        }

        internal override bool TryGetValue(int row, out TMatch match)
        {
            int slot = row - first;
            var selected = workers[slot / stripe];
            int low = 0, high = selected.Count - 1;
            while (low <= high)
            {
                int middle = low + (high - low) / 2;
                int candidate = selected.Row(middle);
                if (candidate < slot) low = middle + 1;
                else if (candidate > slot) high = middle - 1;
                else { match = selected.Match(middle); return true; }
            }
            match = default!;
            return false;
        }

        public override void Dispose()
        {
            array = null;
            workers = [];
            memory.Dispose();
        }

        private sealed class WorkerHits(int limit)
        {
            private const int BlockShift = 10;
            private const int BlockSize = 1 << BlockShift;
            private readonly int[][] rows = new int[(limit + BlockSize - 1) / BlockSize][];
            private readonly TMatch[][] matches = new TMatch[(limit + BlockSize - 1) / BlockSize][];
            internal int Count;

            internal int Row(int index) => rows[index >> BlockShift][index & (BlockSize - 1)];
            internal TMatch Match(int index) => matches[index >> BlockShift][index & (BlockSize - 1)];

            internal void Reset()
            {
                if (RuntimeHelpers.IsReferenceOrContainsReferences<TMatch>())
                    for (int offset = 0; offset < Count; offset += BlockSize)
                        matches[offset >> BlockShift].AsSpan(0, Math.Min(BlockSize, Count - offset)).Clear();
                Count = 0;
            }

            internal void Add(int row, TMatch match)
            {
                int block = Count >> BlockShift;
                int slot = Count & (BlockSize - 1);
                if (rows[block] is null)
                {
                    // Fixed blocks avoid overlapping old/new arrays while a
                    // dense stripe grows, keeping peak scratch within the
                    // reservation taken by the driver before workers start.
                    int size = Math.Min(BlockSize, limit - block * BlockSize);
                    rows[block] = new int[size];
                    matches[block] = new TMatch[size];
                }
                rows[block][slot] = row;
                matches[block][slot] = match;
                Count++;
            }
        }
    }
}
