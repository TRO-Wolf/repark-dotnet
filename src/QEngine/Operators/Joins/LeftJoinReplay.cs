using System.Numerics;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    private static LeftReplayIndex? TryOpenLeftReplay(SortRun run, Schema build, int[] keys,
        int[] columns, long rows, long budget, EngineOptions options, CancellationToken ct)
    {
        if (!options.ArrowJoinSpill || !options.BatchJoinProbe || rows is < MinPayloadIndexRows or > 262_144 ||
            keys.Length != 1 || columns.Length != 1 ||
            build[keys[0]].DataType is not (Int32Type or Int64Type) ||
            build[columns[0]].DataType is not (Int32Type or Int64Type)) return null;

        var index = new LeftReplayIndex();
        bool opened = false;
        try
        {
            opened = index.TryBuild(run, keys[0], (int)rows, budget, ct);
            return opened ? index : null;
        }
        finally { if (!opened) index.Dispose(); }
    }

    // Keep build payloads in owned Arrow frames. Admission happens before
    // opening the probe, so a refused reservation can replay the same runs.
    private sealed class LeftReplayIndex : IDisposable
    {
        private readonly ResourceAccount memory = QueryResources.Current.MemoryAccount("Left join replay index");
        private readonly List<RecordBatch> pages = [];
        // Each tail points into one fixed array for the whole partition. The
        // link after the tail is the first match. No list growth for hot keys.
        private record struct Match(int Page, int Row, int Next);
        private readonly Dictionary<long, int> tails = [];
        private Match[] matches = [];

        internal bool TryBuild(SortRun run, int key, int rows, long budget, CancellationToken ct)
        {
            long indexBytes = 512L + (long)rows * (HashKeyBytes<long>() + JoinPlanner.RowBytes);
            if (indexBytes > budget || !memory.TryReserve(indexBytes)) return false;
            // The existing row allowance covers one link. Charge the Arrow
            // pages independently, including their complete buffer owners.
            matches = new Match[rows];
            var storage = new RetainedSize.BatchTracker();
            int seen = 0;
            foreach (var batch in JoinRunBatches(run, ct))
            {
                bool retained = false;
                try
                {
                    if (batch.Length > rows - seen) throw new InvalidDataException("Unexpected left join partition length.");
                    long charge = checked(storage.Add(batch) + 16);
                    if (charge > budget - memory.HeldBytes || !memory.TryReserve(charge)) return false;
                    pages.Add(batch);
                    retained = true;
                    if (batch.Column(key) is Int32Array ints) Index(ints, seen, ct);
                    else Index((Int64Array)batch.Column(key), seen, ct);
                    seen += batch.Length;
                }
                finally { if (!retained) batch.Dispose(); }
            }
            if (seen != rows) throw new InvalidDataException("Incomplete left join partition.");
            QueryResources.Current.RecordIndexedJoinBuild(rows, reused: false);
            return true;
        }

        private void Index<T>(PrimitiveArray<T> keys, int start, CancellationToken ct)
            where T : unmanaged, IBinaryInteger<T>
        {
            var values = keys.Values;
            bool nullable = keys.NullCount != 0;
            for (int i = 0; i < keys.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (nullable && keys.IsNull(i)) continue;
                long key = long.CreateChecked(values[i]);
                ref int tail = ref CollectionsMarshal.GetValueRefOrAddDefault(tails, key, out bool present);
                int position = start + i;
                int head = present ? matches[tail].Next : position;
                matches[position] = new Match(pages.Count - 1, i, head);
                if (present) matches[tail].Next = position;
                tail = position;
            }
        }

        internal IEnumerable<RecordBatch> Probe(SortRun run, int[] keys, int[] columns, Schema schema,
            EngineOptions options, CancellationToken ct)
        {
            // Gather even contiguous probe rows because the run's reservation
            // ends when its reader closes. No output pins either input.
            using var output = new JoinProbeOutput(schema, columns, options, ct,
                shareProbe: false, arrowMatches: true);
            foreach (var batch in JoinRunBatches(run, ct))
            {
                using var owner = new BatchOwner(batch);
                QueryResources.Current.RecordArrowJoinSpill(0, batch.Length);
                var matches = batch.Column(keys[0]) is Int32Array
                    ? ProbeBatch<int>(owner) : ProbeBatch<long>(owner);
                foreach (var ready in matches) yield return ready;
                if (output.Drain(owner) is { } last) yield return last;
            }

            IEnumerable<RecordBatch> ProbeBatch<T>(BatchOwner owner) where T : unmanaged, IBinaryInteger<T>
            {
                var batch = owner.Batch;
                var reader = new JoinKeyBatch<T>(batch, keys, null);
                for (int row = 0; row < batch.Length; row++)
                {
                    if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                    if (reader.TryRead(row, out var key) && tails.TryGetValue(long.CreateChecked(key), out int tail))
                    {
                        for (int i = matches[tail].Next; ; i = matches[i].Next)
                        {
                            var match = matches[i];
                            var source = new RowRef(pages[match.Page], match.Row);
                            if (output.AppendReference(owner, row, source) is { } ready) yield return ready;
                            if (i == tail) break;
                        }
                    }
                    else if (output.AppendReference(owner, row, null) is { } miss) yield return miss;
                }
            }
        }

        public void Dispose()
        {
            foreach (var batch in pages) batch.Dispose();
            pages.Clear();
            tails.Clear();
            matches = [];
            memory.Dispose();
        }
    }
}
