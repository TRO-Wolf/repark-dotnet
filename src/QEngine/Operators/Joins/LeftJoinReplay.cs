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
        if (!options.ArrowJoinSpill || !options.BatchJoinProbe || rows is < MinPayloadIndexRows or > 65_536 ||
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
        private readonly Dictionary<long, MatchBucket> buckets = [];

        internal bool TryBuild(SortRun run, int key, int rows, long budget, CancellationToken ct)
        {
            long indexBytes = 512L + (long)rows * (HashKeyBytes<long>() + JoinPlanner.RowBytes);
            if (indexBytes > budget || !memory.TryReserve(indexBytes)) return false;
            var storage = new RetainedSize.BatchTracker();
            int seen = 0;
            foreach (var batch in JoinRunBatches(run, ct))
            {
                bool retained = false;
                try
                {
                    if (batch.Length > rows - seen) throw new InvalidDataException("Unexpected left join partition length.");
                    seen += batch.Length;
                    long charge = checked(storage.Add(batch) + 16);
                    if (charge > budget - memory.HeldBytes || !memory.TryReserve(charge)) return false;
                    pages.Add(batch);
                    retained = true;
                    if (batch.Column(key) is Int32Array ints) Index(ints, batch, ct);
                    else Index((Int64Array)batch.Column(key), batch, ct);
                }
                finally { if (!retained) batch.Dispose(); }
            }
            if (seen != rows) throw new InvalidDataException("Incomplete left join partition.");
            QueryResources.Current.RecordIndexedJoinBuild(rows, reused: false);
            return true;
        }

        private void Index<T>(PrimitiveArray<T> keys, RecordBatch batch, CancellationToken ct)
            where T : unmanaged, IBinaryInteger<T>
        {
            var values = keys.Values;
            bool nullable = keys.NullCount != 0;
            for (int i = 0; i < keys.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (nullable && keys.IsNull(i)) continue;
                long key = long.CreateChecked(values[i]);
                ref var bucket = ref CollectionsMarshal.GetValueRefOrAddDefault(buckets, key, out bool present);
                var match = new RowRef(batch, i);
                if (!present) bucket = new MatchBucket(match);
                else if (bucket.More is { } duplicates) duplicates.Add(match);
                else bucket = new MatchBucket(bucket.First, [match]);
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
                    if (reader.TryRead(row, out var key) && buckets.TryGetValue(long.CreateChecked(key), out var match))
                    {
                        if (output.AppendReference(owner, row, match.First) is { } first) yield return first;
                        if (match.More is { } duplicates)
                            foreach (var duplicate in duplicates)
                                if (output.AppendReference(owner, row, duplicate) is { } next) yield return next;
                    }
                    else if (output.AppendReference(owner, row, null) is { } miss) yield return miss;
                }
            }
        }

        public void Dispose()
        {
            foreach (var batch in pages) batch.Dispose();
            pages.Clear();
            buckets.Clear();
            memory.Dispose();
        }
    }
}
