using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private static IEnumerable<RecordBatch> PartitionedJoin(Relation left, Relation right, int[] leftKeys,
        int[] rightKeys, int[] rightColumns, Schema schema, JoinMode mode, EngineOptions options, CancellationToken ct,
        JoinBuildObserver? onBuild = null, bool compact = false, long spillPrefixRows = 0,
        JoinPartitionLayout layout = default)
    {
        bool keepUnmatched = mode is JoinMode.Left or JoinMode.Anti;
        bool existence = mode is JoinMode.Semi or JoinMode.Anti;
        bool membership = existence && options.CompactKeyJoin && options.ArrowJoinSpill &&
            rightKeys is [0] && rightColumns.Length == 0 && right.Schema[0].DataType is Int32Type or Int64Type;
        // A filtered count contributes only unique integer keys. Keep at
        // most one left row and one lookup entry per pair of state slots.
        // The byte allowance and absolute prefix ceiling stay unchanged.
        bool countKeys = compact && right.IsFilteredDistinctCount;
        int divisor = countKeys ? 2 : 4;
        int prefixLimit = Math.Min(options.MaxStateRows / divisor, LeftExistenceMaxRows);
        // A preceding join can lose its estimate after a grouped input.
        // Measure its actual output under the same row and byte limits.
        bool unestimatedJoin = countKeys &&
            left is { PredictJoin: not null, Estimate: null } && right.Estimate is null;
        using var prefix = (compact || membership) && leftKeys.Length == 1 && rightKeys is [0] &&
            rightColumns.Length == 0 && options.BatchSize >= 512 &&
            options.MaxStateRows >= LeftExistenceMinStateRows &&
            (unestimatedJoin || ShouldTryLeftExistenceBuild(left, right, prefixLimit, options, existence, ct)) &&
            QueryResources.Current.AvailableMemoryBytes >= LeftExistenceMinAvailableBytes
            ? new LeftExistenceState() : null;
        if (prefix is not null)
        {
            if (prefix.Buffer(left, leftKeys[0], prefixLimit, ct))
            {
                onBuild?.Invoke(prefix.TotalRows, 0);
                // These joins used to read the entire build. Keep trailing
                // failures visible even if all keys have already matched.
                bool drain = unestimatedJoin || prefix.TotalRows > options.MaxStateRows / 4;
                foreach (var batch in ExecuteLeftExistence(prefix, right, leftKeys[0], 0, mode, options, drain, ct))
                    yield return batch;
                yield break;
            }
            // Keep ownership even if the right build fails or rejects all probes.
            left = new Relation(left.Schema, prefix.Replay);
        }
        using var build = new JoinPartitions(right.Schema, options, layout, forceSpill: false,
            createFilter: options.RuntimeJoinFilters && mode is JoinMode.Inner or JoinMode.Semi);
        // The build side of a semi or anti join contributes only membership.
        // On overflow, ordinary replay can accept duplicates in the suffix.
        // Compact replay below still requires a proven-unique inner build.
        if (compact || membership)
        {
            using var keys = new CompactJoinKeySet(options, allowDuplicates: membership, allowBitmap: compact);
            build.StageCompactKeys(right, keys, ct);
            if (!build.Spilled)
            {
                onBuild?.Invoke(keys.Count, 0);
                QueryResources.Current.RecordCompactKeyBuild(keys.Count, keys.IsBitmap);
                foreach (var batch in ProbeCompactKeys(left, leftKeys[0], keys, mode, options, ct))
                    yield return batch;
                yield break;
            }
        }
        else build.Stage(right, rightKeys, keepNulls: false, ct, spillPrefixRows: spillPrefixRows);
        onBuild?.Invoke(build.RowCounts.Sum(), build.Spilled ? layout.Count : 0);
        // A reordered build must still evaluate its input, including all
        // aggregate sums. An empty index rejects rows after evaluation.
        if (!keepUnmatched && left.ChainFilter is not { FiltersBuild: true } &&
            build.RowCounts.All(n => n == 0)) yield break;
        using var output = new JoinOutput(schema, rightColumns, options, ct);

        if (!build.Spilled)
        {
            foreach (var batch in ProbeResidentJoin(left, leftKeys, build.InMemoryRows, rightColumns,
                         schema, mode, options, ct)) yield return batch;
        }
        else
        {
            using var probe = new JoinPartitions(left.Schema, options, layout, forceSpill: true);
            bool stagedText = false;
            // Share only a completed, selective spill build. A reused scan can
            // bypass selection for cached pages, so staging still checks every
            // survivor and replay still verifies the full key.
            using (mode == JoinMode.Inner && build.Filter is { } filter &&
                left.ChainFilter is { SelectionKeyLimit: long limit } chain && build.RowCounts.Sum() <= limit
                ? chain.ActivateSelection(filter.SelectRows) : null)
            {
                if (mode == JoinMode.Inner && probe.CanPackProbe())
                {
                    bool dateLookup = rightKeys.Length == 1 && rightColumns.Length == 1 &&
                        right.Schema[rightKeys[0]].DataType is Int32Type or Int64Type &&
                        right.Schema[rightColumns[0]].DataType is Date32Type;
                    stagedText = probe.StagePackedProbe(left, leftKeys, build.Filter, ct, dateLookup);
                }
                else
                    probe.Stage(left, leftKeys, keepNulls: keepUnmatched, ct, build.Filter);
            }
            build.ReleaseFilter();
            // Replay is sequential even with multiple scan workers. Reuse
            // the index on smaller date layouts only for probes that stayed
            // on direct text staging. Keep the usual limits after fallback.
            bool reusePayload = (options.ExecutionParallelism == 1 && options.ParquetParallelism == 1) ||
                layout.IsLargeDateLookup || stagedText || build.RowCounts.Min() > StandardPayloadIndexLimit;
            using var replay = QueryResources.Current.MemoryAccount("Join payload replay");
            PayloadReplayBuffers? buffers = null;
            Dictionary<long, int>? counts = null;
            for (int part = 0; part < layout.Count; part++)
            {
                ct.ThrowIfCancellationRequested();
                if (probe.Runs[part] is { } leftRun)
                {
                    var rightRun = build.Runs[part];
                    using var shared = QueryResources.Current.MemoryAccount("Join partition");
                    // Re-evaluate the original replay limits for each partition.
                    // Credit only the previous index, which can be dropped in full.
                    long headroom = replay.AvailableBytes + replay.HeldBytes;
                    long available = headroom - leftRun.MaxFrameBytes - (rightRun?.MaxFrameBytes ?? 0);
                    long rows = build.RowCounts[part];
                    bool fits = rows <= options.MaxStateRows && build.EstimatedBytes[part] <= available / 3;
                    int width = 0;
                    bool indexed = fits && mode == JoinMode.Inner && rightRun is not null &&
                        CanIndexPayload(right.Schema, rightKeys, rightColumns, options, rows, headroom, out width);
                    bool counted = fits && !compact && mode == JoinMode.Inner && rightRun is not null &&
                        rightColumns.Length == 0 && rightKeys is [0] && options.CompactKeyJoin &&
                        options.ArrowJoinSpill && options.CompactJoinReplay &&
                        right.Schema[0].DataType is Int32Type or Int64Type &&
                        rows is >= 512 and <= 131_072 && IndexedPayloadBytes(rows) <= headroom;
                    // A count table is private to this sequential join. Retain
                    // at most two slots per row within the 128-byte row charge.
                    if ((buffers is not null && (!indexed || !buffers.Fits((int)rows))) ||
                        (counts is not null && (!counted || counts.Capacity < rows || counts.Capacity > 2 * rows)))
                    {
                        buffers = null;
                        counts = null;
                        replay.Release(replay.HeldBytes);
                    }
                    if (fits)
                    {
                        // Retain the established admission and probe order. A
                        // compact attempt never emits until its build is complete,
                        // so a refused allocation can replay the original runs.
                        using var keys = compact && options.CompactJoinReplay
                            ? TryBuildCompactReplay(rightRun, rightKeys[0], leftRun.MaxFrameBytes, rows, options, ct)
                            : null;
                        if (keys is not null)
                        {
                            foreach (var batch in ProbeCompactReplay(leftRun, leftKeys[0], keys, schema,
                                options, ct)) yield return batch;
                        }
                        else if (counted)
                        {
                            replay.Replace(replay.HeldBytes, IndexedPayloadBytes(rows));
                            if (counts is null) counts = new Dictionary<long, int>((int)rows);
                            else counts.Clear();
                            foreach (var batch in ProbeCountedReplay(leftRun, rightRun!, leftKeys[0], schema,
                                (int)rows, counts, options, ct)) yield return batch;
                        }
                        else if (indexed)
                        {
                            int count = (int)rows;
                            if (reusePayload)
                            {
                                replay.Replace(replay.HeldBytes, IndexedPayloadBytes(rows));
                                buffers ??= PayloadReplayBuffers.Create(count, build.RowCounts, width, options.MaxStateRows);
                            }
                            else shared.Reserve(IndexedPayloadBytes(rows));
                            foreach (var batch in ProbeIndexedPayload(leftRun, rightRun!, leftKeys, rightKeys,
                                rightColumns, right.Schema, schema, count, width, options, ct, buffers))
                                yield return batch;
                        }
                        else if (mode == JoinMode.Left && rightRun is not null &&
                            TryOpenLeftReplay(rightRun, right.Schema, rightKeys, rightColumns, rows,
                                available / 3, options, ct) is { } leftReplay)
                        {
                            using (leftReplay)
                                foreach (var batch in leftReplay.Probe(leftRun, leftKeys, rightColumns, schema, options, ct))
                                    yield return batch;
                        }
                        else
                        {
                            using var index = new JoinIndex(mode == JoinMode.Inner && options.BatchJoinProbe &&
                                rightKeys.Length == 1 ? right.Schema[rightKeys[0]].DataType : null);
                            foreach (var row in RunRows(rightRun, rightKeys)) index.Add(row, ownsRow: true);
                            if (options.ArrowJoinSpill)
                            {
                                foreach (var batch in ProbeSpilledJoin(leftRun, leftKeys, index, rightColumns,
                                    schema, mode, options, ct)) yield return batch;
                            }
                            else
                                foreach (var batch in Probe(RunRows(leftRun, leftKeys), index)) yield return batch;
                        }
                    }
                    else
                    {
                        foreach (var batch in ReplayPartition(leftRun, rightRun)) yield return batch;
                    }
                }
                build.Delete(part);
                probe.Delete(part);
            }
        }
        if (output.Drain() is { } last) yield return last;

        IEnumerable<RecordBatch> Probe(IEnumerable<JoinRow> rows, JoinIndex index)
        {
            foreach (var row in rows)
            {
                var matches = row.Key.HasNull ? null : index.Find(row.Key);
                if (existence)
                {
                    if ((matches is not null) == (mode == JoinMode.Semi) &&
                        output.Append(row.Values, null) is { } selected) yield return selected;
                }
                else if (matches is not null)
                {
                    foreach (var match in matches)
                        if (output.Append(row.Values, match.Values) is { } batch) yield return batch;
                }
                else if (keepUnmatched && output.Append(row.Values, null) is { } batch)
                    yield return batch;
            }
        }

        IEnumerable<RecordBatch> ReplayPartition(SortRun leftRun, SortRun? rightRun)
        {
            // Keep one bounded block of probe rows resident. Replaying the build
            // partition is sufficient even when every tuple hashes to one key.
            using var block = new JoinIndex(mode == JoinMode.Inner && options.BatchJoinProbe &&
                leftKeys.Length == 1 ? left.Schema[leftKeys[0]].DataType : null);
            foreach (var row in RunRows(leftRun, leftKeys))
            {
                long headroom = block.AvailableBytes + block.HeldBytes - (rightRun?.MaxFrameBytes ?? 0);
                if (block.Count != 0 && (block.Count >= options.MaxStateRows ||
                    row.Bytes + 192 > headroom / 4 - block.HeldBytes))
                {
                    foreach (var batch in MatchBlock(block, rightRun)) yield return batch;
                    block.Clear();
                }
                block.Add(row, ownsRow: true);
            }
            if (block.Count != 0)
                foreach (var batch in MatchBlock(block, rightRun)) yield return batch;
        }

        IEnumerable<RecordBatch> MatchBlock(JoinIndex block, SortRun? rightRun)
        {
            if (options.ArrowJoinSpill)
            {
                foreach (var batch in MatchArrowBlock(block, rightRun)) yield return batch;
                yield break;
            }
            foreach (var buildRow in RunRows(rightRun, rightKeys))
            {
                if (block.Find(buildRow.Key) is not { } matches) continue;
                // All rows in a bucket share a key. One hit decides the entire
                // bucket for semi/anti joins, even if the build side is skewed.
                if (existence && matches[0].Matched) continue;
                foreach (var row in matches)
                {
                    row.Matched = true;
                    if (!existence && output.Append(row.Values, buildRow.Values) is { } batch) yield return batch;
                }
            }
            if (keepUnmatched || existence)
            {
                foreach (var row in block.Rows)
                    if (row.Matched == (mode == JoinMode.Semi) && output.Append(row.Values, null) is { } batch)
                        yield return batch;
            }
        }

        IEnumerable<RecordBatch> MatchArrowBlock(JoinIndex block, SortRun? rightRun)
        {
            using var selected = new JoinReplayOutput(schema, rightColumns, options, ct);
            using var batchProbe = block.CreateBatchProbe(options, ct);
            foreach (var batch in JoinRunBatches(rightRun, ct))
            {
                using var owner = new BatchOwner(batch);
                QueryResources.Current.RecordArrowJoinSpill(0, batch.Length);
                for (int buildRow = 0; buildRow < batch.Length; buildRow++)
                {
                    if ((buildRow & 1023) == 0) ct.ThrowIfCancellationRequested();
                    List<JoinRow>? matches;
                    if (batchProbe is not null)
                    {
                        if (buildRow == 0 || buildRow == batchProbe.End)
                        {
                            batchProbe.Read(batch, rightKeys[0], buildRow);
                            if (batchProbe.AllMisses) { buildRow = batchProbe.End - 1; continue; }
                        }
                        batchProbe.TryGetValue(buildRow, out matches);
                    }
                    else
                    {
                        var key = GroupKey.Read(batch, buildRow, rightKeys);
                        matches = key.HasNull ? null : block.Find(key);
                    }
                    if (matches is null) continue;
                    if (existence && matches[0].Matched) continue;
                    foreach (var row in matches)
                    {
                        ct.ThrowIfCancellationRequested();
                        row.Matched = true;
                        if (!existence && selected.Append(owner, buildRow, row) is { } ready) yield return ready;
                    }
                }
                // Disk frames belong to this iteration. Gather all selections
                // before advancing the reader, including contiguous output.
                if (selected.Drain(owner) is { } last) yield return last;
            }
            if (keepUnmatched || existence)
            {
                foreach (var row in block.Rows)
                    if (row.Matched == (mode == JoinMode.Semi) && output.Append(row.Values, null) is { } batch)
                        yield return batch;
            }
            // A later block may emit through the Arrow output buffer first.
            // Flush unmatched rows now to retain the existing replay order.
            if (output.Drain() is { } tail) yield return tail;
        }

        IEnumerable<JoinRow> RunRows(SortRun? run, int[] keys)
        {
            if (run is null) yield break;
            using var memory = QueryResources.Current.MemoryAccount("Join partition reader");
            using var cursor = new SortCursor(run, memory);
            while (true)
            {
                cursor.Load(ct);
                if (cursor.Batch is not { } batch) yield break;
                foreach (var row in BatchRows(batch, keys)) yield return row;
            }
        }

        IEnumerable<JoinRow> BatchRows(RecordBatch batch, int[] keys)
        {
            for (int i = 0; i < batch.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                yield return Capture(new RowRef(batch, i), GroupKey.Read(batch, i, keys));
            }
        }
    }

    private sealed class JoinIndex : IDisposable
    {
        private readonly ResourceAccount memory = QueryResources.Current.MemoryAccount("Join hash block");
        private Dictionary<GroupKey, List<JoinRow>> buckets = [];
        private Dictionary<int, List<JoinRow>>? integers;
        private Dictionary<long, List<JoinRow>>? longs;

        internal JoinIndex(IArrowType? primitiveType = null)
        {
            if (primitiveType is Int32Type) integers = [];
            else if (primitiveType is Int64Type) longs = [];
        }

        internal int Count { get; private set; }
        internal long AvailableBytes => memory.AvailableBytes;
        internal long HeldBytes => memory.HeldBytes;
        internal IEnumerable<JoinRow> Rows => (integers?.Values as IEnumerable<List<JoinRow>> ??
            longs?.Values as IEnumerable<List<JoinRow>> ?? buckets.Values).SelectMany(rows => rows);

        internal void Add(JoinRow row, bool ownsRow)
        {
            memory.Reserve((ownsRow ? row.Bytes : 0) + 16);
            List<JoinRow>? bucket = Find(row.Key);
            if (bucket is null)
            {
                memory.Reserve(176);
                bucket = [];
                if (integers is not null) integers.Add((int)row.Key[0]!, bucket);
                else if (longs is not null) longs.Add((long)row.Key[0]!, bucket);
                else buckets.Add(row.Key, bucket);
            }
            bucket.Add(row);
            Count++;
        }

        internal List<JoinRow>? Find(GroupKey key) => integers is not null
            ? integers.GetValueOrDefault((int)key[0]!) : longs is not null
            ? longs.GetValueOrDefault((long)key[0]!) : buckets.GetValueOrDefault(key);

        internal JoinBatchProbe<List<JoinRow>>? CreateBatchProbe(EngineOptions options, CancellationToken ct) =>
            integers is not null ? CreateBatchJoinProbe(integers, options, ct) :
            longs is not null ? CreateBatchJoinProbe(longs, options, ct) : null;
        internal void Clear()
        {
            buckets = [];
            if (integers is not null) integers = [];
            if (longs is not null) longs = [];
            Count = 0;
            memory.Release(memory.HeldBytes);
        }

        public void Dispose() => memory.Dispose();
    }

    private sealed class JoinOutput(Schema schema, int[] rightColumns, EngineOptions options, CancellationToken token)
        : IDisposable
    {
        private readonly ResourceAccount memory = QueryResources.Current.MemoryAccount("Join output buffer");
        private List<object?[]> rows = [];

        internal RecordBatch? Append(object?[] left, object?[]? right)
        {
            token.ThrowIfCancellationRequested();
            long bytes = RetainedSize.ReferenceArray(schema.FieldsList.Count) + 16;
            foreach (var value in left) bytes += RetainedSize.Scalar(value);
            if (right is not null)
                foreach (int col in rightColumns) bytes += RetainedSize.Scalar(right[col]);
            long target = Math.Clamp((memory.HeldBytes + memory.AvailableBytes) / 8, 1, 1024 * 1024);
            RecordBatch? ready = null;
            if (rows.Count != 0 && (rows.Count >= options.BatchSize || bytes > target - memory.HeldBytes))
                ready = Drain();
            try
            {
                memory.Reserve(bytes);
                var values = new object?[schema.FieldsList.Count];
                left.CopyTo(values, 0);
                if (right is not null)
                    for (int i = 0; i < rightColumns.Length; i++) values[left.Length + i] = right[rightColumns[i]];
                rows.Add(values);
                return ready;
            }
            catch { ready?.Dispose(); throw; }
        }

        internal RecordBatch? Drain()
        {
            if (rows.Count == 0) return null;
            token.ThrowIfCancellationRequested();
            memory.Reserve(256 + 192L * schema.FieldsList.Count + FrameRowBytes(memory.HeldBytes));
            var batch = BuildBatch(schema, rows.Count, (col, row) => rows[row][col]);
            rows = [];
            memory.Release(memory.HeldBytes);
            return batch;
        }

        public void Dispose() => memory.Dispose();
    }
}
