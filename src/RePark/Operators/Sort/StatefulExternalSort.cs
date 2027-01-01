using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;

namespace RePark;

internal static partial class RelationalOps
{
    private readonly record struct SpillRow(object?[] Values, long Bytes, long RunPosition);

    internal static Relation SpillingTopK(JsonElement sort, Func<JsonElement, Relation> bind, long k,
        EngineOptions options)
    {
        var input = bind(sort.GetProperty("input"));
        var keys = SortKeys(sort, input.Schema);
        return new Relation(input.Schema, ct => ExternalSort(input, keys, options, ct, k));
    }

    private static IEnumerable<RecordBatch> ExternalSort(Relation input, SortKey[] keys, EngineOptions options,
        CancellationToken ct, long limit = long.MaxValue, SortRun? prefix = null, int[]? sharedKeys = null)
        => SortSegments(input, keys, options, ct, limit, prefix, sharedKeys, borrowRows: false)
            .Select(segment => segment.Batch!);

    // A reducer can borrow the one complete sorted buffer until it advances
    // or disposes the iterator. Spilled input always uses owned Arrow batches.
    private readonly record struct SortSegment(RecordBatch? Batch, List<SpillRow>? Rows);

    private static IEnumerable<SortSegment> SortSegments(Relation input, SortKey[] keys, EngineOptions options,
        CancellationToken ct, long limit, SortRun? prefix, int[]? sharedKeys, bool borrowRows)
    {
        ct.ThrowIfCancellationRequested();
        foreach (var key in keys)
            if (!ArrowValues.IsKeySupported(input.Schema[key.Column].DataType))
                throw new NotSupportedException("List/map key operations are not supported.");
        if (limit == 0)
            yield break;
        // A top-k reduction may reorder or discard the preceding row.
        if (limit != long.MaxValue) sharedKeys = null;
        var resources = QueryResources.Current;
        using var memory = resources.MemoryAccount("External sort");
        using var files = new SpillWorkspace(options.SpillDirectory!, input.Schema, resources);
        long pageTarget = 1;
        long pageHeader = 256L + 192L * input.Schema.FieldsList.Count;
        var rows = new List<SpillRow>();
        long rowBytes = 0;
        long nextPosition = 0;

        // After reducing a buffer to k rows, its last row bounds every later
        // winner until this run is flushed. Wait for at least two candidates
        // per place and sort buffers of at least 128 rows for small limits.
        int reduceAt = limit <= options.MaxStateRows / 2 ? Math.Max(128, (int)limit * 2) : -1;
        bool bounded = false;

        // Binary carries keep one run per level, bounding live descriptors and
        // open readers even when billions of tiny input runs are produced.
        var levels = new List<SortRun?>();
        foreach (var batch in input.Read(ct))
        {
            using (batch)
            {
                // An upstream join or grouping may hold new state while yielding
                // this batch. Re-evaluate the share available to the sorter.
                long available = memory.AvailableBytes + rowBytes;
                long runTarget = Math.Max(1, available / 3);
                pageTarget = Math.Clamp(available / 12, 1, 1024 * 1024);
                int runEnd = 0;
                for (int i = 0; i < batch.Length; i++)
                {
                    if ((i & 1023) == 0)
                        ct.ThrowIfCancellationRequested();
                    if (rows.Count == reduceAt)
                    {
                        SortBuffer();
                        bounded = true;
                    }
                    // The retained row is earlier, so it wins equal-key ties.
                    var current = new RowRef(batch, i);
                    if (bounded && CompareTopKRow(current, rows[(int)limit - 1].Values, keys) >= 0)
                        continue;
                    long bytes = checked(RetainedSize.Row(batch, i) + 48); // SpillRow and list capacity slack
                    bool Full() => rows.Count > 0 && (rows.Count >= options.MaxStateRows || bytes > runTarget - rowBytes);
                    if (Full())
                    {
                        // For small k recycle the buffer without producing a disk run.
                        if (limit <= rows.Count / 2)
                            SortBuffer();
                        if (Full())
                            FlushRun();
                    }
                    memory.Reserve(bytes);
                    rowBytes += bytes;
                    long position = checked(nextPosition++);
                    if (sharedKeys is not null && i < runEnd && rows.Count > 0)
                    {
                        // Only immutable, byte-equal key cells can be shared.
                        // The prior row must still be in this unsorted buffer.
                        // Keep each payload, ordinal and full row charge.
                        var values = new object?[batch.ColumnCount];
                        System.Array.Copy(rows[^1].Values, values, sharedKeys.Length);
                        for (int col = sharedKeys.Length; col < values.Length; col++)
                            values[col] = current.Get(col);
                        rows.Add(new SpillRow(values, bytes, position));
                    }
                    else
                    {
                        if (sharedKeys is not null) runEnd = CompositeRunEnd(batch, sharedKeys, i);
                        rows.Add(CopyRow(current, bytes, position));
                    }
                }
            }
        }

        if (levels.Count == 0 && prefix is null)
        {
            SortBuffer();
            if (borrowRows && rows.Count > 0)
            {
                yield return new(null, rows);
                yield break;
            }
            foreach (var page in BufferPages())
                yield return new(page.Batch, null);
            yield break;
        }

        // Merge the last pair directly to the consumer. A complete sorted result
        // does not need to occupy a second copy of the final output on disk.
        var levelsInUse = levels.OfType<SortRun>().ToArray();
        var final = WriteBuffer();
        // Each higher occupied level predates the lower levels and the final
        // buffer. Merge older runs on the left to preserve encounter order on ties.
        // An optional verified prefix is older than every suffix run. Its
        // workspace belongs to the caller, so use it only in the final merge.
        int carries = levelsInUse.Length - (prefix is null ? 1 : 0);
        for (int i = 0; i < carries; i++)
            final = MergeFiles(levelsInUse[i], final);
        foreach (var page in Merge(prefix ?? levelsInUse[^1], final))
            yield return new(page.Batch, null);

        void SortBuffer()
        {
            ct.ThrowIfCancellationRequested();
            int comparisons = 0;
            try
            {
                int Compare(SpillRow a, SpillRow b)
                {
                    if ((++comparisons & 2047) == 0)
                        ct.ThrowIfCancellationRequested();
                    foreach (var key in keys)
                    {
                        int order = CompareSortValues(a.Values[key.Column], b.Values[key.Column], key);
                        if (order != 0) return order;
                    }
                    // List.Sort itself is unstable. Preserve order inside each full
                    // run so downstream per-group floating sums see the input sequence.
                    return a.RunPosition.CompareTo(b.RunPosition);
                }

                // Check the actual buffer, including batch boundaries and any
                // survivors of an earlier top-k reduction. A late inversion
                // must sort the entire run before anything is emitted.
                bool ordered = rows.Count >= 64;
                for (int i = 1; ordered && i < rows.Count; i++)
                    ordered = Compare(rows[i - 1], rows[i]) <= 0;
                if (ordered) resources.RecordPresortedRun(rows.Count);
                else rows.Sort(Compare);
            }
            catch (InvalidOperationException ex) when (ex.InnerException is OperationCanceledException)
            {
                throw new OperationCanceledException(ct);
            }
            if (limit < rows.Count)
            {
                int keep = (int)limit;
                long discarded = 0;
                for (int i = keep; i < rows.Count; i++)
                    discarded += rows[i].Bytes;
                rows.RemoveRange(keep, rows.Count - keep);
                rows.TrimExcess();
                memory.Release(discarded);
                rowBytes -= discarded;
            }
        }

        IEnumerable<SortPage> BufferPages()
        {
            for (int start = 0; start < rows.Count;)
            {
                ct.ThrowIfCancellationRequested();
                int end = start;
                long size = pageHeader;
                while (end < rows.Count && end - start < options.BatchSize)
                {
                    long next = FrameRowBytes(rows[end].Bytes);
                    if (end > start && next > pageTarget - size)
                        break;
                    size = checked(size + next);
                    end++;
                }
                memory.Reserve(size);
                try
                {
                    var batch = BuildBatch(input.Schema, end - start, (c, r) => rows[start + r].Values[c]);
                    yield return new SortPage(batch, size);
                }
                finally { memory.Release(size); }
                start = end;
            }
        }

        SortRun WriteBuffer()
        {
            SortBuffer();
            var run = files.Write(BufferPages(), ct);
            rows = [];
            bounded = false;
            memory.Release(rowBytes);
            rowBytes = 0;
            return run;
        }

        void FlushRun()
        {
            var next = WriteBuffer();
            for (int level = 0; ; level++)
            {
                if (level == levels.Count)
                    levels.Add(null);
                if (levels[level] is not { } prior)
                {
                    levels[level] = next;
                    return;
                }
                next = MergeFiles(prior, next);
                levels[level] = null;
            }
        }

        SortRun MergeFiles(SortRun left, SortRun right)
        {
            var merged = files.Write(Merge(left, right), ct);
            files.Delete(left);
            files.Delete(right);
            return merged;
        }

        IEnumerable<SortPage> Merge(SortRun left, SortRun right)
        {
            using var a = new SortCursor(left, memory);
            using var b = new SortCursor(right, memory);
            a.Load(ct);
            b.Load(ct);
            var output = new List<SpillRow>();
            long frameBytes = pageHeader;
            long heldOutput = 0;
            long selected = 0;
            while (selected < limit && (a.Batch is not null || b.Batch is not null))
            {
                ct.ThrowIfCancellationRequested();
                var cursor = b.Batch is null || (a.Batch is not null && CompareRows(a.Current, b.Current, keys) <= 0)
                    ? a : b;
                long size = checked(RetainedSize.Row(cursor.Batch!, cursor.Index) + 48);
                long encoded = FrameRowBytes(size);
                if (output.Count > 0 && encoded > pageTarget - frameBytes)
                {
                    foreach (var page in Emit())
                        yield return page;
                }

                memory.Reserve(size);
                output.Add(CopyRow(cursor.Current, size));
                frameBytes += encoded;
                heldOutput += size;
                selected++;
                cursor.Index++;
                bool refill = cursor.Index == cursor.Batch!.Length;
                if (output.Count == options.BatchSize || frameBytes >= pageTarget)
                {
                    foreach (var page in Emit())
                        yield return page;
                }
                if (refill && selected < limit)
                    cursor.Load(ct);
            }

            if (output.Count > 0)
            {
                foreach (var page in Emit())
                    yield return page;
            }

            IEnumerable<SortPage> Emit()
            {
                memory.Reserve(frameBytes);
                try
                {
                    var result = BuildBatch(input.Schema, output.Count, (c, r) => output[r].Values[c]);
                    yield return new SortPage(result, frameBytes);
                }
                finally
                {
                    memory.Release(frameBytes + heldOutput);
                    heldOutput = 0;
                    frameBytes = pageHeader;
                    output.Clear();
                }
            }
        }
    }

    // UTF-8 can require three bytes per UTF-16 code unit. Reserve conservatively
    // for the IPC representation, including offsets, validity and padded buffers.
    private static long FrameRowBytes(long managedBytes) => checked(2 * managedBytes);

    private static SpillRow CopyRow(RowRef row, long bytes, long runPosition = 0)
    {
        var values = new object?[row.Batch.ColumnCount];
        for (int col = 0; col < values.Length; col++)
            values[col] = row.Get(col);
        return new SpillRow(values, bytes, runPosition);
    }

    // Opt in only when the run's frame reservation covers the pool's
    // rounded capacity. The IPC reader transfers ownership to each batch.
    private static ArrowStreamReader OpenRun(SortRun run, bool poolFrames = false)
    {
        var file = new FileStream(run.Path, FileMode.Open, FileAccess.Read, FileShare.Read, 32768, FileOptions.SequentialScan);
        try { return poolFrames ? new(file, PooledArrowAllocator.Shared) : new(file); }
        catch { file.Dispose(); throw; }
    }

    private sealed class SortCursor : IDisposable
    {
        private readonly ResourceAccount account;
        private readonly long reserved;
        private readonly ArrowStreamReader reader;
        internal RecordBatch? Batch { get; private set; }
        internal int Index { get; set; }
        internal RowRef Current => new(Batch!, Index);

        internal SortCursor(SortRun run, ResourceAccount account, bool poolFrames = false)
        {
            this.account = account;
            reserved = run.MaxFrameBytes;
            account.Reserve(reserved);
            try { reader = OpenRun(run, poolFrames); }
            catch { account.Release(reserved); throw; }
        }

        internal void Load(CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            var previous = Batch;
            Batch = null;
            previous?.Dispose();
            Batch = reader.ReadNextRecordBatch();
            Index = 0;
        }

        public void Dispose()
        {
            try { Batch?.Dispose(); reader.Dispose(); }
            finally { account.Release(reserved); }
        }
    }
}
