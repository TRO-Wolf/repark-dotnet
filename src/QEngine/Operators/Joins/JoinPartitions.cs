using System.Runtime.InteropServices;
using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    private sealed class JoinRow(GroupKey key, object?[] values, long bytes)
    {
        internal GroupKey Key { get; } = key;
        internal object?[] Values { get; } = values;
        internal long Bytes { get; } = bytes;
        internal bool Matched { get; set; }
    }

    private const int ReplayEntryBytes = 192;

    private static long JoinRowBytes(long rowBytes, long keyBytes) => checked(rowBytes + keyBytes + 96);

    private static JoinRow Capture(RowRef row, GroupKey key)
    {
        long bytes = JoinRowBytes(RetainedSize.Row(row.Batch, row.Index), key.PayloadBytes);
        return new JoinRow(key, CopyRow(row, bytes).Values, bytes);
    }

    // Both layouts have a fixed descriptor bound independent of input size.
    // Skewed partitions use block replay, which also handles one indivisible key.
    private sealed partial class JoinPartitions : IDisposable
    {
        private readonly JoinPartitionLayout layout;
        private int Count => layout.Count;
        private readonly Schema schema;
        private readonly EngineOptions options;
        private readonly ResourceAccount memory;
        private readonly SpillWorkspace files;
        private readonly bool createFilter;
        private bool filterAttempted;
        private readonly List<JoinRow>[] pending;
        private readonly SpillWorkspace.RunWriter?[] writers;
        private FixedPartitionBuffers? fixedBuffers;
        private bool fixedChecked;
        private List<int>?[]? reusableSelections;
        private long[]? reusableFrames;
        private ResourceAccount? selectionMemory;
        internal readonly SortRun?[] Runs;
        internal readonly long[] EstimatedBytes;
        internal readonly long[] RowCounts;
        private int retained;
        internal bool Spilled { get; private set; }
        internal JoinRuntimeFilter? Filter { get; private set; }
        internal IEnumerable<JoinRow> InMemoryRows => pending.SelectMany(p => p);

        internal JoinPartitions(Schema schema, EngineOptions options, JoinPartitionLayout layout,
            bool forceSpill, bool createFilter = false)
        {
            this.layout = layout;
            pending = Enumerable.Range(0, Count).Select(_ => new List<JoinRow>()).ToArray();
            writers = new SpillWorkspace.RunWriter?[Count];
            Runs = new SortRun?[Count];
            EstimatedBytes = new long[Count];
            RowCounts = new long[Count];
            this.schema = schema;
            this.options = options;
            Spilled = forceSpill;
            this.createFilter = createFilter;
            memory = QueryResources.Current.MemoryAccount("Join partition buffers");
            files = new SpillWorkspace(options.SpillDirectory!, schema, QueryResources.Current, "join");
        }

        internal void Stage(Relation input, int[] keys, bool keepNulls, CancellationToken ct,
            JoinRuntimeFilter? probeFilter = null, long spillPrefixRows = 0)
        {
            if (spillPrefixRows > 0)
            {
                // The filter must see the very first key written by StageArrow.
                Spilled = true;
                StartFilter(Math.Min(spillPrefixRows, options.MaxStateRows), ct);
            }
            foreach (var batch in input.Read(ct))
            {
                using (batch)
                {
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                        if (Spilled && options.ArrowJoinSpill)
                        {
                            StageArrow(batch, row, keys, keepNulls, probeFilter, ct);
                            break;
                        }
                        var key = GroupKey.Read(batch, row, keys);
                        // Preserving joins must retain definite misses as well.
                        if (!keepNulls && probeFilter is not null && !probeFilter.MayContain(key)) continue;
                        if (key.HasNull && !keepNulls) continue;
                        long bytes = JoinRowBytes(RetainedSize.Row(batch, row), key.PayloadBytes);
                        long capacity = (memory.HeldBytes + memory.AvailableBytes) / 5;
                        if (retained != 0 && (retained == options.MaxStateRows || bytes > capacity - memory.HeldBytes))
                        {
                            Spilled = true;
                            Flush(ct);
                            if (options.ArrowJoinSpill)
                            {
                                StageArrow(batch, row, keys, keepNulls, probeFilter, ct, firstAccepted: true);
                                break;
                            }
                        }
                        memory.Reserve(bytes);
                        int partition = layout.Partition(key.GetHashCode());
                        pending[partition].Add(new JoinRow(key, CopyRow(new RowRef(batch, row), bytes).Values, bytes));
                        Filter?.Add(key);
                        RowCounts[partition]++;
                        EstimatedBytes[partition] = checked(EstimatedBytes[partition] + bytes + ReplayEntryBytes);
                        retained++;
                    }
                }
            }
            if (!Spilled) return;
            if (retained != 0) Flush(ct);
            else StartFilter(0, ct);
            CompleteRuns(ct);
        }

        internal void CompleteRuns(CancellationToken ct)
        {
            if (fixedBuffers is { } buffers)
            {
                fixedBuffers = null;
                try { buffers.FlushAll(writers, files, ct); }
                finally { buffers.Dispose(); }
            }
            ReleaseReusableSelections();
            for (int i = 0; i < Count; i++)
            {
                if (writers[i] is not { } writer) continue;
                Runs[i] = writer.Complete();
                writer.Dispose();
                writers[i] = null;
            }
        }

        private void ReleaseReusableSelections()
        {
            reusableSelections = null;
            reusableFrames = null;
            var account = selectionMemory;
            selectionMemory = null;
            account?.Dispose();
        }

        // Once spilling is inevitable, keep payloads in Arrow. Fixed-width schemas
        // stage across batches into bounded reusable buffers; general schemas reuse
        // partition selections and own one gathered IPC page at a time.
        private void StageArrow(RecordBatch batch, int first, int[] keys, bool keepNulls,
            JoinRuntimeFilter? probeFilter, CancellationToken ct, bool firstAccepted = false)
        {
            if (!fixedChecked)
            {
                fixedChecked = true;
                fixedBuffers = FixedPartitionBuffers.TryCreate(schema, keys, Count, options,
                    memory.HeldBytes + memory.AvailableBytes);
            }
            if (fixedBuffers is { } buffers)
            {
                buffers.StageBatch(batch, first, keys, keepNulls, probeFilter, Filter, layout,
                    writers, files, RowCounts, EstimatedBytes, ct, firstAccepted);
                return;
            }

            long pageTarget = Math.Clamp((memory.HeldBytes + memory.AvailableBytes) / 16, 1, 1024 * 1024);
            long header = 256L + 192L * schema.FieldsList.Count;
            var keyReader = new PartitionKeyReader(batch, keys);
            bool hasSizer = false;
            RetainedSize.RowSizer sizer = default;
            int staged = 0;
            if (reusableSelections is null)
            {
                var account = QueryResources.Current.MemoryAccount("Join partition selections");
                try
                {
                    account.Reserve(128L + 16L * Count);
                    selectionMemory = account;
                    reusableSelections = new List<int>?[Count];
                    reusableFrames = new long[Count];
                    account = null;
                }
                finally { account?.Dispose(); }
            }
            var selections = reusableSelections;
            var frames = reusableFrames!;
            var selAccount = selectionMemory!;
            try
            {
                for (int row = first; row < batch.Length; row++)
                {
                    if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                    var key = keyReader.Read(row);
                    if (!(firstAccepted && row == first) && !keepNulls && probeFilter is not null &&
                        !probeFilter.MayContainHash(key.Hash, key.HasNull)) continue;
                    if (key.HasNull && !keepNulls) continue;
                    if (!hasSizer)
                    {
                        sizer = RetainedSize.RowSizer.Create(batch);
                        hasSizer = true;
                    }
                    long bytes = JoinRowBytes(sizer.Row(batch, row), key.PayloadBytes);
                    long delta = FrameRowBytes(bytes);
                    int partition = layout.Partition(key.Hash);
                    var rows = selections[partition];
                    if (rows is { Count: > 0 } && (rows.Count == options.BatchSize ||
                        delta > pageTarget - frames[partition]))
                        WritePage(partition);
                    rows = selections[partition] ??= [];
                    if (rows.Count == rows.Capacity)
                    {
                        int capacity = (int)Math.Min(options.BatchSize, Math.Max(4, rows.Capacity * 2L));
                        long growth = 4L * (capacity - rows.Capacity) + (rows.Capacity == 0 ? 64 : 0);
                        selAccount.Reserve(growth);
                        rows.Capacity = capacity;
                    }
                    rows.Add(row);
                    frames[partition] = checked((frames[partition] == 0 ? header : frames[partition]) + delta);
                    if (!key.HasNull) Filter?.AddHash(key.Hash);
                    RowCounts[partition]++;
                    EstimatedBytes[partition] = checked(EstimatedBytes[partition] + bytes + ReplayEntryBytes);
                    staged++;
                }
                for (int partition = 0; partition < Count; partition++) WritePage(partition);
            }
            finally
            {
                for (int partition = 0; partition < Count; partition++)
                {
                    selections[partition]?.Clear();
                    frames[partition] = 0;
                }
                // Include rows staged before a cancelled or quota-limited page write.
                QueryResources.Current.RecordArrowJoinSpill(staged, 0, keyReader.IsInteger ? staged : 0);
            }

            void WritePage(int partition)
            {
                if (selections[partition] is not { Count: > 0 } rows) return;
                ct.ThrowIfCancellationRequested();
                long bytes = frames[partition];
                memory.Reserve(bytes);
                try
                {
                    using var page = BatchViews.Build(schema, rows.Count,
                        column => ArrowValues.Gather(batch.Column(column), CollectionsMarshal.AsSpan(rows), ct));
                    (writers[partition] ??= files.BeginRun()).Append(new SortPage(page, bytes));
                }
                finally { memory.Release(bytes); }
                rows.Clear();
                frames[partition] = 0;
            }
        }

        private void StartFilter(long rows, CancellationToken ct)
        {
            if (createFilter && !filterAttempted)
            {
                filterAttempted = true;
                Filter = JoinRuntimeFilter.TryCreate(options, rows);
                if (Filter is { } filter)
                {
                    int seeded = 0;
                    foreach (var row in InMemoryRows)
                    {
                        if ((seeded++ & 1023) == 0) ct.ThrowIfCancellationRequested();
                        filter.Add(row.Key);
                    }
                }
            }
        }

        private void Flush(CancellationToken ct)
        {
            StartFilter(retained, ct);
            long pageTarget = Math.Clamp((memory.HeldBytes + memory.AvailableBytes) / 16, 1, 1024 * 1024);
            long header = 256L + 192L * schema.FieldsList.Count;
            for (int i = 0; i < Count; i++)
            {
                var rows = pending[i];
                for (int start = 0; start < rows.Count;)
                {
                    ct.ThrowIfCancellationRequested();
                    int end = start;
                    long bytes = header;
                    while (end < rows.Count && end - start < options.BatchSize)
                    {
                        long delta = FrameRowBytes(rows[end].Bytes);
                        if (end != start && delta > pageTarget - bytes) break;
                        bytes = checked(bytes + delta);
                        end++;
                    }
                    memory.Reserve(bytes);
                    try
                    {
                        using var batch = BuildBatch(schema, end - start, (col, row) => rows[start + row].Values[col]);
                        (writers[i] ??= files.BeginRun()).Append(new SortPage(batch, bytes));
                    }
                    finally { memory.Release(bytes); }
                    start = end;
                }
                pending[i] = [];
            }
            memory.Release(memory.HeldBytes);
            retained = 0;
        }

        internal void Delete(int partition)
        {
            if (Runs[partition] is not { } run) return;
            files.Delete(run);
            Runs[partition] = null;
        }

        internal void ReleaseFilter()
        {
            var filter = Filter;
            Filter = null;
            filter?.Dispose();
        }

        public void Dispose()
        {
            try
            {
                var buffers = fixedBuffers;
                fixedBuffers = null;
                buffers?.Dispose();
                ReleaseReusableSelections();
                foreach (var writer in writers) writer?.Dispose();
            }
            finally
            {
                try { files.Dispose(); }
                finally
                {
                    try { ReleaseFilter(); }
                    finally { memory.Dispose(); }
                }
            }
        }
    }
}
