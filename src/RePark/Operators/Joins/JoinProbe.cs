using System.Numerics;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // Staging owns the build rows. Keep the probe in Arrow until a row has
    // actually been selected, including when spilling was enabled but unneeded.
    private static IEnumerable<RecordBatch> ProbeResidentJoin(Relation left, int[] keys,
        IEnumerable<JoinRow> buildRows, int[] rightColumns, Schema schema, JoinMode mode,
        EngineOptions options, CancellationToken ct)
    {
        if (keys.Length == 1 && left.Schema[keys[0]].DataType is Int32Type)
            return Probe<int>(null, static row => (int)row.Key[0]!);
        if (keys.Length == 1 && left.Schema[keys[0]].DataType is Int64Type)
            return Probe<long>(null, static row => (long)row.Key[0]!);
        return Probe<GroupKey>(static (batch, row, columns) =>
        {
            var key = GroupKey.Read(batch, row, columns);
            return key.HasNull ? null : key;
        }, static row => row.Key);

        IEnumerable<RecordBatch> Probe<TKey>(Func<RecordBatch, int, int[], TKey?>? readKey,
            Func<JoinRow, TKey> buildKey) where TKey : struct, IEquatable<TKey>
        {
            using var memory = QueryResources.Current.MemoryAccount("Join hash block");
            var buckets = new Dictionary<TKey, List<JoinRow>>();
            foreach (var row in buildRows)
            {
                ct.ThrowIfCancellationRequested();
                memory.Reserve(16);
                var key = buildKey(row);
                if (!buckets.TryGetValue(key, out var bucket))
                {
                    memory.Reserve(176);
                    buckets.Add(key, bucket = []);
                }
                bucket.Add(row);
            }

            bool existence = mode is JoinMode.Semi or JoinMode.Anti;
            using var batchProbe = mode == JoinMode.Inner && readKey is null
                ? CreateBatchJoinProbe(buckets, options, ct, requireAccelerated: true) : null;
            using var filter = ActivateChainFilter(left.ChainFilter, buckets, batchProbe);
            using var output = new JoinProbeOutput(schema, rightColumns, options, ct);
            foreach (var batch in left.Read(ct))
            {
                using var owner = new BatchOwner(batch);
                var activeProbe = batchProbe?.CanRead(batch) == true ? batchProbe : null;
                var reader = new JoinKeyBatch<TKey>(batch, keys, readKey);
                for (int row = 0; row < batch.Length; row++)
                {
                    if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                    List<JoinRow>? matches = null;
                    if (activeProbe is not null)
                    {
                        if (row == 0 || row == activeProbe.End)
                        {
                            activeProbe.Read(batch, keys[0], row);
                            if (activeProbe.AllMisses) { row = activeProbe.End - 1; continue; }
                        }
                        activeProbe.TryGetNextValue(ref row, out matches);
                    }
                    else if (reader.TryRead(row, out var key)) buckets.TryGetValue(key, out matches);
                    if (existence)
                    {
                        if ((matches is not null) == (mode == JoinMode.Semi) &&
                            output.Append(owner, row, null) is { } selected) yield return selected;
                    }
                    else if (matches is not null)
                    {
                        foreach (var match in matches)
                            if (output.Append(owner, row, match) is { } selected) yield return selected;
                    }
                    else if (mode == JoinMode.Left && output.Append(owner, row, null) is { } selected)
                        yield return selected;
                }
                // Row positions belong to this batch; never retain them across
                // reader advances or leave a cursor-owned batch in the buffer.
                if (output.Drain(owner) is { } last) yield return last;
            }
        }
    }

    private static IEnumerable<RecordBatch> ProbeSpilledJoin(SortRun run, int[] keys, JoinIndex index,
        int[] rightColumns, Schema schema, JoinMode mode, EngineOptions options, CancellationToken ct)
    {
        bool existence = mode is JoinMode.Semi or JoinMode.Anti;
        using var output = new JoinProbeOutput(schema, rightColumns, options, ct, shareProbe: false);
        using var batchProbe = index.CreateBatchProbe(options, ct);
        foreach (var batch in JoinRunBatches(run, ct))
        {
            using var owner = new BatchOwner(batch);
            QueryResources.Current.RecordArrowJoinSpill(0, batch.Length);
            for (int row = 0; row < batch.Length; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                List<JoinRow>? matches;
                if (batchProbe is not null)
                {
                    if (row == 0 || row == batchProbe.End)
                    {
                        batchProbe.Read(batch, keys[0], row);
                        if (batchProbe.AllMisses && mode == JoinMode.Inner) { row = batchProbe.End - 1; continue; }
                    }
                    if (mode == JoinMode.Inner)
                    {
                        batchProbe.TryGetNextValue(ref row, out matches);
                    }
                    else batchProbe.TryGetValue(row, out matches);
                }
                else
                {
                    var key = GroupKey.Read(batch, row, keys);
                    matches = key.HasNull ? null : index.Find(key);
                }
                if (existence)
                {
                    if ((matches is not null) == (mode == JoinMode.Semi) &&
                        output.Append(owner, row, null) is { } selected) yield return selected;
                }
                else if (matches is not null)
                {
                    foreach (var match in matches)
                        if (output.Append(owner, row, match) is { } selected) yield return selected;
                }
                else if (mode == JoinMode.Left && output.Append(owner, row, null) is { } selected)
                    yield return selected;
            }
            if (output.Drain(owner) is { } last) yield return last;
        }
    }

    // This reader transfers each batch to the immediate consumer. Its frame
    // reservation remains live through that consumer's yield points; outputs
    // gather their values so they never pin unaccounted cursor-owned memory.
    private static IEnumerable<RecordBatch> JoinRunBatches(SortRun? run, CancellationToken ct)
    {
        if (run is null) yield break;
        using var memory = QueryResources.Current.MemoryAccount("Join Arrow partition reader");
        memory.Reserve(run.MaxFrameBytes);
        using var reader = OpenRun(run);
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            if (reader.ReadNextRecordBatch() is not { } batch) yield break;
            yield return batch;
        }
    }

    private sealed class JoinProbeOutput(Schema schema, int[] rightColumns, EngineOptions options,
        CancellationToken token, bool shareProbe = true, IArrowArray? payload = null, bool arrowMatches = false) : IDisposable
    {
        private readonly ResourceAccount memory = QueryResources.Current.MemoryAccount("Join output buffer");
        private readonly long fixedPayloadBytes = payload is { NullCount: 0 }
            ? payload switch
            {
                Decimal128Array => 32,
                Int32Array or Int64Array or FloatArray or DoubleArray or BooleanArray
                    or Date32Array or Time64Array or TimestampArray => RetainedSize.BoxedPrimitiveBytes,
                _ => -1
            }
            : -1;
        private List<int> rows = [];
        private List<JoinRow?> matches = [];
        private readonly List<RowRef?>? references = arrowMatches ? [] : null;
        private readonly List<int>? payloadRows = payload is null ? null : [];
        private bool contiguous = true;
        private long selectionBytes;
        private bool hasProbeSizer;
        private RetainedSize.RowSizer probeSizer;

        internal RecordBatch? Append(BatchOwner owner, int row, JoinRow? match) =>
            AppendCore(owner, row, match, -1);

        internal RecordBatch? AppendIndexed(BatchOwner owner, int row, int payloadRow) =>
            AppendCore(owner, row, null, payloadRow);

        // One resolved block, one build row per key. Check every handle
        // before changing the selection so a miss can replay this same block.
        internal bool TryAppendComplete(RecordBatch batch, JoinBatchProbe<int> lookup)
        {
            int count = batch.Length;
            if (count is < 32 or > 256 || count > options.BatchSize || fixedPayloadBytes < 0 || rows.Count != 0) return false;
            Span<int> handles = stackalloc int[count];
            for (int i = 0; i < count; i++)
                if (!lookup.TryGetValue(i, out handles[i])) return false;

            // Use the same final capacity, row charges and frame target as
            // AppendCore. Leave split pages and tight budgets to that path.
            var sizer = RetainedSize.RowSizer.Create(batch);
            long bytes = count * (32 + 8L * rightColumns.Length + fixedPayloadBytes);
            long target = Math.Clamp((memory.HeldBytes + memory.AvailableBytes) / 8, 1, 1024 * 1024);
            for (int i = 0; i < count; i++)
            {
                bytes = checked(bytes + sizer.Row(batch, i));
                if (bytes > target - memory.HeldBytes) return false;
            }
            int capacity = Math.Min(options.BatchSize, (int)BitOperations.RoundUpToPowerOf2((uint)count));
            long growth = capacity > rows.Capacity ? SelectionGrowth(capacity) : 0;
            if (bytes + growth > target - memory.HeldBytes || !memory.TryReserve(bytes + growth)) return false;
            if (growth > 0)
            {
                rows.Capacity = payloadRows!.Capacity = capacity;
                selectionBytes += growth;
            }
            for (int i = 0; i < count; i++) rows.Add(i);
            payloadRows!.AddRange(handles);
            return true;
        }

        internal RecordBatch? AppendReference(BatchOwner owner, int row, RowRef? reference) =>
            AppendCore(owner, row, null, -1, reference);

        // A nullable Arrow reference stores a batch and two indices inline.
        // Include the probe index, alignment and both list headers.
        private long SelectionGrowth(int capacity) =>
            (references is null ? 12L : 32L) * (capacity - rows.Capacity) + (rows.Capacity == 0 ? 112 : 0);

        private RecordBatch? AppendCore(BatchOwner owner, int row, JoinRow? match, int payloadRow,
            RowRef? reference = null)
        {
            token.ThrowIfCancellationRequested();
            // Reserve before growing selection buffers or building Arrow output.
            // This retains the conservative spill-output estimate without
            // allocating a scalar row or boxing any probe payload.
            if (!hasProbeSizer)
            {
                probeSizer = RetainedSize.RowSizer.Create(owner.Batch);
                hasProbeSizer = true;
            }
            long bytes = probeSizer.Row(owner.Batch, row) + 32 + 8L * rightColumns.Length;
            if (match is not null)
                foreach (int column in rightColumns) bytes += RetainedSize.Scalar(match.Values[column]);
            if (payload is not null && payloadRow >= 0)
                bytes += fixedPayloadBytes >= 0 ? fixedPayloadBytes : RetainedSize.Value(payload, payloadRow);
            if (reference is { } source)
                foreach (int column in rightColumns) bytes += RetainedSize.Value(source.Batch.Column(column), source.Index, token);
            long target = Math.Clamp((memory.HeldBytes + memory.AvailableBytes) / 8, 1, 1024 * 1024);
            RecordBatch? ready = null;
            if (rows.Count != 0 && (rows.Count >= options.BatchSize || bytes > target - memory.HeldBytes))
                ready = Drain(owner);
            try
            {
                memory.Reserve(bytes);
                if (rows.Count == rows.Capacity)
                {
                    int capacity = (int)Math.Min(options.BatchSize, Math.Max(4, rows.Capacity * 2L));
                    long growth = SelectionGrowth(capacity);
                    memory.Reserve(growth);
                    rows.Capacity = capacity;
                    if (references is not null) references.Capacity = capacity;
                    else if (payloadRows is null) matches.Capacity = capacity;
                    else payloadRows.Capacity = capacity;
                    selectionBytes += growth;
                }
                if (contiguous && rows.Count != 0 && rows[^1] + 1 != row) contiguous = false;
                rows.Add(row);
                if (references is not null) references.Add(reference);
                else if (payloadRows is null) matches.Add(match);
                else payloadRows.Add(payloadRow);
                return ready;
            }
            catch { hasProbeSizer = false; ready?.Dispose(); throw; }
        }

        internal RecordBatch? Drain(BatchOwner owner)
        {
            if (rows.Count == 0) return null;
            token.ThrowIfCancellationRequested();
            long outputHeader = 256 + 192L * schema.FieldsList.Count;
            long frameBytes = outputHeader + FrameRowBytes(memory.HeldBytes);
            memory.Reserve(frameBytes);
            bool share = contiguous && shareProbe;
            if (share && payload is not null)
            {
                // Keep the complete parent chain within the current frame allowance,
                // leaving room for up to 16 payload bytes and validity per row.
                long outputBytes = outputHeader + 17L * rows.Count;
                share = new RetainedSize.BatchTracker().Add(owner.Batch) <= frameBytes - outputBytes;
            }
            int leftWidth = owner.Batch.ColumnCount;
            var batch = BatchViews.Build(schema, rows.Count, BuildColumn, share ? owner : null);
            // The next output reuses its selection capacity. Clear match
            // references before the input owner advances, and retain the
            // reservation for the live arrays until this output is disposed.
            rows.Clear();
            matches.Clear();
            references?.Clear();
            payloadRows?.Clear();
            contiguous = true;
            hasProbeSizer = false;
            memory.Release(memory.HeldBytes - selectionBytes);
            return batch;

            IArrowArray BuildColumn(int column)
            {
                if (column < leftWidth)
                {
                    var probeColumn = owner.Batch.Column(column);
                    if (share) return ArrowArrayFactory.SliceShared(probeColumn, rows[0], rows.Count);
                    // The IPC cursor owns the frame. Copy contiguous fixed-width
                    // values in bulk without retaining the cursor or its buffers.
                    if (contiguous && !shareProbe && rows.Count is >= 32 and <= 4096 && probeColumn.NullCount == 0 &&
                        IndexedPayloadWidth(owner.Batch.Schema, column) is > 0 and var width)
                    {
                        token.ThrowIfCancellationRequested();
                        int offset = checked((probeColumn.Offset + rows[0]) * width);
                        var data = probeColumn.Data.Buffers[1].Span.Slice(offset, rows.Count * width);
                        return ArrowArrayFactory.BuildArray(new ArrayData(probeColumn.Data.DataType, rows.Count, 0, 0,
                            [ArrowBuffer.Empty, new ArrowBuffer(data.ToArray())]));
                    }
                    return ArrowValues.Gather(probeColumn, CollectionsMarshal.AsSpan(rows), token);
                }
                if (payload is not null)
                    return ArrowValues.Gather(payload, CollectionsMarshal.AsSpan(payloadRows), token);
                int source = rightColumns[column - leftWidth];
                if (references is not null)
                    return GatherJoinBuild(schema[column].DataType, references, source, token);
                return ArrowValues.Build(schema[column].DataType, matches.Select(match => match?.Values[source]));
            }
        }

        public void Dispose() => memory.Dispose();
    }
}
