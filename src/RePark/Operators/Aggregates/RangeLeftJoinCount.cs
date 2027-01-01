using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // Verify every left key before reading the right stream. If a gap, null,
    // duplicate or stale estimate defeats the range, replay the exact prefix
    // without holding the input pages or reopening the source.
    private static IEnumerable<RecordBatch> RangeLeftJoinCount(LeftCountSource join, Metric[] metrics,
        Schema output, EngineOptions options, int width, CancellationToken ct)
    {
        using var source = join.Left.Read(ct).GetEnumerator();
        long first = 0;
        int length = 0;
        RecordBatch? pending = null;
        try
        {
            while (source.MoveNext())
            {
                pending = source.Current;
                ct.ThrowIfCancellationRequested();
                if (pending.Length > Math.Min(4L * width, int.MaxValue) - length || !Consecutive(pending.Column(0)))
                {
                    foreach (var batch in ReplayLeftCount(join, Replay, metrics, output, options, ct))
                        yield return batch;
                    yield break;
                }
                length += pending.Length;
                pending.Dispose();
                pending = null;
            }
        }
        finally { pending?.Dispose(); }

        // Only the first range has live counts during the scan. Each later
        // match writes one local Int32 slot, with no key or payload copy.
        var resources = QueryResources.Current;
        using var memory = resources.MemoryAccount("Left count ranges");
        int ranges = Math.Max(1, (int)((length + (long)width - 1) / width));
        int pageSize = Math.Min(width, 4096);
        long frame = 4096L + pageSize * sizeof(int);
        // Charge the count vector plus each writer, staging buffer and
        // independent Arrow page. Each spill reader reserves its own frame.
        memory.Reserve(256L + sizeof(long) * (long)Math.Min(width, length) +
            (ranges - 1) * (32768 + 2 * frame));
        var counts = new long[Math.Min(width, length)];
        var slots = new Schema([new Field("slot", Int32Type.Default, false)], null);
        using var files = new SpillWorkspace(options.SpillDirectory!, slots, resources, "left-count");
        var writers = new SpillWorkspace.RunWriter?[ranges];
        var buffers = new Int32Array.Builder?[ranges];
        var runs = new SortRun?[ranges];
        try
        {
            foreach (var batch in join.Right.Read(ct))
            {
                using (batch)
                {
                    var keys = batch.Column(join.RightKey);
                    var values = batch.Column(1 - join.RightKey);
                    bool nullable = values.NullCount != 0;
                    for (int i = 0; i < batch.Length; i++)
                    {
                        if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                        if (IntegerKey(keys, i) is not long key || nullable && values.IsNull(i)) continue;
                        ulong offset = unchecked((ulong)(key - first));
                        if (offset >= (uint)length) continue;
                        int slot = (int)offset;
                        if (slot < width)
                        {
                            counts[slot] = checked(counts[slot] + 1);
                            continue;
                        }
                        int range = slot / width;
                        var buffer = buffers[range] ??= new Int32Array.Builder();
                        buffer.Append(slot % width);
                        if (buffer.Length == pageSize) Flush(range, buffer);
                    }
                }
            }
            for (int i = 1; i < ranges; i++)
            {
                if (buffers[i] is { Length: > 0 } buffer) Flush(i, buffer);
                runs[i] = writers[i]?.Complete();
            }
        }
        finally
        {
            foreach (var writer in writers) writer?.Dispose();
        }

        for (int i = 0; i < ranges; i++)
        {
            int start = i * width;
            int size = Math.Min(width, length - start);
            if (i != 0)
            {
                System.Array.Clear(counts, 0, size);
                if (runs[i] is { } run)
                {
                    foreach (var batch in JoinRunBatches(run, ct))
                    {
                        using (batch)
                        {
                            var keys = (Int32Array)batch.Column(0);
                            for (int row = 0; row < keys.Length; row++)
                            {
                                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                                int slot = keys.Values[row];
                                if ((uint)slot >= (uint)size) throw new InvalidDataException("Invalid left count slot.");
                                counts[slot] = checked(counts[slot] + 1);
                            }
                        }
                    }
                    files.Delete(run);
                }
            }
            foreach (var batch in Pages(output, start, size, counts)) yield return batch;
        }

        bool Consecutive(IArrowArray keys)
        {
            if (keys.Length == 0) return true;
            if (keys.NullCount != 0) return false;
            if (length == 0) first = IntegerKey(keys, 0)!.Value;
            if (first > long.MaxValue - (length + keys.Length - 1)) return false;
            for (int i = 0; i < keys.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (IntegerKey(keys, i) != first + length + i) return false;
            }
            return true;
        }

        void Flush(int range, Int32Array.Builder buffer)
        {
            ct.ThrowIfCancellationRequested();
            int count = buffer.Length;
            using var batch = new RecordBatch(slots, [buffer.Build()], count);
            (writers[range] ??= files.BeginRun()).Append(new SortPage(batch, frame));
            buffer.Clear();
        }

        IEnumerable<RecordBatch> Replay(CancellationToken token)
        {
            foreach (var batch in Pages(join.Left.Schema, 0, length, null)) yield return batch;
            token.ThrowIfCancellationRequested();
            var next = pending!;
            pending = null;
            yield return next;
            while (source.MoveNext()) yield return source.Current;
        }

        IEnumerable<RecordBatch> Pages(Schema schema, int start, int size, long[]? totals)
        {
            for (int pos = 0; pos < size;)
            {
                ct.ThrowIfCancellationRequested();
                int count = Math.Min(Math.Min(options.BatchSize, 8192), size - pos);
                yield return BatchViews.Build(schema, count, column =>
                {
                    if (column == 0 && schema[0].DataType is Int32Type)
                    {
                        var narrow = new Int32Array.Builder().Reserve(count);
                        for (int r = 0; r < count; r++) narrow.Append(checked((int)(first + start + pos + r)));
                        return narrow.Build();
                    }
                    var wide = new Int64Array.Builder().Reserve(count);
                    for (int r = 0; r < count; r++)
                        wide.Append(column == 0 ? first + start + pos + r : totals![pos + r]);
                    return wide.Build();
                });
                pos += count;
            }
        }
    }
}
