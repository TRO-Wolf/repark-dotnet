using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    // PartialAggregateRuns owns its Arrow pages, has one ascending, nulls-first
    // integer key, and never splits a partial across pages. Verify every key
    // before exposing output. Later pages can still revisit the first group.
    private static IEnumerable<RecordBatch> OrderPartialRuns(Relation input, SortKey[] ordering,
        EngineOptions options, CancellationToken ct)
    {
        var resources = QueryResources.Current;
        using var memory = resources.MemoryAccount("Ordered partial pages");
        using var files = new SpillWorkspace(options.SpillDirectory!, input.Schema, resources);
        using var reader = input.Read(ct).GetEnumerator();
        var pages = new Queue<SortPage>();
        RecordBatch? current = null;
        long? previous = null;
        long rows = 0;
        SortRun? prefix = null;
        try
        {
            SpillWorkspace.RunWriter? writer = null;
            try
            {
                while (reader.MoveNext())
                {
                    current = reader.Current;
                    ct.ThrowIfCancellationRequested();
                    if (!InOrder(current.Column(0), ref previous)) break;

                    long bytes = PageBytes(current);
                    long target = (memory.AvailableBytes + memory.HeldBytes) / 3;
                    if (writer is null && (rows + current.Length > options.MaxStateRows ||
                        bytes > target - memory.HeldBytes))
                    {
                        writer = files.BeginRun();
                        while (pages.TryDequeue(out var page))
                        {
                            using (page.Batch)
                            {
                                ct.ThrowIfCancellationRequested();
                                writer.Append(page);
                            }
                            memory.Release(page.FrameBytes);
                        }
                    }

                    rows += current.Length;
                    memory.Reserve(bytes);
                    if (writer is null) pages.Enqueue(new SortPage(current, bytes));
                    else
                    {
                        writer.Append(new SortPage(current, bytes));
                        current.Dispose();
                        memory.Release(bytes);
                    }
                    current = null;
                }
                prefix = writer?.Complete();
            }
            finally { writer?.Dispose(); }

            if (current is not null)
            {
                // The whole offending page belongs to the suffix. Before a
                // spill the buffered pages rejoin the ordinary sorter in order.
                resources.RecordPartialOrder(prefix is null ? 0 : rows, fallback: true);
                var tail = new Relation(input.Schema, Remainder);
                foreach (var batch in ExternalSort(tail, ordering, options, ct, prefix: prefix))
                    yield return batch;
                yield break;
            }

            resources.RecordPartialOrder(rows, fallback: false);
            if (prefix is null)
            {
                foreach (var batch in Buffered()) yield return batch;
                yield break;
            }

            memory.Reserve(prefix.MaxFrameBytes);
            using var stream = OpenRun(prefix);
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                if (stream.ReadNextRecordBatch() is not { } batch) yield break;
                yield return batch;
            }
        }
        finally
        {
            current?.Dispose();
            foreach (var page in pages) page.Batch.Dispose();
        }

        IEnumerable<RecordBatch> Buffered()
        {
            while (pages.Count != 0)
            {
                ct.ThrowIfCancellationRequested();
                var page = pages.Dequeue();
                yield return page.Batch;
                memory.Release(page.FrameBytes);
            }
        }

        IEnumerable<RecordBatch> Remainder(CancellationToken token)
        {
            foreach (var batch in Buffered()) yield return batch;
            var first = current!;
            current = null;
            yield return first;
            while (true)
            {
                token.ThrowIfCancellationRequested();
                if (!reader.MoveNext()) yield break;
                yield return reader.Current;
            }
        }

        bool InOrder(IArrowArray keys, ref long? last)
        {
            for (int i = 0; i < keys.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                long? key = IntegerGroup.Read(keys, i).Value;
                if (Nullable.Compare(key, last) < 0) return false;
                last = key;
            }
            return true;
        }

        // Only freshly built, flat integer and Decimal128 arrays enter here.
        // Charge the actual backing buffers, page metadata and queue slot.
        static long PageBytes(RecordBatch batch)
        {
            long bytes = 320L + 192L * batch.ColumnCount;
            foreach (var column in batch.Arrays)
                foreach (var buffer in column.Data.Buffers)
                    bytes += 64L + ((buffer.Length + 7L) & ~7L);
            return bytes;
        }
    }
}
