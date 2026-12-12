using System.Text.Json;
using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    internal static Relation TopK(JsonElement sort, Func<JsonElement, Relation> bind, int k, EngineOptions options)
    {
        var input = bind(sort.GetProperty("input"));
        var keys = SortKeys(sort, input.Schema);
        return new Relation(input.Schema, Read);

        int CompareSaved(object?[] a, object?[] b)
        {
            foreach (var key in keys)
            {
                int order = CompareSortValues(a[key.Column], b[key.Column], key);
                if (order != 0) return order;
            }
            return 0;
        }

        // Rejected integer keys never need boxed scalars. Read Arrow buffers
        // directly; only retained winners materialize their complete row.
        int CompareLive(RowRef a, object?[] b)
        {
            foreach (var key in keys)
            {
                var column = a.Batch.Column(key.Column);
                object? saved = b[key.Column];
                bool missing = column.NullCount != 0 && column.IsNull(a.Index);
                int order;
                if (missing || saved is null)
                    order = CompareSortNulls(missing, saved is null, key);
                else if (column is Int64Array longs)
                {
                    order = longs.Values[a.Index].CompareTo((long)saved);
                    if (key.Descending) order = -order;
                }
                else if (column is Int32Array ints)
                {
                    order = ints.Values[a.Index].CompareTo((int)saved);
                    if (key.Descending) order = -order;
                }
                else
                    order = CompareSortValues(a.Get(key.Column), saved, key);
                if (order != 0) return order;
            }
            return 0;
        }

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            if (k == 0)
                yield break;
            using var memory = QueryResources.Current.MemoryAccount("Top-K");
            // Reverse the requested order so the worst retained row is at the root.
            var comparer = Comparer<(object?[] Row, long Ordinal)>.Create((a, b) =>
            {
                int order = CompareSaved(b.Row, a.Row);
                return order != 0 ? order : b.Ordinal.CompareTo(a.Ordinal);
            });
            var heap = new PriorityQueue<object?[], (object?[] Row, long Ordinal)>(comparer);
            long ordinal = 0;
            foreach (var batch in input.Read(ct))
            {
                using (batch)
                {
                    for (int row = 0; row < batch.Length; row++, ordinal++)
                    {
                        if ((row & 1023) == 0)
                            ct.ThrowIfCancellationRequested();
                        var current = new RowRef(batch, row);
                        if (heap.Count == k && CompareLive(current, heap.Peek()) >= 0)
                            continue;
                        long bytes = RetainedSize.Row(batch, row);
                        object?[] saved;
                        if (heap.Count == k)
                        {
                            saved = heap.Peek();
                            memory.Replace(RetainedSize.Row(saved), bytes);
                            heap.Dequeue();
                        }
                        else
                        {
                            // Heap element/priority references, growth slack, and final ordered index.
                            memory.Reserve(bytes + 64);
                            saved = new object?[batch.ColumnCount];
                        }
                        for (int col = 0; col < saved.Length; col++)
                            saved[col] = current.Get(col);
                        heap.Enqueue(saved, (saved, ordinal));
                    }
                }
            }

            var ordered = new object?[heap.Count][];
            for (int i = ordered.Length - 1; i >= 0; i--)
            {
                if ((i & 1023) == 0)
                    ct.ThrowIfCancellationRequested();
                ordered[i] = heap.Dequeue();
            }
            for (int start = 0; start < ordered.Length;)
            {
                ct.ThrowIfCancellationRequested();
                int count = Math.Min(options.BatchSize, ordered.Length - start);
                yield return BuildBatch(input.Schema, count, (column, row) => ordered[start + row][column]);
                start += count;
            }
        }
    }
}
