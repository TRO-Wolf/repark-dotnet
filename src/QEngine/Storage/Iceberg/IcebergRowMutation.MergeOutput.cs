using Apache.Arrow;

namespace QEngine;

public static partial class IcebergRowMutation
{
    // Expressions run on small windows. Repack their results for the unpartitioned
    // writer, which starts a new Parquet row group for every incoming Arrow batch.
    // The partitioned writer already buffers by partition.
    private static IEnumerable<RecordBatch> PackMergeOutput(IEnumerable<RecordBatch> input,
        IcebergDataWriteOptions writer, CancellationToken token)
    {
        using var memory = QueryResources.Current.MemoryAccount("MERGE output buffers");
        var pending = new List<RecordBatch>();
        var tracker = new RetainedSize.BatchTracker();
        int rows = 0;
        try
        {
            foreach (var batch in input)
            {
                RecordBatch? owned = batch;
                try
                {
                    token.ThrowIfCancellationRequested();
                    if (pending.Count != 0 && batch.Length > writer.RowGroupRows - rows)
                        yield return Flush();
                    var bytes = tracker.Add(batch);
                    // Count shared parents only once. Reserve room for both retained input
                    // and the contiguous output. Under pressure forward a window directly.
                    if (memory.HeldBytes / 2 + bytes > writer.RowGroupBytes || !memory.TryReserve(2 * bytes))
                    {
                        if (pending.Count != 0) yield return Flush();
                        tracker = new();
                        owned = null;
                        yield return batch;
                        continue;
                    }
                    pending.Add(batch);
                    owned = null;
                    rows += batch.Length;
                    if (rows == writer.RowGroupRows) yield return Flush();
                }
                finally { owned?.Dispose(); }
            }
            if (pending.Count != 0) yield return Flush();
        }
        finally
        {
            foreach (var batch in pending) batch.Dispose();
        }

        RecordBatch Flush()
        {
            token.ThrowIfCancellationRequested();
            RecordBatch output;
            if (pending.Count == 1) output = pending[0];
            else
            {
                output = BatchViews.Build(pending[0].Schema, rows, i =>
                    ArrowArrayConcatenator.Concatenate(pending.Select(batch => batch.Column(i)).ToArray()));
                foreach (var batch in pending) batch.Dispose();
            }
            rows = 0;
            tracker = new();
            pending.Clear();
            memory.Release(memory.HeldBytes);
            return output;
        }
    }
}
