using Apache.Arrow;

namespace QEngine;

// The driver admits one physical batch when it starts slicing it. The last
// view may be released on another thread, even after the query has finished.
// Hold only counters here so an escaped slice cannot keep the query alive.
internal sealed class ParquetParentProfile
{
    private readonly Lock gate = new();
    private long liveBytes, liveCount;
    internal long Batches { get; private set; }
    internal long PeakBytes { get; private set; }
    internal long PeakCount { get; private set; }
    internal long LiveBytes { get { lock (gate) return liveBytes; } }

    internal BatchOwner Own(RecordBatch batch)
    {
        try
        {
            // Enlarged pulls project flat columns. Count exposed lengths once
            // per parent, regardless of how many logical slices are retained.
            long bytes = 0;
            for (int i = 0; i < batch.ColumnCount; i++)
                foreach (var buffer in batch.Column(i).Data.Buffers)
                    bytes += buffer.Length;
            var owner = new Parent(batch, this, bytes);
            lock (gate)
            {
                Batches++;
                PeakCount = Math.Max(PeakCount, ++liveCount);
                liveBytes += bytes;
                PeakBytes = Math.Max(PeakBytes, liveBytes);
            }
            return owner;
        }
        catch
        {
            batch.Dispose();
            throw;
        }
    }

    private sealed class Parent(RecordBatch batch, ParquetParentProfile profile, long bytes) : BatchOwner(batch)
    {
        protected override void ReleaseBatch()
        {
            try { base.ReleaseBatch(); }
            finally
            {
                lock (profile.gate)
                {
                    profile.liveCount--;
                    profile.liveBytes -= bytes;
                }
            }
        }
    }
}
