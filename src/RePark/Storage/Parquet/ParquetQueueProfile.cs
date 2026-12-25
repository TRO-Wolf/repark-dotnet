using System.Threading.Channels;
using Apache.Arrow;

namespace QEngine;

// Query-local occupancy of published parallel scan batches. Admission and
// dequeue share this gate with the channel operations: a direct handoff may
// otherwise let the driver remove a batch before the producer counts it.
// Decoder-local batches, driver-owned results and native allocations are
// separate. Count exposed lengths, including nested/dictionary buffers, once
// per publication; shared buffers are not deduplicated across arrays/batches.
internal sealed class ParquetQueueProfile
{
    private readonly Lock gate = new();
    private long batches, bytes, peakCount, peakBytes, liveCount, liveBytes;
    internal long Batches { get { lock (gate) return batches; } }
    internal long Bytes { get { lock (gate) return bytes; } }
    internal long PeakCount { get { lock (gate) return peakCount; } }
    internal long PeakBytes { get { lock (gate) return peakBytes; } }
    internal long LiveCount { get { lock (gate) return liveCount; } }
    internal long LiveBytes { get { lock (gate) return liveBytes; } }

    internal bool TryWrite(ChannelWriter<(RecordBatch Batch, TaskCompletionSource? Consumed)> writer,
        RecordBatch batch, TaskCompletionSource? consumed)
    {
        long size = BufferBytes(batch);
        lock (gate)
        {
            if (!writer.TryWrite((batch, consumed))) return false;
            batches++;
            bytes += size;
            peakCount = Math.Max(peakCount, ++liveCount);
            liveBytes += size;
            peakBytes = Math.Max(peakBytes, liveBytes);
            return true;
        }
    }

    internal bool TryRead(ChannelReader<(RecordBatch Batch, TaskCompletionSource? Consumed)> reader,
        out (RecordBatch Batch, TaskCompletionSource? Consumed) item)
    {
        lock (gate)
        {
            if (!reader.TryRead(out item)) return false;
            liveCount--;
            liveBytes -= BufferBytes(item.Batch);
            return true;
        }
    }

    private static long BufferBytes(RecordBatch batch)
    {
        long size = 0;
        for (int i = 0; i < batch.ColumnCount; i++) size += BufferBytes(batch.Column(i).Data);
        return size;
    }

    private static long BufferBytes(ArrayData data)
    {
        long size = 0;
        foreach (var buffer in data.Buffers) size += buffer.Length;
        if (data.Children is not null)
            foreach (var child in data.Children) size += BufferBytes(child);
        if (data.Dictionary is { } dictionary) size += BufferBytes(dictionary);
        return size;
    }
}
