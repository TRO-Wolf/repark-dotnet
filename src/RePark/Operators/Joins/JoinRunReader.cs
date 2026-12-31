using System.Buffers;
using Apache.Arrow;
using Apache.Arrow.Ipc;

namespace RePark;

internal static partial class RelationalOps
{
    // Opt in only when the consumer copies all keys and output values. Buffered
    // IPC batches borrow the rental and must be disposed before advancing.
    private static IEnumerable<RecordBatch> BorrowJoinRunBatches(SortRun? run, CancellationToken ct) =>
        JoinRunBatches(run, ct, ArrayPool<byte>.Shared);

    internal static IEnumerable<RecordBatch> JoinRunBatches(SortRun? run, CancellationToken ct,
        ArrayPool<byte>? scratch = null)
    {
        if (run is null) yield break;
        ct.ThrowIfCancellationRequested();
        using var memory = QueryResources.Current.MemoryAccount("Join Arrow partition reader");
        memory.Reserve(run.MaxFrameBytes);
        var buffer = scratch is null ? null : TryRentPartition(run, scratch);
        try
        {
            using var reader = buffer is null ? OpenRun(run) : new ArrowStreamReader(ReadPartition(run, buffer, ct));
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                if (reader.ReadNextRecordBatch() is not { } batch) yield break;
                yield return batch;
            }
        }
        finally
        {
            if (buffer is not null) scratch!.Return(buffer, clearArray: true);
        }
    }

    private static byte[]? TryRentPartition(SortRun run, ArrayPool<byte> pool)
    {
        // Budget for rounding up to the next pool bucket, with space for the
        // reader. Keep larger runs on the incremental 32 KiB stream path.
        const int readerOverhead = 4096;
        if (run.FileBytes is <= 0 or > 512 * 1024 || run.FileBytes + readerOverhead > run.MaxFrameBytes / 2)
            return null;
        var buffer = pool.Rent((int)run.FileBytes);
        if (buffer.Length <= run.MaxFrameBytes - readerOverhead) return buffer;
        pool.Return(buffer);
        return null;
    }

    private static ReadOnlyMemory<byte> ReadPartition(SortRun run, byte[] buffer, CancellationToken ct)
    {
        const int chunk = 64 * 1024;
        using var file = new FileStream(run.Path, FileMode.Open, FileAccess.Read, FileShare.Read, 1,
            FileOptions.SequentialScan);
        if (file.Length != run.FileBytes) throw new InvalidDataException("Unexpected join partition file length.");
        int length = (int)run.FileBytes;
        for (int offset = 0; offset < length; offset += chunk)
        {
            ct.ThrowIfCancellationRequested();
            file.ReadExactly(buffer.AsSpan(offset, Math.Min(chunk, length - offset)));
        }
        return buffer.AsMemory(0, length);
    }
}
