using System.Buffers;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Memory;

namespace RePark;

internal static partial class RelationalOps
{
    private const int MaxBufferedPartitionBytes = 512 * 1024;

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
            using var frames = scratch is not null && run.FileBytes > MaxBufferedPartitionBytes &&
                run.MaxFrameBytes > 2 * RunStreamBufferBytes
                ? new ReplayFrameAllocator(scratch, run.MaxFrameBytes - RunStreamBufferBytes)
                : null;
            using var reader = buffer is not null ? new ArrowStreamReader(ReadPartition(run, buffer, ct))
                : frames is not null ? new ArrowStreamReader(OpenRunFile(run), frames) : OpenRun(run);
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

    // Arrow reads the body of each streamed batch into an owned buffer. Only
    // lend one at a time. Leave unusually large or overlapping allocations
    // to Arrow, and reclaim the lease even if decoding a frame fails.
    private sealed class ReplayFrameAllocator(ArrayPool<byte> pool, long available) : MemoryAllocator(64), IDisposable
    {
        private Frame? active;

        protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
        {
            if (active is null && length is > 0 and <= 256 * 1024 && length <= available / 2)
            {
                var buffer = pool.Rent(length);
                if (buffer.Length <= available)
                {
                    bytesAllocated = buffer.Length;
                    return active = new Frame(this, buffer, length);
                }
                pool.Return(buffer);
            }
            var owner = Default.Value.Allocate(length);
            bytesAllocated = owner.Memory.Length;
            return owner;
        }

        public void Dispose() => active?.Dispose();

        private void Release(byte[] buffer)
        {
            active = null;
            pool.Return(buffer, clearArray: true);
        }

        private sealed class Frame(ReplayFrameAllocator allocator, byte[] buffer, int length) : IMemoryOwner<byte>
        {
            private byte[]? bytes = buffer;
            public Memory<byte> Memory => (bytes ?? throw new ObjectDisposedException(nameof(Frame))).AsMemory(0, length);

            public void Dispose()
            {
                if (Interlocked.Exchange(ref bytes, null) is { } rented) allocator.Release(rented);
            }
        }
    }

    private static byte[]? TryRentPartition(SortRun run, ArrayPool<byte> pool)
    {
        // Budget for rounding up to the next pool bucket, with space for the
        // reader. Keep larger runs on the incremental 32 KiB stream path.
        const int readerOverhead = 4096;
        if (run.FileBytes is <= 0 or > MaxBufferedPartitionBytes || run.FileBytes + readerOverhead > run.MaxFrameBytes / 2)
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
