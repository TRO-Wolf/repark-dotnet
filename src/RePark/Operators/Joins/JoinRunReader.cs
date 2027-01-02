using System.Buffers;
using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Ipc;

namespace RePark;

internal static partial class RelationalOps
{
    // Opt in only when the consumer copies all keys and output values. Buffered
    // IPC batches borrow the rental and must be disposed before advancing.
    private static IEnumerable<RecordBatch> BorrowJoinRunBatches(SortRun? run, CancellationToken ct) =>
        JoinRunBatches(run, ct, PartitionPool);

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

    private const int PartitionLimit = 512 * 1024;
    private static readonly JoinPartitionPool PartitionPool = new();

    // Large buckets in the shared pool double in size. Keep one cleared
    // rental per intermediate 64 KiB step so a small immutable run can fit
    // its frame without reserving extra memory. Only 192, 320, 384 and
    // 448 KiB use these slots (1.3125 MiB idle across the process).
    internal sealed class JoinPartitionPool : ArrayPool<byte>
    {
        private const int Step = 64 * 1024;
        private readonly byte[]?[] idle = new byte[PartitionLimit / Step][];

        internal static int Capacity(int bytes) => bytes <= 2 * Step
            ? (int)BitOperations.RoundUpToPowerOf2((uint)Math.Max(16, bytes))
            : (bytes + Step - 1) / Step * Step;

        public override byte[] Rent(int minimumLength)
        {
            ArgumentOutOfRangeException.ThrowIfGreaterThan((uint)minimumLength, (uint)PartitionLimit);
            int capacity = Capacity(minimumLength);
            if (BitOperations.IsPow2(capacity)) return Shared.Rent(minimumLength);
            return Interlocked.Exchange(ref idle[capacity / Step], null) ?? new byte[capacity];
        }

        public override void Return(byte[] array, bool clearArray = false)
        {
            if (BitOperations.IsPow2(array.Length))
            {
                Shared.Return(array, clearArray);
                return;
            }
            if (clearArray) array.AsSpan().Clear();
            Interlocked.CompareExchange(ref idle[array.Length / Step], array, null);
        }
    }

    private static byte[]? TryRentPartition(SortRun run, ArrayPool<byte> pool)
    {
        const int readerOverhead = 4096;
        if (run.FileBytes is <= 0 or > PartitionLimit) return null;
        // Check before renting and verify the actual buffer as well.
        long budget = run.MaxFrameBytes - readerOverhead;
        if (JoinPartitionPool.Capacity((int)run.FileBytes) > budget) return null;
        var buffer = pool.Rent((int)run.FileBytes);
        if (buffer.Length <= budget) return buffer;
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
