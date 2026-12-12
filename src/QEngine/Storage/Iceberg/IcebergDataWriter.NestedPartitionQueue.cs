using System.Numerics;

namespace QEngine;

public static partial class IcebergDataWriter
{
    // One intrusive queue entry per pending partition. Under memory pressure flush
    // from the largest power-of-two size class, oldest first within that class.
    // No linear victim search or stale heap entries as hot partitions grow.
    private sealed class NestedPartitionQueue : IDisposable
    {
        private readonly LinkedList<PartitionBuffer>?[] buckets = new LinkedList<PartitionBuffer>?[63];
        private ulong occupied;

        internal PartitionBuffer Largest => occupied != 0
            ? buckets[BitOperations.Log2(occupied)]!.First!.Value
            : throw new InvalidOperationException("No pending nested buffers to release.");

        internal void Track(PartitionBuffer state, long retainedBytes)
        {
            int bucket = BitOperations.Log2((ulong)retainedBytes);
            if (state.PendingNode is not null && state.PendingBucket == bucket) return;
            var queue = buckets[bucket] ??= new();
            if (state.PendingNode is null) state.PendingNode = queue.AddLast(state);
            else
            {
                Remove(state);
                queue.AddLast(state.PendingNode);
            }
            state.PendingBucket = bucket;
            occupied |= 1UL << bucket;
        }

        internal void Remove(PartitionBuffer state)
        {
            var queue = buckets[state.PendingBucket]!;
            queue.Remove(state.PendingNode!);
            if (queue.Count == 0) occupied &= ~(1UL << state.PendingBucket);
        }

        public void Dispose()
        {
            foreach (var queue in buckets)
                if (queue is not null)
                    foreach (var state in queue) state.DisposeChunks();
        }
    }
}
