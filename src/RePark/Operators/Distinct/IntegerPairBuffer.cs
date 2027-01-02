using System.Numerics;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class IntegerPairSort
    {
        // Share at most one idle array at each large, common capacity (61,440
        // pairs total). Exact sizing preserves both quota and spill boundaries.
        // Pair contains only values. Readers never inspect the unfilled suffix.
        private static readonly Pair[]?[] IdlePairs = new Pair[4][];

        private static int BufferSlot(int size) =>
            size is >= 4096 and <= 32768 && BitOperations.IsPow2(size)
                ? BitOperations.Log2((uint)(size / 4096)) : -1;

        private static Pair[] AcquireBuffer(int size)
        {
            int slot = BufferSlot(size);
            var idle = slot >= 0 ? Interlocked.Exchange(ref IdlePairs[slot], null) : null;
            return idle ?? new Pair[size];
        }

        private static void Recycle(ref Pair[] buffer)
        {
            var values = buffer;
            buffer = [];
            int slot = BufferSlot(values.Length);
            if (slot >= 0) Interlocked.CompareExchange(ref IdlePairs[slot], values, null);
        }

        private static bool BufferFits(ResourceAccount memory, int capacity, EngineOptions options)
        {
            long available = memory.AvailableBytes + memory.HeldBytes;
            long target = Math.Min(Math.Min(options.MaxStateRows, 1 << 20), available / 3 / RowBytes);
            return capacity <= target && memory.AvailableBytes >= 1 << 20;
        }

        // One query owns this idle array between proven key ranges. A running
        // sort takes both the array and its reservation, so ordinary growth and
        // spilling continue to account for exactly the same live buffers.
        internal sealed class ResidentBuffer(QueryResources resources) : IDisposable
        {
            private readonly ResourceAccount memory = resources.MemoryAccount("Resident integer pair buffer");
            private Pair[] buffer = [];

            internal void Prepare(EngineOptions options)
            {
                if (buffer.Length > 0 && !BufferFits(memory, buffer.Length, options)) Clear();
            }

            internal Pair[] Take(ResourceAccount target, EngineOptions options)
            {
                Prepare(options);
                if (buffer.Length == 0) return [];
                var result = buffer;
                buffer = [];
                long bytes = 32L + result.Length * RowBytes;
                memory.Release(bytes);
                target.Reserve(bytes);
                return result;
            }

            internal void Keep(Pair[] values, ResourceAccount source, EngineOptions options)
            {
                if (values.Length == 0) return;
                long bytes = 32L + values.Length * RowBytes;
                source.Release(bytes);
                memory.Reserve(bytes);
                buffer = values;
                Prepare(options);
            }

            internal void Clear()
            {
                Recycle(ref buffer);
                memory.Release(memory.HeldBytes);
            }

            public void Dispose()
            {
                Recycle(ref buffer);
                memory.Dispose();
            }
        }
    }
}
