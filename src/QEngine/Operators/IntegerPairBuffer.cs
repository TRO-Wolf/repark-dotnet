namespace QEngine;

internal static partial class RelationalOps
{
    private sealed partial class IntegerPairSort
    {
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
                memory.Release(memory.HeldBytes);
                buffer = [];
            }

            public void Dispose()
            {
                buffer = [];
                memory.Dispose();
            }
        }
    }
}
