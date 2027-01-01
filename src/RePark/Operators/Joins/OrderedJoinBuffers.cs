using System.Buffers;
using System.Runtime.CompilerServices;
using System.Threading;

namespace RePark;

internal static partial class RelationalOps
{
    // Consecutive requests on the same worker can run on different threads.
    // Keep at most one shared-pool rental per role, outside the generic probe
    // types so Int32 and Int64 plans share the same 6.3125 MiB idle limit.
    private static readonly OrderedJoinBuffer<int> OrderedSlots = new(1 << 20);
    private static readonly OrderedJoinBuffer<int> PairStarts = new(1 << 16);
    private static readonly OrderedJoinBuffer<byte> PairLengths = new(1 << 16);
    private static readonly OrderedJoinBuffer<long> PairValues = new(1 << 18, clear: true);

    internal sealed class OrderedJoinBuffer<T>(int maxLength, bool clear = false) where T : unmanaged
    {
        private T[]? idle;

        internal T[] Rent(int length)
        {
            // Never give a small build the previous larger build's buffer.
            // Take ownership only if the same array is still available.
            var array = Volatile.Read(ref idle);
            if (array is not null && length <= array.Length && length > array.Length / 2 &&
                Interlocked.CompareExchange(ref idle, null, array) == array)
                return array;
            return ArrayPool<T>.Shared.Rent(length);
        }

        internal void Return(T[] array)
        {
            if (clear) array.AsSpan().Clear();
            if (array.Length <= maxLength && array.Length >= (16 << 10) / Unsafe.SizeOf<T>())
            {
                var previous = Interlocked.Exchange(ref idle, array);
                if (previous is null) return;
                array = previous;
            }
            ArrayPool<T>.Shared.Return(array);
        }
    }
}
