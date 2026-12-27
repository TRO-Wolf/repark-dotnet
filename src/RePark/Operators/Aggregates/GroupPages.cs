using System.Buffers;
using System.Runtime.CompilerServices;

namespace RePark;

internal static partial class RelationalOps
{
    // Keep stable integer slots without repeatedly copying the entire
    // relation on growth. Only the first page grows, so tiny groups do
    // not pay for a full page. Keep current page payloads below 80 KiB.
    private sealed class GroupPages<T> where T : struct
    {
        private static readonly int Shift = Unsafe.SizeOf<T>() <= 40 ? 11 : Unsafe.SizeOf<T>() <= 80 ? 10 : 9;
        private static readonly int Size = 1 << Shift;
        private readonly List<T[]> pages = [];
        internal int Count { get; private set; }
        internal ref T this[int slot] => ref pages[slot >> Shift][slot & (Size - 1)];

        internal int Append(T value)
        {
            int slot = Count;
            if ((slot & (Size - 1)) == 0) pages.Add(new T[slot == 0 ? 4 : Size]);
            else if (slot < Size && slot == pages[0].Length)
            {
                var first = pages[0];
                System.Array.Resize(ref first, slot * 2);
                pages[0] = first;
            }
            this[slot] = value;
            Count = checked(slot + 1);
            return slot;
        }
    }

    // Pooled variant for unmanaged operator state tables (zero per-query heap
    // churn once ArrayPool warms, and zero GC scanning for blittable structs).
    private sealed class PooledPages<T> : IDisposable where T : struct
    {
        internal static readonly int Shift = Unsafe.SizeOf<T>() <= 40 ? 11 : Unsafe.SizeOf<T>() <= 80 ? 10 : 9;
        internal static readonly int PageSize = 1 << Shift;
        internal static readonly int Mask = PageSize - 1;
        private readonly List<T[]> pages = [];
        internal int Count { get; private set; }
        internal int PageCount => pages.Count;
        internal T[] Page(int index) => pages[index];
        internal ref T this[int slot] => ref pages[slot >> Shift][slot & Mask];

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal int Append(in T value)
        {
            int slot = Count;
            int offset = slot & Mask;
            T[] page;
            if (offset == 0)
            {
                page = ArrayPool<T>.Shared.Rent(PageSize);
                pages.Add(page);
            }
            else
            {
                page = pages[slot >> Shift];
            }
            page[offset] = value;
            Count = checked(slot + 1);
            return slot;
        }

        public void Dispose()
        {
            bool clear = RuntimeHelpers.IsReferenceOrContainsReferences<T>();
            for (int i = 0; i < pages.Count; i++)
                ArrayPool<T>.Shared.Return(pages[i], clearArray: clear);
            pages.Clear();
            Count = 0;
        }
    }
}
