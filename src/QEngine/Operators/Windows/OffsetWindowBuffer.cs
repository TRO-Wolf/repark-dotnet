namespace QEngine;

internal static partial class RelationalOps
{
    // A progressively allocated ring is indexed by partition position. Offsets
    // never allocate their requested magnitude before rows actually arrive.
    private sealed class OffsetWindowBuffer(ResourceAccount memory, int limit) : IDisposable
    {
        private readonly record struct Entry(object?[] Values, long Bytes);
        private Entry[] entries = [];
        private int start;
        private long first;
        internal int Count { get; private set; }

        internal void Add(long index, object?[] values, long bytes)
        {
            if (Count == entries.Length)
            {
                int capacity = (int)Math.Min(limit, Math.Max(4L, entries.Length * 2L));
                if (capacity <= entries.Length) throw new StateLimitException("Offset window exceeded maxStateRows.");
                long newBytes = checked(32L + capacity * 16L);
                memory.Reserve(newBytes);
                var next = new Entry[capacity];
                for (int i = 0; i < Count; i++) next[i] = entries[(start + i) % entries.Length];
                if (entries.Length > 0) memory.Release(32L + entries.Length * 16L);
                entries = next;
                start = 0;
            }
            memory.Reserve(bytes);
            if (Count == 0) first = index;
            entries[(start + Count) % entries.Length] = new(values, bytes);
            Count++;
        }

        internal object?[] Get(long index)
        {
            long offset = index - first;
            if (offset < 0 || offset >= Count) throw new InvalidOperationException("Offset window discarded a required row.");
            return entries[(start + (int)offset) % entries.Length].Values;
        }

        internal void DiscardBefore(long index)
        {
            while (Count > 0 && first < index)
            {
                memory.Release(entries[start].Bytes);
                entries[start] = default;
                start = (start + 1) % entries.Length;
                Count--;
                first++;
            }
        }

        internal void Clear() => DiscardBefore(long.MaxValue);

        public void Dispose()
        {
            Clear();
            if (entries.Length > 0) memory.Release(32L + entries.Length * 16L);
            entries = [];
        }
    }
}
