namespace QEngine;

// Exact membership for integer join keys. Zero is kept
// separately so the table needs only eight bytes per slot across the full Int64
// domain, including both extrema, with no allocation for an individual key.
internal sealed class CompactJoinKeySet : IDisposable
{
    private const int InitialCapacity = 16;
    private const int MaximumCapacity = 1 << 30;
    private const int OverheadBytes = 128;
    private const int ArrayHeaderBytes = 32;
    private readonly ResourceAccount memory;
    private readonly int maxRows;
    private readonly bool allowDuplicates;
    private long[] keys = [];
    private bool hasZero, disposed;

    internal CompactJoinKeySet(EngineOptions options, bool allowDuplicates = false)
    {
        memory = QueryResources.Current.MemoryAccount("Compact join keys");
        maxRows = options.MaxStateRows;
        this.allowDuplicates = allowDuplicates;
    }

    internal int Count { get; private set; }
    internal long HeldBytes => memory.HeldBytes;

    internal bool TryAdd(long key, CancellationToken token = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        token.ThrowIfCancellationRequested();
        // An existence test needs only one copy. A duplicate in an inner
        // join still breaks the uniqueness proof, even when the set is full.
        if (Contains(key))
        {
            if (allowDuplicates) return true;
            throw new InvalidOperationException("Compact join build keys must be unique.");
        }
        if (Count >= maxRows) return false;

        int occupied = Count - (hasZero ? 1 : 0);
        if ((keys.Length == 0 || key != 0 && occupied >= keys.Length * 3L / 4) && !Grow(token))
            return false;

        if (key == 0) hasZero = true;
        else Insert(keys, key, token);
        Count++;
        return true;
    }

    internal bool Contains(long key)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        if (key == 0) return hasZero;
        if (keys.Length == 0) return false;
        int mask = keys.Length - 1;
        int slot = (int)(Hash(key) & (uint)mask);
        while (keys[slot] != 0)
        {
            if (keys[slot] == key) return true;
            slot = (slot + 1) & mask;
        }
        return false;
    }

    internal IEnumerable<long> Keys(CancellationToken token = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        token.ThrowIfCancellationRequested();
        if (hasZero) yield return 0;
        for (int slot = 0; slot < keys.Length; slot++)
        {
            if ((slot & 1023) == 0) token.ThrowIfCancellationRequested();
            if (keys[slot] != 0) yield return keys[slot];
        }
    }

    private bool Grow(CancellationToken token)
    {
        if (keys.Length == MaximumCapacity) return false;
        int capacity = keys.Length == 0 ? InitialCapacity : keys.Length * 2;
        long nextArrayBytes = ArrayHeaderBytes + capacity * (long)sizeof(long);
        long nextHeldBytes = OverheadBytes + nextArrayBytes;
        // Recompute from currently live accounts, allowing other operators to
        // reserve memory between insertions. Keep two thirds for their state.
        if (nextHeldBytes > (memory.HeldBytes + memory.AvailableBytes) / 3) return false;
        long reservation = nextArrayBytes + (keys.Length == 0 ? OverheadBytes : 0);
        if (!memory.TryReserve(reservation)) return false;
        try
        {
            var next = new long[capacity];
            for (int slot = 0; slot < keys.Length; slot++)
            {
                if ((slot & 1023) == 0) token.ThrowIfCancellationRequested();
                if (keys[slot] != 0) Insert(next, keys[slot], token);
            }
            token.ThrowIfCancellationRequested();
            long previousBytes = keys.Length == 0 ? 0 : ArrayHeaderBytes + keys.Length * (long)sizeof(long);
            keys = next;
            if (previousBytes != 0) memory.Release(previousBytes);
            reservation = 0;
            return true;
        }
        finally
        {
            // Allocation or cancellation leaves the original table usable.
            if (reservation != 0) memory.Release(reservation);
        }
    }

    private static void Insert(long[] table, long key, CancellationToken token)
    {
        int mask = table.Length - 1;
        int slot = (int)(Hash(key) & (uint)mask);
        int probes = 0;
        while (table[slot] != 0)
        {
            if ((++probes & 1023) == 0) token.ThrowIfCancellationRequested();
            slot = (slot + 1) & mask;
        }
        table[slot] = key;
    }

    private static ulong Hash(long key)
    {
        ulong value = unchecked((ulong)key);
        value = unchecked((value ^ (value >> 30)) * 0xbf58476d1ce4e5b9UL);
        value = unchecked((value ^ (value >> 27)) * 0x94d049bb133111ebUL);
        return value ^ (value >> 31);
    }

    public void Dispose()
    {
        if (disposed) return;
        disposed = true;
        keys = [];
        hasZero = false;
        Count = 0;
        memory.Dispose();
    }
}
