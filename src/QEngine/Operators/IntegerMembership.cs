using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace QEngine;

internal static partial class RelationalOps
{
    // A sparse map of 64-key bitmap words lets the build accept arbitrary signed
    // keys in one pass. Duplicates, empty space and nulls consume no new state.
    // Charge each occupied word the old per-key estimate: even a wholly sparse
    // input needs no more budget than the original HashSet.
    private sealed class IntegerMembership(EngineOptions options, ResourceAccount memory)
    {
        private const long SparseWordBytes = 128;
        private const int MaxDenseWords = 2 * 1024 * 1024;
        private Dictionary<long, ulong>? sparse = new();
        private long lastWord = long.MinValue;
        internal long FirstWord { get; private set; } = long.MaxValue;
        internal int Count { get; private set; }
        internal ulong[]? Dense { get; private set; }

        internal void Add(long key)
        {
            long word = key >> 6;
            ulong mask = 1UL << (int)key;
            ref ulong bits = ref CollectionsMarshal.GetValueRefOrNullRef(sparse!, word);
            if (!Unsafe.IsNullRef(ref bits))
            {
                if ((bits & mask) != 0) return;
                GuardState("Existence join build", Count + 1L, options);
                bits |= mask;
            }
            else
            {
                GuardState("Existence join build", Count + 1L, options);
                memory.Reserve(SparseWordBytes);
                sparse!.Add(word, mask);
                FirstWord = Math.Min(FirstWord, word);
                lastWord = Math.Max(lastWord, word);
            }
            Count++;
        }

        internal void Compact(CancellationToken token)
        {
            if (Count == 0) return;
            // The signed 64-bit key range may overflow if subtracted directly.
            // Word ordinals are 58 bits wide, so their inclusive range always fits.
            long length = lastWord - FirstWord + 1;
            if (length > MaxDenseWords || length > 8L * sparse!.Count) return;
            long bytes = length * sizeof(ulong) + 32; // array payload and header
            // Compaction is optional. Track both representations during the
            // copy; retain the sparse map if the query cannot afford that peak.
            if (!memory.TryReserve(bytes)) return;
            Dense = new ulong[(int)length];
            int copied = 0;
            foreach (var (word, bits) in sparse)
            {
                if ((copied++ & 1023) == 0) token.ThrowIfCancellationRequested();
                Dense[(int)(word - FirstWord)] = bits;
            }
            memory.Release(SparseWordBytes * sparse.Count);
            sparse = null;
        }

        internal bool ContainsSparse(long key) =>
            sparse!.TryGetValue(key >> 6, out ulong word) && (word & (1UL << (int)key)) != 0;
    }
}
