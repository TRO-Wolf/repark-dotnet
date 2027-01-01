using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    // A spill-only, bounded Bloom filter. Hash collisions can retain extra
    // probe rows; the downstream join still compares the complete GroupKey.
    private sealed class JoinRuntimeFilter : IDisposable
    {
        private const int OverheadBytes = 192;
        private const int MinimumPayloadBytes = 32;
        private const int PreferredMinimumBytes = 64 * 1024;
        private const int MaximumPayloadBytes = 2 * 1024 * 1024;
        private readonly ResourceAccount memory;
        private readonly byte[] bits;
        private readonly uint mask;
        private long probeRows, rejectedRows;
        private bool disposed;

        private JoinRuntimeFilter(ResourceAccount memory, byte[] bits)
        {
            this.memory = memory;
            this.bits = bits;
            mask = (uint)(bits.Length * 8 - 1);
        }

        internal static JoinRuntimeFilter? TryCreate(EngineOptions options, long observedRows)
        {
            var memory = QueryResources.Current.MemoryAccount("Join runtime filter");
            try
            {
                // Leave room for partition staging and its Arrow write frames.
                // Tiny budgets skip the optional filter rather than failing.
                long target = Math.Min(MaximumPayloadBytes + OverheadBytes,
                    Math.Min(options.MaxMemoryBytes / 64, memory.AvailableBytes / 16));
                if (target < MinimumPayloadBytes + OverheadBytes) return null;
                int maximum = MinimumPayloadBytes;
                while (maximum <= (target - OverheadBytes) / 2) maximum *= 2;
                // Larger first spills commonly precede many more build rows.
                // Give those a full bounded bitmap without replay or growth.
                int payload = observedRows >= 50_000 ? maximum : Math.Min(PreferredMinimumBytes, maximum);
                while (payload < maximum && observedRows > payload * 8L / 10) payload *= 2;
                if (!memory.TryReserve(payload + OverheadBytes)) return null;
                var result = new JoinRuntimeFilter(memory, new byte[payload]);
                memory = null!;
                return result;
            }
            finally { memory?.Dispose(); }
        }

        internal void Add(GroupKey key)
        {
            if (!key.HasNull) AddHash(key.GetHashCode());
        }

        // Spill builds often finish before the JIT can promote these loops.
        // Keep both integer mixes in the optimized four-bit probe.
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal void AddHash(int hashCode)
        {
            var (hash, step) = Hashes(hashCode);
            for (int i = 0; i < 4; i++, hash = unchecked(hash + step))
            {
                uint bit = hash & mask;
                bits[bit >> 3] |= (byte)(1 << (int)(bit & 7));
            }
        }

        internal bool MayContain(GroupKey key) => MayContainHash(key.GetHashCode(), key.HasNull);

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal bool MayContainHash(int hashCode, bool hasNull)
        {
            probeRows++;
            if (!hasNull && Contains(hashCode)) return true;
            rejectedRows++;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool Contains(int hashCode)
        {
            var (hash, step) = Hashes(hashCode);
            for (int i = 0; i < 4; i++, hash = unchecked(hash + step))
            {
                uint bit = hash & mask;
                if ((bits[bit >> 3] & (1 << (int)(bit & 7))) == 0) return false;
            }
            return true;
        }

        internal int SelectRows(IArrowArray keys, int[] rows, int count, CancellationToken token) => keys switch
        {
            Int32Array ints => SelectRows(ints, rows, count, token),
            Int64Array longs => SelectRows(longs, rows, count, token),
            _ => count
        };

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private int SelectRows<T>(PrimitiveArray<T> keys, int[] rows, int count, CancellationToken token)
            where T : struct, IEquatable<T>
        {
            var values = keys.Values;
            bool nullable = keys.NullCount != 0;
            int kept = 0;
            for (int i = 0; i < count; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                int row = rows[i];
                if ((!nullable || keys.IsValid(row)) && Contains(values[row].GetHashCode())) rows[kept++] = row;
            }
            // Survivors are counted at partition staging, including false positives.
            probeRows += count - kept;
            rejectedRows += count - kept;
            return kept;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static (uint Hash, uint Step) Hashes(int hashCode)
        {
            // Reuse GroupKey's equality-compatible hash rather than hashing raw
            // Arrow bits: .NET canonicalizes equal NaNs and signed zeros here.
            uint value = unchecked((uint)hashCode);
            return (Mix(value), Mix(value ^ 0x9e3779b9U) | 1U);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static uint Mix(uint value)
        {
            value ^= value >> 16;
            value = unchecked(value * 0x7feb352dU);
            value ^= value >> 15;
            value = unchecked(value * 0x846ca68bU);
            return value ^ (value >> 16);
        }

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
            try
            {
                if (probeRows != 0)
                    QueryResources.Current.RecordJoinFilter(probeRows, rejectedRows, memory.HeldBytes);
            }
            finally { memory.Dispose(); }
        }
    }
}
