using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private const int LeftExistenceMinStateRows = 4096;
    private const int LeftExistenceMaxRows = 262_144;
    private const long LeftExistenceMinAvailableBytes = 16L << 20;
    private const long LeftExistenceMaxBytes = 64L << 20;

    private static bool ShouldTryLeftExistenceBuild(Relation left, Relation right, int maxLeftRows,
        EngineOptions options, bool existence, CancellationToken ct)
    {
        var lc = left.Estimate?.Invoke(ct);
        if (lc is { ExactRows: true } && lc.Rows > maxLeftRows) return false;
        var rc = right.Estimate?.Invoke(ct);
        if (lc is null && rc is null) return false;
        if (lc is not null && rc is not null && lc.Rows > rc.Rows && lc.PredictedRows is null && lc.Source != "inner-join")
            return false;
        if (rc is not null && rc.Rows > options.MaxStateRows / 2) return true;
        return rc is null && (existence || lc?.PredictedRows is not null || lc?.Source == "inner-join");
    }

    private static IEnumerable<RecordBatch> ExecuteLeftExistence(
        LeftExistenceState state, Relation right, int leftKey, int rightKey, JoinMode mode,
        EngineOptions options, bool drain, CancellationToken ct)
    {
        bool keepMatches = mode != JoinMode.Anti;
        if (state.TotalRows == 0 && !drain) yield break;

        bool wide = right.Schema[rightKey].DataType is Int64Type;
        if (drain || state.KeyMap.DistinctCount > 0)
        {
            // A total filter can drop definite misses before gathering the
            // selected key column. Only emitted batches may mark left keys,
            // including when the source falls back to its ordinary reader.
            var input = options.RuntimeJoinFilters && right.ReadProbe is { } readProbe
                ? readProbe(new ProbeSelection(rightKey, state.KeyMap.SelectCandidates)
                {
                    ContainsInteger = drain && right.IsFilteredDistinctCount ? state.KeyMap.Contains : null
                }, ct)
                : right.Read(ct);
            foreach (var batch in input)
            {
                using (batch)
                {
                    ct.ThrowIfCancellationRequested();
                    if (batch.Length == 0 || state.KeyMap.MatchedCount == state.KeyMap.DistinctCount) continue;
                    bool allMatched = wide
                        ? state.KeyMap.ProbeRight((Int64Array)batch.Column(rightKey), ct)
                        : state.KeyMap.ProbeRight((Int32Array)batch.Column(rightKey), ct);
                    if (allMatched && !drain) break;
                }
            }
        }

        if (keepMatches && state.KeyMap.MatchedCount == 0) yield break;

        var output = new SelectionOutput(state.Batches[0].Schema);
        for (int b = 0; b < state.Batches.Count; b++)
        {
            ct.ThrowIfCancellationRequested();
            var batch = state.Batches[b];
            state.Batches[b] = null!;
            using var owner = new BatchOwner(batch);
            if (QueryEngine.SelectRows(owner, Select, ct, output) is { } selected)
                yield return selected;
        }

        int Select(RecordBatch batch, int[] indices, CancellationToken token) =>
            wide
                ? state.KeyMap.SelectLeft((Int64Array)batch.Column(leftKey), keepMatches, indices, token)
                : state.KeyMap.SelectLeft((Int32Array)batch.Column(leftKey), keepMatches, indices, token);
    }

    // The join owns both the prefix and its open cursor. The fallback may
    // never enumerate the left side, so an iterator finally alone is insufficient.
    private sealed class LeftExistenceState : IDisposable
    {
        private readonly ResourceAccount memory = QueryResources.Current.MemoryAccount("Left existence join");
        private readonly long maxBytes;
        private IEnumerator<RecordBatch>? source;
        internal readonly List<RecordBatch> Batches = [];
        internal readonly LeftExistenceKeyMap KeyMap;
        internal long TotalRows { get; private set; }

        internal LeftExistenceState()
        {
            maxBytes = Math.Min(LeftExistenceMaxBytes, memory.AvailableBytes / 4);
            KeyMap = new LeftExistenceKeyMap(memory, maxBytes);
        }

        internal bool Buffer(Relation left, int key, int maxRows, CancellationToken ct)
        {
            bool wide = left.Schema[key].DataType is Int64Type;
            var tracker = new RetainedSize.BatchTracker();
            source = left.Read(ct).GetEnumerator();
            while (source.MoveNext())
            {
                var batch = source.Current;
                if (batch.Length == 0)
                {
                    batch.Dispose();
                    ct.ThrowIfCancellationRequested();
                    continue;
                }
                Batches.Add(batch);
                ct.ThrowIfCancellationRequested();
                long charge = checked(tracker.Add(batch) + 16);
                if (batch.Length > maxRows - TotalRows || charge > maxBytes - memory.HeldBytes ||
                    !memory.TryReserve(charge))
                {
                    // This last batch is also retained across the right build.
                    KeyMap.Dispose();
                    memory.Reserve(charge);
                    return false;
                }
                TotalRows += batch.Length;
                bool added = wide
                    ? KeyMap.AddBatch((Int64Array)batch.Column(key), ct)
                    : KeyMap.AddBatch((Int32Array)batch.Column(key), ct);
                if (!added || memory.HeldBytes > maxBytes)
                {
                    KeyMap.Dispose();
                    return false;
                }
            }
            CloseSource();
            return true;
        }

        internal IEnumerable<RecordBatch> Replay(CancellationToken ct)
        {
            for (int i = 0; i < Batches.Count; i++)
            {
                ct.ThrowIfCancellationRequested();
                var batch = Batches[i];
                Batches[i] = null!;
                // The tracker counted shared backing buffers only once. Keep
                // the charge until the last view leaves the prefix.
                if (i == Batches.Count - 1) memory.Release(memory.HeldBytes);
                yield return batch;
            }
            while (source!.MoveNext()) yield return source.Current;
            CloseSource();
        }

        private void CloseSource()
        {
            var reader = source;
            source = null;
            reader?.Dispose();
        }

        public void Dispose()
        {
            try
            {
                foreach (var batch in Batches) batch?.Dispose();
                CloseSource();
            }
            finally
            {
                KeyMap.Dispose();
                memory.Dispose();
            }
        }
    }

    private sealed class LeftExistenceKeyMap(ResourceAccount memory, long maxBytes) : IDisposable
    {
        private const int InitialCapacity = 64;
        private const int MaximumCapacity = 1 << 22;
        private long[] keys = [];
        private ulong[] matchedBits = [];
        private bool hasZero;
        private bool zeroMatched;
        private bool disposed;

        internal int DistinctCount { get; private set; }
        internal int MatchedCount { get; private set; }
        internal long HeldBytes { get; private set; }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal bool AddBatch<TKey>(PrimitiveArray<TKey> column, CancellationToken ct)
            where TKey : unmanaged, IBinaryInteger<TKey>
        {
            var values = column.Values;
            bool nullable = column.NullCount != 0;
            var validity = column.NullBitmapBuffer.Span;
            int offset = column.Offset;
            for (int i = 0; i < values.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (nullable && !BitUtility.GetBit(validity, offset + i)) continue;
                long k = long.CreateChecked(values[i]);
                if (k == 0)
                {
                    if (!hasZero)
                    {
                        hasZero = true;
                        DistinctCount++;
                    }
                    continue;
                }
                if (!TryInsert(k, ct)) return false;
            }
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private bool TryInsert(long key, CancellationToken ct)
        {
            int nonZero = DistinctCount - (hasZero ? 1 : 0);
            if (keys.Length == 0 || (nonZero + 1) * 4 >= keys.Length * 3)
            {
                if (keys.Length > 0 && ContainsNonZero(key)) return true;
                if (!Grow(ct)) return false;
            }
            int mask = keys.Length - 1;
            int slot = (int)(Mix(key) & (uint)mask);
            while (keys[slot] != 0)
            {
                if (keys[slot] == key) return true;
                slot = (slot + 1) & mask;
            }
            keys[slot] = key;
            DistinctCount++;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private bool ContainsNonZero(long key)
        {
            int mask = keys.Length - 1;
            int slot = (int)(Mix(key) & (uint)mask);
            while (keys[slot] != 0)
            {
                if (keys[slot] == key) return true;
                slot = (slot + 1) & mask;
            }
            return false;
        }

        private bool Grow(CancellationToken ct)
        {
            int nextCap = keys.Length == 0 ? InitialCapacity : keys.Length * 2;
            if (nextCap > MaximumCapacity) return false;
            int bitWords = (nextCap + 63) >> 6;
            long nextBytes = 64L + (long)nextCap * sizeof(long) + (long)bitWords * sizeof(ulong);
            if (nextBytes > maxBytes) return false;
            if (!memory.TryReserve(nextBytes)) return false;
            try
            {
                var nextKeys = new long[nextCap];
                int mask = nextCap - 1;
                for (int i = 0; i < keys.Length; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    long k = keys[i];
                    if (k == 0) continue;
                    int slot = (int)(Mix(k) & (uint)mask);
                    while (nextKeys[slot] != 0) slot = (slot + 1) & mask;
                    nextKeys[slot] = k;
                }
                var nextBits = new ulong[bitWords];
                long prevBytes = HeldBytes;
                keys = nextKeys;
                matchedBits = nextBits;
                HeldBytes = nextBytes;
                if (prevBytes > 0) memory.Release(prevBytes);
                return true;
            }
            catch
            {
                memory.Release(nextBytes);
                throw;
            }
        }

        internal bool Contains(long key) => key == 0 ? hasZero : keys.Length != 0 && ContainsNonZero(key);

        internal int SelectCandidates(IArrowArray column, int[] rows, int count, CancellationToken ct) =>
            column is Int64Array longs ? Select(longs, rows, count, ct) : Select((Int32Array)column, rows, count, ct);

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private int Select<TKey>(PrimitiveArray<TKey> column, int[] rows, int count, CancellationToken ct)
            where TKey : unmanaged, IBinaryInteger<TKey>
        {
            var values = column.Values;
            bool nullable = column.NullCount != 0;
            int kept = 0;
            for (int i = 0; i < count; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                int row = rows[i];
                if (nullable && !column.IsValid(row)) continue;
                long key = long.CreateChecked(values[row]);
                if (Contains(key))
                    rows[kept++] = row;
            }
            return kept;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal bool ProbeRight<TKey>(PrimitiveArray<TKey> column, CancellationToken ct)
            where TKey : unmanaged, IBinaryInteger<TKey>
        {
            var values = column.Values;
            bool nullable = column.NullCount != 0;
            var validity = column.NullBitmapBuffer.Span;
            int offset = column.Offset;
            var table = keys;
            var bits = matchedBits;
            int mask = table.Length - 1;
            int target = DistinctCount;

            for (int i = 0; i < values.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (nullable && !BitUtility.GetBit(validity, offset + i)) continue;
                long k = long.CreateChecked(values[i]);
                if (k == 0)
                {
                    if (hasZero && !zeroMatched)
                    {
                        zeroMatched = true;
                        if (++MatchedCount == target) return true;
                    }
                    continue;
                }
                if (mask < 0) continue;
                int slot = (int)(Mix(k) & (uint)mask);
                while (table[slot] != 0)
                {
                    if (table[slot] == k)
                    {
                        ulong bit = 1UL << (slot & 63);
                        int word = slot >> 6;
                        if ((bits[word] & bit) == 0)
                        {
                            bits[word] |= bit;
                            if (++MatchedCount == target) return true;
                        }
                        break;
                    }
                    slot = (slot + 1) & mask;
                }
            }
            return MatchedCount == target;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal int SelectLeft<TKey>(PrimitiveArray<TKey> column, bool keepMatches, int[] indices, CancellationToken ct)
            where TKey : unmanaged, IBinaryInteger<TKey>
        {
            var values = column.Values;
            bool nullable = column.NullCount != 0;
            var validity = column.NullBitmapBuffer.Span;
            int offset = column.Offset;
            var table = keys;
            var bits = matchedBits;
            int mask = table.Length - 1;
            int selected = 0;

            for (int i = 0; i < values.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                bool matched = false;
                if (!nullable || BitUtility.GetBit(validity, offset + i))
                {
                    long k = long.CreateChecked(values[i]);
                    if (k == 0) matched = zeroMatched;
                    else if (mask >= 0)
                    {
                        int slot = (int)(Mix(k) & (uint)mask);
                        while (table[slot] != 0)
                        {
                            if (table[slot] == k)
                            {
                                matched = (bits[slot >> 6] & (1UL << (slot & 63))) != 0;
                                break;
                            }
                            slot = (slot + 1) & mask;
                        }
                    }
                }
                if (matched == keepMatches) indices[selected++] = i;
            }
            return selected;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static ulong Mix(long key)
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
            matchedBits = [];
            if (HeldBytes > 0)
            {
                memory.Release(HeldBytes);
                HeldBytes = 0;
            }
        }
    }
}
