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
        if (options.BatchSize < 512) return false;
        var lc = left.Estimate?.Invoke(ct);
        if (lc is { ExactRows: true } && lc.Rows > maxLeftRows) return false;
        var rc = right.Estimate?.Invoke(ct);
        if (lc is null && rc is null) return false;
        if (lc is not null && rc is not null && lc.Rows > rc.Rows && lc.PredictedRows is null && lc.Source != "inner-join")
            return false;
        if (rc is not null && rc.Rows > options.MaxStateRows / 2) return true;
        return rc is null && (existence || lc?.PredictedRows is not null || lc?.Source == "inner-join");
    }

    // Buffer a small single-integer-key left input for Semi/Anti or proven-unique
    // key-only Inner joins, stream right once to mark matches, and emit left rows.
    // If left exceeds the bounded budget, hand the buffered prefix plus remaining
    // left stream back to the caller without reopening left.
    private static bool TryBufferLeftExistence(
        Relation left, int leftKey, EngineOptions options, ResourceAccount memory, CancellationToken ct,
        out LeftExistenceState? state, out Relation replayLeft)
    {
        state = null;
        replayLeft = left;

        int maxLeftRows = Math.Min(options.MaxStateRows / 4, LeftExistenceMaxRows);
        long available = memory.AvailableBytes;
        if (maxLeftRows < 64 || available < LeftExistenceMinAvailableBytes) return false;
        long maxLeftBytes = Math.Min(LeftExistenceMaxBytes, available / 4);

        var batches = new List<RecordBatch>();
        var tracker = new RetainedSize.BatchTracker();
        var keyMap = new LeftExistenceKeyMap(memory, maxLeftBytes);
        IEnumerator<RecordBatch>? enumerator = null;
        long totalRows = 0;
        long bufferedBytes = 0;
        bool overflowed = false;
        bool wide = left.Schema[leftKey].DataType is Int64Type;

        try
        {
            enumerator = left.Read(ct).GetEnumerator();
            while (enumerator.MoveNext())
            {
                ct.ThrowIfCancellationRequested();
                var batch = enumerator.Current;
                if (batch.Length == 0)
                {
                    batch.Dispose();
                    continue;
                }

                long nextRows = totalRows + batch.Length;
                long addedBytes = tracker.Add(batch) + 16L;
                if (nextRows > maxLeftRows || bufferedBytes + addedBytes + keyMap.HeldBytes > maxLeftBytes ||
                    !memory.TryReserve(addedBytes))
                {
                    batches.Add(batch);
                    overflowed = true;
                    break;
                }

                bufferedBytes += addedBytes;
                totalRows = nextRows;
                batches.Add(batch);

                bool added = wide
                    ? keyMap.AddBatch((Int64Array)batch.Column(leftKey), ct)
                    : keyMap.AddBatch((Int32Array)batch.Column(leftKey), ct);
                if (!added || bufferedBytes + keyMap.HeldBytes > maxLeftBytes)
                {
                    overflowed = true;
                    break;
                }
            }

            if (!overflowed)
            {
                enumerator.Dispose();
                enumerator = null;
                state = new LeftExistenceState(batches, keyMap, totalRows, bufferedBytes, memory);
                return true;
            }

            keyMap.Dispose();
            if (bufferedBytes > 0) memory.Release(bufferedBytes);
            var carriedBatches = batches;
            var carriedEnum = enumerator;
            batches = [];
            enumerator = null;
            replayLeft = new Relation(left.Schema, token => ReplayBufferedLeft(carriedBatches, carriedEnum, token));
            return false;
        }
        catch
        {
            keyMap.Dispose();
            foreach (var b in batches) b.Dispose();
            enumerator?.Dispose();
            if (bufferedBytes > 0) memory.Release(bufferedBytes);
            throw;
        }
    }

    private static IEnumerable<RecordBatch> ReplayBufferedLeft(
        List<RecordBatch> prefix, IEnumerator<RecordBatch> remainder, CancellationToken ct)
    {
        int index = 0;
        try
        {
            for (; index < prefix.Count; index++)
            {
                ct.ThrowIfCancellationRequested();
                var batch = prefix[index];
                prefix[index] = null!;
                yield return batch;
            }
            while (remainder.MoveNext())
            {
                ct.ThrowIfCancellationRequested();
                yield return remainder.Current;
            }
        }
        finally
        {
            for (; index < prefix.Count; index++)
                prefix[index]?.Dispose();
            remainder.Dispose();
        }
    }

    private static IEnumerable<RecordBatch> ExecuteLeftExistence(
        LeftExistenceState state, Relation right, int leftKey, int rightKey, JoinMode mode,
        EngineOptions options, CancellationToken ct)
    {
        using (state)
        {
            bool keepMatches = mode != JoinMode.Anti;
            if (state.TotalRows == 0) yield break;

            bool wide = right.Schema[rightKey].DataType is Int64Type;
            if (state.KeyMap.DistinctCount > 0)
            {
                // A total filter can drop definite misses before gathering the
                // selected key column. Only emitted batches may mark left keys,
                // including when the source falls back to its ordinary reader.
                var input = options.RuntimeJoinFilters && right.ReadProbe is { } readProbe
                    ? readProbe(new ProbeSelection(rightKey, state.KeyMap.SelectCandidates), ct)
                    : right.Read(ct);
                foreach (var batch in input)
                {
                    using (batch)
                    {
                        if (batch.Length == 0) continue;
                        bool allMatched = wide
                            ? state.KeyMap.ProbeRight((Int64Array)batch.Column(rightKey), ct)
                            : state.KeyMap.ProbeRight((Int32Array)batch.Column(rightKey), ct);
                        if (allMatched) break;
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
    }

    private sealed class LeftExistenceState(
        List<RecordBatch> batches, LeftExistenceKeyMap keyMap, long totalRows,
        long bufferedBytes, ResourceAccount memory) : IDisposable
    {
        internal readonly List<RecordBatch> Batches = batches;
        internal readonly LeftExistenceKeyMap KeyMap = keyMap;
        internal readonly long TotalRows = totalRows;
        private bool disposed;

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
            for (int i = 0; i < Batches.Count; i++)
            {
                Batches[i]?.Dispose();
                Batches[i] = null!;
            }
            KeyMap.Dispose();
            if (bufferedBytes > 0) memory.Release(bufferedBytes);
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
                if (key == 0 ? hasZero : keys.Length != 0 && ContainsNonZero(key))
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
