using System.Buffers;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // Store small sets in pooled unmanaged pages with zero GC references.
    // Ascending non-null runs write contiguous 8-byte values without hashing
    // or link pointers; late disorder indexes earlier groups and migrates
    // revisited groups to links or a side hash set cleanly.
    private sealed class IntegerPairCounts(ResourceAccount memory, EngineOptions options) : IDisposable
    {
        private const int InlineLimit = 16, LinkBytes = 80, HashBytes = 144, EntryBytes = 112;

        // Store the null flag in the padding after the link index. A nullable
        // long followed by an int would occupy 24 bytes instead of 16.
        private readonly struct Link(long? value, int previous)
        {
            private readonly long number = value.GetValueOrDefault();
            internal readonly int Previous = previous;
            private readonly bool missing = !value.HasValue;
            internal long? Value => missing ? null : number;
        }

        // Pure unmanaged 16-byte entry (zero GC pointers):
        //   Ref >= 0: start slot of Count contiguous non-null values in inlineValues
        //   Ref < 0 (and != int.MinValue): ~Ref is head slot in links
        //   Ref == int.MinValue: promoted to largeSets[entryIndex]
        private struct Entry
        {
            internal long Key;
            internal int Count;
            internal int Ref;
        }

        private readonly PooledPages<Entry> entries = new();
        private readonly PooledPages<long> inlineValues = new();
        private PooledPages<Link>? links;
        private Dictionary<long, int>? index;
        private Dictionary<int, HashSet<long?>>? largeSets;
        private int nullEntryIndex = -1;
        private long lastNonNullKey;
        private bool hasLastNonNullKey;

        internal long Distinct { get; private set; }
        internal bool Ordered => index is null;

        internal void Add(RecordBatch batch, int first, CancellationToken token)
        {
            var keys = batch.Column(first);
            var values = batch.Column(1 - first);
            if (keys.NullCount == 0 && values.NullCount == 0)
            {
                if (keys is Int32Array narrow) AddRuns(narrow, values, token);
                else AddRuns((Int64Array)keys, values, token);
                return;
            }
            for (int row = 0; row < batch.Length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                int slot = Find(IntegerGroup.Read(keys, row).Value, token);
                AddValue(slot, IntegerGroup.Read(values, row).Value);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private void AddRuns<T>(PrimitiveArray<T> keys, IArrowArray values, CancellationToken token)
            where T : struct, IBinaryInteger<T>
        {
            var input = keys.Values;
            if (input.Length == 0) return;
            var narrow = values is Int32Array ints ? ints.Values : default;
            var wide = values is Int64Array longs ? longs.Values : default;
            Span<long> unique = stackalloc long[InlineLimit];

            // When ample state-row and memory headroom exist for the entire
            // batch, accumulate reservations locally and commit once.
            long maxBatchBytes = (long)input.Length * (EntryBytes + LinkBytes);
            bool fastAdmit = Distinct + input.Length <= options.MaxStateRows &&
                memory.AvailableBytes >= maxBatchBytes;
            long pendingGroups = 0, pendingDistinct = 0;

            int row = 0;
            try
            {
                if (fastAdmit && index is null)
                {
                    while (row < input.Length)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        T rawKey = input[row];
                        long key = long.CreateChecked(rawKey);
                        if (!hasLastNonNullKey || key > lastNonNullKey)
                        {
                            int end = row, count = 0;
                            do
                            {
                                long value = narrow.IsEmpty ? wide[end] : narrow[end];
                                int i = 0;
                                while (i < count && unique[i] != value) i++;
                                if (i == count) unique[count++] = value;
                                end++;
                            }
                            while (end - row < InlineLimit && end < input.Length && input[end] == rawKey);

                            int startRef = inlineValues.Count;
                            for (int i = 0; i < count; i++) inlineValues.Append(unique[i]);
                            int slot = entries.Append(new Entry { Key = key, Count = count, Ref = startRef });
                            lastNonNullKey = key;
                            hasLastNonNullKey = true;
                            pendingGroups++;
                            pendingDistinct += count;
                            Distinct += count;
                            row = end;
                            if (row == input.Length || input[row] != rawKey) continue;

                            // Group exceeded InlineLimit rows in one run: commit
                            // pending bytes before continuing on the general path.
                            FlushPending();
                            do
                            {
                                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                                AddValue(slot, narrow.IsEmpty ? wide[row] : narrow[row]);
                                row++;
                            }
                            while (row < input.Length && input[row] == rawKey);
                            // Recheck fastAdmit after general path may have used more bytes.
                            long remaining = input.Length - row;
                            fastAdmit = Distinct + remaining <= options.MaxStateRows &&
                                memory.AvailableBytes >= remaining * (EntryBytes + LinkBytes);
                            if (!fastAdmit) break;
                            continue;
                        }
                        if (key == lastNonNullKey)
                        {
                            FlushPending();
                            int slot = entries.Count - 1;
                            do
                            {
                                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                                AddValue(slot, narrow.IsEmpty ? wide[row] : narrow[row]);
                                row++;
                            }
                            while (row < input.Length && input[row] == rawKey);
                            long remaining = input.Length - row;
                            fastAdmit = Distinct + remaining <= options.MaxStateRows &&
                                memory.AvailableBytes >= remaining * (EntryBytes + LinkBytes);
                            if (!fastAdmit) break;
                            continue;
                        }
                        // Regression detected: flush pending reservations and fall through.
                        FlushPending();
                        break;
                    }
                    FlushPending();
                }

                while (row < input.Length)
                {
                    if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                    T rawKey = input[row];
                    long key = long.CreateChecked(rawKey);
                    int slot = Find(key, token);
                    ref var entry = ref entries[slot];
                    if (entry.Count == 0)
                    {
                        int end = row, count = 0;
                        do
                        {
                            long value = narrow.IsEmpty ? wide[end] : narrow[end];
                            int i = 0;
                            while (i < count && unique[i] != value) i++;
                            if (i == count) unique[count++] = value;
                            end++;
                        }
                        while (end - row < InlineLimit && end < input.Length && input[end] == rawKey);

                        // Replay one by one near either limit. This preserves
                        // admission order, eviction and the first failing quota.
                        if (Distinct + count <= options.MaxStateRows && memory.TryReserve((long)count * LinkBytes))
                        {
                            int startRef = inlineValues.Count;
                            for (int i = 0; i < count; i++) inlineValues.Append(unique[i]);
                            entry.Ref = startRef;
                            entry.Count = count;
                            Distinct += count;
                            row = end;
                            if (row == input.Length || input[row] != rawKey) continue;
                        }
                    }
                    do
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        AddValue(slot, narrow.IsEmpty ? wide[row] : narrow[row]);
                        row++;
                    }
                    while (row < input.Length && input[row] == rawKey);
                }
            }
            finally
            {
                if (pendingGroups > 0 || pendingDistinct > 0)
                {
                    long bytes = pendingGroups * EntryBytes + pendingDistinct * LinkBytes;
                    pendingGroups = 0;
                    pendingDistinct = 0;
                    memory.TryReserve(bytes);
                }
            }

            void FlushPending()
            {
                if (pendingGroups == 0 && pendingDistinct == 0) return;
                long bytes = pendingGroups * EntryBytes + pendingDistinct * LinkBytes;
                pendingGroups = 0;
                pendingDistinct = 0;
                memory.Reserve(bytes);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private void AddValue(int slot, long? value)
        {
            ref var entry = ref entries[slot];
            if (entry.Ref == int.MinValue)
            {
                var set = largeSets![slot];
                if (set.Contains(value)) return;
                Admit(HashBytes);
                set.Add(value);
                entry.Count++;
                return;
            }
            if (entry.Ref >= 0)
            {
                int start = entry.Ref;
                int count = entry.Count;
                if (value is long nonNull)
                {
                    for (int i = 0; i < count; i++)
                        if (inlineValues[start + i] == nonNull) return;
                    if (count == InlineLimit)
                    {
                        Admit(HashBytes + InlineLimit * (HashBytes - LinkBytes));
                        var large = new HashSet<long?>(InlineLimit + 1) { nonNull };
                        for (int i = 0; i < count; i++) large.Add(inlineValues[start + i]);
                        (largeSets ??= [])[slot] = large;
                        entry.Ref = int.MinValue;
                        entry.Count = count + 1;
                        return;
                    }
                    if (count == 0 || start + count == inlineValues.Count)
                    {
                        Admit(LinkBytes);
                        int appended = inlineValues.Append(nonNull);
                        if (count == 0) entry.Ref = appended;
                        entry.Count = count + 1;
                        return;
                    }
                }
                else if (count == InlineLimit)
                {
                    Admit(HashBytes + InlineLimit * (HashBytes - LinkBytes));
                    var large = new HashSet<long?>(InlineLimit + 1) { null };
                    for (int i = 0; i < count; i++) large.Add(inlineValues[start + i]);
                    (largeSets ??= [])[slot] = large;
                    entry.Ref = int.MinValue;
                    entry.Count = count + 1;
                    return;
                }

                // Migrate this group's inline values into the link store (either
                // a null value arrived or late disorder hit a non-tail group).
                Admit(LinkBytes);
                links ??= new();
                int head = -1;
                for (int i = 0; i < count; i++)
                    head = links.Append(new Link(inlineValues[start + i], head));
                head = links.Append(new Link(value, head));
                entry.Ref = ~head;
                entry.Count = count + 1;
                return;
            }

            // Linked mode (entry.Ref < 0 && != int.MinValue)
            var linkStore = links!;
            int curHead = ~entry.Ref;
            for (int l = curHead; l >= 0; l = linkStore[l].Previous)
                if (linkStore[l].Value == value) return;
            if (entry.Count == InlineLimit)
            {
                Admit(HashBytes + InlineLimit * (HashBytes - LinkBytes));
                var large = new HashSet<long?>(InlineLimit + 1) { value };
                for (int l = curHead; l >= 0; l = linkStore[l].Previous) large.Add(linkStore[l].Value);
                (largeSets ??= [])[slot] = large;
                entry.Ref = int.MinValue;
            }
            else
            {
                Admit(LinkBytes);
                int nextHead = linkStore.Append(new Link(value, curHead));
                entry.Ref = ~nextHead;
            }
            entry.Count++;
        }

        private void Admit(int bytes)
        {
            GuardState("Integer distinct count", Distinct + 1, options);
            memory.Reserve(bytes);
            Distinct++;
        }

        private int Find(long? key, CancellationToken token)
        {
            if (key is not long nonNull)
            {
                if (nullEntryIndex >= 0) return nullEntryIndex;
                if (index is null && hasLastNonNullKey) BuildIndex(token);
                GuardState("Integer distinct count", Distinct + 1, options);
                memory.Reserve(EntryBytes);
                nullEntryIndex = entries.Append(new Entry { Key = 0, Count = 0, Ref = 0 });
                return nullEntryIndex;
            }

            if (index is null)
            {
                if (hasLastNonNullKey)
                {
                    if (nonNull == lastNonNullKey) return entries.Count - 1;
                    if (nonNull < lastNonNullKey) BuildIndex(token);
                }
            }
            if (index is not null)
            {
                if (index.TryGetValue(nonNull, out int existing)) return existing;
            }

            GuardState("Integer distinct count", Distinct + 1, options);
            memory.Reserve(EntryBytes);
            int slot = entries.Append(new Entry { Key = nonNull, Count = 0, Ref = 0 });
            if (index is not null) index.Add(nonNull, slot);
            else
            {
                lastNonNullKey = nonNull;
                hasLastNonNullKey = true;
            }
            return slot;
        }

        private void BuildIndex(CancellationToken token)
        {
            index = new(entries.Count);
            for (int i = 0; i < entries.Count; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (i != nullEntryIndex) index.Add(entries[i].Key, i);
            }
        }

        internal IEnumerable<RecordBatch> Emit(Schema output, int batchSize, CancellationToken token,
            CountCondition? condition = null)
        {
            // Fast direct Arrow buffer emission when no null keys are present.
            bool narrow = output[0].DataType is Int32Type;
            bool noNullKeys = nullEntryIndex < 0;
            int total = entries.Count;
            int pageShift = PooledPages<Entry>.Shift;
            int pageMask = PooledPages<Entry>.Mask;

            if (BitConverter.IsLittleEndian && noNullKeys)
            {
                for (int start = 0; start < total;)
                {
                    token.ThrowIfCancellationRequested();
                    int count = Math.Min(total - start, batchSize);
                    if (condition is null)
                    {
                        byte[] keyBytes = new byte[checked(count * (narrow ? sizeof(int) : sizeof(long)))];
                        byte[] countBytes = new byte[checked(count * sizeof(long))];
                        var dstCounts = MemoryMarshal.Cast<byte, long>(countBytes.AsSpan());
                        if (narrow)
                        {
                            var dstKeys = MemoryMarshal.Cast<byte, int>(keyBytes.AsSpan());
                            for (int i = 0; i < count; i++)
                            {
                                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                                int idx = start + i;
                                ref readonly var g = ref entries.Page(idx >> pageShift)[idx & pageMask];
                                dstKeys[i] = checked((int)g.Key);
                                dstCounts[i] = g.Count;
                            }
                            start += count;
                            yield return new RecordBatch(output, [
                                new Int32Array(new ArrowBuffer(keyBytes), ArrowBuffer.Empty, count, 0, 0),
                                new Int64Array(new ArrowBuffer(countBytes), ArrowBuffer.Empty, count, 0, 0)
                            ], count);
                        }
                        else
                        {
                            var dstKeys = MemoryMarshal.Cast<byte, long>(keyBytes.AsSpan());
                            for (int i = 0; i < count; i++)
                            {
                                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                                int idx = start + i;
                                ref readonly var g = ref entries.Page(idx >> pageShift)[idx & pageMask];
                                dstKeys[i] = g.Key;
                                dstCounts[i] = g.Count;
                            }
                            start += count;
                            yield return new RecordBatch(output, [
                                new Int64Array(new ArrowBuffer(keyBytes), ArrowBuffer.Empty, count, 0, 0),
                                new Int64Array(new ArrowBuffer(countBytes), ArrowBuffer.Empty, count, 0, 0)
                            ], count);
                        }
                        continue;
                    }

                    // Filtered key-only emission: collect matching keys in a rented
                    // buffer, then copy once into an exact-sized Arrow buffer.
                    int written = 0;
                    if (narrow)
                    {
                        int[] scratch = ArrayPool<int>.Shared.Rent(count);
                        IArrowArray? built = null;
                        try
                        {
                            for (int i = 0; i < count; i++)
                            {
                                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                                int idx = start + i;
                                ref readonly var g = ref entries.Page(idx >> pageShift)[idx & pageMask];
                                if (!condition.Matches(g.Count)) continue;
                                scratch[written++] = checked((int)g.Key);
                            }
                            if (written > 0)
                            {
                                byte[] keyBytes = new byte[checked(written * sizeof(int))];
                                scratch.AsSpan(0, written).CopyTo(MemoryMarshal.Cast<byte, int>(keyBytes.AsSpan()));
                                built = new Int32Array(new ArrowBuffer(keyBytes), ArrowBuffer.Empty, written, 0, 0);
                            }
                        }
                        finally { ArrayPool<int>.Shared.Return(scratch, clearArray: false); }
                        start += count;
                        QueryResources.Current.RecordFilteredDistinctCount(count, count - written);
                        if (built is not null) yield return new RecordBatch(output, [built], written);
                    }
                    else
                    {
                        long[] scratch = ArrayPool<long>.Shared.Rent(count);
                        IArrowArray? built = null;
                        try
                        {
                            for (int i = 0; i < count; i++)
                            {
                                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                                int idx = start + i;
                                ref readonly var g = ref entries.Page(idx >> pageShift)[idx & pageMask];
                                if (!condition.Matches(g.Count)) continue;
                                scratch[written++] = g.Key;
                            }
                            if (written > 0)
                            {
                                byte[] keyBytes = new byte[checked(written * sizeof(long))];
                                scratch.AsSpan(0, written).CopyTo(MemoryMarshal.Cast<byte, long>(keyBytes.AsSpan()));
                                built = new Int64Array(new ArrowBuffer(keyBytes), ArrowBuffer.Empty, written, 0, 0);
                            }
                        }
                        finally { ArrayPool<long>.Shared.Return(scratch, clearArray: false); }
                        start += count;
                        QueryResources.Current.RecordFilteredDistinctCount(count, count - written);
                        if (built is not null) yield return new RecordBatch(output, [built], written);
                    }
                }
                yield break;
            }

            // General nullable key emission path.
            for (int start = 0; start < total;)
            {
                int count = Math.Min(total - start, batchSize);
                var ints = narrow ? new Int32Array.Builder() : null;
                var longs = narrow ? null : new Int64Array.Builder();
                var counts = condition is null ? new Int64Array.Builder() : null;
                ints?.Reserve(count);
                longs?.Reserve(count);
                counts?.Reserve(count);
                int written = 0;
                for (int i = start; i < start + count; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    ref readonly var group = ref entries[i];
                    if (condition is not null && !condition.Matches(group.Count)) continue;
                    long? key = i == nullEntryIndex ? null : group.Key;
                    if (narrow) ints!.Append((int?)key);
                    else longs!.Append(key);
                    counts?.Append(group.Count);
                    written++;
                }
                start += count;
                if (condition is not null)
                    QueryResources.Current.RecordFilteredDistinctCount(count, count - written);
                if (written == 0) continue;

                IArrowArray keys = narrow ? ints!.Build() : longs!.Build();
                yield return new RecordBatch(output, counts is null ? [keys] : [keys, counts.Build()], written);
            }
        }

        public void Dispose()
        {
            entries.Dispose();
            inlineValues.Dispose();
            links?.Dispose();
        }
    }
}
