using System.Runtime.CompilerServices;
using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    // Store small sets as chains of inline integers. No hashing is needed for
    // ascending runs. A late regression indexes every earlier group, and long
    // runs promote to a hash set to bound the number of comparisons per row.
    private sealed class IntegerPairCounts(ResourceAccount memory, EngineOptions options)
    {
        private const int InlineLimit = 16, LinkBytes = 80, HashBytes = 144;

        // Store the null flag in the padding after the link index. A nullable
        // long followed by an int would occupy 24 bytes instead of 16.
        private readonly struct Link(long? value, int previous)
        {
            private readonly long number = value.GetValueOrDefault();
            internal readonly int Previous = previous;
            private readonly bool missing = !value.HasValue;
            internal long? Value => missing ? null : number;
        }

        private struct Entry
        {
            internal long? Key;
            internal int Count, Last;
            internal HashSet<long?>? Large;
        }

        // Keep stable integer slots without repeatedly copying the entire
        // relation on growth. Only the first page grows, so tiny groups do
        // not pay for a full page. Both page types fit below the LOH threshold.
        private sealed class Pages<T> where T : struct
        {
            private const int Size = 2048;
            private readonly List<T[]> pages = [];
            internal int Count { get; private set; }
            internal ref T this[int slot] => ref pages[slot / Size][slot % Size];

            internal int Append(T value)
            {
                int slot = Count;
                if (slot % Size == 0) pages.Add(new T[slot == 0 ? 4 : Size]);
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

        private readonly Pages<Entry> entries = new();
        private readonly Pages<Link> links = new();
        private Dictionary<IntegerGroup, int>? index;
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
                ref var entry = ref Find(IntegerGroup.Read(keys, row), token);
                AddValue(ref entry, IntegerGroup.Read(values, row).Value);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private void AddRuns<T>(PrimitiveArray<T> keys, IArrowArray values, CancellationToken token)
            where T : struct, IBinaryInteger<T>
        {
            var input = keys.Values;
            var narrow = values is Int32Array ints ? ints.Values : default;
            var wide = values is Int64Array longs ? longs.Values : default;
            Span<long> unique = stackalloc long[InlineLimit];
            for (int row = 0; row < input.Length;)
            {
                token.ThrowIfCancellationRequested();
                T key = input[row];
                ref var entry = ref Find(new(long.CreateChecked(key)), token);
                if (entry.Count == 0)
                {
                    // A new group has no older values to check. Deduplicate
                    // its first small run locally, then keep every distinct
                    // value in the normal chain for later batches or disorder.
                    int end = row, count = 0;
                    do
                    {
                        long value = narrow.IsEmpty ? wide[end] : narrow[end];
                        int i = 0;
                        while (i < count && unique[i] != value) i++;
                        if (i == count) unique[count++] = value;
                        end++;
                    }
                    while (end - row < InlineLimit && end < input.Length && input[end] == key);

                    // Replay one by one near either limit. This preserves
                    // admission order, eviction and the first failing quota.
                    if (Distinct + count <= options.MaxStateRows && memory.TryReserve(count * LinkBytes))
                    {
                        for (int i = 0; i < count; i++)
                            entry.Last = links.Append(new(unique[i], entry.Last));
                        entry.Count = count;
                        Distinct += count;
                        row = end;
                        if (row == input.Length || input[row] != key) continue;
                    }
                }
                do
                {
                    if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                    AddValue(ref entry, narrow.IsEmpty ? wide[row] : narrow[row]);
                    row++;
                }
                while (row < input.Length && input[row] == key);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private void AddValue(ref Entry entry, long? value)
        {
            if (entry.Large is { } set)
            {
                if (set.Contains(value)) return;
                Admit(HashBytes);
                set.Add(value);
            }
            else
            {
                for (int slot = entry.Last; slot >= 0; slot = links[slot].Previous)
                    if (links[slot].Value == value) return;
                if (entry.Count == InlineLimit)
                {
                    Admit(HashBytes + InlineLimit * (HashBytes - LinkBytes));
                    var large = new HashSet<long?>(InlineLimit + 1) { value };
                    for (int i = entry.Last; i >= 0; i = links[i].Previous) large.Add(links[i].Value);
                    entry.Large = large;
                }
                else
                {
                    Admit(LinkBytes);
                    entry.Last = links.Append(new(value, entry.Last));
                }
            }
            entry.Count++;
        }

        private void Admit(int bytes)
        {
            GuardState("Integer distinct count", Distinct + 1, options);
            memory.Reserve(bytes);
            Distinct++;
        }

        private ref Entry Find(IntegerGroup key, CancellationToken token)
        {
            if (entries.Count > 0)
            {
                if (entries[^1].Key == key.Value) return ref entries[^1];
                if (index is null && Nullable.Compare(key.Value, entries[^1].Key) < 0)
                {
                    index = new(entries.Count);
                    for (int i = 0; i < entries.Count; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        index.Add(new(entries[i].Key), i);
                    }
                }
                if (index is not null && index.TryGetValue(key, out int position))
                    return ref entries[position];
            }
            GuardState("Integer distinct count", Distinct + 1, options);
            memory.Reserve(112);
            index?.Add(key, entries.Count);
            entries.Append(new() { Key = key.Value, Last = -1 });
            return ref entries[^1];
        }

        internal IEnumerable<RecordBatch> Emit(Schema output, int batchSize, CancellationToken token)
        {
            for (int start = 0; start < entries.Count;)
            {
                int count = Math.Min(entries.Count - start, batchSize);
                bool narrow = output[0].DataType is Int32Type;
                var ints = narrow ? new Int32Array.Builder() : null;
                var longs = narrow ? null : new Int64Array.Builder();
                var counts = new Int64Array.Builder();
                ints?.Reserve(count);
                longs?.Reserve(count);
                counts.Reserve(count);
                for (int i = start; i < start + count; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    var group = entries[i];
                    if (narrow) ints!.Append((int?)group.Key);
                    else longs!.Append(group.Key);
                    counts.Append(group.Count);
                }
                yield return new RecordBatch(output, [narrow ? ints!.Build() : longs!.Build(), counts.Build()], count);
                start += count;
            }
        }
    }
}
