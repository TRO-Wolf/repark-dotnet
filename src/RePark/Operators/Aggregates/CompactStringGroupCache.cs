using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private static void GroupStrings(RecordBatch batch, int[] keys, Metric[] metrics,
        Dictionary<GroupKey, Accumulator[]> groups, EngineOptions options, ResourceAccount memory,
        CancellationToken token, ReadOnlySpan<int> positions = default)
    {
        var resources = QueryResources.Current;
        using var scratch = resources.MemoryAccount("String group hints");
        long available = scratch.AvailableBytes;
        var cache = CompactStringGroupCache.TryCreate(batch.Schema, keys, scratch, ref available);
        var coefficients = cache is not null && options.BatchDecimalExpressions && options.FuseMultiAggregate
            ? TryBindDecimalGroupInputs(batch, metrics, scratch) : null;
        var first = new StringKeyReader((StringArray)batch.Column(keys[0]));
        var second = keys.Length == 2 ? new StringKeyReader((StringArray)batch.Column(keys[1])) : default;
        long fixedBytes = GroupStateBytes(metrics.Length);
        long headroom = (long)Accumulator.DecimalRetainedBytes * metrics.Length;
        int count = positions.IsEmpty ? batch.Length : positions.Length;
        for (int r = 0; r < count; r++)
        {
            if ((r & 1023) == 0) token.ThrowIfCancellationRequested();
            int row = positions.IsEmpty ? r : positions[r];
            var compact = default(CompactStringGroupCache.Key);
            bool eligible = cache is not null && first.TryRead(second, row, out compact);
            Accumulator[]? state = null;
            if (!eligible || !cache!.TryGet(compact, out state))
            {
                var key = GroupKey.Read(batch, row, keys);
                if (!groups.TryGetValue(key, out state))
                {
                    GuardState("Hash aggregate", groups.Count + 1L, options);
                    long bytes = fixedBytes + key.PayloadBytes;
                    if (bytes > memory.AvailableBytes) Release();
                    memory.Reserve(bytes);
                    state = new Accumulator[metrics.Length];
                    groups.Add(key, state);
                }
                if (eligible) cache?.Set(compact, state);
            }
            if (headroom > memory.AvailableBytes) Release();
            if (coefficients is not null)
            {
                for (int i = 0; i < coefficients.Length; i++)
                    state![i].AddPresent(coefficients[i].Span, row, memory);
            }
            else
                for (int i = 0; i < metrics.Length; i++) state![i].Add(metrics[i], batch, row, memory);
        }
        Release();

        void Release()
        {
            if (cache is null) return;
            resources.RecordCompactStringGroups(cache.Hits, cache.Misses);
            cache = null;
            coefficients = null;
            scratch.Release(scratch.HeldBytes);
        }
    }

    // Bind null-free inputs once per batch. Empty buffers stand for COUNT
    // (including COUNT of a non-null column). Any nullable batch falls back
    // to the ordinary per-metric validity checks, using the same accumulators.
    private static ReadOnlyMemory<byte>[]? TryBindDecimalGroupInputs(RecordBatch batch, Metric[] metrics,
        ResourceAccount scratch)
    {
        if (metrics.Length < 2) return null;
        foreach (var metric in metrics)
        {
            if (metric.Kind != AggregateKind.Count &&
                (metric.Kind is not (AggregateKind.Sum or AggregateKind.Avg) || metric.DecimalInput is null)) return null;
            if (metric.Input >= 0 && batch.Column(metric.Input).NullCount != 0) return null;
        }
        long bytes = 32L + (long)Unsafe.SizeOf<ReadOnlyMemory<byte>>() * metrics.Length;
        if (bytes > scratch.AvailableBytes / 16 || !scratch.TryReserve(bytes)) return null;
        var inputs = new ReadOnlyMemory<byte>[metrics.Length];
        for (int i = 0; i < inputs.Length; i++)
        {
            if (metrics[i].Kind == AggregateKind.Count) continue;
            var array = (Decimal128Array)batch.Column(metrics[i].Input);
            inputs[i] = array.Data.Buffers[1].Memory.Slice(array.Offset * 16, batch.Length * 16);
        }
        return inputs;
    }

    // A fixed-size, direct-mapped hint for the generic grouping dictionary.
    // Entries own only inline bytes and references to already-owned states;
    // they never retain an Arrow batch, string, or a second managed GroupKey.
    private sealed class CompactStringGroupCache
    {
        private const int SlotCount = 64;
        private readonly Entry[] entries = new Entry[SlotCount];
        private struct Entry
        {
            internal Key Key;
            internal Accumulator[]? State;
        }

        internal readonly record struct Key(ulong First, ulong Second, uint Lengths)
        {
            internal int Slot
            {
                get
                {
                    // Two single-byte keys fit in one word. Use both bytes in
                    // one multiplicative hash; entry equality still checks the
                    // complete key before a state can be reused.
                    if (Lengths == 0x22)
                        return (int)(((First | (Second << 8)) * 0x9e3779b97f4a7c15UL) >> 58);
                    ulong hash = First ^ BitOperations.RotateLeft(Second, 23) ^ Lengths * 0x9e3779b97f4a7c15UL;
                    hash = (hash ^ (hash >> 30)) * 0xbf58476d1ce4e5b9UL;
                    hash = (hash ^ (hash >> 27)) * 0x94d049bb133111ebUL;
                    return (int)(hash ^ (hash >> 31)) & (SlotCount - 1);
                }
            }
        }

        internal long Hits { get; private set; }
        internal long Misses { get; private set; }

        internal static CompactStringGroupCache? TryCreate(Schema schema, int[] keys,
            ResourceAccount memory, ref long allowance)
        {
            if (keys.Length is < 1 or > 2 || keys.Any(i => schema[i].DataType is not StringType)) return null;
            long bytes = 88L + Unsafe.SizeOf<Entry>() * SlotCount;
            // This optional accelerator must leave ample room for the actual
            // groups and decimal widening. Tight budgets use the original path.
            if (bytes > allowance / 16 || !memory.TryReserve(bytes)) return null;
            allowance -= bytes;
            return new CompactStringGroupCache();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryGet(Key key, out Accumulator[]? state)
        {
            ref var entry = ref entries[key.Slot];
            if (entry.Key == key)
            {
                Hits++;
                state = entry.State;
                return true;
            }
            Misses++;
            state = null;
            return false;
        }

        // Consume only the prefix whose keys already have resident states.
        // A miss belongs to the ordinary admission loop, including its counters.
        // Release optional bindings before adding any key or yielding overflow.
        internal int AddResidentPrefix(RecordBatch batch, StringArray first, StringArray? second,
            Metric[] metrics, ResourceAccount memory, CancellationToken token)
        {
            using var scratch = QueryResources.Current.MemoryAccount("Adaptive decimal inputs");
            var inputs = TryBindDecimalGroupInputs(batch, metrics, scratch);
            if (inputs is null) return 0;

            var left = new StringKeyReader(first);
            var right = second is null ? default : new StringKeyReader(second);
            long headroom = (long)Accumulator.DecimalRetainedBytes * metrics.Length;
            int row = 0;
            for (; row < batch.Length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                if (headroom > memory.AvailableBytes || !left.TryRead(right, row, out var key)) break;
                ref var entry = ref entries[key.Slot];
                if (entry.Key != key || entry.State is not { } state) break;
                for (int i = 0; i < inputs.Length; i++)
                    state[i].AddPresent(inputs[i].Span, row, memory);
            }
            Hits += row;
            return row;
        }

        internal void Set(Key key, Accumulator[]? state) => entries[key.Slot] = new Entry { Key = key, State = state };

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static bool TryRead(StringArray first, StringArray? second, int row, out Key key)
        {
            key = default;
            if (!TryPack(first, row, out ulong left, out uint leftLength)) return false;
            ulong right = 0;
            uint rightLength = 0;
            if (second is not null && !TryPack(second, row, out right, out rightLength)) return false;
            key = new Key(left, right, leftLength | (rightLength << 4));
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool TryPack(StringArray array, int row, out ulong value, out uint length)
        {
            value = 0;
            length = 10; // 1..9 encode non-null lengths 0..8; zero marks an unused slot.
            if (array.IsNull(row)) return true;
            return PackBytes(array.GetBytes(row), out value, out length);
        }
    }

    // Bind native Arrow memory once per batch. Never keep spans in the cache.
    private readonly ref struct StringKeyReader
    {
        private readonly ReadOnlySpan<int> offsets;
        private readonly ReadOnlySpan<byte> values, validity, flags;
        private readonly int offset;
        private readonly bool present, allNull;

        internal StringKeyReader(StringArray array)
        {
            present = true;
            allNull = array.NullCount == array.Length;
            offset = array.Offset;
            if (allNull) return;
            offsets = array.ValueOffsets;
            values = array.ValueBuffer.Span;
            if (array.NullCount != 0) validity = array.NullBitmapBuffer.Span;
            // A page of single-byte ASCII flags has the same packed key as
            // the general reader. Prove every boundary, including sliced pages.
            else if (array.Length >= 64 && offsets[^1] - offsets[0] == array.Length &&
                FilterKernel.FixedWidth(offsets, 1))
            {
                var bytes = values.Slice(offsets[0], array.Length);
                if (Ascii.IsValid(bytes)) flags = bytes;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool TryRead(in StringKeyReader second, int row, out CompactStringGroupCache.Key key)
        {
            if (!flags.IsEmpty && !second.flags.IsEmpty)
            {
                key = new(flags[row], second.flags[row], 2 | (2 << 4));
                return true;
            }
            key = default;
            if (!TryPack(row, out ulong left, out uint leftLength)) return false;
            ulong right = 0;
            uint rightLength = 0;
            if (second.present && !second.TryPack(row, out right, out rightLength)) return false;
            key = new(left, right, leftLength | (rightLength << 4));
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryPack(int row, out ulong value, out uint length)
        {
            value = 0;
            length = 10; // 1..9 encode non-null lengths 0..8; zero marks an unused slot.
            if (allNull || !validity.IsEmpty && !BitUtility.GetBit(validity, offset + row)) return true;
            return PackBytes(values[offsets[row]..offsets[row + 1]], out value, out length);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool PackBytes(ReadOnlySpan<byte> bytes, out ulong value, out uint length)
    {
        value = 0;
        length = 0;
        if (bytes.Length > 8) return false;
        value = bytes.Length switch
        {
            0 => 0,
            1 => bytes[0],
            2 => BinaryPrimitives.ReadUInt16LittleEndian(bytes),
            3 => BinaryPrimitives.ReadUInt16LittleEndian(bytes) | (ulong)bytes[2] << 16,
            4 => BinaryPrimitives.ReadUInt32LittleEndian(bytes),
            _ => BinaryPrimitives.ReadUInt32LittleEndian(bytes) |
                (ulong)BinaryPrimitives.ReadUInt32LittleEndian(bytes[^4..]) << ((bytes.Length - 4) * 8)
        };
        // ASCII is injective under GetString's UTF-8 decoder. Other
        // bytes use GroupKey, including malformed encodings whose
        // replacement strings can compare equal despite unequal bytes.
        if ((value & 0x8080808080808080UL) != 0) return false;
        length = (uint)bytes.Length + 1;
        return true;
    }
}
