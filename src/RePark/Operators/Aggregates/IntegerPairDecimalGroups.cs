using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // One validity mask leaves all 64 key bits available and avoids padding
    // two separate nullable longs in every dictionary and state entry.
    private readonly struct DecimalPairKey(long left, long right, byte valid) : IEquatable<DecimalPairKey>
    {
        internal readonly long Left = left;
        internal readonly long Right = right;
        internal readonly byte Valid = valid;

        internal DecimalPairKey(long? first, long? second) : this(first.GetValueOrDefault(), second.GetValueOrDefault(),
            (byte)((first.HasValue ? 1 : 0) | (second.HasValue ? 2 : 0))) { }

        internal long? First => (Valid & 1) != 0 ? Left : null;
        internal long? Second => (Valid & 2) != 0 ? Right : null;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Equals(DecimalPairKey other) => Left == other.Left && Right == other.Right && Valid == other.Valid;

        public static bool operator ==(DecimalPairKey left, DecimalPairKey right) => left.Equals(right);
        public static bool operator !=(DecimalPairKey left, DecimalPairKey right) => !left.Equals(right);

        public override bool Equals(object? obj) => obj is DecimalPairKey other && Equals(other);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public override int GetHashCode()
        {
            ulong h = unchecked((ulong)Left * 0x9E3779B97F4A7C15UL) ^
                      unchecked((ulong)Right * 0xBF58476D1CE4E5B9UL) ^
                      Valid;
            h ^= h >> 33;
            return (int)h;
        }

        // Match the generic GroupKey charge so typed admission freezes at
        // the same boundary, even with a mix of null and non-null keys.
        internal long PayloadBytes => RetainedSize.ReferenceArray(1) +
            ((Valid & 1) != 0 ? RetainedSize.BoxedPrimitiveBytes : 0) +
            ((Valid & 2) != 0 ? RetainedSize.BoxedPrimitiveBytes : 0);
    }

    // Pure unmanaged group state (zero GC references, pooled backing pages).
    private struct PairDecimalGroup(DecimalPairKey key)
    {
        internal readonly DecimalPairKey Key = key;
        internal DecimalReduction.Total Total;
        internal bool Present;
        internal bool Widened;
        internal int Next;
    }

    // The pooled pages already own each key. Index them with one-based
    // slots so a zero-initialized bucket is empty. The existing per-group
    // charge includes the index and both bucket arrays during growth.
    private sealed class DecimalPairIndex(PooledPages<PairDecimalGroup> groups,
        ResourceAccount memory, EngineOptions options, CancellationToken token)
    {
        private int[] heads = new int[16];

        internal int GetOrAdd(DecimalPairKey key, long bytes)
        {
            int hash = key.GetHashCode();
            int head = heads[hash & (heads.Length - 1)];
            int probes = 0;
            while (head != 0)
            {
                ref readonly var group = ref groups[head - 1];
                if (group.Key == key) return head - 1;
                if ((++probes & 1023) == 0) token.ThrowIfCancellationRequested();
                head = group.Next;
            }

            GuardState("Hash aggregate", groups.Count + 1L, options);
            memory.Reserve(bytes);
            if (groups.Count == heads.Length && heads.Length <= System.Array.MaxLength / 2) Grow();
            ref int bucket = ref heads[hash & (heads.Length - 1)];
            int slot = groups.Append(new PairDecimalGroup(key) { Next = bucket });
            bucket = slot + 1;
            return slot;
        }

        private void Grow()
        {
            token.ThrowIfCancellationRequested();
            var next = new int[heads.Length * 2];
            for (int i = 0; i < groups.Count; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                ref var group = ref groups[i];
                ref int bucket = ref next[group.Key.GetHashCode() & (next.Length - 1)];
                group.Next = bucket;
                bucket = i + 1;
            }
            heads = next;
        }
    }

    // Keep both nullable integers inline. Pooled pages preserve first occurrence
    // across batches without relying on dictionary enumeration order.
    private static Relation IntegerPairDecimalGroups(Relation input, int[] keys, Metric metric,
        Schema schema, EngineOptions options)
    {
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Hash aggregate");
            using var groups = new PooledPages<PairDecimalGroup>();
            DecimalPairIndex? index = new DecimalPairIndex(groups, memory, options, ct);
            long fixedBytes = GroupStateBytes(1);
            bool anyNullKeys = false, anyNullValues = false;
            foreach (var batch in input.Read(ct))
            {
                using (batch)
                {
                    var first = batch.Column(keys[0]);
                    var second = batch.Column(keys[1]);
                    var values = (Decimal128Array)batch.Column(metric.Input);
                    bool nonNullBatch = BitConverter.IsLittleEndian &&
                        first.NullCount == 0 && second.NullCount == 0 && values.NullCount == 0;
                    if (first.NullCount != 0 || second.NullCount != 0) anyNullKeys = true;
                    if (values.NullCount != 0) anyNullValues = true;

                    if (nonNullBatch)
                    {
                        var coeffs = MemoryMarshal.Cast<byte, Int128>(values.Data.Buffers[1].Span)
                            .Slice(values.Offset, values.Length);
                        var f32 = first is Int32Array fi32 ? fi32.Values : default;
                        var f64 = first is Int64Array fi64 ? fi64.Values : default;
                        var s32 = second is Int32Array si32 ? si32.Values : default;
                        var s64 = second is Int64Array si64 ? si64.Values : default;
                        long nonNullPayload = RetainedSize.ReferenceArray(1) + 2L * RetainedSize.BoxedPrimitiveBytes;
                        long perGroupBytes = fixedBytes + nonNullPayload;
                        for (int row = 0; row < batch.Length; row++)
                        {
                            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                            long k0 = f32.IsEmpty ? f64[row] : f32[row];
                            long k1 = s32.IsEmpty ? s64[row] : s32[row];
                            var key = new DecimalPairKey(k0, k1, 3);
                            int slot = index.GetOrAdd(key, perGroupBytes);
                            AddPairCoefficient(ref groups[slot], coeffs[row], memory);
                        }
                    }
                    else
                    {
                        var coefficients = values.NullCount == 0
                            ? values.Data.Buffers[1].Span.Slice(values.Offset * 16, values.Length * 16)
                            : default;
                        for (int row = 0; row < batch.Length; row++)
                        {
                            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                            var key = new DecimalPairKey(IntegerKey(first, row), IntegerKey(second, row));
                            int slot = index.GetOrAdd(key, fixedBytes + key.PayloadBytes);
                            if (coefficients.IsEmpty)
                            {
                                if (DecimalMath.Read(values, row) is { } coeff)
                                    AddPairCoefficient(ref groups[slot], coeff, memory);
                            }
                            else
                            {
                                Int128 coeff = System.Buffers.Binary.BinaryPrimitives.ReadInt128LittleEndian(
                                    coefficients.Slice(row * 16, 16));
                                AddPairCoefficient(ref groups[slot], coeff, memory);
                            }
                        }
                    }
                    QueryResources.Current.RecordPairDecimalGroups(batch.Length);
                }
            }

            // Release the hash index before emitting batches so large LOH bucket arrays
            // can be collected while downstream operators consume the output stream.
            index = null;
            bool fastDirect = BitConverter.IsLittleEndian && !anyNullKeys && !anyNullValues;
            for (int start = 0; start < groups.Count;)
            {
                ct.ThrowIfCancellationRequested();
                int size = Math.Min(options.BatchSize, groups.Count - start);
                yield return BatchViews.Build(schema, size, column =>
                    BuildPairColumn(groups, start, size, schema, column, metric, fastDirect, ct));
                start += size;
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void AddPairCoefficient(ref PairDecimalGroup group, Int128 coeff, ResourceAccount memory)
    {
        group.Present = true;
        if (!group.Widened)
        {
            Int128 previous = group.Total.Low;
            Int128 next = unchecked(previous + coeff);
            if (((previous ^ next) & (coeff ^ next)) >= 0)
            {
                group.Total.Low = next;
                group.Total.High = next < 0 ? -1L : 0L;
                return;
            }
        }
        group.Total.Add(coeff);
        bool wide = !group.Total.IsInt128;
        if (wide != group.Widened)
        {
            if (wide) memory.Reserve(Accumulator.DecimalRetainedBytes);
            else memory.Release(Accumulator.DecimalRetainedBytes);
            group.Widened = wide;
        }
    }

    private static IEnumerable<RecordBatch> EmitDecimalPairStates(Dictionary<DecimalPairKey, Accumulator[]> groups,
        Metric metric, Schema schema, int batchSize, CancellationToken ct)
    {
        bool firstWide = schema[0].DataType is Int64Type;
        bool secondWide = schema[1].DataType is Int64Type;
        foreach (var chunk in groups.Chunk(batchSize))
        {
            ct.ThrowIfCancellationRequested();
            yield return BuildBatch(schema, chunk.Length, (column, row) => column switch
            {
                0 => BoxKey(chunk[row].Key.First, firstWide),
                1 => BoxKey(chunk[row].Key.Second, secondWide),
                _ => chunk[row].Value[0].Finish(metric)
            });
        }

        static object? BoxKey(long? key, bool wide) => wide ? (object?)key : (int?)key;
    }

    private static IArrowArray BuildPairColumn(PooledPages<PairDecimalGroup> groups, int start, int size,
        Schema schema, int column, Metric metric, bool fastDirect, CancellationToken ct)
    {
        int shift = PooledPages<PairDecimalGroup>.Shift;
        int mask = PooledPages<PairDecimalGroup>.Mask;

        if (column == 2)
        {
            var target = (Decimal128Type)metric.Output.DataType;
            var inputType = metric.DecimalInput!;
            if (fastDirect)
            {
                Int128 limit = DecimalMath.PowerOfTen(target.Precision);
                byte[] decBytes = new byte[checked(size * 16)];
                var dst = MemoryMarshal.Cast<byte, Int128>(decBytes.AsSpan());
                for (int i = 0; i < size; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    int idx = start + i;
                    var total = groups.Page(idx >> shift)[idx & mask].Total;
                    dst[i] = total.IsInt128 && total.Low > -limit && total.Low < limit
                        ? total.Low
                        : total.FinishSum(inputType, target);
                }
                return new Decimal128Array(new ArrayData(target, size, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer(decBytes)]));
            }

            var output = new Decimal128Array.Builder(target);
            output.Reserve(size);
            for (int i = 0; i < size; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                ref readonly var g = ref groups[start + i];
                if (!g.Present) output.AppendNull();
                else DecimalMath.Append(output, g.Total.FinishSum(inputType, target));
            }
            return output.Build();
        }

        bool narrow = schema[column].DataType is Int32Type;
        if (fastDirect)
        {
            byte[] buf = new byte[checked(size * (narrow ? sizeof(int) : sizeof(long)))];
            if (narrow)
            {
                var dst = MemoryMarshal.Cast<byte, int>(buf.AsSpan());
                for (int i = 0; i < size; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    int idx = start + i;
                    ref readonly var k = ref groups.Page(idx >> shift)[idx & mask].Key;
                    dst[i] = checked((int)(column == 0 ? k.Left : k.Right));
                }
                return new Int32Array(new ArrowBuffer(buf), ArrowBuffer.Empty, size, 0, 0);
            }
            else
            {
                var dst = MemoryMarshal.Cast<byte, long>(buf.AsSpan());
                for (int i = 0; i < size; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    int idx = start + i;
                    ref readonly var k = ref groups.Page(idx >> shift)[idx & mask].Key;
                    dst[i] = column == 0 ? k.Left : k.Right;
                }
                return new Int64Array(new ArrowBuffer(buf), ArrowBuffer.Empty, size, 0, 0);
            }
        }

        var ints = narrow ? new Int32Array.Builder() : null;
        var longs = narrow ? null : new Int64Array.Builder();
        ints?.Reserve(size);
        longs?.Reserve(size);
        for (int i = 0; i < size; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            var value = column == 0 ? groups[start + i].Key.First : groups[start + i].Key.Second;
            if (narrow) ints!.Append((int?)value);
            else longs!.Append(value);
        }
        return narrow ? ints!.Build() : longs!.Build();
    }
}
