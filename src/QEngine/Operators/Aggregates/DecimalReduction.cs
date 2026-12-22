using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

// A signed 192-bit total holds long.MaxValue signed 128-bit inputs, including
// every prefix. Arithmetic is exact; decimal precision is checked at Finish.
// The high limb is immutable when retained by an Accumulator, so copying a
// masked aggregate's accumulator array cannot alias mutable decimal state.
internal static class DecimalReduction
{
    internal struct Total(Int128 low, long high)
    {
        internal Int128 Low = low;
        internal long High = high;
        internal readonly bool IsInt128 => High == (Low < 0 ? -1 : 0);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Add(Int128 value)
        {
            UInt128 before = unchecked((UInt128)Low);
            UInt128 next = unchecked(before + (UInt128)value);
            // Combine the sign extension and carry before the checked add:
            // their intermediate values need not themselves be representable.
            long extension = (value < 0 ? -1L : 0L) + (next < before ? 1L : 0L);
            High = checked(High + extension);
            Low = unchecked((Int128)next);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Add(Total value)
        {
            UInt128 before = unchecked((UInt128)Low);
            UInt128 next = unchecked(before + (UInt128)value.Low);
            // Widen the high-limb addition so a carry cancelling a negative
            // limb cannot produce an intermediate Int64 overflow.
            High = checked((long)((Int128)High + value.High + (next < before ? 1 : 0)));
            Low = unchecked((Int128)next);
        }

        internal readonly Int128 FinishSum(Decimal128Type input, Decimal128Type output) => IsInt128
            ? DecimalMath.FinishInt128(Low, input.Scale, output, 1)
            : DecimalMath.Finish(ToBigInteger(), input.Scale, output, 1);

        internal readonly BigInteger ToBigInteger()
        {
            Span<byte> bytes = stackalloc byte[24];
            BinaryPrimitives.WriteInt128LittleEndian(bytes, Low);
            BinaryPrimitives.WriteInt64LittleEndian(bytes[16..], High);
            return new BigInteger(bytes, isUnsigned: false, isBigEndian: false);
        }
    }

    private const int BlockSize = 4096;
    private static readonly Vector256<long> LowLanes = Vector256.Create(-1L, 0L, -1L, 0L);
    private static readonly Vector256<long> HighIndexes = Vector256.Create(1L, 1L, 3L, 3L);

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    internal static Total Sum(Decimal128Array input, int start, int end, Int128 low, long high, CancellationToken ct)
    {
        var total = new Total(low, high);
        ct.ThrowIfCancellationRequested();
        if (input.NullCount == input.Length) return total;
        // Arrow's fixed-size binary value buffer is unsliced; its offset is in
        // values, whereas the validity offset is in bits.
        var bytes = input.Data.Buffers[1].Span;
        var validity = input.NullCount == 0 ? default : input.NullBitmapBuffer.Span;
        while (start < end)
        {
            ct.ThrowIfCancellationRequested();
            int length = Math.Min(BlockSize, end - start);
            var values = MemoryMarshal.Cast<byte, Int128>(bytes.Slice((input.Offset + start) * 16, length * 16));
            int bitOffset = input.Offset + start;
            if (BitConverter.IsLittleEndian && Vector256.IsHardwareAccelerated && length >= 32 &&
                TryVectorSum(values, validity, bitOffset, out long subtotal))
                total.Add(subtotal);
            else
                AddValues(ref total, values, validity, bitOffset);
            start += length;
        }
        return total;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static void AddValues(ref Total total, ReadOnlySpan<Int128> values, ReadOnlySpan<byte> validity, int bitOffset)
    {
        if (validity.IsEmpty)
        {
            foreach (Int128 value in values)
                total.Add(BitConverter.IsLittleEndian ? value : BinaryPrimitives.ReverseEndianness(value));
        }
        else
        {
            for (int i = 0; i < values.Length; i++)
                if (BitUtility.GetBit(validity, bitOffset + i))
                    total.Add(BitConverter.IsLittleEndian ? values[i] : BinaryPrimitives.ReverseEndianness(values[i]));
        }
    }

    // Decimal coefficients are two interleaved Int64 limbs. Verify sign
    // extension and bound each coefficient before accepting the provisional
    // vector sum of the low limbs. This works for actual values rather than
    // relying on the declared precision, and safely rejects 38-digit outliers.
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static bool TryVectorSum(ReadOnlySpan<Int128> values, ReadOnlySpan<byte> validity, int bitOffset,
        out long sum)
    {
        sum = 0;
        long limit = long.MaxValue / values.Length;
        var bound = Vector256.Create(limit - 1);
        var subtotal = Vector256<long>.Zero;
        var terms = Vector256<long>.Zero;
        var invalid = Vector256<long>.Zero;
        var limbs = MemoryMarshal.Cast<Int128, long>(values);
        ref long first = ref MemoryMarshal.GetReference(limbs);
        int i = 0;
        for (; i + 1 < values.Length; i += 2)
        {
            var raw = Vector256.LoadUnsafe(ref first, (nuint)(i * 2));
            if (!validity.IsEmpty)
            {
                long left = BitUtility.GetBit(validity, bitOffset + i) ? -1L : 0L;
                long right = BitUtility.GetBit(validity, bitOffset + i + 1) ? -1L : 0L;
                raw &= Vector256.Create(left, left, right, right);
            }
            var sign = Vector256.LessThan(raw, Vector256<long>.Zero);
            var high = Vector256.Shuffle(raw, HighIndexes);
            invalid |= (high ^ sign) & LowLanes;
            var low = raw & LowLanes;
            terms |= (raw ^ sign) & LowLanes;
            subtotal += low;
            // Reject uniformly wide input early, and check long blocks often
            // enough to avoid a complete provisional pass on a wide outlier.
            if ((i & 63) == 0 && (!Vector256.EqualsAll(invalid, Vector256<long>.Zero) ||
                Vector256.GreaterThanAny(terms, bound))) return false;
        }
        if (!Vector256.EqualsAll(invalid, Vector256<long>.Zero) || Vector256.GreaterThanAny(terms, bound)) return false;
        sum = Vector256.Sum(subtotal);
        if (i < values.Length && (validity.IsEmpty || BitUtility.GetBit(validity, bitOffset + i)))
        {
            Int128 last = values[i];
            if (last < -limit || last > limit) return false;
            sum = checked(sum + (long)last);
        }
        return true;
    }
}
