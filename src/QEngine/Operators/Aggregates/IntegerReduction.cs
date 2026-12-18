using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;

namespace QEngine;

// SIMD is used only when every row-order prefix (including the incoming
// accumulator) is provably representable. An unsafe/uncertain block is
// replayed using the original checked, row-order arithmetic, even when its
// final mathematical sum would fit.
internal static class IntegerReduction
{
    private const int BlockSize = 4096;
    private const int VectorThreshold = 32;
    private const long ExactDoubleInteger = 1L << 53;

    internal static long Sum(Int32Array input, int start, int end, long sum, CancellationToken ct) =>
        Reduce(input, start, end, sum, ct);

    internal static long Sum(Int64Array input, int start, int end, long sum, CancellationToken ct) =>
        Reduce(input, start, end, sum, ct);

    internal static double Sum(Int32Array input, int start, int end, double sum, CancellationToken ct) =>
        Reduce(input, start, end, sum, ct);

    internal static double Sum(Int64Array input, int start, int end, double sum, CancellationToken ct) =>
        Reduce(input, start, end, sum, ct);

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static TSum Reduce<T, TSum>(PrimitiveArray<T> input, int start, int end, TSum sum, CancellationToken ct)
        where T : unmanaged, IBinaryInteger<T>
        where TSum : struct, INumber<TSum>
    {
        int nulls = input.NullCount;
        if (nulls == input.Length) return sum;
        var values = input.Values;
        var validity = nulls == 0 ? default : input.NullBitmapBuffer.Span;

        // The original AVG of integers converts *each* input to double and
        // adds it in row order. Only use integer arithmetic when each term
        // and every intermediate double addition are exact.
        bool average = typeof(TSum) == typeof(double);
        long min = average ? -ExactDoubleInteger : long.MinValue;
        long max = average ? ExactDoubleInteger : long.MaxValue;
        while (start < end)
        {
            ct.ThrowIfCancellationRequested();
            int length = Math.Min(BlockSize, end - start);
            int chunkEnd = start + length;
            if (Vector.IsHardwareAccelerated && length >= VectorThreshold &&
                (!average || double.CreateChecked(sum) is >= -ExactDoubleInteger and <= ExactDoubleInteger))
            {
                long basis = long.CreateChecked(sum);
                long next;
                var block = values.Slice(start, length);
                int bitOffset = input.Offset + start;
                bool safe = typeof(T) == typeof(int)
                    ? TryInt32(MemoryMarshal.Cast<T, int>(block), validity, bitOffset, basis, min, max, out next)
                    : TryInt64(MemoryMarshal.Cast<T, long>(block), validity, bitOffset, basis, min, max, out next);
                if (safe)
                {
                    sum = TSum.CreateChecked(next);
                    start = chunkEnd;
                    continue;
                }
            }

            var replay = values.Slice(start, length);
            int offset = input.Offset + start;
            if (average)
                sum = TSum.CreateChecked(ReplayAverage(replay, validity, offset, double.CreateChecked(sum)));
            else
                sum = TSum.CreateChecked(ReplaySum(replay, validity, offset, long.CreateChecked(sum)));
            start = chunkEnd;
        }
        return sum;
    }

    // Keep the accumulator in a typed register through scalar replay. In
    // particular, a generic conversion at each AVG row can force spill/reload.
    [MethodImpl(MethodImplOptions.NoInlining | MethodImplOptions.AggressiveOptimization)]
    private static double ReplayAverage<T>(ReadOnlySpan<T> values, ReadOnlySpan<byte> validity, int bitOffset, double sum)
        where T : unmanaged, IBinaryInteger<T>
    {
        if (validity.IsEmpty)
        {
            foreach (var value in values) sum += AsInt64(value);
        }
        else
        {
            for (int i = 0; i < values.Length; i++)
                if (IsPresent(validity, bitOffset + i)) sum += AsInt64(values[i]);
        }
        return sum;
    }

    [MethodImpl(MethodImplOptions.NoInlining | MethodImplOptions.AggressiveOptimization)]
    private static long ReplaySum<T>(ReadOnlySpan<T> values, ReadOnlySpan<byte> validity, int bitOffset, long sum)
        where T : unmanaged, IBinaryInteger<T>
    {
        if (validity.IsEmpty)
        {
            foreach (var value in values) sum = checked(sum + AsInt64(value));
        }
        else
        {
            for (int i = 0; i < values.Length; i++)
                if (IsPresent(validity, bitOffset + i)) sum = checked(sum + AsInt64(values[i]));
        }
        return sum;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static long AsInt64<T>(T value) where T : unmanaged, IBinaryInteger<T> =>
        typeof(T) == typeof(int) ? Unsafe.As<T, int>(ref value) : Unsafe.As<T, long>(ref value);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool IsPresent(ReadOnlySpan<byte> bitmap, int bitOffset) =>
        (bitmap[bitOffset >> 3] & (1 << (bitOffset & 7))) != 0;

    // A block of Int32 values cannot overflow an Int64 subtotal, even inside
    // a SIMD lane. Bound its worst possible positive/negative prefixes against
    // the incoming accumulator before reducing.
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static bool TryInt32(ReadOnlySpan<int> values, ReadOnlySpan<byte> validity,
        int bitOffset, long basis, long min, long max, out long sum)
    {
        sum = basis;
        if (basis < min + (long)values.Length * -(long)int.MinValue ||
            basis > max - (long)values.Length * int.MaxValue)
            return false;

        var lower = Vector<long>.Zero;
        var upper = Vector<long>.Zero;
        ref int first = ref MemoryMarshal.GetReference(values);
        int width = Vector<int>.Count;
        int i = 0;
        for (; i <= values.Length - width; i += width)
        {
            var vector = Vector.LoadUnsafe(ref first, (nuint)i);
            if (!validity.IsEmpty)
                vector = Mask(vector, validity, bitOffset + i);
            lower += Vector.WidenLower(vector);
            upper += Vector.WidenUpper(vector);
        }
        sum += Vector.Sum(lower + upper);
        for (; i < values.Length; i++)
            if (validity.IsEmpty || IsPresent(validity, bitOffset + i))
                sum += values[i];
        return true;
    }

    // For Int64, use an inexpensive conservative bound on all terms, allowing
    // the vector accumulators to wrap provisionally. If a block passes the
    // bound the lane sums and even the reordered horizontal additions are safe;
    // otherwise all provisional arithmetic is discarded, never observed.
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static bool TryInt64(ReadOnlySpan<long> values, ReadOnlySpan<byte> validity,
        int bitOffset, long basis, long min, long max, out long sum)
    {
        sum = basis;
        ulong headroom = Math.Min(unchecked((ulong)(basis - min)), unchecked((ulong)(max - basis)));
        long limit = (long)(headroom / (uint)values.Length);
        if (limit == 0) return false;
        var bound = new Vector<long>(limit - 1);
        var terms = Vector<long>.Zero;
        var subtotal = Vector<long>.Zero;
        ref long first = ref MemoryMarshal.GetReference(values);
        int width = Vector<long>.Count;
        int i = 0;
        if (validity.IsEmpty)
        {
            // Check the first vector early so uniformly wide inputs get to
            // scalar replay promptly, then unroll the dense reduction.
            var firstVector = Vector.LoadUnsafe(ref first);
            terms = MagnitudeBits(firstVector);
            subtotal = firstVector;
            if (Vector.GreaterThanAny(terms, bound)) return false;
            i = width;
            var subtotal2 = Vector<long>.Zero;
            var terms2 = Vector<long>.Zero;
            for (; i <= values.Length - 4 * width; i += 4 * width)
            {
                var v0 = Vector.LoadUnsafe(ref first, (nuint)i);
                var v1 = Vector.LoadUnsafe(ref first, (nuint)(i + width));
                var v2 = Vector.LoadUnsafe(ref first, (nuint)(i + 2 * width));
                var v3 = Vector.LoadUnsafe(ref first, (nuint)(i + 3 * width));
                terms |= MagnitudeBits(v0) | MagnitudeBits(v1);
                terms2 |= MagnitudeBits(v2) | MagnitudeBits(v3);
                subtotal += v0 + v1;
                subtotal2 += v2 + v3;
            }
            subtotal += subtotal2;
            terms |= terms2;
        }
        for (; i <= values.Length - width; i += width)
        {
            var vector = Vector.LoadUnsafe(ref first, (nuint)i);
            if (!validity.IsEmpty) vector = Mask(vector, validity, bitOffset + i);
            terms |= MagnitudeBits(vector);
            subtotal += vector;
            if ((i & 63) == 0 && Vector.GreaterThanAny(terms, bound)) return false;
        }
        if (Vector.GreaterThanAny(terms, bound)) return false;
        long total = Vector.Sum(subtotal);
        for (; i < values.Length; i++)
        {
            if (!validity.IsEmpty && !IsPresent(validity, bitOffset + i)) continue;
            long value = values[i];
            if (value > limit || value < -limit) return false;
            total += value;
        }
        sum += total;
        return true;
    }

    // x ^ sign(x) is x for nonnegative x and -(x+1) otherwise,
    // including Int64.MinValue. Its bitwise OR is an upper bound
    // for each operand's magnitude minus at most one.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Vector<long> MagnitudeBits(Vector<long> value) =>
        value ^ Vector.LessThan(value, Vector<long>.Zero);

    private static class LaneBits<T> where T : unmanaged, IBinaryInteger<T>
    {
        internal static readonly Vector<T> Bits = Create();

        private static Vector<T> Create()
        {
            Span<T> lanes = stackalloc T[Vector<T>.Count];
            for (int i = 0; i < lanes.Length; i++)
                lanes[i] = T.CreateChecked(1 << i);
            return new Vector<T>(lanes);
        }
    }

    // A full vector is known to fit inside the array, so every byte read here
    // exists even for an unaligned (including last) slice of a validity bitmap.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static uint ReadBits(ReadOnlySpan<byte> bitmap, int bitOffset, int width)
    {
        int index = bitOffset >> 3;
        int shift = bitOffset & 7;
        uint bits = bitmap[index];
        if (shift + width > 8) bits |= (uint)bitmap[index + 1] << 8;
        if (shift + width > 16) bits |= (uint)bitmap[index + 2] << 16;
        return (bits >> shift) & ((1u << width) - 1);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Vector<T> Mask<T>(Vector<T> vector, ReadOnlySpan<byte> bitmap, int bitOffset)
        where T : unmanaged, IBinaryInteger<T>
    {
        uint bits = ReadBits(bitmap, bitOffset, Vector<T>.Count);
        if (bits == (1u << Vector<T>.Count) - 1) return vector;
        if (bits == 0) return Vector<T>.Zero;
        var selected = new Vector<T>(T.CreateChecked(bits)) & LaneBits<T>.Bits;
        return vector & ~Vector.Equals(selected, Vector<T>.Zero);
    }

    // Group ranges rarely coincide with a complete Arrow array, so NullCount
    // cannot supply the number of non-null values. Count validity bits directly
    // rather than visiting each row separately before reducing the values.
    internal static int CountPresent(ReadOnlySpan<byte> bitmap, int start, int end, CancellationToken ct)
    {
        int present = 0;
        while (start < end)
        {
            ct.ThrowIfCancellationRequested();
            int chunkEnd = start + Math.Min(BlockSize, end - start);
            int leading = Math.Min((8 - (start & 7)) & 7, chunkEnd - start);
            if (leading != 0)
            {
                present += BitOperations.PopCount(ReadBits(bitmap, start, leading));
                start += leading;
            }
            while (chunkEnd - start >= 64)
            {
                present += BitOperations.PopCount(BinaryPrimitives.ReadUInt64LittleEndian(bitmap[(start >> 3)..]));
                start += 64;
            }
            while (chunkEnd - start >= 8)
            {
                present += BitOperations.PopCount((uint)bitmap[start >> 3]);
                start += 8;
            }
            if (start < chunkEnd)
            {
                present += BitOperations.PopCount(ReadBits(bitmap, start, chunkEnd - start));
                start = chunkEnd;
            }
        }
        return present;
    }
}
