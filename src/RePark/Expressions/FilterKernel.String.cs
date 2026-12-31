using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class FilterKernel
{
    private static EvaluateMask? StringMask(JsonElement node, Schema schema, EvaluateMask? andLeft = null)
    {
        if (!node.TryGetProperty("op", out var operation)) return null;
        string? op = operation.GetString();
        if (op == "or")
        {
            if (andLeft is not null) return null;
            int index = -1;
            var literals = new List<byte[]>();
            if (!CollectStringEqualities(node, schema, ref index, literals)) return null;
            var candidates = literals.Select(bytes => new Utf8Candidate(bytes.Length, StringPrefix(bytes), bytes)).ToArray();
            // For two short literals reject other lengths before touching
            // the data. The prefix alone cannot distinguish trailing zeros.
            if (candidates is [var a, var b] && a.Length <= sizeof(ulong) && b.Length <= sizeof(ulong))
                return (batch, start, length) => StringPair((StringArray)batch.Column(index), start, length,
                    a.Length, a.Prefix, b.Length, b.Prefix);
            // Small sets cover ship modes and containers. Larger sets, such as Q2's 30
            // brass types, first narrow by byte length and the first eight UTF-8 bytes.
            var buckets = candidates.Length <= 4 ? null : candidates
                .GroupBy(candidate => (candidate.Length, candidate.Prefix))
                .ToDictionary(group => group.Key, group => group.Select(candidate => candidate.Bytes).ToArray());
            return (batch, start, length) => StringMembership((StringArray)batch.Column(index), start, length,
                candidates, buckets);
        }
        if (op is not ("eq" or "ne")) return null;

        var left = node.GetProperty("left");
        var right = node.GetProperty("right");
        if (StringColumn(left, schema) is not { } column)
        {
            (left, right) = (right, left);
            if (StringColumn(left, schema) is not { } reversedColumn) return null;
            column = reversedColumn;
        }
        bool unequal = op == "ne";
        if (StringColumn(right, schema) is { } other)
            return andLeft is null ? (batch, start, length) => StringColumns((StringArray)batch.Column(column),
                (StringArray)batch.Column(other), start, length, unequal) : null;
        if (!StringLiteral(right, out var literal)) return null;
        byte[] encoded = Encoding.UTF8.GetBytes(literal);
        // A bounded repeated pattern proves short constant runs with one byte
        // comparison and vectorized offsets, rather than 64 separate comparisons.
        byte[]? repeated = encoded.Length <= 128 ? new byte[encoded.Length * 64] : null;
        if (repeated is not null && encoded.Length != 0)
            for (int i = 0; i < 64; i++) encoded.CopyTo(repeated, i * encoded.Length);
        if (andLeft is null)
            return (batch, start, length) => StringLiteralMask((StringArray)batch.Column(column),
                start, length, encoded, unequal, repeated);

        return (batch, start, length) =>
        {
            var lhs = andLeft(batch, start, length);
            // UNKNOWN still needs the right operand: UNKNOWN AND FALSE is FALSE.
            ulong candidates = LowBits(length) & ~lhs.False;
            if (candidates == 0) return lhs;
            var rhs = StringLiteralMask((StringArray)batch.Column(column), start, length, encoded,
                unequal, repeated, candidates);
            return new(lhs.True & rhs.True, lhs.False | rhs.False);
        };
    }

    private readonly record struct Utf8Candidate(int Length, ulong Prefix, byte[] Bytes);

    private static int? StringColumn(JsonElement node, Schema schema)
    {
        if (!node.TryGetProperty("col", out var column) || column.ValueKind != JsonValueKind.String) return null;
        int index = schema.GetFieldIndex(column.GetString(), StringComparer.Ordinal);
        return index >= 0 && schema[index].DataType is StringType ? index : null;
    }

    private static bool StringLiteral(JsonElement node, out string literal)
    {
        literal = "";
        if (!node.TryGetProperty("lit", out var value) || value.ValueKind != JsonValueKind.String) return false;
        literal = value.GetString()!;
        return true;
    }

    private static bool CollectStringEqualities(JsonElement node, Schema schema, ref int index, List<byte[]> literals)
    {
        if (!node.TryGetProperty("op", out var operation)) return false;
        string? op = operation.GetString();
        if (op == "or")
            return CollectStringEqualities(node.GetProperty("left"), schema, ref index, literals) &&
                CollectStringEqualities(node.GetProperty("right"), schema, ref index, literals);
        if (op != "eq") return false;
        var left = node.GetProperty("left");
        var right = node.GetProperty("right");
        if (StringColumn(left, schema) is not { } column)
        {
            (left, right) = (right, left);
            if (StringColumn(left, schema) is not { } reversedColumn) return false;
            column = reversedColumn;
        }
        if (index >= 0 && index != column || !StringLiteral(right, out var literal)) return false;
        index = column;
        byte[] bytes = Encoding.UTF8.GetBytes(literal);
        if (!literals.Any(existing => existing.AsSpan().SequenceEqual(bytes))) literals.Add(bytes);
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth StringLiteralMask(StringArray array, int start, int length, byte[] literal, bool unequal,
        byte[]? repeated, ulong candidates = ulong.MaxValue)
    {
        ulong valid = Validity(array, start, length);
        ulong tested = valid & candidates;
        if (tested == 0) return default;
        var offsets = array.ValueOffsets;
        var bytes = array.ValueBuffer.Span;
        // Common flags occupy one byte per row. Prove the offset progression
        // before comparing a whole mask, even when total byte length matches.
        if (literal.Length == 1 && length == 64 && valid == ulong.MaxValue && Vector256.IsHardwareAccelerated &&
            offsets[start + length] - offsets[start] == length && FixedWidth(offsets.Slice(start, length + 1), 1))
        {
            var data = Vector512.LoadUnsafe(ref MemoryMarshal.GetReference(bytes.Slice(offsets[start], length)));
            ulong bits = Vector512.Equals(data, Vector512.Create(literal[0])).ExtractMostSignificantBits() & tested;
            return unequal ? new(tested ^ bits, bits) : new(bits, tested ^ bits);
        }
        if (valid == LowBits(length) && repeated is not null &&
            StringLiteralRun(offsets.Slice(start, length + 1), bytes, literal.Length, repeated))
            return unequal ? new(0, tested) : new(tested, 0);
        ulong remaining = tested, matches = 0;
        while (remaining != 0)
        {
            int bit = BitOperations.TrailingZeroCount(remaining);
            int row = start + bit;
            // Like ScalarExpression's simple string comparison, compare raw bytes: invalid
            // UTF-8 is not equal to the encoded replacement character produced by decoding.
            if (bytes.Slice(offsets[row], offsets[row + 1] - offsets[row]).SequenceEqual(literal))
                matches |= 1UL << bit;
            remaining &= remaining - 1;
        }
        return unequal ? new(tested ^ matches, matches) : new(matches, tested ^ matches);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool StringLiteralRun(ReadOnlySpan<int> offsets, ReadOnlySpan<byte> bytes, int width,
        byte[] repeated)
    {
        int size = (offsets.Length - 1) * width;
        int first = offsets[0];
        if (offsets[^1] - first != size || !bytes.Slice(first, size).SequenceEqual(repeated.AsSpan(0, size)))
            return false;
        return FixedWidth(offsets, width);
    }

    internal static bool FixedWidth(ReadOnlySpan<int> offsets, int width)
    {
        int first = offsets[0];
        // Equal concatenated bytes alone do not prove the string boundaries.
        // Check each offset too, including slices with a nonzero physical base.
        int row = 1;
        if (Vector.IsHardwareAccelerated)
        {
            ref int source = ref MemoryMarshal.GetReference(offsets);
            var expected = (Vector<int>.Indices + Vector<int>.One) * new Vector<int>(width) + new Vector<int>(first);
            var step = new Vector<int>(Vector<int>.Count * width);
            for (; row <= offsets.Length - Vector<int>.Count; row += Vector<int>.Count)
            {
                if (!Vector.EqualsAll(Vector.LoadUnsafe(ref source, (nuint)row), expected)) return false;
                expected += step;
            }
        }
        for (; row < offsets.Length; row++)
            if (offsets[row] != first + row * width) return false;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth StringColumns(StringArray left, StringArray right, int start, int length, bool unequal)
    {
        ulong valid = Validity(left, start, length) & Validity(right, start, length);
        ulong remaining = valid, matches = 0;
        var leftOffsets = left.ValueOffsets;
        var rightOffsets = right.ValueOffsets;
        var leftBytes = left.ValueBuffer.Span;
        var rightBytes = right.ValueBuffer.Span;
        while (remaining != 0)
        {
            int bit = BitOperations.TrailingZeroCount(remaining);
            int row = start + bit;
            if (leftBytes.Slice(leftOffsets[row], leftOffsets[row + 1] - leftOffsets[row])
                .SequenceEqual(rightBytes.Slice(rightOffsets[row], rightOffsets[row + 1] - rightOffsets[row])))
                matches |= 1UL << bit;
            remaining &= remaining - 1;
        }
        return unequal ? new(valid ^ matches, matches) : new(matches, valid ^ matches);
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth StringPair(StringArray array, int start, int length,
        int firstWidth, ulong first, int secondWidth, ulong second)
    {
        ulong valid = Validity(array, start, length);
        ulong matches = 0;
        var offsets = array.ValueOffsets;
        var bytes = array.ValueBuffer.Span;
        for (ulong remaining = valid; remaining != 0; remaining &= remaining - 1)
        {
            int bit = BitOperations.TrailingZeroCount(remaining);
            int row = start + bit;
            int offset = offsets[row];
            int width = offsets[row + 1] - offset;
            if (width != firstWidth && width != secondWidth) continue;
            ulong value = StringPrefix(bytes.Slice(offset, width));
            if ((width == firstWidth && value == first) || (width == secondWidth && value == second))
                matches |= 1UL << bit;
        }
        return new(matches, valid ^ matches);
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth StringMembership(StringArray array, int start, int length, Utf8Candidate[] candidates,
        Dictionary<(int, ulong), byte[][]>? buckets)
    {
        ulong valid = Validity(array, start, length);
        ulong remaining = valid, matches = 0;
        var offsets = array.ValueOffsets;
        var bytes = array.ValueBuffer.Span;
        while (remaining != 0)
        {
            int bit = BitOperations.TrailingZeroCount(remaining);
            int row = start + bit;
            var value = bytes.Slice(offsets[row], offsets[row + 1] - offsets[row]);
            ulong prefix = StringPrefix(value);
            bool match = false;
            if (buckets is null)
            {
                foreach (var candidate in candidates)
                    if (value.Length == candidate.Length && prefix == candidate.Prefix &&
                        (value.Length <= sizeof(ulong) || value.SequenceEqual(candidate.Bytes)))
                    {
                        match = true;
                        break;
                    }
            }
            else if (buckets.TryGetValue((value.Length, prefix), out var bucket))
            {
                foreach (var candidate in bucket)
                    if (value.Length <= sizeof(ulong) || value.SequenceEqual(candidate))
                    {
                        match = true;
                        break;
                    }
            }
            if (match) matches |= 1UL << bit;
            remaining &= remaining - 1;
        }
        return new(matches, valid ^ matches);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ulong StringPrefix(ReadOnlySpan<byte> value)
    {
        if (value.Length >= sizeof(ulong)) return BinaryPrimitives.ReadUInt64LittleEndian(value);
        ulong prefix = 0;
        int start = 0;
        if (value.Length >= sizeof(uint))
        {
            prefix = BinaryPrimitives.ReadUInt32LittleEndian(value);
            start = sizeof(uint);
        }
        for (int i = start; i < value.Length; i++) prefix |= (ulong)value[i] << (i * 8);
        return prefix;
    }
}
