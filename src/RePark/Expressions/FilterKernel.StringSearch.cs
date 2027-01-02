using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Apache.Arrow;

namespace RePark;

internal static partial class FilterKernel
{
    private static EvaluateMask? StringSearch(JsonElement node, Schema schema, string op)
    {
        if (StringColumn(node.GetProperty("left"), schema) is not { } column ||
            !StringLiteral(node.GetProperty("right"), out var literal) ||
            literal.Length > 1024 || literal.Contains('\uFFFD')) return null;

        // ScalarExpression.Bind has already validated types and escapes. A
        // well-formed UTF-8 literal cannot match inside another code point.
        // Keep U+FFFD on the decoder path for malformed Arrow input.
        byte[][] pieces;
        if (op == "like")
        {
            // Only % is special here. Leave scalar-counting _, escapes and
            // unbounded programs to the existing Unicode matcher.
            if (node.TryGetProperty("escape", out _) || literal.AsSpan().IndexOfAny('_', '\\') >= 0 ||
                literal.AsSpan().Count('%') > 8) return null;
            pieces = literal.Split('%').Select(Encoding.UTF8.GetBytes).ToArray();
        }
        else
        {
            var bytes = Encoding.UTF8.GetBytes(literal);
            pieces = op switch
            {
                "startsWith" => [bytes, []],
                "endsWith" => [[], bytes],
                "contains" => [[], bytes, []],
                _ => throw new InvalidOperationException()
            };
        }
        // An unanchored first term can be searched across the Arrow byte
        // buffer. Verify candidates within their own row, including anchors.
        if (pieces.Length >= 3 && pieces[0].Length == 0 && pieces[1].Length >= 3)
            return (batch, start, length) => SearchBuffer((StringArray)batch.Column(column), start, length, pieces);
        return (batch, start, length) => SearchMask((StringArray)batch.Column(column), start, length, pieces);
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth SearchBuffer(StringArray array, int start, int length, byte[][] pieces)
    {
        ulong valid = Validity(array, start, length);
        if (valid == 0) return default;
        var offsets = array.ValueOffsets.Slice(start, length + 1);
        var bytes = array.ValueBuffer.Span;
        ReadOnlySpan<byte> needle = pieces[1];
        ulong matches = 0;
        int row = 0;
        while (row < length)
        {
            int from = offsets[row];
            int found = bytes[from..offsets[length]].IndexOf(needle);
            if (found < 0) break;
            int position = from + found;
            // Skip empty strings as well as rows preceding the occurrence.
            while (offsets[row + 1] <= position) row++;
            int end = offsets[row + 1];
            ulong bit = 1UL << row;
            // A hit crossing a boundary cannot fit later in the same row.
            // Otherwise use the earliest match and search only its suffix.
            if ((valid & bit) != 0 && needle.Length <= end - position &&
                MatchesRemainder(bytes[(position + needle.Length)..end], pieces, 2)) matches |= bit;
            row++;
        }
        return new(matches, valid ^ matches);
    }

    private static Truth SearchMask(StringArray array, int start, int length, byte[][] pieces)
    {
        ulong valid = Validity(array, start, length);
        var offsets = array.ValueOffsets;
        var bytes = array.ValueBuffer.Span;
        ulong matches = 0;
        for (ulong remaining = valid; remaining != 0; remaining &= remaining - 1)
        {
            int bit = BitOperations.TrailingZeroCount(remaining);
            int row = start + bit;
            if (MatchesPattern(bytes[offsets[row]..offsets[row + 1]], pieces)) matches |= 1UL << bit;
        }
        return new(matches, valid ^ matches);
    }

    private static bool MatchesPattern(ReadOnlySpan<byte> value, byte[][] pieces)
    {
        if (pieces.Length == 1) return value.SequenceEqual(pieces[0]);
        if (!value.StartsWith(pieces[0])) return false;
        return MatchesRemainder(value[pieces[0].Length..], pieces, 1);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool MatchesRemainder(ReadOnlySpan<byte> value, byte[][] pieces, int first)
    {
        if (!value.EndsWith(pieces[^1])) return false;
        // Reserve the anchored suffix before searching the middle. Each
        // earliest match leaves maximal room for later, nonoverlapping runs.
        value = value[..^pieces[^1].Length];
        for (int i = first; i < pieces.Length - 1; i++)
        {
            int found = value.IndexOf(pieces[i]);
            if (found < 0) return false;
            value = value[(found + pieces[i].Length)..];
        }
        return true;
    }
}
