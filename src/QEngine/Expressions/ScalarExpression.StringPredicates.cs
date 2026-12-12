using System.Buffers;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace QEngine;

internal sealed partial record ScalarExpression
{
    private static ScalarExpression StringPredicate(JsonElement node, Schema schema, string op)
    {
        var left = Bind(node.GetProperty("left"), schema);
        var right = Bind(node.GetProperty("right"), schema);
        if (left.Type is not (StringType or NullType) || right.Type is not (StringType or NullType))
            throw new ArgumentException($"{op.ToUpperInvariant()} requires string operands.");
        var value = Coerce(left, StringType.Default);
        var pattern = Coerce(right, StringType.Default);
        Expr body;
        if (op == "like")
        {
            int escape = LikeEscape(node);
            if (right.Body is System.Linq.Expressions.ConstantExpression { Value: string literal })
                body = Expr.Call(typeof(ScalarExpression), nameof(MatchLiteralLike), null,
                    value, Expr.Constant(CompileLike(literal, escape)));
            else
                body = Expr.Call(typeof(ScalarExpression), nameof(MatchDynamicLike), null,
                    value, pattern, Expr.Constant(escape));
        }
        else
        {
            if (node.TryGetProperty("escape", out _))
                throw new ArgumentException("ESCAPE is supported only by LIKE.");
            body = Expr.Call(typeof(ScalarExpression), nameof(MatchOrdinalString), null,
                value, pattern, Expr.Constant(op));
        }
        return new(BooleanType.Default, body, left.Nullable || right.Nullable);
    }

    private static int LikeEscape(JsonElement node)
    {
        if (!node.TryGetProperty("escape", out var escape)) return '\\';
        if (escape.ValueKind != JsonValueKind.String)
            throw new ArgumentException("LIKE ESCAPE must be a string containing one Unicode scalar.");
        string text = escape.GetString()!;
        if (Rune.DecodeFromUtf16(text, out var scalar, out int consumed) != OperationStatus.Done || consumed != text.Length)
            throw new ArgumentException("LIKE ESCAPE must contain exactly one Unicode scalar.");
        return scalar.Value;
    }

    private static bool? MatchOrdinalString(string? value, string? pattern, string op)
    {
        if (value is null || pattern is null) return null;
        return op switch
        {
            "startsWith" => value.StartsWith(pattern, System.StringComparison.Ordinal),
            "endsWith" => value.EndsWith(pattern, System.StringComparison.Ordinal),
            _ => value.Contains(pattern, System.StringComparison.Ordinal)
        };
    }

    private enum LikeKind { End, Literal, One, Many }
    private readonly record struct LikePart(LikeKind Kind, string? Literal = null);
    private sealed record LikeProgram(LikePart[] Parts);

    private static LikeProgram CompileLike(string pattern, int escape)
    {
        var reader = new LikeReader(pattern, escape);
        var parts = new List<LikePart>();
        var cancellation = QueryResources.CurrentCancellation;
        int checkedParts = 0;
        for (int position = 0; position < reader.Length;)
        {
            if ((checkedParts++ & 1023) == 0) cancellation.ThrowIfCancellationRequested();
            var part = reader.Read(position, out position);
            if (part.Kind == LikeKind.Many && parts.Count != 0 && parts[^1].Kind == LikeKind.Many) continue;
            parts.Add(new(part.Kind, part.Kind == LikeKind.Literal ? part.Literal.ToString() : null));
        }
        return new(parts.ToArray());
    }

    private static bool? MatchLiteralLike(string? value, LikeProgram program) => value is null ? null :
        MatchLike(value, new LikeReader(program.Parts));

    private static bool? MatchDynamicLike(string? value, string? pattern, int escape)
    {
        if (value is null || pattern is null) return null;
        var reader = new LikeReader(pattern, escape);
        // Validate the entire pattern even if a prefix would fail early. No
        // pattern cache or token arrays retain dynamic row values across batches.
        var cancellation = QueryResources.CurrentCancellation;
        int checkedParts = 0;
        for (int position = 0; position < reader.Length;)
        {
            if ((checkedParts++ & 1023) == 0) cancellation.ThrowIfCancellationRequested();
            reader.Read(position, out position);
        }
        return MatchLike(value, reader);
    }

    private static bool MatchLike(ReadOnlySpan<char> value, LikeReader pattern)
    {
        int text = 0, position = 0, wildcard = -1, retry = 0, steps = 0;
        var cancellation = QueryResources.CurrentCancellation;
        while (text < value.Length)
        {
            if ((steps++ & 1023) == 0) cancellation.ThrowIfCancellationRequested();
            var part = pattern.Read(position, out int next);
            if (part.Kind == LikeKind.Many)
            {
                wildcard = next;
                retry = text;
                position = next;
                if (position == pattern.Length) return true;
                // Searching whole literal runs avoids retrying a long literal
                // character by character after %. This is ordinal throughout.
                var following = pattern.Read(position, out _);
                if (following.Kind == LikeKind.Literal)
                {
                    int found = value[text..].IndexOf(following.Literal, System.StringComparison.Ordinal);
                    if (found < 0) return false;
                    text += found;
                    retry = text;
                }
                continue;
            }
            if (part.Kind == LikeKind.One)
            {
                text += ScalarWidth(value[text..]);
                position = next;
                continue;
            }
            if (part.Kind == LikeKind.Literal && value[text..].StartsWith(part.Literal, System.StringComparison.Ordinal))
            {
                text += part.Literal.Length;
                position = next;
                continue;
            }
            if (wildcard < 0) return false;
            retry += ScalarWidth(value[retry..]);
            text = retry;
            position = wildcard;
            var resume = pattern.Read(position, out _);
            if (resume.Kind == LikeKind.Literal && text < value.Length)
            {
                int found = value[text..].IndexOf(resume.Literal, System.StringComparison.Ordinal);
                if (found < 0) return false;
                text += found;
                retry = text;
            }
        }
        // LIKE is anchored at both ends; only % can consume no input here.
        while (position < pattern.Length)
        {
            if ((steps++ & 1023) == 0) cancellation.ThrowIfCancellationRequested();
            if (pattern.Read(position, out position).Kind != LikeKind.Many) return false;
        }
        return true;
    }

    private static int ScalarWidth(ReadOnlySpan<char> text) =>
        text.Length >= 2 && char.IsSurrogatePair(text[0], text[1]) ? 2 : 1;

    private readonly ref struct LikePiece(LikeKind kind, ReadOnlySpan<char> literal = default)
    {
        internal LikeKind Kind { get; } = kind;
        internal ReadOnlySpan<char> Literal { get; } = literal;
    }

    // Compiled literals and dynamic patterns share the same iterative matcher.
    // Only the most recent % is revisited: no regex, recursion or exponential
    // branching. Dynamic decoding uses spans and does not allocate match state.
    private readonly ref struct LikeReader
    {
        private readonly string? raw;
        private readonly int escape;
        private readonly LikePart[]? parts;
        internal int Length => parts?.Length ?? raw!.Length;

        internal LikeReader(string pattern, int escape) { raw = pattern; this.escape = escape; }
        internal LikeReader(LikePart[] parts) { this.parts = parts; }

        internal LikePiece Read(int position, out int next)
        {
            next = position;
            if (position >= Length) return new(LikeKind.End);
            if (parts is not null)
            {
                var part = parts[position];
                next++;
                return new(part.Kind, part.Literal.AsSpan());
            }
            ReadOnlySpan<char> pattern = raw;
            int scalar = ReadScalar(pattern[position..], out int width);
            next += width;
            if (scalar == escape)
            {
                if (next == pattern.Length)
                    throw new ArgumentException("LIKE pattern ends with an unpaired ESCAPE character.");
                int escaped = ReadScalar(pattern[next..], out width);
                if (escaped != '%' && escaped != '_' && escaped != escape)
                    throw new ArgumentException("LIKE ESCAPE may precede only %, _, or the ESCAPE character itself.");
                int start = next;
                next += width;
                return new(LikeKind.Literal, pattern.Slice(start, width));
            }
            if (scalar == '%') return new(LikeKind.Many);
            if (scalar == '_') return new(LikeKind.One);
            int checkedScalars = 0;
            var cancellation = QueryResources.CurrentCancellation;
            while (next < pattern.Length)
            {
                if ((checkedScalars++ & 1023) == 0) cancellation.ThrowIfCancellationRequested();
                scalar = ReadScalar(pattern[next..], out width);
                if (scalar == escape || scalar == '%' || scalar == '_') break;
                next += width;
            }
            return new(LikeKind.Literal, pattern[position..next]);
        }

        private static int ReadScalar(ReadOnlySpan<char> text, out int width)
        {
            if (Rune.DecodeFromUtf16(text, out var scalar, out width) == OperationStatus.Done) return scalar.Value;
            width = 1;
            return Rune.ReplacementChar.Value;
        }
    }
}
