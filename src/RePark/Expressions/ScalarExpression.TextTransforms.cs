using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    private static ScalarExpression TextTransform(JsonElement node, Schema schema, string op)
    {
        var args = node.GetProperty("args").EnumerateArray().Select(arg => Bind(arg, schema)).ToArray();
        if (op == "concat_ws")
        {
            if (args.Length == 0) throw new ArgumentException("CONCAT_WS requires a separator.");
            var strings = args.Select(arg => Cast(arg, StringType.Default, false)).ToArray();
            return new(StringType.Default, Expr.Call(typeof(ScalarExpression), nameof(ConcatWsText), null,
                strings[0].Body, Expr.NewArrayInit(typeof(string), strings.Skip(1).Select(arg => arg.Body))), strings[0].Nullable);
        }
        if (args.Length is not (2 or 3)) throw new ArgumentException($"{op.ToUpperInvariant()} requires two or three arguments.");
        var text = Cast(args[0], StringType.Default, false);
        var position = TextIntegerArgument(args[1], op);
        bool substring = op is "substring" or "substr";
        var third = args.Length == 3
            ? substring ? TextIntegerArgument(args[2], op) : Cast(args[2], StringType.Default, false)
            : substring ? Constant(Int32Type.Default, int.MaxValue)
                : new ScalarExpression(StringType.Default, Expr.Constant(" "), false);
        Expr body = substring
            ? Expr.Call(typeof(ScalarExpression), nameof(SubstringText), null, text.Body, position.Body, third.Body)
            : Expr.Call(typeof(ScalarExpression), nameof(PadText), null, text.Body, position.Body, third.Body, Expr.Constant(op == "lpad"));
        return new(StringType.Default, body, text.Nullable || position.Nullable || third.Nullable);
    }

    private static ScalarExpression TextIntegerArgument(ScalarExpression argument, string op)
    {
        if (argument.Type is not (Int32Type or Int64Type or FloatType or DoubleType or Decimal128Type or StringType or NullType))
            throw new ArgumentException($"{op.ToUpperInvariant()} positions and lengths require numeric or string operands.");
        return Cast(argument, Int32Type.Default, false);
    }

    private static string? SubstringText(string? value, int? position, int? length)
    {
        if (value is null || position is null || length is null) return null;
        var token = TextTransformCancellation;
        token.ThrowIfCancellationRequested();
        using var input = ReserveTransformText(value.Length);
        if (length <= 0 || value.Length == 0) return "";
        long start = position > 0 ? position.Value - 1L : position.Value;
        if (start < 0)
        {
            AdvanceTextScalars(value, 0, long.MaxValue, token, out long scalars);
            start += scalars;
        }
        long end = checked(start + length.Value);
        if (end <= 0) return "";
        int from = AdvanceTextScalars(value, 0, Math.Max(0, start), token, out _);
        int to = AdvanceTextScalars(value, from, end - Math.Max(0, start), token, out _);
        return SliceTransformText(value, from, to - from, token);
    }

    private static string? PadText(string? value, int? length, string? pad, bool left)
    {
        if (value is null || length is null || pad is null) return null;
        var token = TextTransformCancellation;
        token.ThrowIfCancellationRequested();
        using var inputs = ReserveTransformStorage(checked(TransformStringBytes(value.Length) + TransformStringBytes(pad.Length)));
        if (length <= 0) return "";
        int boundary = AdvanceTextScalars(value, 0, length.Value, token, out long existing);
        if (boundary < value.Length) return SliceTransformText(value, 0, boundary, token);
        long needed = length.Value - existing;
        if (needed == 0 || pad.Length == 0) return value;
        AdvanceTextScalars(pad, 0, long.MaxValue, token, out long padScalars);
        long repetitions = needed / padScalars;
        int tail = AdvanceTextScalars(pad, 0, needed % padScalars, token, out _);
        long paddingLength = checked(repetitions * pad.Length + tail);
        long resultLength = checked(value.Length + paddingLength);
        using var allocation = ReserveTransformText(resultLength);
        return string.Create((int)resultLength, (value, pad, left, Padding: (int)paddingLength, token), static (destination, state) =>
        {
            int sourceStart = state.left ? state.Padding : 0;
            CopyTransformText(state.value, destination[sourceStart..], state.token);
            var padding = state.left ? destination[..state.Padding] : destination[state.value.Length..];
            int written = Math.Min(padding.Length, state.pad.Length);
            CopyTransformText(state.pad.AsSpan(0, written), padding, state.token);
            // Doubling a valid pattern prefix avoids a loop per padding scalar.
            while (written < padding.Length)
            {
                int count = Math.Min(written, padding.Length - written);
                CopyTransformText(padding[..count], padding[written..], state.token);
                written += count;
            }
        });
    }

    private static string? ConcatWsText(string? separator, string?[] values)
    {
        var token = TextTransformCancellation;
        token.ThrowIfCancellationRequested();
        long length = 0;
        long inputBytes = checked(24L + values.Length * 8L + (separator is null ? 0 : TransformStringBytes(separator.Length)));
        int present = 0;
        string? only = null;
        for (int i = 0; i < values.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            if (values[i] is not { } value) continue;
            inputBytes = checked(inputBytes + TransformStringBytes(value.Length));
            length = checked(length + value.Length + (present++ == 0 ? 0 : separator?.Length ?? 0));
            only = value;
        }
        using var inputs = ReserveTransformStorage(inputBytes);
        if (separator is null) return null;
        if (present == 0) return "";
        if (present == 1) return only;
        using var allocation = ReserveTransformText(length);
        return string.Create((int)length, (separator, values, token), static (destination, state) =>
        {
            int offset = 0, count = 0;
            for (int i = 0; i < state.values.Length; i++)
            {
                if ((i & 1023) == 0) state.token.ThrowIfCancellationRequested();
                if (state.values[i] is not { } value) continue;
                if (count++ > 0)
                {
                    CopyTransformText(state.separator, destination[offset..], state.token);
                    offset += state.separator.Length;
                }
                CopyTransformText(value, destination[offset..], state.token);
                offset += value.Length;
            }
        });
    }

    private static int AdvanceTextScalars(string value, int offset, long count, CancellationToken token, out long traversed)
    {
        traversed = 0;
        while (offset < value.Length && traversed < count)
        {
            if ((traversed & 1023) == 0) token.ThrowIfCancellationRequested();
            offset += ScalarWidth(value.AsSpan(offset));
            traversed++;
        }
        return offset;
    }

    private static string SliceTransformText(string value, int start, int length, CancellationToken token)
    {
        if (length == 0) return "";
        if (start == 0 && length == value.Length) return value;
        using var allocation = ReserveTransformText(length);
        return string.Create(length, (value, start, token), static (destination, state) =>
            CopyTransformText(state.value.AsSpan(state.start, destination.Length), destination, state.token));
    }

    private static void CopyTransformText(ReadOnlySpan<char> source, Span<char> destination, CancellationToken token)
    {
        for (int offset = 0; offset < source.Length;)
        {
            token.ThrowIfCancellationRequested();
            int length = Math.Min(8192, source.Length - offset);
            source.Slice(offset, length).CopyTo(destination[offset..]);
            offset += length;
        }
    }
}
