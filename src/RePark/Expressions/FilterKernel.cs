using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal delegate int SelectIndices(RecordBatch batch, int[] selection, CancellationToken cancellation);

internal static partial class FilterKernel
{
    // A bit represents each row in the chunk. Null (unknown) is neither true nor false.
    // These masks compose using SQL's three-valued logic, including NOT of nullable operands.
    private readonly record struct Truth(ulong True, ulong False);
    private delegate Truth EvaluateMask(RecordBatch batch, int start, int length);
    private enum Comparison { Eq, Ne, Lt, Le, Gt, Ge }

    internal static SelectIndices Bind(JsonElement node, Schema schema, bool batchPredicates)
        => BindChecked(node, schema, batchPredicates, out _);

    internal static SelectIndices BindChecked(JsonElement node, Schema schema, bool batchPredicates, out bool total)
        => BindChecked(node, schema, batchPredicates, out total, out _);

    internal static SelectIndices BindChecked(JsonElement node, Schema schema, bool batchPredicates, out bool total,
        out ScalarExpression expression)
    {
        expression = ScalarExpression.Bind(node, schema);
        bool extended = false;
        if (TryMask(node, schema, batchPredicates, ref extended) is { } mask)
        {
            total = true;
            return SelectMask(mask, extended);
        }

        total = false;
        var evaluate = expression.CompilePredicate();
        return (batch, selection, token) =>
        {
            int count = 0;
            for (int i = 0; i < batch.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (evaluate(batch, i) == true) selection[count++] = i;
            }
            return count;
        };
    }

    private static SelectIndices SelectMask(EvaluateMask mask, bool extended)
    {
        return (batch, selection, token) =>
        {
            int count = 0;
            for (int start = 0; start < batch.Length;)
            {
                if ((start & 1023) == 0) token.ThrowIfCancellationRequested();
                int length = Math.Min(64, batch.Length - start);
                ulong selected = mask(batch, start, length).True;
                // A full word is common after row-group pruning. Emit a run of
                // positions without walking one set bit per surviving row.
                if (selected == ulong.MaxValue && Vector.IsHardwareAccelerated)
                {
                    var positions = Vector<int>.Indices + new Vector<int>(start);
                    var step = new Vector<int>(Vector<int>.Count);
                    for (int i = 0; i < 64; i += Vector<int>.Count)
                    {
                        positions.CopyTo(selection, count + i);
                        positions += step;
                    }
                    count += 64;
                    start += 64;
                    continue;
                }
                while (selected != 0)
                {
                    selection[count++] = start + BitOperations.TrailingZeroCount(selected);
                    selected &= selected - 1;
                }
                start += length;
            }
            if (extended) QueryResources.Current.RecordBatchPredicate(batch.Length);
            return count;
        };
    }

    private static EvaluateMask? TryMask(JsonElement node, Schema schema, bool batchPredicates, ref bool extended)
    {
        if (!node.TryGetProperty("op", out var operation)) return null;
        string? op = operation.GetString();
        if (batchPredicates)
        {
            EvaluateMask? typed = op is "eq" or "ne" or "or" ? StringMask(node, schema) : null;
            if (op is "like" or "startsWith" or "endsWith" or "contains") typed = StringSearch(node, schema, op);
            if (op is "in" or "between") typed = MembershipMask(node, schema);
            if (op == "and")
            {
                if (TryDecimalRange(node, schema, out var range))
                {
                    if (TryMask(range.Prefix, schema, batchPredicates, ref extended) is not { } prefix) return null;
                    typed = DecimalRangeMask(prefix, range.Index, range.Minimum, range.Maximum);
                }
                else typed = NumericRangeMask(node, schema);
            }
            if (typed is null && op is "eq" or "ne" or "lt" or "le" or "gt" or "ge")
                typed = NumericMask(node, schema);
            if (typed is not null)
            {
                extended = true;
                return typed;
            }
        }
        // Only fuse trees of total operations: arbitrary expressions can throw (e.g. checked
        // arithmetic or casts), in which case the scalar path must preserve short-circuit evaluation.
        if (op is "and" or "or")
        {
            if (TryMask(node.GetProperty("left"), schema, batchPredicates, ref extended) is not { } left) return null;
            var rightNode = node.GetProperty("right");
            if (op == "and" && batchPredicates &&
                (StringMask(rightNode, schema, andLeft: left) ?? NumericMask(rightNode, schema, andLeft: left))
                    is { } conjunction)
            {
                extended = true;
                return conjunction;
            }
            if (TryMask(rightNode, schema, batchPredicates, ref extended) is not { } right) return null;
            return Combine(op, left, right);
        }
        if (op == "not")
        {
            if (TryMask(node.GetProperty("arg"), schema, batchPredicates, ref extended) is not { } child) return null;
            return (batch, start, length) =>
            {
                var value = child(batch, start, length);
                return new(value.False, value.True);
            };
        }
        if (IntegerComparison(node, schema) is not { } condition) return null;
        var (index, literal, comparison) = condition;
        if (schema[index].DataType is Int64Type)
            return Integral(index, literal, comparison);
        if (schema[index].DataType is Int32Type && literal is >= int.MinValue and <= int.MaxValue)
            return Integral(index, (int)literal, comparison);
        return null;
    }

    private static (int Index, long Literal, Comparison Op)? IntegerComparison(JsonElement node, Schema schema)
    {
        if (!node.TryGetProperty("op", out var operation)) return null;
        string? op = operation.GetString();
        if (op is not ("eq" or "ne" or "lt" or "le" or "gt" or "ge")) return null;

        var lhs = node.GetProperty("left");
        var rhs = node.GetProperty("right");
        if (!lhs.TryGetProperty("col", out var col))
        {
            (lhs, rhs) = (rhs, lhs);
            if (!lhs.TryGetProperty("col", out col)) return null;
            op = op switch { "lt" => "gt", "le" => "ge", "gt" => "lt", "ge" => "le", _ => op };
        }
        if (!rhs.TryGetProperty("lit", out var lit) || lit.ValueKind != JsonValueKind.Number ||
            !lit.TryGetInt64(out var literal)) return null;

        int index = schema.GetFieldIndex(col.GetString(), StringComparer.Ordinal);
        var comparison = op switch
        {
            "eq" => Comparison.Eq, "ne" => Comparison.Ne, "lt" => Comparison.Lt,
            "le" => Comparison.Le, "gt" => Comparison.Gt, _ => Comparison.Ge
        };
        return (index, literal, comparison);
    }

    private static EvaluateMask Combine(string op, EvaluateMask left, EvaluateMask right)
    {
        return (batch, start, length) =>
        {
            var l = left(batch, start, length);
            if (op == "and" && l.False == LowBits(length) || op == "or" && l.True == LowBits(length))
                return l;
            var r = right(batch, start, length);
            return op == "and" ? new(l.True & r.True, l.False | r.False) : new(l.True | r.True, l.False & r.False);
        };
    }

    private static ulong LowBits(int length) => ulong.MaxValue >> (64 - length);

    private static ulong Validity(IArrowArray array, int start, int length)
    {
        int nullCount = array.NullCount;
        if (nullCount == 0) return LowBits(length);
        if (nullCount == array.Length) return 0;

        // Validity starts at the physical Arrow offset, not necessarily a byte boundary. A
        // sliced or final chunk can end before the eighth byte; never read beyond the bitmap.
        int offset = array.Offset + start;
        int shift = offset & 7;
        var bytes = array.Data.Buffers[0].Span[(offset >> 3)..];
        ulong bits = 0;
        if (bytes.Length >= sizeof(ulong))
        {
            bits = BinaryPrimitives.ReadUInt64LittleEndian(bytes) >> shift;
            if (shift != 0 && bytes.Length > sizeof(ulong))
                bits |= (ulong)bytes[sizeof(ulong)] << (64 - shift);
        }
        else
        {
            for (int i = 0; i < bytes.Length; i++) bits |= (ulong)bytes[i] << (i * 8);
            bits >>= shift;
        }
        return bits & LowBits(length);
    }

    private static EvaluateMask Integral<T>(int index, T literal, Comparison comparison) where T : unmanaged, IBinaryInteger<T>
    {
        var broadcast = new Vector<T>(literal);
        return (batch, start, length) => CompareIntegral((PrimitiveArray<T>)batch.Column(index),
            start, length, literal, broadcast, comparison);
    }

    // Filter invocations can be short-lived (one or a few batches). Compile the vector loop
    // with optimizations from its first invocation rather than waiting for tiered promotion.
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static Truth CompareIntegral<T>(PrimitiveArray<T> array, int start, int length,
        T literal, Vector<T> broadcast, Comparison comparison) where T : unmanaged, IBinaryInteger<T>
    {
        ulong valid = Validity(array, start, length);
        if (valid == 0) return default;
        var values = array.Values.Slice(start, length);
        ulong matches = 0;
        int i = 0;
        if (Vector.IsHardwareAccelerated)
        {
            int width = Vector<T>.Count;
            ref T first = ref MemoryMarshal.GetReference(values);
            for (; i <= length - width; i += width)
            {
                // The loop bound guarantees a full vector, so no per-load bounds check is needed.
                var value = Vector.LoadUnsafe(ref first, (nuint)i);
                var mask = comparison switch
                {
                    Comparison.Eq => Vector.Equals(value, broadcast),
                    Comparison.Ne => ~Vector.Equals(value, broadcast),
                    Comparison.Lt => Vector.LessThan(value, broadcast),
                    Comparison.Le => Vector.LessThanOrEqual(value, broadcast),
                    Comparison.Gt => Vector.GreaterThan(value, broadcast),
                    _ => Vector.GreaterThanOrEqual(value, broadcast)
                };
                matches |= NumericLaneBits(mask) << i;
            }
        }
        for (; i < length; i++)
        {
            T value = values[i];
            bool match = comparison switch
            {
                Comparison.Eq => value == literal, Comparison.Ne => value != literal,
                Comparison.Lt => value < literal, Comparison.Le => value <= literal,
                Comparison.Gt => value > literal, _ => value >= literal
            };
            if (match) matches |= 1UL << i;
        }
        return new(matches & valid, ~matches & valid);
    }
}
