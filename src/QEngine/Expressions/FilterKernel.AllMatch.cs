using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class FilterKernel
{
    // Only consumers that can use a whole batch without positions may take
    // this shortcut. A failed proof falls through to the original SQL mask.
    internal static Func<RecordBatch, CancellationToken, bool>? BindAllMatch(JsonElement node, Schema schema)
    {
        if (IntegerComparison(node, schema) is not { } condition) return null;
        var (index, value, op) = condition;
        return schema[index].DataType switch
        {
            Int64Type => AllMatch(index, value, op),
            Int32Type when value is >= int.MinValue and <= int.MaxValue => AllMatch(index, (int)value, op),
            _ => null
        };
    }

    private static Func<RecordBatch, CancellationToken, bool>? AllMatch<T>(int index, T value, Comparison op)
        where T : unmanaged, IBinaryInteger<T>, IMinMaxValue<T>
    {
        if (op == Comparison.Gt && value == T.MaxValue || op == Comparison.Lt && value == T.MinValue)
            return null;
        T lower = op switch { Comparison.Gt => value + T.One, Comparison.Ge or Comparison.Eq => value, _ => T.MinValue };
        T upper = op switch { Comparison.Lt => value - T.One, Comparison.Le or Comparison.Eq => value, _ => T.MaxValue };
        return (batch, token) =>
        {
            var column = (PrimitiveArray<T>)batch.Column(index);
            if (column.NullCount != 0) return false;
            if (batch is IntegerPageBatch page)
            {
                token.ThrowIfCancellationRequested();
                var range = page.Ranges[index];
                return op == Comparison.Ne
                    ? long.CreateChecked(value) < range.Min || long.CreateChecked(value) > range.Max
                    : range.Min >= long.CreateChecked(lower) && range.Max <= long.CreateChecked(upper);
            }
            var values = column.Values;
            while (!values.IsEmpty)
            {
                token.ThrowIfCancellationRequested();
                var chunk = values[..Math.Min(values.Length, 8192)];
                if (!Matches(chunk, value, op))
                    return false;
                values = values[chunk.Length..];
            }
            return true;
        };
    }

    // A single signed comparison per vector suffices for one-sided bounds.
    // The original mask still handles mixed matches and nullable columns.
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static bool Matches<T>(ReadOnlySpan<T> values, T literal, Comparison op)
        where T : unmanaged, IBinaryInteger<T>
    {
        int i = 0;
        if (Vector.IsHardwareAccelerated)
        {
            var bound = new Vector<T>(literal);
            ref T start = ref MemoryMarshal.GetReference(values);
            for (; i <= values.Length - Vector<T>.Count; i += Vector<T>.Count)
            {
                var lanes = Vector.LoadUnsafe(ref start, (nuint)i);
                bool matched = op switch
                {
                    Comparison.Eq => Vector.EqualsAll(lanes, bound),
                    Comparison.Ne => !Vector.EqualsAny(lanes, bound),
                    Comparison.Ge => !Vector.LessThanAny(lanes, bound),
                    Comparison.Gt => Vector.GreaterThanAll(lanes, bound),
                    Comparison.Le => !Vector.GreaterThanAny(lanes, bound),
                    _ => Vector.LessThanAll(lanes, bound)
                };
                if (!matched) return false;
            }
        }
        for (; i < values.Length; i++)
        {
            T lane = values[i];
            bool matched = op switch
            {
                Comparison.Eq => lane == literal, Comparison.Ne => lane != literal,
                Comparison.Ge => lane >= literal, Comparison.Gt => lane > literal,
                Comparison.Le => lane <= literal, _ => lane < literal
            };
            if (!matched) return false;
        }
        return true;
    }
}
