using System.Text.Json;
using Apache.Arrow.Types;

namespace RePark;

internal sealed partial record ScalarExpression
{
    private bool ExplicitIntegerCast { get; init; }

    // The same binder handles DataFrame expressions, whose decimal/double
    // arithmetic requires an explicit cast. Only SQL opts into Spark coercion.
    private static bool SqlNumeric(JsonElement node) =>
        node.TryGetProperty("sqlNumeric", out var sql) && sql.GetBoolean();

    private static ScalarExpression SqlBinary(string? op, ScalarExpression left, ScalarExpression right)
    {
        if (left.Type is Decimal128Type && right.Type is FloatType or DoubleType)
            left = Cast(left, DoubleType.Default, false);
        else if (right.Type is Decimal128Type && left.Type is FloatType or DoubleType)
            right = Cast(right, DoubleType.Default, false);

        var result = BindBinary(op, left, right);
        // Spark narrows an integer literal to its actual digits for decimal
        // arithmetic and equality. Its implicit narrowing cast is nullable.
        if (!result.Nullable && op is "add" or "sub" or "mul" or "eq" or "ne")
        {
            var other = left.Type is Decimal128Type ? right : right.Type is Decimal128Type ? left : null;
            if (other?.Type is Int32Type && IntegerPrecision(other, 10) < 10 ||
                other?.Type is Int64Type && IntegerPrecision(other, 20) < 20)
                return result with { Nullable = true };
        }
        return result;
    }

    private static ScalarExpression SqlCast(ScalarExpression input, ScalarExpression result)
    {
        // An explicit integer cast supplies its full declared precision, even
        // when the cast is a no-op on a literal.
        if (ReferenceEquals(input, result) && input.Type is Int32Type or Int64Type && input.Column < 0)
            return input with { ExplicitIntegerCast = true };

        bool nullable = (input.Type, result.Type) switch
        {
            (Decimal128Type, Int32Type or Int64Type) => true,
            (Int32Type, Decimal128Type d) => d.Precision - d.Scale < 10,
            (Int64Type, Decimal128Type d) => d.Precision - d.Scale < 20,
            // Rounding away fractional digits may also add an integer digit.
            (Decimal128Type a, Decimal128Type b) =>
                b.Precision - b.Scale < a.Precision - a.Scale + (b.Scale < a.Scale ? 1 : 0),
            _ => false
        };
        return nullable ? result with { Nullable = true } : result;
    }
}
