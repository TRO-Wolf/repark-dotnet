using System.Linq.Expressions;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    private static ScalarExpression Division(ScalarExpression left, ScalarExpression right, bool tolerant)
    {
        static bool Numeric(IArrowType type) => type is Int32Type or Int64Type or FloatType or DoubleType or Decimal128Type or NullType;
        if (!Numeric(left.Type) || !Numeric(right.Type))
            throw new ArgumentException("Division requires numeric operands.");
        if ((left.Type is Decimal128Type || right.Type is Decimal128Type) &&
            left.Type is not (FloatType or DoubleType) && right.Type is not (FloatType or DoubleType))
        {
            var fallback = left.Type as Decimal128Type ?? (Decimal128Type)right.Type;
            Decimal128Type Operand(ScalarExpression value) => value.Type switch
            {
                Decimal128Type type => type,
                Int32Type => new Decimal128Type(IntegerPrecision(value, 10), 0),
                Int64Type => new Decimal128Type(IntegerPrecision(value, 20), 0),
                _ => fallback
            };
            static Expr Coefficient(ScalarExpression value) => value.Type switch
            {
                Decimal128Type => value.Body,
                NullType => RetypeNull(value.Body, typeof(Int128?)),
                _ => Expr.Convert(value.Body, typeof(Int128?))
            };
            var a = Operand(left);
            var b = Operand(right);
            var output = DecimalMath.ArithmeticType("div", a, b);
            var body = DivisionBody(Coefficient(left), Coefficient(right), tolerant, (l, r) =>
                Expr.Call(typeof(DecimalMath), nameof(DecimalMath.Divide), null,
                    l, Expr.Constant(a.Scale), r, Expr.Constant(b.Scale), Expr.Constant(output), Expr.Constant(tolerant)));
            return new(output, body, true);
        }
        var numerator = left.Type is Decimal128Type ? Cast(left, DoubleType.Default, false).Body : Coerce(left, DoubleType.Default);
        var denominator = right.Type is Decimal128Type ? Cast(right, DoubleType.Default, false).Body : Coerce(right, DoubleType.Default);
        var result = new ScalarExpression(DoubleType.Default, DivisionBody(numerator, denominator, tolerant, (l, r) =>
            Expr.Call(typeof(ScalarExpression), nameof(DivideDouble), null, l, r, Expr.Constant(tolerant))), true);
        return AttachVectorDivision(result, left, right, tolerant);
    }

    // Spark evaluates the denominator first. A null denominator, and a zero
    // denominator in TRY mode, suppress evaluation of the numerator subtree.
    // ANSI division still returns null for a null numerator divided by zero.
    private static Expr DivisionBody(Expr left, Expr right, bool tolerant, Func<Expr, Expr, Expr> calculate)
    {
        var denominator = Expr.Variable(right.Type, "denominator");
        var missing = Expr.Equal(denominator, Expr.Constant(null, right.Type));
        Expr skip = missing;
        if (tolerant)
        {
            var zero = Expr.Convert(Expr.Default(System.Nullable.GetUnderlyingType(right.Type)!), right.Type);
            skip = Expr.OrElse(missing, Expr.Equal(denominator, zero));
        }
        var operation = calculate(left, denominator);
        return Expr.Block([denominator], Expr.Assign(denominator, right),
            Expr.Condition(skip, Expr.Constant(null, operation.Type), operation));
    }

    private static double? DivideDouble(double? numerator, double? denominator, bool tolerant)
    {
        if (!numerator.HasValue || !denominator.HasValue) return null;
        if (denominator.Value == 0)
        {
            if (tolerant) return null;
            throw new DivideByZeroException("Division by zero. Use try_divide to return null.");
        }
        return numerator.Value / denominator.Value;
    }
}
