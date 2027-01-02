using System.Globalization;
using System.Linq.Expressions;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    private static ScalarExpression TypedLiteral(JsonElement value)
    {
        switch (value.GetProperty("type").GetString())
        {
            case "float32":
            {
                var rawFloat = value.GetProperty("value");
                if (rawFloat.ValueKind == JsonValueKind.Number && rawFloat.TryGetSingle(out var numeric) && float.IsFinite(numeric))
                    return Constant(FloatType.Default, numeric);
                string? token = rawFloat.ValueKind == JsonValueKind.String ? rawFloat.GetString() : null;
                float parsed = token switch
                {
                    "nan" => BitConverter.Int32BitsToSingle(0x7fc0_0000),
                    "inf" => float.PositiveInfinity,
                    "-inf" => float.NegativeInfinity,
                    not null when float.TryParse(token, NumberStyles.Float, CultureInfo.InvariantCulture, out var f) => f,
                    _ => throw new ArgumentException("Expected a valid float32 literal.")
                };
                return Constant(FloatType.Default, parsed);
            }
            case "float64":
                return Constant(DoubleType.Default, value.GetProperty("value").GetString() switch
                {
                    "nan" => BitConverter.Int64BitsToDouble(0x7ff8_0000_0000_0000L),
                    "inf" => double.PositiveInfinity,
                    "-inf" => double.NegativeInfinity,
                    _ => throw new ArgumentException("Expected a non-finite float64 literal.")
                });
            case "decimal128":
                var type = new Decimal128Type(value.GetProperty("precision").GetInt32(), value.GetProperty("scale").GetInt32());
                if (!DecimalMath.Supported(type))
                    throw new ArgumentException("Decimal128 requires precision 1..38 and scale 0..precision.");
                string? raw = value.GetProperty("unscaled").GetString();
                if (raw is null || raw.Length > 39 ||
                    !Int128.TryParse(raw, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var coefficient))
                    throw new ArgumentException("Expected a signed decimal128 coefficient string.");
                return Constant(type, DecimalMath.Finish(coefficient, type.Scale, type, 1));
            case "date32":
                return Constant(Date32Type.Default, value.GetProperty("days").GetInt32());
            case "timestamp":
                var unit = value.GetProperty("unit").GetString() switch
                {
                    "s" => TimeUnit.Second, "ms" => TimeUnit.Millisecond,
                    "us" => TimeUnit.Microsecond, "ns" => TimeUnit.Nanosecond,
                    _ => throw new ArgumentException("Expected a timestamp unit of s, ms, us or ns.")
                };
                var zone = value.GetProperty("timezone").GetString();
                return Constant(new TimestampType(unit, zone), value.GetProperty("value").GetInt64());
            case "binary":
                string? b64 = value.GetProperty("base64").GetString();
                if (b64 is null) throw new ArgumentException("Expected a base64 binary literal.");
                return new(BinaryType.Default, Expr.Constant(Convert.FromBase64String(b64), typeof(byte[])), false);
            default:
                throw new ArgumentException("Unknown typed literal.");
        }
    }

    private static ScalarExpression DecimalOperation(string? op, ScalarExpression left, ScalarExpression right)
    {
        var fallback = left.Type as Decimal128Type ?? (Decimal128Type)right.Type;
        Decimal128Type OperandType(ScalarExpression e) => e.Type switch
        {
            Decimal128Type d => d,
            Int32Type => new Decimal128Type(IntegerPrecision(e, 10), 0),
            Int64Type => new Decimal128Type(IntegerPrecision(e, 20), 0),
            NullType => fallback,
            _ => throw new ArgumentException($"Decimal operation does not accept '{e.Type.Name}'.")
        };
        static Expr Coefficient(ScalarExpression e) => e.Type switch
        {
            Decimal128Type => e.Body,
            NullType => Expr.Constant(null, typeof(Int128?)),
            _ => Expr.Convert(e.Body, typeof(Int128?))
        };

        var a = OperandType(left);
        var b = OperandType(right);
        var l = Coefficient(left);
        var r = Coefficient(right);
        var ls = Expr.Constant(a.Scale);
        var rs = Expr.Constant(b.Scale);
        if (op is "add" or "sub" or "mul")
        {
            var output = DecimalMath.ArithmeticType(op, a, b);
            var body = Expr.Call(typeof(DecimalMath), nameof(DecimalMath.Calculate), null,
                Expr.Constant(op), l, ls, r, rs, Expr.Constant(output));
            return new(output, body, left.Nullable || right.Nullable);
        }
        var order = Expr.Call(typeof(DecimalMath), nameof(DecimalMath.Compare), null, l, ls, r, rs);
        return CompareOrder(op, order, left.Nullable || right.Nullable);
    }

    private static int IntegerPrecision(ScalarExpression e, int columnPrecision) =>
        !e.ExplicitIntegerCast && e.Body is UnaryExpression { Operand: ConstantExpression { Value: IFormattable literal } }
            ? literal.ToString(null, CultureInfo.InvariantCulture).TrimStart('-').Length : columnPrecision;

    private static ScalarExpression TimestampComparison(string? op, ScalarExpression left, ScalarExpression right)
    {
        if (op is "add" or "sub" or "mul") throw new ArgumentException("Timestamp arithmetic is unsupported.");
        if (left.Type is NullType || right.Type is NullType)
            return CompareOrder(op, Expr.Constant(null, typeof(int?)), true);
        if (left.Type is not TimestampType a || right.Type is not TimestampType b || a.IsTimeZoneAware != b.IsTimeZoneAware)
            throw new ArgumentException("Timestamp comparisons require two aware or two naive timestamps.");
        // An aware Arrow timestamp is already UTC-relative, regardless of its display zone.
        var order = Expr.Call(typeof(ScalarExpression), nameof(CompareEpochs), null,
            left.Body, Expr.Constant(Nanoseconds(a.Unit)), right.Body, Expr.Constant(Nanoseconds(b.Unit)));
        return CompareOrder(op, order, left.Nullable || right.Nullable);
    }

    private static long Nanoseconds(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => 1_000_000_000, TimeUnit.Millisecond => 1_000_000,
        TimeUnit.Microsecond => 1000, TimeUnit.Nanosecond => 1,
        _ => throw new ArgumentException("Unknown timestamp resolution.")
    };

    private static int? CompareEpochs(long? left, long leftFactor, long? right, long rightFactor) =>
        left is null || right is null ? null :
            ((Int128)left.Value * leftFactor).CompareTo((Int128)right.Value * rightFactor);

    private static ScalarExpression CompareOrder(string? op, Expr order, bool nullable) => new(BooleanType.Default,
        Expr.MakeBinary(Comparison(op), order, Expr.Convert(Expr.Constant(0), typeof(int?)), true, null), nullable);

    private Func<RecordBatch, CancellationToken, IArrowArray> CompileDecimalProjection(Decimal128Type type)
    {
        var typed = DecimalBatchProjection.TryCreate(Body, type);
        var scalar = new Lazy<Func<RecordBatch, int, Int128?>>(() =>
            Expr.Lambda<Func<RecordBatch, int, Int128?>>(Body, Batch, Row).Compile());
        return (batch, token) =>
        {
            if (typed is not null && QueryResources.UseBatchDecimalExpressions)
                return typed.Evaluate(batch, token);
            var read = scalar.Value;
            var builder = new Decimal128Array.Builder(type);
            builder.Reserve(batch.Length);
            for (int row = 0; row < batch.Length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                if (read(batch, row) is Int128 value) DecimalMath.Append(builder, value);
                else builder.AppendNull();
            }
            return builder.Build();
        };
    }

    private Func<RecordBatch, CancellationToken, IArrowArray> CompileExtendedProjection()
    {
        var evaluate = Expr.Lambda<Func<RecordBatch, int, object?>>(Expr.Convert(Body, typeof(object)), Batch, Row).Compile();
        return (batch, token) => ArrowValues.Build(Type, Values(batch, token));

        IEnumerable<object?> Values(RecordBatch batch, CancellationToken token)
        {
            for (int row = 0; row < batch.Length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                yield return evaluate(batch, row);
            }
        }
    }
}
