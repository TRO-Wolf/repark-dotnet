using System.Globalization;
using System.Linq.Expressions;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    private static readonly CultureInfo Invariant = CultureInfo.InvariantCulture;
    private static readonly DateOnly EpochDate = new(1970, 1, 1);
    private static readonly string[] TimestampFormats =
        ["yyyy-MM-dd", "yyyy-MM-dd'T'HH:mm:ss.FFFFFFK", "yyyy-MM-dd HH:mm:ss.FFFFFFK"];
    private const long MicrosecondsPerDay = 86_400_000_000;

    private static long? QueryTimestamp() => QueryResources.Current.StartUnixMicroseconds;

    private static IArrowType CastTarget(JsonElement node) => node.GetProperty("type").GetString() switch
    {
        "string" => StringType.Default,
        "binary" => BinaryType.Default,
        "int" => Int32Type.Default,
        "long" => Int64Type.Default,
        "float" => FloatType.Default,
        "double" => DoubleType.Default,
        "boolean" => BooleanType.Default,
        "decimal" => CastDecimalType(node.GetProperty("precision").GetInt32(), node.GetProperty("scale").GetInt32()),
        "date" => Date32Type.Default,
        "timestamp" => new TimestampType(TimeUnit.Microsecond, "UTC"),
        "timestamp_ntz" => new TimestampType(TimeUnit.Microsecond, (string?)null),
        _ => throw new ArgumentException("Unsupported CAST target type.")
    };

    private static Decimal128Type CastDecimalType(int precision, int scale)
    {
        var type = new Decimal128Type(precision, scale);
        if (!DecimalMath.Supported(type))
            throw new ArgumentException("Decimal128 requires precision 1..38 and scale 0..precision.");
        return type;
    }

    internal static ScalarExpression Cast(ScalarExpression argument, IArrowType target, bool tolerant, bool explicitCast = false)
    {
        var source = argument.Type;
        if (ArrowValues.SameType(source, target)) return argument;
        var outputClr = target switch
        {
            StringType => typeof(string),
            BinaryType => typeof(byte[]),
            Int8Type => typeof(sbyte?),
            Int16Type => typeof(short?),
            Int32Type or Date32Type => typeof(int?),
            Int64Type or TimestampType => typeof(long?),
            FloatType => typeof(float?),
            DoubleType => typeof(double?),
            Decimal128Type => typeof(Int128?),
            FixedSizeBinaryType => typeof(byte[]),
            BooleanType => typeof(bool?),
            NullType => typeof(object),
            _ => throw new ArgumentException("Unsupported CAST target type.")
        };
        if (source is NullType) return new(target, RetypeNull(argument.Body, outputClr), true);
        if (!CanCast(source, target))
            throw new ArgumentException($"Cannot cast '{source.Name}' to '{target.Name}'.");
        if (source is StructType structSource && target is StringType)
            return new(StringType.Default, Expr.Call(typeof(ScalarExpression), nameof(FormatStruct), null,
                StructPayloadExpr(argument), Expr.Constant(structSource), Expr.Constant(tolerant)),
                argument.Nullable || tolerant);
        if (target is Decimal128Type decimalType && source is Decimal128Type or Int8Type or Int16Type or Int32Type or Int64Type or BooleanType)
        {
            var coefficient = source is BooleanType
                ? Expr.Call(typeof(ScalarExpression), nameof(DecimalBoolean), null, argument.Body)
                : source is Decimal128Type ? argument.Body : Expr.Convert(argument.Body, typeof(Int128?));
            var body = Expr.Call(typeof(ScalarExpression), nameof(ConvertDecimal), null, coefficient,
                Expr.Constant(source is Decimal128Type input ? input.Scale : 0),
                Expr.Constant(decimalType), Expr.Constant(tolerant));
            return new(target, body, argument.Nullable || tolerant);
        }
        var converted = explicitCast
            ? Expr.Call(typeof(ScalarExpression), nameof(ConvertValue), [outputClr],
                Expr.Convert(argument.Body, typeof(object)), Expr.Constant(source, typeof(IArrowType)),
                Expr.Constant(target, typeof(IArrowType)), Expr.Constant(tolerant), Expr.Constant(true))
            : Expr.Call(typeof(ScalarExpression), nameof(ConvertValue), [outputClr],
                Expr.Convert(argument.Body, typeof(object)), Expr.Constant(source, typeof(IArrowType)),
                Expr.Constant(target, typeof(IArrowType)), Expr.Constant(tolerant));
        return new(target, converted, argument.Nullable || tolerant || source is FloatType or DoubleType && target is Decimal128Type);
    }

    private static Int128? DecimalBoolean(bool? value) => value.HasValue ? value.Value ? 1 : 0 : null;

    private static Int128? ConvertDecimal(Int128? coefficient, int scale, Decimal128Type target, bool tolerant)
    {
        if (coefficient is null) return null;
        try { return DecimalMath.FinishInt128(coefficient.Value, scale, target, 1); }
        catch (OverflowException) when (tolerant) { return null; }
    }

    // A typed null may still depend on an expression that evaluates its condition.
    private static Expr RetypeNull(Expr body, Type type)
    {
        var result = Expr.Constant(null, type);
        return body is ConstantExpression ? result : Expr.Block(body, result);
    }

    private static bool CanCast(IArrowType source, IArrowType target) => target switch
    {
        StringType => source is StructType st
            ? CanCastStructToString(st)
            : !ArrowValues.IsNested(source) && (source is not FixedSizeBinaryType || source is Decimal128Type),
        BinaryType => source is StringType or BinaryType or FixedSizeBinaryType,
        Int8Type or Int16Type or Int32Type or Int64Type or FloatType or DoubleType or BooleanType or Decimal128Type =>
            IsNumber(source) || source is StringType or BooleanType or Decimal128Type,
        Date32Type or TimestampType => source is StringType or Date32Type or TimestampType,
        _ => false
    };

    private static bool CanCastStructToString(StructType structure)
    {
        foreach (var field in structure.Fields)
        {
            if (field.DataType is NullType) continue;
            if (!CanCast(field.DataType, StringType.Default)) return false;
        }
        return true;
    }

    private static T ConvertValue<T>(object? value, IArrowType source, IArrowType target, bool tolerant, bool explicitCast) =>
        ConvertValue<T>(value, source, target, tolerant);

    private static T ConvertValue<T>(object? value, IArrowType source, IArrowType target, bool tolerant)
    {
        if (value is null) return default!;
        try
        {
            object converted = target switch
            {
                StringType => FormatValue(value, source),
                BinaryType => value is byte[] bytes ? bytes : Encoding.UTF8.GetBytes((string)value),
                Int8Type => checked((sbyte)ToLong(value, source)),
                Int16Type => checked((short)ToLong(value, source)),
                Int32Type => checked((int)ToLong(value, source)),
                Int64Type => ToLong(value, source),
                FloatType => ToFloat(value, source),
                DoubleType => ToDouble(value, source),
                BooleanType => ToBoolean(value),
                Decimal128Type decimalType => ToDecimal(value, source, decimalType),
                Date32Type => ToDate(value, source),
                TimestampType timestamp => ToTimestamp(value, source, timestamp),
                _ => throw new ArgumentException("Unsupported CAST target type.")
            };
            return (T)converted;
        }
        catch (Exception error) when (tolerant && error is (FormatException or OverflowException or ArgumentOutOfRangeException))
        {
            return default!;
        }
    }

    private static long ToLong(object value, IArrowType source) => value switch
    {
        sbyte integer => integer,
        short integer => integer,
        int integer => integer,
        long integer => integer,
        float number => checked((long)number),
        double number => checked((long)number),
        bool flag => flag ? 1 : 0,
        Int128 coefficient => checked((long)(coefficient / (Int128)BigInteger.Pow(10, ((Decimal128Type)source).Scale))),
        string text => ParseLong(text),
        _ => throw new ArgumentException("Expected an integral CAST operand.")
    };

    private static float ToFloat(object value, IArrowType source) => value switch
    {
        float f => f,
        Int128 coefficient => float.Parse(FormatDecimal(coefficient, ((Decimal128Type)source).Scale), Invariant),
        string text => ParseFloat(text),
        _ => Convert.ToSingle(value, Invariant)
    };

    private static float ParseFloat(string text)
    {
        var value = text.AsSpan().Trim();
        if (value.Equals("inf", System.StringComparison.OrdinalIgnoreCase) || value.Equals("+inf", System.StringComparison.OrdinalIgnoreCase))
            return float.PositiveInfinity;
        if (value.Equals("-inf", System.StringComparison.OrdinalIgnoreCase)) return float.NegativeInfinity;
        if (float.TryParse(value, NumberStyles.Float, Invariant, out var number)) return number;
        throw new FormatException("CAST expected a floating point string.");
    }

    private static double ToDouble(object value, IArrowType source) => value switch
    {
        Int128 coefficient => double.Parse(FormatDecimal(coefficient, ((Decimal128Type)source).Scale), Invariant),
        string text => ParseDouble(text),
        _ => Convert.ToDouble(value, Invariant)
    };

    private static long ParseLong(string text)
    {
        try { return long.Parse(text.Trim(), NumberStyles.AllowLeadingSign, Invariant); }
        catch (FormatException) { throw new FormatException("CAST expected an integer string."); }
    }

    private static double ParseDouble(string text)
    {
        var value = text.AsSpan().Trim();
        if (value.Equals("inf", System.StringComparison.OrdinalIgnoreCase) || value.Equals("+inf", System.StringComparison.OrdinalIgnoreCase))
            return double.PositiveInfinity;
        if (value.Equals("-inf", System.StringComparison.OrdinalIgnoreCase)) return double.NegativeInfinity;
        if (double.TryParse(value, NumberStyles.Float, Invariant, out var number)) return number;
        throw new FormatException("CAST expected a floating point string.");
    }

    private static bool ToBoolean(object value) => value switch
    {
        string text => text.Trim().ToLowerInvariant() switch
        {
            "true" or "t" or "yes" or "y" or "1" => true,
            "false" or "f" or "no" or "n" or "0" => false,
            _ => throw new FormatException("CAST expected a boolean string.")
        },
        Int128 coefficient => coefficient != 0,
        _ => Convert.ToBoolean(value, Invariant)
    };

    private static Int128 ToDecimal(object value, IArrowType source, Decimal128Type target) => value switch
    {
        Int128 coefficient => DecimalMath.Finish((BigInteger)coefficient, ((Decimal128Type)source).Scale, target, 1),
        int integer => DecimalMath.Finish(integer, 0, target, 1),
        long integer => DecimalMath.Finish(integer, 0, target, 1),
        bool flag => DecimalMath.Finish(flag ? 1 : 0, 0, target, 1),
        float number when float.IsFinite(number) => ParseDecimal(number.ToString("R", Invariant), target),
        double number when double.IsFinite(number) => ParseDecimal(number.ToString("R", Invariant), target),
        string text => ParseDecimal(text.Trim(), target),
        _ => throw new FormatException("CAST expected a finite decimal value.")
    };

    private static Int128 ParseDecimal(string text, Decimal128Type target)
    {
        ReadOnlySpan<char> mantissa = text.AsSpan();
        int exponent = 0;
        int exponentAt = mantissa.IndexOfAny('E', 'e');
        if (exponentAt >= 0)
        {
            if (!int.TryParse(mantissa[(exponentAt + 1)..], NumberStyles.AllowLeadingSign, Invariant, out exponent))
                throw new FormatException("CAST expected a decimal exponent.");
            mantissa = mantissa[..exponentAt];
        }
        if (mantissa.Length > 256) throw new OverflowException("Decimal CAST input exceeds 256 digits.");
        Span<char> digits = stackalloc char[mantissa.Length];
        int count = 0, scale = 0;
        bool afterPoint = false;
        bool hasDigit = false;
        foreach (char ch in mantissa)
        {
            if (ch is '+' or '-' && count == 0 && !afterPoint) digits[count++] = ch;
            else if (ch == '.' && !afterPoint) afterPoint = true;
            else if (char.IsAsciiDigit(ch))
            {
                digits[count++] = ch;
                hasDigit = true;
                if (afterPoint) scale++;
            }
            else throw new FormatException("CAST expected a decimal number.");
        }
        if (!hasDigit || !BigInteger.TryParse(digits[..count], NumberStyles.AllowLeadingSign, Invariant, out var coefficient))
            throw new FormatException("CAST expected a decimal number.");

        long adjustment = (long)target.Scale + exponent - scale;
        if (coefficient.IsZero || adjustment < -count) return 0;
        if (adjustment >= target.Precision) throw new OverflowException("Decimal CAST value exceeds the target precision.");
        // Large negative exponents still have bounded work because the mantissa is capped.
        if (adjustment < -76)
        {
            var divisor = BigInteger.Pow(10, checked((int)-adjustment));
            var quotient = BigInteger.DivRem(coefficient, divisor, out var remainder);
            coefficient = BigInteger.Abs(remainder) * 2 >= divisor ? quotient + remainder.Sign : quotient;
            adjustment = 0;
        }
        return DecimalMath.Finish(coefficient, checked(target.Scale - (int)adjustment), target, 1);
    }

    private static string FormatDecimal(Int128 coefficient, int scale)
    {
        string digits = coefficient.ToString(Invariant);
        if (scale == 0) return digits;
        bool negative = digits[0] == '-';
        if (negative) digits = digits[1..];
        digits = digits.PadLeft(scale + 1, '0').Insert(Math.Max(digits.Length, scale + 1) - scale, ".");
        return negative ? "-" + digits : digits;
    }

    private static string? FormatStruct(object?[]? values, StructType structure, bool tolerant = false)
    {
        if (values is null) return null;
        try
        {
            var builder = new StringBuilder("{");
            for (int i = 0; i < structure.Fields.Count; i++)
            {
                if (i > 0) builder.Append(", ");
                var fieldValue = i < values.Length ? values[i] : null;
                builder.Append(fieldValue is null ? "null" : FormatValue(fieldValue, structure.Fields[i].DataType));
            }
            builder.Append('}');
            return builder.ToString();
        }
        catch (Exception ex) when (tolerant && ex is ArgumentOutOfRangeException or OverflowException or ArgumentException)
        {
            return null;
        }
    }

    private static string FormatValue(object value, IArrowType source) => source switch
    {
        BooleanType => (bool)value ? "true" : "false",
        BinaryType => Encoding.UTF8.GetString((byte[])value),
        Decimal128Type number => FormatDecimal((Int128)value, number.Scale),
        Date32Type => EpochDate.AddDays((int)value).ToString("yyyy-MM-dd", Invariant),
        TimestampType timestamp => FormatTimestamp((long)value, timestamp),
        FloatType => FormatFloat((float)value),
        DoubleType => FormatDouble((double)value),
        StructType structure => FormatStruct((object?[])value, structure)!,
        _ => Convert.ToString(value, Invariant)!
    };

    private static string FormatFloat(float number)
    {
        string text = number.ToString("R", Invariant);
        if (!float.IsFinite(number) || number == 0 || MathF.Abs(number) is >= 0.001f and < 10_000_000f)
            return float.IsFinite(number) && !text.Contains('.') ? text + ".0" : text;
        var components = text.Split('E');
        if (components.Length == 2)
        {
            var mantissa = components[0].Contains('.') ? components[0] : components[0] + ".0";
            return mantissa + "E" + int.Parse(components[1], Invariant).ToString(Invariant);
        }

        bool negative = number < 0;
        var magnitude = negative ? text[1..] : text;
        int point = magnitude.IndexOf('.');
        if (point < 0) point = magnitude.Length;
        string unscaled = magnitude.Replace(".", "");
        string digits = unscaled.TrimStart('0');
        int exponent = point - (unscaled.Length - digits.Length) - 1;
        string fraction = digits[1..].TrimEnd('0');
        return (negative ? "-" : "") + digits[0] + "." + (fraction.Length == 0 ? "0" : fraction) +
            "E" + exponent.ToString(Invariant);
    }

    private static string FormatDouble(double number)
    {
        string text = number.ToString("R", Invariant);
        if (!double.IsFinite(number) || number == 0 || Math.Abs(number) is >= 0.001 and < 10_000_000)
            return double.IsFinite(number) && !text.Contains('.') ? text + ".0" : text;
        var components = text.Split('E');
        if (components.Length == 2)
        {
            var mantissa = components[0].Contains('.') ? components[0] : components[0] + ".0";
            return mantissa + "E" + int.Parse(components[1], Invariant).ToString(Invariant);
        }

        bool negative = number < 0;
        var magnitude = negative ? text[1..] : text;
        int point = magnitude.IndexOf('.');
        if (point < 0) point = magnitude.Length;
        string unscaled = magnitude.Replace(".", "");
        string digits = unscaled.TrimStart('0');
        int exponent = point - (unscaled.Length - digits.Length) - 1;
        string fraction = digits[1..].TrimEnd('0');
        return (negative ? "-" : "") + digits[0] + "." + (fraction.Length == 0 ? "0" : fraction) +
            "E" + exponent.ToString(Invariant);
    }

    private static long ToMicroseconds(long value, TimeUnit unit) => unit == TimeUnit.Nanosecond
        ? value / 1000 : checked(value * (Nanoseconds(unit) / 1000));

    private static string FormatTimestamp(long value, TimestampType source)
    {
        var ticks = checked(ToMicroseconds(value, source.Unit) * 10 + DateTime.UnixEpoch.Ticks);
        return new DateTime(ticks, DateTimeKind.Utc).ToString("yyyy-MM-dd HH:mm:ss.FFFFFF", Invariant);
    }

    private static int ToDate(object value, IArrowType source)
    {
        if (source is TimestampType timestamp)
        {
            var us = ToMicroseconds((long)value, timestamp.Unit);
            long days = Math.DivRem(us, MicrosecondsPerDay, out var remainder);
            return checked((int)(remainder < 0 ? days - 1 : days));
        }
        string text = ((string)value).Trim();
        if (DateOnly.TryParseExact(text, "yyyy-MM-dd", Invariant, DateTimeStyles.None, out var day))
            return day.DayNumber - EpochDate.DayNumber;
        var date = DateOnly.FromDateTime(ParseTimestamp(text, useTimezone: false).DateTime);
        return date.DayNumber - EpochDate.DayNumber;
    }

    private static long ToTimestamp(object value, IArrowType source, TimestampType target) => source switch
    {
        Date32Type => checked((int)value * MicrosecondsPerDay),
        TimestampType timestamp => ToMicroseconds((long)value, timestamp.Unit),
        _ => (ParseTimestamp(((string)value).Trim(), target.IsTimeZoneAware).UtcTicks - DateTime.UnixEpoch.Ticks) / 10
    };

    private static DateTimeOffset ParseTimestamp(string text, bool useTimezone)
    {
        if (!DateTimeOffset.TryParseExact(text, TimestampFormats, Invariant, DateTimeStyles.AssumeUniversal, out var timestamp))
            throw new FormatException("CAST expected an ISO date or timestamp.");
        return useTimezone ? timestamp : new DateTimeOffset(timestamp.DateTime, TimeSpan.Zero);
    }

    private static ScalarExpression Coalesce(ScalarExpression[] arguments)
    {
        if (arguments.Length == 0) throw new ArgumentException("COALESCE needs at least one argument.");
        var type = arguments.Select(e => e.Type).Aggregate((a, b) => CommonValueType(a, b, "COALESCE"));
        if (type is not StructType && ArrowValues.IsNested(type))
            throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        if (type is StructType targetStruct)
        {
            CheckComparableStructType(targetStruct);
            var structBodies = arguments.Select(e => CoerceStructPayloadExpr(e, targetStruct)).Reverse();
            var structBody = structBodies.Aggregate((fallback, argument) => Expr.Coalesce(argument, fallback));
            return new(targetStruct, structBody, arguments.All(e => e.Nullable)) { StructPayload = structBody };
        }
        var bodies = arguments.Select(e => Cast(e, type, false).Body).Reverse();
        var body = bodies.Aggregate((fallback, argument) => Expr.Coalesce(argument, fallback));
        return new(type, body, arguments.All(e => e.Nullable));
    }

    private static ScalarExpression Conditional(ScalarExpression condition, ScalarExpression whenTrue,
        ScalarExpression whenFalse)
    {
        var test = Expr.Equal(AsBoolean(condition), Expr.Convert(Expr.Constant(true), typeof(bool?)));
        var type = CommonValueType(whenTrue.Type, whenFalse.Type, "IF");
        if (type is not StructType && ArrowValues.IsNested(type))
            throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        if (type is StructType targetStruct)
        {
            CheckComparableStructType(targetStruct);
            var yesBody = CoerceStructPayloadExpr(whenTrue, targetStruct);
            var noBody = CoerceStructPayloadExpr(whenFalse, targetStruct);
            var structBody = Expr.Condition(test, yesBody, noBody);
            return new(targetStruct, structBody, whenTrue.Nullable || whenFalse.Nullable) { StructPayload = structBody };
        }
        var yes = Cast(whenTrue, type, false);
        var no = Cast(whenFalse, type, false);
        return new(type, Expr.Condition(test, yes.Body, no.Body), yes.Nullable || no.Nullable);
    }

    private static IArrowType CommonValueType(IArrowType a, IArrowType b, string function)
    {
        if ((ArrowValues.IsNested(a) && a is not StructType) || (ArrowValues.IsNested(b) && b is not StructType))
            throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        if (ArrowValues.SameType(a, b) || b is NullType) return a;
        if (a is NullType) return b;
        if (a is StructType sa && b is StructType sb) return CommonStructType(sa, sb, function);
        if (ArrowValues.IsNested(a) || ArrowValues.IsNested(b))
            throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        if ((a is Decimal128Type || IsNumber(a)) && (b is Decimal128Type || IsNumber(b)))
        {
            if (a is DoubleType or FloatType || b is DoubleType or FloatType) return DoubleType.Default;
            if (a is Decimal128Type || b is Decimal128Type)
            {
                var left = DecimalValueType(a);
                var right = DecimalValueType(b);
                int scale = Math.Max(left.Scale, right.Scale);
                int digits = Math.Max(left.Precision - left.Scale, right.Precision - right.Scale);
                return new Decimal128Type(Math.Min(38, scale + digits), Math.Min(scale, 38 - digits));
            }
        }
        if (a is TimestampType || b is TimestampType)
            throw new ArgumentException($"{function} needs matching timestamp types.");
        return CommonType(a, b);
    }

    private static Decimal128Type DecimalValueType(IArrowType type) =>
        type as Decimal128Type ?? new Decimal128Type(type is Int32Type ? 10 : 20, 0);

    private static ScalarExpression Concat(ScalarExpression[] arguments)
    {
        var values = Expr.NewArrayInit(typeof(string), arguments.Select(arg => Cast(arg, StringType.Default, false).Body));
        return new(StringType.Default, Expr.Call(typeof(ScalarExpression), nameof(ConcatStrings), null, values),
            arguments.Any(arg => arg.Nullable));
    }

    private static string? ConcatStrings(string?[] values) =>
        System.Array.IndexOf(values, null) >= 0 ? null : string.Concat(values);
}
