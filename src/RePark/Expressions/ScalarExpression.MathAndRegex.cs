using System.Collections.Concurrent;
using System.Globalization;
using System.Linq.Expressions;
using System.Numerics;
using System.Text;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    private const int MaxRegexCacheSize = 256;
    private const int MaxRepeatBytes = 16 << 20;
    private static readonly TimeSpan RegexTimeout = TimeSpan.FromSeconds(2);
    private static readonly ConcurrentDictionary<string, Regex> RegexCache = new(StringComparer.Ordinal);
    private static readonly DateTime EpochUtc = new(1970, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    private static Regex CompileRegex(string pattern)
    {
        if (RegexCache.TryGetValue(pattern, out var cached)) return cached;
        var compiled = new Regex(pattern, RegexOptions.CultureInvariant, RegexTimeout);
        if (RegexCache.Count < MaxRegexCacheSize) RegexCache.TryAdd(pattern, compiled);
        return compiled;
    }

    private static ScalarExpression Modulo(ScalarExpression left, ScalarExpression right)
    {
        bool nullable = left.Nullable || right.Nullable;
        if (left.Type is Decimal128Type || right.Type is Decimal128Type)
            return DecimalModulo(left, right, nullable);
        var common = CommonType(left.Type, right.Type);
        if (common is NullType) return new(DoubleType.Default, Expr.Constant(null, typeof(double?)), true);
        if (!IsNumber(common)) throw new ArgumentException("'mod' needs numeric operands.");
        var l = Coerce(left, common);
        var r = Coerce(right, common);
        return common switch
        {
            Int32Type => new(Int32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(ModInt32), null, l, r), nullable),
            Int64Type => new(Int64Type.Default, Expr.Call(typeof(ScalarExpression), nameof(ModInt64), null, l, r), nullable),
            FloatType => new(FloatType.Default, Expr.Call(typeof(ScalarExpression), nameof(ModFloat), null, l, r), nullable),
            DoubleType => new(DoubleType.Default, Expr.Call(typeof(ScalarExpression), nameof(ModDouble), null, l, r), nullable),
            _ => throw new ArgumentException("'mod' needs numeric operands.")
        };
    }

    private static ScalarExpression DecimalModulo(ScalarExpression left, ScalarExpression right, bool nullable)
    {
        var l = ToDecimalOperand(left);
        var r = ToDecimalOperand(right);
        var ld = (Decimal128Type)l.Type;
        var rd = (Decimal128Type)r.Type;
        int scale = Math.Max(ld.Scale, rd.Scale);
        int precision = Math.Min(38, Math.Min(ld.Precision - ld.Scale, rd.Precision - rd.Scale) + scale);
        precision = Math.Max(Math.Max(precision, scale), 1);
        var target = new Decimal128Type(precision, scale);
        var body = Expr.Call(typeof(ScalarExpression), nameof(ModDecimal), null,
            l.Body, Expr.Constant(ld.Scale), r.Body, Expr.Constant(rd.Scale), Expr.Constant(target));
        return new(target, body, nullable);
    }

    private static ScalarExpression ToDecimalOperand(ScalarExpression expr) => expr.Type switch
    {
        Decimal128Type => expr,
        Int32Type => Cast(expr, new Decimal128Type(10, 0), false),
        Int64Type => Cast(expr, new Decimal128Type(20, 0), false),
        NullType => Cast(expr, new Decimal128Type(1, 0), false),
        _ => throw new ArgumentException("Decimal modulo requires decimal or integer operands.")
    };

    private static int? ModInt32(int? a, int? b)
    {
        if (a is null || b is null) return null;
        if (b.Value == 0) throw new DivideByZeroException("Division by zero.");
        return b.Value == -1 ? 0 : a.Value % b.Value;
    }

    private static long? ModInt64(long? a, long? b)
    {
        if (a is null || b is null) return null;
        if (b.Value == 0) throw new DivideByZeroException("Division by zero.");
        return b.Value == -1 ? 0 : a.Value % b.Value;
    }

    private static float? ModFloat(float? a, float? b)
    {
        if (a is null || b is null) return null;
        if (b.Value == 0.0f) throw new DivideByZeroException("Division by zero.");
        return a.Value % b.Value;
    }

    private static double? ModDouble(double? a, double? b)
    {
        if (a is null || b is null) return null;
        if (b.Value == 0.0) throw new DivideByZeroException("Division by zero.");
        return a.Value % b.Value;
    }

    private static Int128? ModDecimal(Int128? a, int leftScale, Int128? b, int rightScale, Decimal128Type target)
    {
        if (a is null || b is null) return null;
        if (b.Value == 0) throw new DivideByZeroException("Division by zero.");
        int scale = target.Scale;
        BigInteger lhs = (BigInteger)a.Value * BigInteger.Pow(10, scale - leftScale);
        BigInteger rhs = (BigInteger)b.Value * BigInteger.Pow(10, scale - rightScale);
        return DecimalMath.Finish(lhs % rhs, scale, target, 1);
    }

    private static ScalarExpression MathFunction(string op, ScalarExpression[] args)
    {
        if (op == "mod")
        {
            if (args.Length != 2) throw new ArgumentException("MOD requires two arguments.");
            return Modulo(args[0], args[1]);
        }
        if (op is "greatest" or "least")
        {
            if (args.Length < 2) throw new ArgumentException($"{op.ToUpperInvariant()} requires at least two arguments.");
            return ExtremeOf(args, op == "greatest");
        }
        if (op is "pow" or "power")
        {
            if (args.Length != 2) throw new ArgumentException("POW requires two numeric arguments.");
            var a = ToNumericDouble(args[0], "POW");
            var b = ToNumericDouble(args[1], "POW");
            return new(DoubleType.Default, Expr.Call(typeof(ScalarExpression), nameof(PowDouble), null, a.Body, b.Body),
                a.Nullable || b.Nullable);
        }
        if (op == "round")
        {
            if (args.Length is not (1 or 2)) throw new ArgumentException("ROUND requires one or two arguments.");
            var target = args[0];
            var scale = args.Length == 2 ? RequireInt32(args[1], "ROUND scale") : new ScalarExpression(Int32Type.Default, Expr.Constant((int?)0, typeof(int?)), false);
            return BindRound(target, scale);
        }
        if (args.Length != 1) throw new ArgumentException($"{op.ToUpperInvariant()} requires one argument.");
        var input = args[0];
        if (input.Type is NullType)
        {
            return new(DoubleType.Default, Expr.Constant(null, typeof(double?)), true);
        }
        if (op == "abs")
        {
            return input.Type switch
            {
                Int32Type => new(Int32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(AbsInt32), null, input.Body), input.Nullable),
                Int64Type => new(Int64Type.Default, Expr.Call(typeof(ScalarExpression), nameof(AbsInt64), null, input.Body), input.Nullable),
                FloatType => new(FloatType.Default, Expr.Call(typeof(ScalarExpression), nameof(AbsFloat), null, input.Body), input.Nullable),
                DoubleType => new(DoubleType.Default, Expr.Call(typeof(ScalarExpression), nameof(AbsDouble), null, input.Body), input.Nullable),
                Decimal128Type => new(input.Type, Expr.Call(typeof(ScalarExpression), nameof(AbsDecimal), null, input.Body), input.Nullable),
                _ => throw new ArgumentException("ABS requires a numeric operand.")
            };
        }
        if (op is "ceil" or "ceiling" or "floor")
        {
            bool ceil = op != "floor";
            return input.Type switch
            {
                Int32Type or Int64Type => input,
                FloatType => new(FloatType.Default, Expr.Call(typeof(ScalarExpression),
                    ceil ? nameof(CeilFloat) : nameof(FloorFloat), null, input.Body), input.Nullable),
                DoubleType => new(DoubleType.Default, Expr.Call(typeof(ScalarExpression),
                    ceil ? nameof(CeilDouble) : nameof(FloorDouble), null, input.Body), input.Nullable),
                Decimal128Type d => BindDecimalCeilFloor(input, d, ceil),
                _ => throw new ArgumentException($"{op.ToUpperInvariant()} requires a numeric operand.")
            };
        }
        var numeric = ToNumericDouble(input, op.ToUpperInvariant());
        string method = op switch
        {
            "sqrt" => nameof(SqrtDouble),
            "exp" => nameof(ExpDouble),
            "ln" => nameof(LnDouble),
            "log10" => nameof(Log10Double),
            "log2" => nameof(Log2Double),
            "sin" => nameof(SinDouble),
            "cos" => nameof(CosDouble),
            "tan" => nameof(TanDouble),
            "sign" or "signum" => nameof(SignDouble),
            _ => throw new ArgumentException($"Unknown math function '{op}'.")
        };
        bool nullable = numeric.Nullable || op == "log2";
        return new(DoubleType.Default, Expr.Call(typeof(ScalarExpression), method, null, numeric.Body), nullable);
    }

    private static ScalarExpression ToNumericDouble(ScalarExpression expr, string name)
    {
        if (expr.Type is NullType) return new(DoubleType.Default, Expr.Constant(null, typeof(double?)), true);
        if (!IsNumber(expr.Type) && expr.Type is not Decimal128Type)
            throw new ArgumentException($"{name} requires numeric operands.");
        return Cast(expr, DoubleType.Default, false);
    }

    private static ScalarExpression RequireInt32(ScalarExpression expr, string label) => expr.Type switch
    {
        Int32Type => expr,
        Int64Type => Cast(expr, Int32Type.Default, false),
        NullType => new(Int32Type.Default, Expr.Constant(null, typeof(int?)), true),
        _ => throw new ArgumentException($"{label} must be an integer.")
    };

    private static ScalarExpression BindDecimalCeilFloor(ScalarExpression input, Decimal128Type d, bool ceil)
    {
        if (d.Scale == 0) return input;
        var target = new Decimal128Type(Math.Min(38, d.Precision - d.Scale + 1), 0);
        return new(target, Expr.Call(typeof(ScalarExpression), nameof(DecimalCeilFloor), null,
            input.Body, Expr.Constant(d.Scale), Expr.Constant(target), Expr.Constant(ceil)), input.Nullable);
    }

    private static ScalarExpression BindRound(ScalarExpression input, ScalarExpression scale)
    {
        bool nullable = input.Nullable || scale.Nullable;
        if (input.Type is NullType) return new(DoubleType.Default, Expr.Constant(null, typeof(double?)), true);
        return input.Type switch
        {
            Int32Type => new(Int32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(RoundInt32), null, input.Body, scale.Body), nullable),
            Int64Type => new(Int64Type.Default, Expr.Call(typeof(ScalarExpression), nameof(RoundInt64), null, input.Body, scale.Body), nullable),
            FloatType => new(FloatType.Default, Expr.Call(typeof(ScalarExpression), nameof(RoundFloat), null, input.Body, scale.Body), nullable),
            DoubleType => new(DoubleType.Default, Expr.Call(typeof(ScalarExpression), nameof(RoundDouble), null, input.Body, scale.Body), nullable),
            Decimal128Type d => BindRoundDecimal(input, d, scale, nullable),
            _ => throw new ArgumentException("ROUND requires a numeric operand.")
        };
    }

    private static ScalarExpression BindRoundDecimal(ScalarExpression input, Decimal128Type d, ScalarExpression scale, bool nullable)
    {
        if (scale.Body is ConstantExpression { Value: int literalScale })
        {
            int targetScale = Math.Clamp(literalScale, 0, d.Scale);
            int targetPrecision = Math.Min(38, Math.Max(d.Precision - d.Scale + 1 + targetScale, 1));
            var target = new Decimal128Type(targetPrecision, targetScale);
            return new(target, Expr.Call(typeof(ScalarExpression), nameof(RoundDecimal), null,
                input.Body, Expr.Constant(d.Scale), scale.Body, Expr.Constant(target)), nullable);
        }
        return new(d, Expr.Call(typeof(ScalarExpression), nameof(RoundDecimal), null,
            input.Body, Expr.Constant(d.Scale), scale.Body, Expr.Constant(d)), nullable);
    }

    private static int? AbsInt32(int? v) => v is null ? null : checked(Math.Abs(v.Value));
    private static long? AbsInt64(long? v) => v is null ? null : checked(Math.Abs(v.Value));
    private static float? AbsFloat(float? v) => v is null ? null : MathF.Abs(v.Value);
    private static double? AbsDouble(double? v) => v is null ? null : Math.Abs(v.Value);
    private static Int128? AbsDecimal(Int128? v) => v is null ? null : checked(Int128.Abs(v.Value));
    private static float? CeilFloat(float? v) => v is null ? null : MathF.Ceiling(v.Value);
    private static float? FloorFloat(float? v) => v is null ? null : MathF.Floor(v.Value);
    private static double? CeilDouble(double? v) => v is null ? null : Math.Ceiling(v.Value);
    private static double? FloorDouble(double? v) => v is null ? null : Math.Floor(v.Value);
    private static double? SqrtDouble(double? v) => v is null ? null : Math.Sqrt(v.Value);
    private static double? ExpDouble(double? v) => v is null ? null : Math.Exp(v.Value);
    private static double? LnDouble(double? v) => v is null ? null : Math.Log(v.Value);
    private static double? Log10Double(double? v) => v is null ? null : Math.Log10(v.Value);
    private static double? Log2Double(double? v) => v is null || v.Value <= 0.0 ? null : Math.Log2(v.Value);
    private static double? SinDouble(double? v) => v is null ? null : Math.Sin(v.Value);
    private static double? CosDouble(double? v) => v is null ? null : Math.Cos(v.Value);
    private static double? TanDouble(double? v) => v is null ? null : Math.Tan(v.Value);
    private static double? SignDouble(double? v) => v is null ? null
        : double.IsNaN(v.Value) ? double.NaN
        : v.Value > 0.0 ? 1.0 : v.Value < 0.0 ? -1.0 : 0.0;
    private static double? PowDouble(double? a, double? b) => a is null || b is null ? null : Math.Pow(a.Value, b.Value);

    private static Int128? DecimalCeilFloor(Int128? v, int scale, Decimal128Type target, bool ceil)
    {
        if (v is null) return null;
        var divisor = BigInteger.Pow(10, scale);
        var quotient = BigInteger.DivRem((BigInteger)v.Value, divisor, out var rem);
        if (ceil && rem > 0) quotient += 1;
        else if (!ceil && rem < 0) quotient -= 1;
        return DecimalMath.Finish(quotient, 0, target, 1);
    }

    private static int? RoundInt32(int? v, int? scale)
    {
        if (v is null || scale is null) return null;
        if (scale.Value >= 0) return v.Value;
        long rounded = RoundInt64(v.Value, scale.Value)!.Value;
        return checked((int)rounded);
    }

    private static long? RoundInt64(long? v, int? scale)
    {
        if (v is null || scale is null) return null;
        if (scale.Value >= 0) return v.Value;
        int places = -scale.Value;
        if (places >= 19) return 0;
        var factor = BigInteger.Pow(10, places);
        var q = BigInteger.DivRem(v.Value, factor, out var r);
        if (BigInteger.Abs(r) * 2 >= factor) q += r.Sign;
        return checked((long)(q * factor));
    }

    private static float? RoundFloat(float? v, int? scale)
    {
        if (v is null || scale is null) return null;
        float x = v.Value;
        if (!float.IsFinite(x)) return x;
        int s = scale.Value;
        if (s is >= 0 and <= 15) return (float)Math.Round((double)x, s, MidpointRounding.AwayFromZero);
        if (s > 15) return x;
        double factor = Math.Pow(10, -s);
        if (!double.IsFinite(factor) || factor == 0) return 0.0f;
        return (float)(Math.Round(x / factor, 0, MidpointRounding.AwayFromZero) * factor);
    }

    private static double? RoundDouble(double? v, int? scale)
    {
        if (v is null || scale is null) return null;
        double x = v.Value;
        if (!double.IsFinite(x)) return x;
        int s = scale.Value;
        if (s is >= 0 and <= 15) return Math.Round(x, s, MidpointRounding.AwayFromZero);
        if (s > 15) return x;
        double factor = Math.Pow(10, -s);
        if (!double.IsFinite(factor) || factor == 0) return 0.0;
        return Math.Round(x / factor, 0, MidpointRounding.AwayFromZero) * factor;
    }

    private static Int128? RoundDecimal(Int128? v, int inputScale, int? scale, Decimal128Type target)
    {
        if (v is null || scale is null) return null;
        int s = scale.Value;
        if (s >= inputScale)
            return DecimalMath.Finish((BigInteger)v.Value, inputScale, target, 1);
        int drop = inputScale - s;
        if (drop > 38) return 0;
        var factor = BigInteger.Pow(10, drop);
        var q = BigInteger.DivRem((BigInteger)v.Value, factor, out var r);
        if (BigInteger.Abs(r) * 2 >= factor) q += r.Sign;
        if (s < 0)
            return DecimalMath.Finish(q * BigInteger.Pow(10, -s), 0, target, 1);
        return DecimalMath.Finish(q, s, target, 1);
    }

    private static ScalarExpression ExtremeOf(ScalarExpression[] args, bool greatest)
    {
        IArrowType common = NullType.Default;
        foreach (var arg in args)
        {
            if (common is Decimal128Type ld && arg.Type is Decimal128Type rd)
            {
                int scale = Math.Max(ld.Scale, rd.Scale);
                int integral = Math.Max(ld.Precision - ld.Scale, rd.Precision - rd.Scale);
                common = new Decimal128Type(Math.Min(38, integral + scale), scale);
            }
            else if (common is Decimal128Type d1 && arg.Type is Int32Type or Int64Type)
            {
                int intDigits = arg.Type is Int32Type ? 10 : 20;
                int integral = Math.Max(d1.Precision - d1.Scale, intDigits);
                common = new Decimal128Type(Math.Min(38, integral + d1.Scale), d1.Scale);
            }
            else if (arg.Type is Decimal128Type d2 && common is Int32Type or Int64Type)
            {
                int intDigits = common is Int32Type ? 10 : 20;
                int integral = Math.Max(d2.Precision - d2.Scale, intDigits);
                common = new Decimal128Type(Math.Min(38, integral + d2.Scale), d2.Scale);
            }
            else if ((common is Decimal128Type && arg.Type is FloatType or DoubleType) || (arg.Type is Decimal128Type && common is FloatType or DoubleType))
            {
                common = DoubleType.Default;
            }
            else common = CommonType(common, arg.Type);
        }
        if (common is NullType) return new(NullType.Default, Expr.Constant(null, typeof(object)), true);
        var coerced = args.Select(a => Expr.Convert(Cast(a, common, false).Body, typeof(object))).ToArray();
        var resultClr = common switch
        {
            Int32Type or Date32Type => typeof(int?),
            Int64Type or TimestampType => typeof(long?),
            FloatType => typeof(float?),
            DoubleType => typeof(double?),
            BooleanType => typeof(bool?),
            StringType => typeof(string),
            BinaryType => typeof(byte[]),
            Decimal128Type => typeof(Int128?),
            FixedSizeBinaryType => typeof(byte[]),
            _ => throw new ArgumentException($"Unsupported operand type '{common.Name}' for GREATEST/LEAST.")
        };
        var body = Expr.Call(typeof(ScalarExpression), nameof(ComputeExtreme), [resultClr],
            Expr.NewArrayInit(typeof(object), coerced), Expr.Constant(greatest));
        return new(common, body, args.All(a => a.Nullable));
    }

    private static T ComputeExtreme<T>(object?[] values, bool greatest)
    {
        object? best = null;
        foreach (var value in values)
        {
            if (value is null) continue;
            if (best is null) { best = value; continue; }
            int cmp = ArrowValues.Compare(value, best);
            if (greatest ? cmp > 0 : cmp < 0) best = value;
        }
        return best is null ? default! : (T)best;
    }

    private static ScalarExpression ExtendedStringFunction(string op, ScalarExpression[] args, bool allowStruct)
    {
        if (op is "ltrim" or "rtrim" or "reverse" or "initcap")
        {
            if (args.Length != 1) throw new ArgumentException($"{op.ToUpperInvariant()} requires one string argument.");
            var s = RequireString(args[0], op);
            string method = op switch
            {
                "ltrim" => nameof(LTrimString),
                "rtrim" => nameof(RTrimString),
                "reverse" => nameof(ReverseString),
                _ => nameof(InitCapString)
            };
            return new(StringType.Default, Expr.Call(typeof(ScalarExpression), method, null, s.Body), s.Nullable);
        }
        if (op == "replace")
        {
            if (args.Length is not (2 or 3)) throw new ArgumentException("REPLACE requires two or three string arguments.");
            var s = RequireString(args[0], op);
            var oldStr = RequireString(args[1], op);
            var newStr = args.Length == 3 ? RequireString(args[2], op) : new ScalarExpression(StringType.Default, Expr.Constant(""), false);
            return new(StringType.Default, Expr.Call(typeof(ScalarExpression), nameof(ReplaceString), null,
                s.Body, oldStr.Body, newStr.Body), s.Nullable || oldStr.Nullable || newStr.Nullable);
        }
        if (op == "repeat")
        {
            if (args.Length != 2) throw new ArgumentException("REPEAT requires string and integer arguments.");
            var s = RequireString(args[0], op);
            var n = RequireInt32(args[1], "REPEAT count");
            return new(StringType.Default, Expr.Call(typeof(ScalarExpression), nameof(RepeatString), null,
                s.Body, n.Body), s.Nullable || n.Nullable);
        }
        if (op is "rlike" or "regexp_like")
        {
            if (args.Length != 2) throw new ArgumentException("RLIKE requires string and pattern arguments.");
            var s = RequireString(args[0], op);
            var pat = RequireString(args[1], op);
            return new(BooleanType.Default, Expr.Call(typeof(ScalarExpression), nameof(RegexMatch), null,
                s.Body, pat.Body), s.Nullable || pat.Nullable);
        }
        if (op == "regexp_replace")
        {
            if (args.Length != 3) throw new ArgumentException("REGEXP_REPLACE requires string, pattern, and replacement arguments.");
            var s = RequireString(args[0], op);
            var pat = RequireString(args[1], op);
            var rep = RequireString(args[2], op);
            return new(StringType.Default, Expr.Call(typeof(ScalarExpression), nameof(RegexReplace), null,
                s.Body, pat.Body, rep.Body), s.Nullable || pat.Nullable || rep.Nullable);
        }
        if (op == "regexp_extract")
        {
            if (args.Length is not (2 or 3)) throw new ArgumentException("REGEXP_EXTRACT requires two or three arguments.");
            var s = RequireString(args[0], op);
            var pat = RequireString(args[1], op);
            var idx = args.Length == 3 ? RequireInt32(args[2], "REGEXP_EXTRACT group index")
                : new ScalarExpression(Int32Type.Default, Expr.Constant((int?)1, typeof(int?)), false);
            return new(StringType.Default, Expr.Call(typeof(ScalarExpression), nameof(RegexExtract), null,
                s.Body, pat.Body, idx.Body), s.Nullable || pat.Nullable || idx.Nullable);
        }
        if (op == "split")
        {
            if (args.Length is not (2 or 3)) throw new ArgumentException("SPLIT requires string, pattern, and optional limit.");
            var s = RequireString(args[0], op);
            var pat = RequireString(args[1], op);
            var limit = args.Length == 3 ? RequireInt32(args[2], "SPLIT limit")
                : new ScalarExpression(Int32Type.Default, Expr.Constant((int?)-1, typeof(int?)), false);
            var listType = new ListType(new Field("element", StringType.Default, true));
            var location = Expr.Call(typeof(ScalarExpression), nameof(SplitString), null, s.Body, pat.Body, limit.Body);
            var expr = Located(listType, location, s.Nullable || pat.Nullable || limit.Nullable, allowStruct);
            return expr with { CustomProjection = CompileSplitProjection(s, pat, limit, listType) };
        }
        if (op == "instr")
        {
            if (args.Length != 2) throw new ArgumentException("INSTR requires string and substring arguments.");
            var s = RequireString(args[0], op);
            var sub = RequireString(args[1], op);
            return new(Int32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(InstrString), null,
                s.Body, sub.Body), s.Nullable || sub.Nullable);
        }
        if (op == "locate")
        {
            if (args.Length is not (2 or 3)) throw new ArgumentException("LOCATE requires substring, string, and optional start position.");
            var sub = RequireString(args[0], op);
            var s = RequireString(args[1], op);
            var pos = args.Length == 3 ? RequireInt32(args[2], "LOCATE position")
                : new ScalarExpression(Int32Type.Default, Expr.Constant((int?)1, typeof(int?)), false);
            return new(Int32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(LocateString), null,
                sub.Body, s.Body, pos.Body), sub.Nullable || s.Nullable || pos.Nullable);
        }
        if (op == "translate")
        {
            if (args.Length != 3) throw new ArgumentException("TRANSLATE requires input, matching, and replace string arguments.");
            var s = RequireString(args[0], op);
            var matching = RequireString(args[1], op);
            var replace = RequireString(args[2], op);
            return new(StringType.Default, Expr.Call(typeof(ScalarExpression), nameof(TranslateString), null,
                s.Body, matching.Body, replace.Body), s.Nullable || matching.Nullable || replace.Nullable);
        }
        throw new ArgumentException($"Unknown string function '{op}'.");
    }

    private static ScalarExpression RequireString(ScalarExpression expr, string op)
    {
        if (expr.Type is NullType) return new(StringType.Default, Expr.Constant(null, typeof(string)), true);
        if (expr.Type is not StringType) throw new ArgumentException($"{op.ToUpperInvariant()} requires string operands.");
        return expr;
    }

    private static string? LTrimString(string? v) => v?.TrimStart(' ');
    private static string? RTrimString(string? v) => v?.TrimEnd(' ');

    private static string? ReverseString(string? v)
    {
        if (v is null) return null;
        var runes = new List<Rune>(v.Length);
        foreach (var rune in v.EnumerateRunes()) runes.Add(rune);
        runes.Reverse();
        var sb = new StringBuilder(v.Length);
        foreach (var rune in runes) sb.Append(rune);
        return sb.ToString();
    }

    private static string? InitCapString(string? v)
    {
        if (v is null) return null;
        var sb = new StringBuilder(v.Length);
        bool nextUpper = true;
        foreach (var rune in v.EnumerateRunes())
        {
            if (Rune.IsWhiteSpace(rune))
            {
                sb.Append(rune);
                nextUpper = true;
            }
            else
            {
                sb.Append(nextUpper ? Rune.ToUpperInvariant(rune) : Rune.ToLowerInvariant(rune));
                nextUpper = false;
            }
        }
        return sb.ToString();
    }

    private static string? ReplaceString(string? s, string? oldStr, string? newStr)
    {
        if (s is null || oldStr is null || newStr is null) return null;
        return oldStr.Length == 0 ? s : s.Replace(oldStr, newStr, System.StringComparison.Ordinal);
    }

    private static int? InstrString(string? s, string? sub) => LocateString(sub, s, 1);

    private static int? LocateString(string? sub, string? s, int? pos)
    {
        if (sub is null || s is null || pos is null) return null;
        if (pos.Value < 1) return 0;
        var runes = new List<Rune>(s.Length);
        foreach (var r in s.EnumerateRunes()) runes.Add(r);
        int start = pos.Value - 1;
        if (sub.Length == 0) return start <= runes.Count ? pos.Value : 0;
        var needle = new List<Rune>(sub.Length);
        foreach (var r in sub.EnumerateRunes()) needle.Add(r);
        int limit = runes.Count - needle.Count;
        for (int i = start; i <= limit; i++)
        {
            bool match = true;
            for (int j = 0; j < needle.Count; j++)
            {
                if (runes[i + j] != needle[j]) { match = false; break; }
            }
            if (match) return i + 1;
        }
        return 0;
    }

    private static string? TranslateString(string? s, string? matching, string? replace)
    {
        if (s is null || matching is null || replace is null) return null;
        if (s.Length == 0 || matching.Length == 0) return s;
        var map = new Dictionary<Rune, Rune?>();
        var repRunes = new List<Rune>(replace.Length);
        foreach (var r in replace.EnumerateRunes()) repRunes.Add(r);
        int idx = 0;
        foreach (var m in matching.EnumerateRunes())
        {
            map.TryAdd(m, idx < repRunes.Count ? repRunes[idx] : null);
            idx++;
        }
        var sb = new StringBuilder(s.Length);
        foreach (var r in s.EnumerateRunes())
        {
            if (map.TryGetValue(r, out var mapped))
            {
                if (mapped.HasValue) sb.Append(mapped.Value);
            }
            else sb.Append(r);
        }
        return sb.ToString();
    }

    private static string? RepeatString(string? s, int? n)
    {
        if (s is null || n is null) return null;
        if (n.Value <= 0 || s.Length == 0) return "";
        long total = (long)s.Length * n.Value;
        if (total > MaxRepeatBytes) throw new InvalidOperationException("REPEAT output exceeds the 16 MiB limit.");
        var sb = new StringBuilder((int)total);
        for (int i = 0; i < n.Value; i++) sb.Append(s);
        return sb.ToString();
    }

    private static bool? RegexMatch(string? s, string? pattern)
    {
        if (s is null || pattern is null) return null;
        return CompileRegex(pattern).IsMatch(s);
    }

    private static string? RegexReplace(string? s, string? pattern, string? replacement)
    {
        if (s is null || pattern is null || replacement is null) return null;
        return CompileRegex(pattern).Replace(s, replacement);
    }

    private static string? RegexExtract(string? s, string? pattern, int? groupIndex)
    {
        if (s is null || pattern is null || groupIndex is null) return null;
        if (groupIndex.Value < 0) throw new ArgumentOutOfRangeException(nameof(groupIndex), "REGEXP_EXTRACT group index must be nonnegative.");
        var match = CompileRegex(pattern).Match(s);
        if (!match.Success || groupIndex.Value >= match.Groups.Count) return "";
        var group = match.Groups[groupIndex.Value];
        return group.Success ? group.Value : "";
    }

    private static Func<RecordBatch, CancellationToken, IArrowArray> CompileSplitProjection(
        ScalarExpression source, ScalarExpression pattern, ScalarExpression limit, ListType listType)
    {
        var readSource = Expr.Lambda<Func<RecordBatch, int, string?>>(source.Body, Batch, Row).Compile();
        var readPattern = Expr.Lambda<Func<RecordBatch, int, string?>>(pattern.Body, Batch, Row).Compile();
        var readLimit = Expr.Lambda<Func<RecordBatch, int, int?>>(limit.Body, Batch, Row).Compile();
        return (batch, token) =>
        {
            var valuesBuilder = new StringArray.Builder();
            var offsets = new ArrowBuffer.Builder<int>(batch.Length + 1);
            var validity = new ArrowBuffer.BitmapBuilder(batch.Length);
            int nullCount = 0;
            int total = 0;
            offsets.Append(0);
            for (int row = 0; row < batch.Length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                string? s = readSource(batch, row);
                string? pat = readPattern(batch, row);
                int? lim = readLimit(batch, row);
                if (s is null || pat is null || lim is null)
                {
                    validity.Append(false);
                    nullCount++;
                    offsets.Append(total);
                    continue;
                }
                validity.Append(true);
                var regex = CompileRegex(pat);
                string[] parts = lim.Value > 0 ? regex.Split(s, lim.Value) : regex.Split(s);
                foreach (var part in parts) valuesBuilder.Append(part);
                total = checked(total + parts.Length);
                offsets.Append(total);
            }
            var values = valuesBuilder.Build();
            var data = new ArrayData(listType, batch.Length, nullCount, 0,
                [nullCount == 0 ? ArrowBuffer.Empty : validity.Build(), offsets.Build()], [values.Data]);
            return new ListArray(data);
        };
    }

    private static ArrowLocation SplitString(string? s, string? pattern, int? limit)
    {
        if (s is null || pattern is null || limit is null) return default;
        var regex = CompileRegex(pattern);
        string[] parts = limit.Value > 0 ? regex.Split(s, limit.Value) : regex.Split(s);
        var valuesBuilder = new StringArray.Builder();
        foreach (var part in parts) valuesBuilder.Append(part);
        var values = valuesBuilder.Build();
        var offsets = new ArrowBuffer.Builder<int>(2);
        offsets.Append(0);
        offsets.Append(parts.Length);
        var listType = new ListType(new Field("element", StringType.Default, true));
        var listData = new ArrayData(listType, 1, 0, 0, [ArrowBuffer.Empty, offsets.Build()], [values.Data]);
        return new ArrowLocation(new ListArray(listData), 0);
    }

    private static ScalarExpression ExtendedCalendarFunction(string op, ScalarExpression[] args)
    {
        if (op == "current_date")
        {
            if (args.Length != 0) throw new ArgumentException("CURRENT_DATE accepts no arguments.");
            return new(Date32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(QueryDate), null), false);
        }
        if (op == "to_date")
        {
            if (args.Length != 1) throw new ArgumentException("TO_DATE requires one argument.");
            return Cast(args[0], Date32Type.Default, tolerant: false);
        }
        if (op == "to_timestamp")
        {
            if (args.Length != 1) throw new ArgumentException("TO_TIMESTAMP requires one argument.");
            return Cast(args[0], new TimestampType(TimeUnit.Microsecond, "UTC"), tolerant: false);
        }
        if (op is "dayofweek" or "dayofyear" or "quarter" or "weekofyear")
        {
            if (args.Length != 1) throw new ArgumentException($"{op.ToUpperInvariant()} requires one date or timestamp argument.");
            Expr date = CalendarDays(op, args[0]);
            return new(Int32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(ExtendedCalendarField), null,
                date, Expr.Constant(op)), args[0].Nullable);
        }
        if (op is "hour" or "minute" or "second")
        {
            if (args.Length != 1) throw new ArgumentException($"{op.ToUpperInvariant()} requires one timestamp or date argument.");
            return BindTimeField(op, args[0]);
        }
        if (op == "date_trunc")
        {
            if (args.Length != 2) throw new ArgumentException("DATE_TRUNC requires unit and timestamp/date arguments.");
            var unit = RequireString(args[0], op);
            var ts = ToUtcMicros(args[1], op);
            var outType = args[1].Type is TimestampType t ? new TimestampType(TimeUnit.Microsecond, t.Timezone) : new TimestampType(TimeUnit.Microsecond, "UTC");
            return new(outType, Expr.Call(typeof(ScalarExpression), nameof(TruncateTimestamp), null, unit.Body, ts.Body),
                unit.Nullable || ts.Nullable);
        }
        if (op == "date_format")
        {
            if (args.Length != 2) throw new ArgumentException("DATE_FORMAT requires date/timestamp and format arguments.");
            var ts = ToUtcMicros(args[0], op);
            var fmt = RequireString(args[1], op);
            return new(StringType.Default, Expr.Call(typeof(ScalarExpression), nameof(FormatTemporal), null, ts.Body, fmt.Body),
                ts.Nullable || fmt.Nullable);
        }
        throw new ArgumentException($"Unknown calendar function '{op}'.");
    }

    private static int? QueryDate()
    {
        long micros = QueryResources.Current.StartUnixMicroseconds;
        long days = Math.DivRem(micros, MicrosecondsPerDay, out var rem);
        return checked((int)(rem < 0 ? days - 1 : days));
    }

    private static int? ExtendedCalendarField(long? days, string op)
    {
        if (days is null) return null;
        long cycles = Math.DivRem(days.Value, DaysPerGregorianCycle, out var remainder);
        var date = EpochDate.AddDays((int)remainder);
        return op switch
        {
            "dayofweek" => (int)date.DayOfWeek + 1, // Spark: 1=Sunday .. 7=Saturday
            "dayofyear" => date.DayOfYear,
            "quarter" => (date.Month - 1) / 3 + 1,
            "weekofyear" => ISOWeek.GetWeekOfYear(date.ToDateTime(TimeOnly.MinValue)),
            _ => throw new ArgumentException($"Unknown calendar field '{op}'.")
        };
    }

    private static ScalarExpression BindTimeField(string op, ScalarExpression arg)
    {
        if (arg.Type is NullType) return new(Int32Type.Default, Expr.Constant(null, typeof(int?)), true);
        if (arg.Type is Date32Type)
            return new(Int32Type.Default, Expr.Condition(Expr.Equal(arg.Body, Expr.Constant(null, typeof(int?))),
                Expr.Constant(null, typeof(int?)), Expr.Constant((int?)0, typeof(int?))), arg.Nullable);
        if (arg.Type is not TimestampType)
            throw new ArgumentException($"{op.ToUpperInvariant()} requires a timestamp or date operand.");
        var micros = ToUtcMicros(arg, op);
        return new(Int32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(ExtractTimePart), null,
            micros.Body, Expr.Constant(op)), micros.Nullable);
    }

    private static ScalarExpression ToUtcMicros(ScalarExpression arg, string op) => arg.Type switch
    {
        NullType => new(new TimestampType(TimeUnit.Microsecond, "UTC"), Expr.Constant(null, typeof(long?)), true),
        Date32Type => new(new TimestampType(TimeUnit.Microsecond, "UTC"),
            Expr.Call(typeof(ScalarExpression), nameof(DateToMicros), null, arg.Body), arg.Nullable),
        TimestampType t => new(new TimestampType(TimeUnit.Microsecond, t.Timezone),
            Expr.Call(typeof(ScalarExpression), nameof(ScaleTimestampToMicros), null, arg.Body, Expr.Constant(Nanoseconds(t.Unit))),
            arg.Nullable),
        _ => throw new ArgumentException($"{op.ToUpperInvariant()} requires a date or timestamp operand.")
    };

    private static long? DateToMicros(int? days) => days is null ? null : days.Value * MicrosecondsPerDay;

    private static long? ScaleTimestampToMicros(long? value, long nanosPerUnit)
    {
        if (value is null) return null;
        if (nanosPerUnit == 1_000) return value.Value;
        if (nanosPerUnit > 1_000) return checked(value.Value * (nanosPerUnit / 1_000));
        long divisor = 1_000 / nanosPerUnit;
        long q = Math.DivRem(value.Value, divisor, out var r);
        return r < 0 ? q - 1 : q;
    }

    private static int? ExtractTimePart(long? micros, string op)
    {
        if (micros is null) return null;
        long sec = Math.DivRem(micros.Value, 1_000_000L, out var rem);
        if (rem < 0) sec--;
        long daySec = sec % 86_400;
        if (daySec < 0) daySec += 86_400;
        return op switch
        {
            "hour" => (int)(daySec / 3600),
            "minute" => (int)((daySec % 3600) / 60),
            _ => (int)(daySec % 60)
        };
    }

    private static long? TruncateTimestamp(string? unit, long? micros)
    {
        if (unit is null || micros is null) return null;
        var dt = EpochUtc.AddTicks(checked(micros.Value * 10));
        DateTime truncated = unit.Trim().ToLowerInvariant() switch
        {
            "year" or "yyyy" or "yy" => new(dt.Year, 1, 1, 0, 0, 0, DateTimeKind.Utc),
            "quarter" => new(dt.Year, ((dt.Month - 1) / 3) * 3 + 1, 1, 0, 0, 0, DateTimeKind.Utc),
            "month" or "mm" or "mon" => new(dt.Year, dt.Month, 1, 0, 0, 0, DateTimeKind.Utc),
            "week" => dt.Date.AddDays(-(((int)dt.DayOfWeek + 6) % 7)),
            "day" or "dd" => dt.Date,
            "hour" => new(dt.Year, dt.Month, dt.Day, dt.Hour, 0, 0, DateTimeKind.Utc),
            "minute" => new(dt.Year, dt.Month, dt.Day, dt.Hour, dt.Minute, 0, DateTimeKind.Utc),
            "second" => new(dt.Year, dt.Month, dt.Day, dt.Hour, dt.Minute, dt.Second, DateTimeKind.Utc),
            _ => throw new ArgumentException($"Unsupported DATE_TRUNC unit '{unit}'.")
        };
        return (truncated.Ticks - EpochUtc.Ticks) / 10;
    }

    private static string? FormatTemporal(long? micros, string? format)
    {
        if (micros is null || format is null) return null;
        var dt = EpochUtc.AddTicks(checked(micros.Value * 10));
        return dt.ToString(format, Invariant);
    }
}
