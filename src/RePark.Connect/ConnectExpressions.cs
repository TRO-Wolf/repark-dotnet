using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Spark.Connect;
using Literal = Spark.Connect.Expression.Types.Literal;

namespace RePark.Connect;

internal sealed partial class ConnectPlan
{
    private static readonly HashSet<string> VirtualIcebergColumns = new(StringComparer.Ordinal)
    {
        "_row_id", "_last_updated_sequence_number", "_file", "_pos", "_spec_id"
    };

    private static readonly Regex DecimalCastRegex = new(@"^decimal\s*\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)$",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    private static readonly Regex DecimalLiteralRegex = new(@"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$",
        RegexOptions.CultureInvariant);

    private JsonObject Scalar(Expression? expression, Plan input, int depth, string? rowIdxNative = null)
    {
        Check(depth);
        if (expression is null) throw Invalid("An expression is required.");
        if (IsMonotonicallyIncreasingId(expression))
        {
            if (rowIdxNative is null) throw Unsupported("monotonically_increasing_id() outside projection");
            return new() { ["col"] = rowIdxNative };
        }
        if (expression.UnresolvedAttribute is not null) return ResolveAttributeExpression(expression, input);
        if (expression.Literal is { } literal) return LiteralNode(literal);
        if (expression.Cast is { } cast) return Cast(cast, Scalar(cast.Expr, input, depth + 1, rowIdxNative));
        if (expression.UnresolvedExtractValue is { } extract)
            return new()
            {
                ["op"] = "getItem",
                ["arg"] = Scalar(extract.Child, input, depth + 1, rowIdxNative),
                ["key"] = Scalar(extract.Extraction, input, depth + 1, rowIdxNative)
            };
        if (expression.Window is { } window) return LowerWindow(window, input, depth + 1);
        if (expression.UnresolvedFunction is { IsDistinct: false, IsUserDefinedFunction: false, IsInternal: false } function)
        {
            string name = function.FunctionName.ToLowerInvariant();
            if (name == "in" && function.Arguments.Count >= 1)
            {
                var arg = Scalar(function.Arguments[0], input, depth + 1, rowIdxNative);
                var choices = new JsonArray();
                for (int i = 1; i < function.Arguments.Count; i++)
                    choices.Add(Scalar(function.Arguments[i], input, depth + 1, rowIdxNative));
                return new() { ["op"] = "in", ["arg"] = arg, ["args"] = choices };
            }
            if (name == "between" && function.Arguments.Count == 3)
            {
                return new()
                {
                    ["op"] = "between",
                    ["arg"] = Scalar(function.Arguments[0], input, depth + 1, rowIdxNative),
                    ["left"] = Scalar(function.Arguments[1], input, depth + 1, rowIdxNative),
                    ["right"] = Scalar(function.Arguments[2], input, depth + 1, rowIdxNative)
                };
            }
            if (name == "like" && function.Arguments.Count == 2)
            {
                return new()
                {
                    ["op"] = "like",
                    ["left"] = Scalar(function.Arguments[0], input, depth + 1, rowIdxNative),
                    ["right"] = Scalar(function.Arguments[1], input, depth + 1, rowIdxNative)
                };
            }
            if (name == "ilike" && function.Arguments.Count == 2)
            {
                return new()
                {
                    ["op"] = "like",
                    ["left"] = new JsonObject { ["op"] = "lower", ["arg"] = Scalar(function.Arguments[0], input, depth + 1, rowIdxNative) },
                    ["right"] = new JsonObject { ["op"] = "lower", ["arg"] = Scalar(function.Arguments[1], input, depth + 1, rowIdxNative) }
                };
            }
            if (name == "struct" && function.Arguments.Count > 0)
            {
                var arguments = new JsonArray();
                var names = new JsonArray();
                bool hasName = false;
                foreach (var argument in function.Arguments)
                {
                    var inner = argument.Alias?.Expr ?? argument;
                    arguments.Add(Scalar(inner, input, depth + 1, rowIdxNative));
                    string? fieldName = Alias(argument) ?? (inner.UnresolvedAttribute is not null && !IsDottedStructPath(inner, input)
                        ? Attribute(inner, input).Name : null);
                    if (fieldName is not null) hasName = true;
                    names.Add(fieldName);
                }
                var node = new JsonObject { ["op"] = "struct", ["args"] = arguments };
                if (hasName) node["names"] = names;
                return node;
            }
            if (name is "array" or "create_map" or "map")
            {
                var arguments = new JsonArray();
                foreach (var argument in function.Arguments) arguments.Add(Scalar(argument, input, depth + 1, rowIdxNative));
                return new() { ["op"] = name == "map" ? "create_map" : name, ["args"] = arguments };
            }
            if (name is "coalesce" or "concat" or "date_add" or "date_sub" or "datediff" or "last_day" or
                "add_months" or "substring" or "substr" or "concat_ws" or "lpad" or "rpad" or
                "abs" or "ceil" or "ceiling" or "floor" or "round" or "sqrt" or "pow" or "power" or
                "exp" or "ln" or "log10" or "log2" or "sin" or "cos" or "tan" or "sign" or "signum" or
                "greatest" or "least" or "nullif" or "ifnull" or "nvl" or
                "ltrim" or "rtrim" or "reverse" or "initcap" or "replace" or "repeat" or
                "rlike" or "regexp_like" or "regexp_replace" or "regexp_extract" or "split" or
                "instr" or "locate" or "translate" or
                "dayofweek" or "dayofyear" or "quarter" or "weekofyear" or "hour" or "minute" or "second" or
                "date_trunc" or "date_format" or "to_date" or "to_timestamp" or "named_struct" && function.Arguments.Count > 0)
            {
                var arguments = new JsonArray();
                foreach (var argument in function.Arguments) arguments.Add(Scalar(argument, input, depth + 1, rowIdxNative));
                return new() { ["op"] = name == "substr" ? "substring" : name, ["args"] = arguments };
            }
            if (name is "current_timestamp" && function.Arguments.Count == 0)
                return new() { ["op"] = "currentTimestamp" };
            if (name is "current_date" && function.Arguments.Count == 0)
                return new() { ["op"] = "current_date" };
            if (name is "size" or "cardinality" or "array_size" or "map_keys" or "map_values" && function.Arguments.Count == 1)
                return new() { ["op"] = name, ["arg"] = Scalar(function.Arguments[0], input, depth + 1, rowIdxNative) };
            if (name is "element_at" or "try_element_at" or "get" && function.Arguments.Count == 2)
                return new()
                {
                    ["op"] = name,
                    ["arg"] = Scalar(function.Arguments[0], input, depth + 1, rowIdxNative),
                    ["key"] = Scalar(function.Arguments[1], input, depth + 1, rowIdxNative)
                };
            if (name == "if" && function.Arguments.Count == 3)
                return new()
                {
                    ["op"] = "if",
                    ["arg"] = Scalar(function.Arguments[0], input, depth + 1, rowIdxNative),
                    ["left"] = Scalar(function.Arguments[1], input, depth + 1, rowIdxNative),
                    ["right"] = Scalar(function.Arguments[2], input, depth + 1, rowIdxNative)
                };
            if (name == "when" && function.Arguments.Count >= 2)
            {
                var args = function.Arguments;
                int pairs = args.Count / 2;
                Check(depth + pairs);
                var result = args.Count % 2 == 0 ? new JsonObject { ["lit"] = null }
                    : Scalar(args[^1], input, depth + pairs, rowIdxNative);
                for (int i = pairs - 1; i >= 0; i--)
                {
                    result = new JsonObject
                    {
                        ["op"] = "if", ["arg"] = Scalar(args[2 * i], input, depth + i + 1, rowIdxNative),
                        ["left"] = Scalar(args[2 * i + 1], input, depth + i + 1, rowIdxNative), ["right"] = result
                    };
                }
                return result;
            }
            if (name is "isnull" or "isnotnull" or "isnan" or "not" or "negative" or
                "upper" or "lower" or "length" or "octet_length" or "trim" or "year" or "month" or "dayofmonth"
                && function.Arguments.Count == 1)
                return new() { ["op"] = name == "negative" ? "negate" : name,
                    ["arg"] = Scalar(function.Arguments[0], input, depth + 1, rowIdxNative) };
            if (function.Arguments.Count == 2)
            {
                var op = name switch
                {
                    ">" => "gt", ">=" => "ge", "<" => "lt", "<=" => "le", "=" or "==" => "eq", "!=" or "<>" => "ne",
                    "<=>" => "isNotDistinctFrom",
                    "and" => "and", "or" => "or", "+" => "add", "-" => "sub", "*" => "mul", "/" => "div",
                    "%" or "mod" => "mod", "try_divide" => "tryDivide",
                    "contains" => "contains", "startswith" => "startsWith", "endswith" => "endsWith",
                    _ => throw Unsupported("scalar function")
                };
                return new() { ["op"] = op, ["left"] = Scalar(function.Arguments[0], input, depth + 1, rowIdxNative),
                    ["right"] = Scalar(function.Arguments[1], input, depth + 1, rowIdxNative) };
            }
            throw Unsupported("scalar function");
        }
        throw Unsupported(expression.ExprTypeCase.ToString());
    }

    private static JsonObject LiteralNode(Literal literal)
    {
        switch (literal.LiteralTypeCase)
        {
            case Literal.LiteralTypeOneofCase.Byte:
                return new() { ["lit"] = literal.Byte };
            case Literal.LiteralTypeOneofCase.Short:
                return new() { ["lit"] = literal.Short };
            case Literal.LiteralTypeOneofCase.Integer:
                return new() { ["lit"] = literal.Integer };
            case Literal.LiteralTypeOneofCase.Long:
                return new() { ["op"] = "cast", ["type"] = "long", ["arg"] = new JsonObject { ["lit"] = literal.Long } };
            case Literal.LiteralTypeOneofCase.Float:
            {
                string formatted = float.IsNaN(literal.Float) ? "nan"
                    : float.IsPositiveInfinity(literal.Float) ? "inf"
                    : float.IsNegativeInfinity(literal.Float) ? "-inf"
                    : literal.Float.ToString("R", CultureInfo.InvariantCulture);
                return new() { ["lit"] = new JsonObject { ["type"] = "float32", ["value"] = formatted } };
            }
            case Literal.LiteralTypeOneofCase.Double:
                if (double.IsFinite(literal.Double))
                    return new() { ["lit"] = DoubleLiteral(literal.Double) };
                return new()
                {
                    ["lit"] = new JsonObject
                    {
                        ["type"] = "float64",
                        ["value"] = double.IsNaN(literal.Double) ? "nan" : double.IsPositiveInfinity(literal.Double) ? "inf" : "-inf"
                    }
                };
            case Literal.LiteralTypeOneofCase.Decimal:
                return DecimalLiteralNode(literal.Decimal);
            case Literal.LiteralTypeOneofCase.String:
                return new() { ["lit"] = literal.String };
            case Literal.LiteralTypeOneofCase.Binary:
                return new()
                {
                    ["lit"] = new JsonObject
                    {
                        ["type"] = "binary",
                        ["base64"] = Convert.ToBase64String(literal.Binary.Span)
                    }
                };
            case Literal.LiteralTypeOneofCase.Boolean:
                return new() { ["lit"] = literal.Boolean };
            case Literal.LiteralTypeOneofCase.Date:
                return new() { ["lit"] = new JsonObject { ["type"] = "date32", ["days"] = literal.Date } };
            case Literal.LiteralTypeOneofCase.Timestamp:
                return new()
                {
                    ["lit"] = new JsonObject
                    {
                        ["type"] = "timestamp",
                        ["unit"] = "us",
                        ["timezone"] = "UTC",
                        ["value"] = literal.Timestamp
                    }
                };
            case Literal.LiteralTypeOneofCase.TimestampNtz:
                return new()
                {
                    ["lit"] = new JsonObject
                    {
                        ["type"] = "timestamp",
                        ["unit"] = "us",
                        ["timezone"] = "",
                        ["value"] = literal.TimestampNtz
                    }
                };
            case Literal.LiteralTypeOneofCase.TimestampLtzNanos:
                return new()
                {
                    ["lit"] = new JsonObject
                    {
                        ["type"] = "timestamp",
                        ["unit"] = "ns",
                        ["timezone"] = "UTC",
                        ["value"] = checked(literal.TimestampLtzNanos.EpochMicros * 1000L + literal.TimestampLtzNanos.NanosWithinMicro)
                    }
                };
            case Literal.LiteralTypeOneofCase.TimestampNtzNanos:
                return new()
                {
                    ["lit"] = new JsonObject
                    {
                        ["type"] = "timestamp",
                        ["unit"] = "ns",
                        ["timezone"] = "",
                        ["value"] = checked(literal.TimestampNtzNanos.EpochMicros * 1000L + literal.TimestampNtzNanos.NanosWithinMicro)
                    }
                };
            case Literal.LiteralTypeOneofCase.Null:
                return TypedNullNode(literal.Null);
            default:
                throw Unsupported("literal type");
        }
    }

    private static JsonObject DecimalLiteralNode(Literal.Types.Decimal dec)
    {
        if (dec.HasPrecision && dec.Precision is < 1 or > 38)
            throw Invalid("Decimal precision must be between 1 and 38.");
        if (dec.HasScale && (dec.Scale < 0 || dec.Scale > 38))
            throw Invalid("Decimal scale must be between 0 and 38.");
        if (dec.HasPrecision && dec.HasScale && dec.Scale > dec.Precision)
            throw Invalid("Decimal scale must not exceed precision.");

        string raw = dec.Value.Trim();
        if (raw.Length == 0 || raw.Length > 256 || !DecimalLiteralRegex.IsMatch(raw))
            throw Invalid("Invalid decimal literal value.");

        bool neg = raw.StartsWith('-');
        if (neg || raw.StartsWith('+')) raw = raw[1..];

        long exponent = 0;
        int expIdx = raw.IndexOfAny(['e', 'E']);
        if (expIdx >= 0)
        {
            if (!long.TryParse(raw.AsSpan(expIdx + 1), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out exponent))
                throw Invalid("Decimal exponent is outside the supported range.");
            raw = raw[..expIdx];
        }

        int dot = raw.IndexOf('.');
        int fracDigits = dot >= 0 ? raw.Length - dot - 1 : 0;
        string rawDigits = (dot >= 0 ? raw.Remove(dot, 1) : raw).TrimStart('0');

        if (rawDigits.Length == 0)
        {
            long zeroNatScale = Math.Max(0L, fracDigits - exponent);
            if (!dec.HasScale && zeroNatScale > 38)
                throw Invalid("Decimal literal scale exceeds 38.");
            int zeroScale = dec.HasScale ? dec.Scale : (int)zeroNatScale;
            int zeroPrec = dec.HasPrecision ? dec.Precision : Math.Max(1, zeroScale);
            if (zeroPrec is < 1 or > 38 || zeroScale < 0 || zeroScale > zeroPrec)
                throw Invalid("Decimal precision/scale out of range.");
            return new()
            {
                ["lit"] = new JsonObject
                {
                    ["type"] = "decimal128",
                    ["precision"] = zeroPrec,
                    ["scale"] = zeroScale,
                    ["unscaled"] = "0"
                }
            };
        }

        long naturalScale = fracDigits - exponent;
        if (!dec.HasScale && naturalScale > 38)
            throw Invalid("Decimal literal exceeds 38 digits.");
        int targetScale = dec.HasScale ? dec.Scale : (int)Math.Max(0L, naturalScale);
        long shift = targetScale - naturalScale;

        string scaledDigits;
        if (shift > 0)
        {
            if (rawDigits.Length + shift > 38)
                throw Invalid("Decimal literal exceeds 38 digits.");
            scaledDigits = rawDigits + new string('0', (int)shift);
        }
        else if (shift < 0)
        {
            long drop = -shift;
            if (drop > rawDigits.Length)
                scaledDigits = "0";
            else if (drop == rawDigits.Length)
                scaledDigits = rawDigits[0] >= '5' ? "1" : "0";
            else
            {
                int keep = rawDigits.Length - (int)drop;
                if (rawDigits[keep] >= '5')
                    scaledDigits = (BigInteger.Parse(rawDigits[..keep], CultureInfo.InvariantCulture) + 1)
                        .ToString(CultureInfo.InvariantCulture);
                else
                    scaledDigits = rawDigits[..keep];
            }
        }
        else
        {
            scaledDigits = rawDigits;
        }

        int precision = dec.HasPrecision ? dec.Precision : Math.Max(1, Math.Max(scaledDigits.Length, targetScale));
        if (precision is < 1 or > 38 || targetScale < 0 || targetScale > precision)
            throw Invalid("Decimal precision/scale out of range.");
        if (scaledDigits != "0" && scaledDigits.Length > precision)
            throw Invalid($"Decimal value exceeds precision {precision}.");

        string unscaled = (neg && scaledDigits != "0" ? "-" : "") + scaledDigits;
        return new()
        {
            ["lit"] = new JsonObject
            {
                ["type"] = "decimal128",
                ["precision"] = precision,
                ["scale"] = targetScale,
                ["unscaled"] = unscaled
            }
        };
    }

    private static JsonObject TypedNullNode(DataType? dataType)
    {
        var nullLit = new JsonObject { ["lit"] = null };
        if (dataType is null || dataType.KindCase is DataType.KindOneofCase.None or DataType.KindOneofCase.Null)
            return nullLit;
        if (dataType.KindCase == DataType.KindOneofCase.Decimal)
            return new()
            {
                ["op"] = "cast",
                ["arg"] = nullLit,
                ["type"] = "decimal",
                ["precision"] = dataType.Decimal.HasPrecision ? dataType.Decimal.Precision : 10,
                ["scale"] = dataType.Decimal.HasScale ? dataType.Decimal.Scale : 0
            };
        string? target = dataType.KindCase switch
        {
            DataType.KindOneofCase.Byte or DataType.KindOneofCase.Short or DataType.KindOneofCase.Integer => "int",
            DataType.KindOneofCase.Long => "long",
            DataType.KindOneofCase.Float => "float",
            DataType.KindOneofCase.Double => "double",
            DataType.KindOneofCase.String => "string",
            DataType.KindOneofCase.Binary => "binary",
            DataType.KindOneofCase.Boolean => "boolean",
            DataType.KindOneofCase.Date => "date",
            DataType.KindOneofCase.Timestamp or DataType.KindOneofCase.TimestampLtzNanos => "timestamp",
            DataType.KindOneofCase.TimestampNtz or DataType.KindOneofCase.TimestampNtzNanos => "timestamp_ntz",
            _ => null
        };
        return target is null ? nullLit : new() { ["op"] = "cast", ["arg"] = nullLit, ["type"] = target };
    }

    private JsonObject LowerWindow(Expression.Types.Window window, Plan input, int depth)
    {
        Check(depth);
        var fn = window.WindowFunction?.UnresolvedFunction;
        if (fn is not { IsDistinct: false, IsUserDefinedFunction: false, IsInternal: false })
            throw Unsupported("window function");
        string name = fn.FunctionName.ToLowerInvariant();
        var spec = new JsonObject { ["fn"] = name };
        if (name is "row_number" or "rank" or "dense_rank" or "percent_rank" or "cume_dist")
        {
            if (fn.Arguments.Count != 0) throw Unsupported("window function arity");
        }
        else if (name == "ntile")
        {
            if (fn.Arguments.Count != 1 || fn.Arguments[0].Literal?.LiteralTypeCase != Literal.LiteralTypeOneofCase.Integer)
                throw Unsupported("ntile requires an integer literal");
            spec["buckets"] = fn.Arguments[0].Literal.Integer;
        }
        else if (name is "lag" or "lead")
        {
            if (fn.Arguments.Count is < 1 or > 3) throw Unsupported("offset window arity");
            spec["column"] = Attribute(fn.Arguments[0], input).Native;
            if (fn.Arguments.Count >= 2)
            {
                if (fn.Arguments[1].Literal?.LiteralTypeCase != Literal.LiteralTypeOneofCase.Integer)
                    throw Unsupported("offset window distance must be an integer literal");
                spec["offset"] = fn.Arguments[1].Literal.Integer;
            }
            if (fn.Arguments.Count == 3)
                spec["default"] = Scalar(fn.Arguments[2], input, depth + 1);
        }
        else if (name is "sum" or "avg" or "min" or "max" or "count" or "first" or "last")
        {
            if (fn.Arguments.Count is not (1 or 2) || (fn.Arguments.Count == 2 && name is not ("first" or "last")))
                throw Unsupported("aggregate window arity");
            if (fn.Arguments.Count == 2)
            {
                if (fn.Arguments[1].Literal is not { LiteralTypeCase: Literal.LiteralTypeOneofCase.Boolean, Boolean: false })
                    throw Unsupported("window first/last with ignoreNulls");
            }
            var arg = fn.Arguments[0];
            bool star = name == "count" && arg.UnresolvedStar is { HasUnparsedTarget: false, HasPlanId: false };
            if (!star)
                spec["column"] = Attribute(arg, input).Native;
        }
        else throw Unsupported($"window function '{name}'");

        var partition = new JsonArray();
        foreach (var partExpr in window.PartitionSpec)
            partition.Add(Attribute(partExpr, input).Native);
        spec["partition"] = partition;

        var order = new JsonArray();
        foreach (var key in window.OrderSpec)
        {
            bool descending = key.Direction == Expression.Types.SortOrder.Types.SortDirection.Descending;
            bool nullsFirst = key.NullOrdering switch
            {
                Expression.Types.SortOrder.Types.NullOrdering.SortNullsFirst => true,
                Expression.Types.SortOrder.Types.NullOrdering.SortNullsLast => false,
                _ => !descending
            };
            order.Add(new JsonObject
            {
                ["column"] = Attribute(key.Child, input).Native,
                ["descending"] = descending,
                ["nullsFirst"] = nullsFirst
            });
        }
        spec["order"] = order;

        if (window.FrameSpec is { FrameType: not Expression.Types.Window.Types.WindowFrame.Types.FrameType.Undefined } frame)
        {
            string unit = frame.FrameType == Expression.Types.Window.Types.WindowFrame.Types.FrameType.Row ? "rows" : "range";
            long lower = FrameBound(frame.Lower, isLower: true);
            long upper = FrameBound(frame.Upper, isLower: false);
            if (name is "sum" or "avg" or "min" or "max" or "count" or "first" or "last")
                spec["frame"] = new JsonObject { ["unit"] = unit, ["start"] = lower, ["end"] = upper };
        }
        return new JsonObject { ["window"] = spec };
    }

    private static long FrameBound(Expression.Types.Window.Types.WindowFrame.Types.FrameBoundary? bound, bool isLower)
    {
        if (bound is null) return isLower ? long.MinValue : long.MaxValue;
        return bound.BoundaryCase switch
        {
            Expression.Types.Window.Types.WindowFrame.Types.FrameBoundary.BoundaryOneofCase.CurrentRow => 0,
            Expression.Types.Window.Types.WindowFrame.Types.FrameBoundary.BoundaryOneofCase.Unbounded =>
                isLower ? long.MinValue : long.MaxValue,
            Expression.Types.Window.Types.WindowFrame.Types.FrameBoundary.BoundaryOneofCase.Value
                when bound.Value.Literal?.LiteralTypeCase == Literal.LiteralTypeOneofCase.Integer => bound.Value.Literal.Integer,
            Expression.Types.Window.Types.WindowFrame.Types.FrameBoundary.BoundaryOneofCase.Value
                when bound.Value.Literal?.LiteralTypeCase == Literal.LiteralTypeOneofCase.Long => bound.Value.Literal.Long,
            _ => throw Unsupported("window frame boundary")
        };
    }

    private static JsonObject Cast(Expression.Types.Cast cast, JsonObject argument)
    {
        string operation = cast.EvalMode switch
        {
            Expression.Types.Cast.Types.EvalMode.Unspecified or Expression.Types.Cast.Types.EvalMode.Ansi => "cast",
            Expression.Types.Cast.Types.EvalMode.Try => "tryCast",
            _ => throw Unsupported("legacy casts")
        };
        var output = new JsonObject { ["op"] = operation, ["arg"] = argument };
        if (cast.CastToTypeCase == Expression.Types.Cast.CastToTypeOneofCase.Type &&
            cast.Type.KindCase == DataType.KindOneofCase.Decimal)
        {
            output["type"] = "decimal";
            output["precision"] = cast.Type.Decimal.HasPrecision ? cast.Type.Decimal.Precision : 10;
            output["scale"] = cast.Type.Decimal.HasScale ? cast.Type.Decimal.Scale : 0;
            return output;
        }
        string target = cast.CastToTypeCase switch
        {
            Expression.Types.Cast.CastToTypeOneofCase.TypeStr => cast.TypeStr.Trim().ToLowerInvariant(),
            Expression.Types.Cast.CastToTypeOneofCase.Type => cast.Type.KindCase.ToString().ToLowerInvariant(),
            _ => throw Invalid("Missing cast type.")
        };
        if (DecimalCastRegex.Match(target) is { Success: true } decMatch)
        {
            if (!int.TryParse(decMatch.Groups[1].Value, NumberStyles.None, CultureInfo.InvariantCulture, out int prec) ||
                (decMatch.Groups[2].Success
                    ? !int.TryParse(decMatch.Groups[2].Value, NumberStyles.None, CultureInfo.InvariantCulture, out int sc)
                    : (sc = 0) != 0) ||
                prec is < 1 or > 38 || sc < 0 || sc > prec)
                throw Invalid("Decimal cast requires precision in 1..38 and scale in 0..precision.");
            output["type"] = "decimal";
            output["precision"] = prec;
            output["scale"] = sc;
            return output;
        }
        if (target == "decimal")
        {
            output["type"] = "decimal";
            output["precision"] = 10;
            output["scale"] = 0;
            return output;
        }
        output["type"] = target switch
        {
            "integer" or "int" => "int",
            "bigint" or "long" => "long",
            "float" or "real" => "float",
            "timestampntz" or "timestamp_ntz" => "timestamp_ntz",
            "double" or "string" or "binary" or "boolean" or "date" or "timestamp" => target,
            _ => throw Unsupported("cast target")
        };
        return output;
    }

    private static string? Alias(Expression value) => value.Alias switch
    {
        null => null,
        { Name.Count: 1, HasMetadata: false } alias => alias.Name[0],
        _ => throw Unsupported("complex alias")
    };

    private static string[] SplitIdentifier(string identifier)
    {
        var parts = new List<string>();
        var current = new StringBuilder();
        for (int i = 0; i < identifier.Length;)
        {
            if (identifier[i] == '`')
            {
                if (current.Length != 0) throw Invalid("Malformed column identifier.");
                bool closed = false;
                while (++i < identifier.Length)
                {
                    char value = identifier[i];
                    if (value == '`')
                    {
                        if (++i >= identifier.Length || identifier[i] != '`')
                        {
                            closed = true;
                            break;
                        }
                    }
                    current.Append(value);
                }
                if (!closed || (i < identifier.Length && identifier[i] != '.'))
                    throw Invalid("Malformed column identifier.");
            }
            else if (identifier[i] != '.')
            {
                current.Append(identifier[i++]);
                continue;
            }
            if (i < identifier.Length)
            {
                parts.Add(current.ToString());
                current.Clear();
                i++;
            }
        }
        parts.Add(current.ToString());
        if (parts.Count == 0 || parts.Any(part => part.Length == 0))
            throw Unsupported("multipart or empty identifier");
        return parts.ToArray();
    }

    private static (string Name, string? Qualifier) Identifier(string identifier, bool allowQualifier = true)
    {
        var parts = SplitIdentifier(identifier);
        return parts.Length switch
        {
            1 => (parts[0], null),
            2 when allowQualifier => (parts[1], parts[0]),
            _ => throw Unsupported("multipart or empty identifier")
        };
    }

    private static bool IsDottedStructPath(Expression expression, Plan input)
    {
        if (expression.UnresolvedAttribute is not { } attr) return false;
        var parts = SplitIdentifier(attr.UnparsedIdentifier);
        if (parts.Length < 2) return false;
        // If 2-part identifier matches a qualified column, treat as qualifier.column.
        if (parts.Length == 2 && input.Columns.Any(c => c.Qualifier == parts[0] && c.Name == parts[1] &&
            (!attr.HasPlanId || c.Matches(attr.PlanId))))
            return false;
        return input.Columns.Any(c => c.Name == parts[0] && !c.Hidden && (!attr.HasPlanId || c.Matches(attr.PlanId)));
    }

    private static JsonObject ResolveAttributeExpression(Expression expression, Plan input)
    {
        var attr = expression.UnresolvedAttribute!;
        var parts = SplitIdentifier(attr.UnparsedIdentifier);
        if (parts.Length == 1 && (attr.IsMetadataColumn || VirtualIcebergColumns.Contains(parts[0])))
        {
            var direct = input.Columns.Where(c => c.Name == parts[0] && (!attr.HasPlanId || c.Matches(attr.PlanId))).ToArray();
            if (direct.Length == 1) return Reference(direct[0]);
            if (VirtualIcebergColumns.Contains(parts[0]))
                return new() { ["col"] = parts[0] };
        }
        if (IsDottedStructPath(expression, input))
        {
            var root = Unique(input.Columns.Where(c => c.Name == parts[0] && !c.Hidden &&
                (!attr.HasPlanId || c.Matches(attr.PlanId))));
            JsonObject current = Reference(root);
            for (int i = 1; i < parts.Length; i++)
                current = new JsonObject { ["op"] = "getField", ["arg"] = current, ["field"] = parts[i] };
            return current;
        }
        return Reference(Attribute(expression, input));
    }

    private static IEnumerable<Column> Candidates(Expression expression, Plan input)
    {
        if (expression.UnresolvedAttribute is not { } attr)
            throw Unsupported("expected a named column");
        if (attr.IsMetadataColumn && !VirtualIcebergColumns.Contains(attr.UnparsedIdentifier))
            throw Unsupported("metadata column");
        var (name, qualifier) = Identifier(attr.UnparsedIdentifier);
        return input.Columns.Where(column => column.Name == name &&
            (!column.Hidden || qualifier is not null || attr.HasPlanId) &&
            (qualifier is null || column.Qualifier == qualifier) &&
            (!attr.HasPlanId || column.Matches(attr.PlanId)));
    }

    private static Column Attribute(Expression expression, Plan input) =>
        Unique(Candidates(expression, input));

    private static Column Unique(IEnumerable<Column> columns)
    {
        using var found = columns.GetEnumerator();
        if (!found.MoveNext()) throw Invalid("Unknown Connect column.");
        var column = found.Current;
        if (found.MoveNext()) throw Invalid("Ambiguous Connect column.");
        return column;
    }

    private string ExpressionName(Expression expression, Plan input, int depth)
    {
        Check(depth);
        if (IsMonotonicallyIncreasingId(expression)) return "monotonically_increasing_id()";
        if (expression.UnresolvedAttribute is { } attr)
        {
            if (IsDottedStructPath(expression, input)) return SplitIdentifier(attr.UnparsedIdentifier)[^1];
            if (attr.IsMetadataColumn || VirtualIcebergColumns.Contains(attr.UnparsedIdentifier)) return attr.UnparsedIdentifier;
            return Attribute(expression, input).Name;
        }
        if (expression.Literal is { LiteralTypeCase: Literal.LiteralTypeOneofCase.Integer } integer)
            return integer.Integer.ToString(CultureInfo.InvariantCulture);
        if (expression.Literal is { LiteralTypeCase: Literal.LiteralTypeOneofCase.Long } wide)
            return wide.Long.ToString(CultureInfo.InvariantCulture);
        if (expression.UnresolvedFunction is { } function)
        {
            var args = function.Arguments.Select(arg =>
                arg.UnresolvedStar is not null ? "1" : ExpressionName(arg, input, depth + 1)).ToArray();
            string name = function.FunctionName.ToLowerInvariant();
            if (function.IsDistinct && name == "count") return $"count(DISTINCT {args[0]})";
            if (args.Length == 2 && name is "+" or "-" or "*" or ">" or ">=" or "<" or "<=" or "=" or "and" or "or")
                return $"({args[0]} {name.ToUpperInvariant()} {args[1]})";
            return $"{name}({string.Join(", ", args)})";
        }
        throw Unsupported("expression requires an explicit alias");
    }

    private static JsonNode DoubleLiteral(double value)
    {
        string text = value.ToString("R", CultureInfo.InvariantCulture);
        if (text.IndexOfAny(['.', 'E', 'e']) < 0) text += ".0";
        return JsonNode.Parse(text)!;
    }
}
