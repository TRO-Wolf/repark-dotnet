using System.Globalization;
using System.Text;
using System.Text.Json.Nodes;
using Spark.Connect;
using Literal = Spark.Connect.Expression.Types.Literal;

namespace RePark.Connect;

internal sealed partial class ConnectPlan
{
    private JsonObject Scalar(Expression? expression, Plan input, int depth)
    {
        Check(depth);
        if (expression is null) throw Invalid("An expression is required.");
        if (expression.UnresolvedAttribute is not null) return Reference(Attribute(expression, input));
        if (expression.Literal is { } literal)
        {
            if (literal.LiteralTypeCase == Literal.LiteralTypeOneofCase.Float)
            {
                string formatted = float.IsNaN(literal.Float) ? "nan"
                    : float.IsPositiveInfinity(literal.Float) ? "inf"
                    : float.IsNegativeInfinity(literal.Float) ? "-inf"
                    : literal.Float.ToString("R", System.Globalization.CultureInfo.InvariantCulture);
                return new() { ["lit"] = new JsonObject { ["type"] = "float32", ["value"] = formatted } };
            }
            if (literal.LiteralTypeCase == Literal.LiteralTypeOneofCase.Long)
                return new() { ["op"] = "cast", ["type"] = "long", ["arg"] = new JsonObject { ["lit"] = literal.Long } };
            JsonNode? value = literal.LiteralTypeCase switch
            {
                Literal.LiteralTypeOneofCase.Integer => literal.Integer,
                Literal.LiteralTypeOneofCase.Double when double.IsFinite(literal.Double) => DoubleLiteral(literal.Double),
                Literal.LiteralTypeOneofCase.String => literal.String,
                Literal.LiteralTypeOneofCase.Boolean => literal.Boolean,
                Literal.LiteralTypeOneofCase.Null when literal.Null.Null is not null => null,
                _ => throw Unsupported("literal type")
            };
            return new() { ["lit"] = value };
        }
        if (expression.Cast is { } cast) return Cast(cast, Scalar(cast.Expr, input, depth + 1));
        if (expression.UnresolvedExtractValue is { } extract)
            return new()
            {
                ["op"] = "getItem",
                ["arg"] = Scalar(extract.Child, input, depth + 1),
                ["key"] = Scalar(extract.Extraction, input, depth + 1)
            };
        if (expression.Window is { } window) return LowerWindow(window, input, depth + 1);
        if (expression.UnresolvedFunction is { IsDistinct: false, IsUserDefinedFunction: false, IsInternal: false } function)
        {
            string name = function.FunctionName.ToLowerInvariant();
            if (name == "struct" && function.Arguments.Count > 0)
            {
                var arguments = new JsonArray();
                var names = new JsonArray();
                bool hasName = false;
                foreach (var argument in function.Arguments)
                {
                    var inner = argument.Alias?.Expr ?? argument;
                    arguments.Add(Scalar(inner, input, depth + 1));
                    string? fieldName = Alias(argument) ?? (inner.UnresolvedAttribute is not null ? Attribute(inner, input).Name : null);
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
                foreach (var argument in function.Arguments) arguments.Add(Scalar(argument, input, depth + 1));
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
                foreach (var argument in function.Arguments) arguments.Add(Scalar(argument, input, depth + 1));
                return new() { ["op"] = name == "substr" ? "substring" : name, ["args"] = arguments };
            }
            if (name is "current_timestamp" && function.Arguments.Count == 0)
                return new() { ["op"] = "currentTimestamp" };
            if (name is "current_date" && function.Arguments.Count == 0)
                return new() { ["op"] = "current_date" };
            if (name is "size" or "cardinality" or "array_size" or "map_keys" or "map_values" && function.Arguments.Count == 1)
                return new() { ["op"] = name, ["arg"] = Scalar(function.Arguments[0], input, depth + 1) };
            if (name is "element_at" or "try_element_at" or "get" && function.Arguments.Count == 2)
                return new()
                {
                    ["op"] = name,
                    ["arg"] = Scalar(function.Arguments[0], input, depth + 1),
                    ["key"] = Scalar(function.Arguments[1], input, depth + 1)
                };
            if (name == "if" && function.Arguments.Count == 3)
                return new()
                {
                    ["op"] = "if",
                    ["arg"] = Scalar(function.Arguments[0], input, depth + 1),
                    ["left"] = Scalar(function.Arguments[1], input, depth + 1),
                    ["right"] = Scalar(function.Arguments[2], input, depth + 1)
                };
            if (name == "when" && function.Arguments.Count >= 2)
            {
                // Spark sends condition/value pairs with an optional final default.
                // Account for the extra nesting before expanding to native IF nodes.
                var args = function.Arguments;
                int pairs = args.Count / 2;
                Check(depth + pairs);
                var result = args.Count % 2 == 0 ? new JsonObject { ["lit"] = null }
                    : Scalar(args[^1], input, depth + pairs);
                for (int i = pairs - 1; i >= 0; i--)
                {
                    result = new JsonObject
                    {
                        ["op"] = "if", ["arg"] = Scalar(args[2 * i], input, depth + i + 1),
                        ["left"] = Scalar(args[2 * i + 1], input, depth + i + 1), ["right"] = result
                    };
                }
                return result;
            }
            if (name is "isnull" or "isnotnull" or "isnan" or "not" or "negative" or
                "upper" or "lower" or "length" or "trim" or "year" or "month" or "dayofmonth"
                && function.Arguments.Count == 1)
                return new() { ["op"] = name == "negative" ? "negate" : name,
                    ["arg"] = Scalar(function.Arguments[0], input, depth + 1) };
            if (function.Arguments.Count == 2)
            {
                var op = name switch
                {
                    ">" => "gt", ">=" => "ge", "<" => "lt", "<=" => "le", "=" or "==" => "eq", "!=" or "<>" => "ne",
                    "and" => "and", "or" => "or", "+" => "add", "-" => "sub", "*" => "mul", "/" => "div",
                    "%" or "mod" => "mod", "try_divide" => "tryDivide",
                    "contains" => "contains", "startswith" => "startsWith", "endswith" => "endsWith",
                    _ => throw Unsupported("scalar function")
                };
                return new() { ["op"] = op, ["left"] = Scalar(function.Arguments[0], input, depth + 1),
                    ["right"] = Scalar(function.Arguments[1], input, depth + 1) };
            }
            throw Unsupported("scalar function");
        }
        throw Unsupported(expression.ExprTypeCase.ToString());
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
        else if (name is "sum" or "avg" or "min" or "max" or "count")
        {
            if (fn.Arguments.Count != 1) throw Unsupported("aggregate window arity");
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
            bool nullsFirst = key.NullOrdering == Expression.Types.SortOrder.Types.NullOrdering.SortNullsFirst;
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
            if (name is "sum" or "avg" or "min" or "max" or "count")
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
        string target = cast.CastToTypeCase switch
        {
            Expression.Types.Cast.CastToTypeOneofCase.TypeStr => cast.TypeStr.Trim().ToLowerInvariant(),
            Expression.Types.Cast.CastToTypeOneofCase.Type => cast.Type.KindCase.ToString().ToLowerInvariant(),
            _ => throw Invalid("Missing cast type.")
        };
        var output = new JsonObject { ["op"] = operation, ["arg"] = argument };
        output["type"] = target switch
        {
            "integer" or "int" => "int",
            "bigint" or "long" => "long",
            "float" or "real" => "float",
            "timestampntz" or "timestamp_ntz" => "timestamp_ntz",
            "double" or "string" or "boolean" or "date" or "timestamp" => target,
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
        // Split only on dots outside quoted identifiers, including escaped backticks.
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

    private static IEnumerable<Column> Candidates(Expression expression, Plan input)
    {
        if (expression.UnresolvedAttribute is not { IsMetadataColumn: false } attr)
            throw Unsupported("expected a named column");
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
        if (expression.UnresolvedAttribute is not null) return Attribute(expression, input).Name;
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
        // Keep a floating-point JSON token even when the value is an integer or signed zero.
        var text = value.ToString("R", CultureInfo.InvariantCulture);
        if (text.AsSpan().IndexOfAny('.', 'e', 'E') < 0) text += ".0";
        return JsonNode.Parse(text)!;
    }
}
