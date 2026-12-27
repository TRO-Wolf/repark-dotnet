using System.Linq.Expressions;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

// Binding creates one typed delegate per expression. Rows never pass through a dictionary
// or an object[] on the filter and projection paths.
internal sealed partial record ScalarExpression(IArrowType Type, Expr Body, bool Nullable, int Column = -1)
{
    private Func<RecordBatch, CancellationToken, IArrowArray>? CustomProjection { get; init; }
    private static readonly ParameterExpression Batch = Expr.Parameter(typeof(RecordBatch), "batch");
    private static readonly ParameterExpression Row = Expr.Parameter(typeof(int), "row");
    private static readonly System.Reflection.MethodInfo ColumnAt = typeof(RecordBatch).GetMethod(nameof(RecordBatch.Column), [typeof(int)])!;

    internal static ScalarExpression Bind(JsonElement node, Schema schema) =>
        BindCore(node, schema, allowStruct: false);

    // Nested payloads may be forwarded by a direct projection or tested for validity.
    // A scalar expression must never receive a struct, list or map array as a value.
    internal static ScalarExpression BindCore(JsonElement node, Schema schema, bool allowStruct)
    {
        if (node.ValueKind != JsonValueKind.Object) throw new ArgumentException("Expected an expression object.");
        if (node.TryGetProperty("window", out _))
            throw new ArgumentException("Ranking windows belong in a SELECT projection or withColumn.");
        bool isColumn = node.TryGetProperty("col", out var col);
        bool isLiteral = node.TryGetProperty("lit", out var literal);
        bool hasOperator = node.TryGetProperty("op", out var operation);
        if ((isColumn ? 1 : 0) + (isLiteral ? 1 : 0) + (hasOperator ? 1 : 0) != 1)
            throw new ArgumentException("An expression requires exactly one of col, lit, or op.");
        if (isColumn)
        {
            var name = col.GetString() ?? throw new ArgumentException("Expected a column name.");
            int index = schema.GetFieldIndex(name, StringComparer.Ordinal);
            if (index < 0) throw new ArgumentException($"Unknown column '{name}'.");
            if (!allowStruct && ArrowValues.IsNested(schema[index].DataType))
                throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
            return Reference(schema, index);
        }
        if (isLiteral) return Literal(literal);

        var op = operation.GetString();
        if (op is "explode" or "explode_outer" or "posexplode" or "posexplode_outer" or "inline" or "inline_outer")
            throw new ArgumentException("Generators belong in a top-level SELECT projection or withColumn.");
        if (op == "getField") return BindStructField(node, schema, allowStruct);
        if (op is "getItem" or "get" or "element_at" or "try_element_at")
            return BindCollectionLookup(node, schema, op, allowStruct);
        if (op is "size" or "cardinality" or "array_size" or "map_keys" or "map_values")
            return BindCollectionHelper(node, schema, op, allowStruct);
        if (op == "struct") return BindStructConstructor(node, schema, allowStruct);
        if (op == "named_struct") return BindNamedStructConstructor(node, schema, allowStruct);
        if (op == "timeWindow") return BindTimeWindow(node, schema, sliding: false, allowStruct);
        if (op == "timeWindows") return BindTimeWindow(node, schema, sliding: true, allowStruct);
        if (op == "array") return BindArrayConstructor(node, schema, allowStruct);
        if (op is "create_map" or "map") return BindMapConstructor(node, schema, allowStruct);
        if (op == "nullif")
        {
            var args = node.GetProperty("args").EnumerateArray().Select(arg => BindCore(arg, schema, allowStruct)).ToArray();
            if (args.Length != 2) throw new ArgumentException("NULLIF requires two arguments.");
            return BindNullIf(args[0], args[1]);
        }
        if (op is "ifnull" or "nvl")
        {
            var args = node.GetProperty("args").EnumerateArray().Select(arg => BindCore(arg, schema, allowStruct)).ToArray();
            return BindIfNull(args, op);
        }
        if (op is "abs" or "ceil" or "ceiling" or "floor" or "round" or "sqrt" or "exp" or "ln" or "log10"
            or "log2" or "sin" or "cos" or "tan" or "sign" or "signum"
            or "pow" or "power" or "greatest" or "least")
        {
            var args = node.TryGetProperty("args", out var list)
                ? list.EnumerateArray().Select(arg => Bind(arg, schema)).ToArray()
                : [Bind(node.GetProperty("arg"), schema)];
            return MathFunction(op, args);
        }
        if (op is "ltrim" or "rtrim" or "reverse" or "initcap" or "replace" or "repeat"
            or "rlike" or "regexp_like" or "regexp_replace" or "regexp_extract" or "split"
            or "instr" or "locate" or "translate")
        {
            var args = node.TryGetProperty("args", out var list)
                ? list.EnumerateArray().Select(arg => Bind(arg, schema)).ToArray()
                : [Bind(node.GetProperty("arg"), schema)];
            return ExtendedStringFunction(op, args, allowStruct);
        }
        if (op is "dayofweek" or "dayofyear" or "quarter" or "weekofyear" or "hour" or "minute" or "second"
            or "date_trunc" or "date_format" or "to_date" or "to_timestamp" or "current_date")
        {
            var args = node.TryGetProperty("args", out var list)
                ? list.EnumerateArray().Select(arg => Bind(arg, schema)).ToArray()
                : node.TryGetProperty("arg", out var single) ? [Bind(single, schema)] : [];
            return ExtendedCalendarFunction(op, args);
        }
        if (op is "like" or "contains" or "startsWith" or "endsWith")
            return StringPredicate(node, schema, op);
        if (op is "in" or "between")
            return MembershipPredicate(node, schema, op);
        if (op is "cast" or "tryCast")
        {
            var target = CastTarget(node);
            var input = BindCore(node.GetProperty("arg"), schema, allowStruct: target is StringType);
            var result = Cast(input, target, op == "tryCast", explicitCast: true);
            return SqlNumeric(node) ? SqlCast(input, result) : result;
        }
        if (op == "fillNa")
            return FillNa(Bind(node.GetProperty("arg"), schema), Bind(node.GetProperty("value"), schema));
        if (op == "isnan")
        {
            var argument = Bind(node.GetProperty("arg"), schema);
            if (argument.Type is not (FloatType or DoubleType or Int32Type or Int64Type or Decimal128Type or StringType or NullType))
                throw new ArgumentException("ISNAN requires a numeric or string operand.");
            var value = Cast(argument, DoubleType.Default, false);
            return new(BooleanType.Default, Expr.Call(typeof(ScalarExpression), nameof(IsNaN), null, value.Body), false);
        }
        if (op is "date_add" or "date_sub" or "add_months" or "datediff" or "last_day")
            return DateArithmetic(op, node.GetProperty("args").EnumerateArray().Select(arg => Bind(arg, schema)).ToArray());
        if (op is "substring" or "substr" or "concat_ws" or "lpad" or "rpad")
            return TextTransform(node, schema, op);
        if (op is "coalesce" or "concat")
        {
            var arguments = node.GetProperty("args").EnumerateArray()
                .Select(arg => op == "coalesce" ? BindCore(arg, schema, allowStruct) : Bind(arg, schema)).ToArray();
            return op == "coalesce" ? Coalesce(arguments) : Concat(arguments);
        }
        if (op is "length" or "octet_length" or "upper" or "lower" or "trim")
            return StringFunction(op, Bind(node.GetProperty("arg"), schema));
        if (op is "year" or "month" or "dayofmonth")
            return CalendarFunction(op, Bind(node.GetProperty("arg"), schema));
        if (op == "if")
            return Conditional(Bind(node.GetProperty("arg"), schema),
                BindCore(node.GetProperty("left"), schema, allowStruct),
                BindCore(node.GetProperty("right"), schema, allowStruct));
        if (op == "currentTimestamp")
            return new(new TimestampType(TimeUnit.Microsecond, "UTC"),
                Expr.Call(typeof(ScalarExpression), nameof(QueryTimestamp), null), false);
        if (op == "negate")
        {
            var child = Bind(node.GetProperty("arg"), schema);
            if (child.Type is NullType) return new(DoubleType.Default, Expr.Constant(null, typeof(double?)), true);
            if (!IsNumber(child.Type) && child.Type is not Decimal128Type)
                throw new ArgumentException("Unary minus requires a numeric operand.");
            return AttachVectorNegate(new(child.Type, Expr.NegateChecked(child.Body), child.Nullable), child);
        }
        if (op is "isnull" or "isnotnull" or "not")
        {
            var child = BindCore(node.GetProperty("arg"), schema, allowStruct: op != "not");
            if (op == "not") return new(BooleanType.Default, Expr.Not(AsBoolean(child)), child.Nullable);
            Expr nullCheck = child.Column >= 0
                ? Expr.Call(Expr.Call(Batch, ColumnAt, Expr.Constant(child.Column)), nameof(IArrowArray.IsNull), null, Row)
                : Expr.Equal(child.Body, Expr.Constant(null, child.Body.Type));
            Expr result = op == "isnull" ? nullCheck : Expr.Not(nullCheck);
            return new(BooleanType.Default, Expr.Convert(result, typeof(bool?)), false);
        }

        bool compareOp = op is "eq" or "ne" or "lt" or "le" or "gt" or "ge" or "isDistinctFrom" or "isNotDistinctFrom";
        var left = BindCore(node.GetProperty("left"), schema, allowStruct: compareOp);
        var right = BindCore(node.GetProperty("right"), schema, allowStruct: compareOp);
        return SqlNumeric(node) ? SqlBinary(op, left, right) : BindBinary(op, left, right);
    }

    private static ScalarExpression BindBinary(string? op, ScalarExpression left, ScalarExpression right)
    {
        if (op is "isDistinctFrom" or "isNotDistinctFrom")
            return BindDistinctComparison(op == "isDistinctFrom", left, right);
        if (ArrowValues.IsNested(left.Type) || ArrowValues.IsNested(right.Type))
            return BindStructComparison(op, left, right);
        var nullable = left.Nullable || right.Nullable;
        if (op is "and" or "or")
        {
            var l = AsBoolean(left);
            var r = AsBoolean(right);
            return new(BooleanType.Default, op == "and" ? Expr.AndAlso(l, r) : Expr.OrElse(l, r), nullable);
        }

        if (op is "div" or "tryDivide") return Division(left, right, op == "tryDivide");
        if (op == "mod") return Modulo(left, right);
        if (left.Type is Decimal128Type || right.Type is Decimal128Type)
            return DecimalOperation(op, left, right);
        if (left.Type is TimestampType || right.Type is TimestampType)
            return TimestampComparison(op, left, right);
        var common = CommonType(left.Type, right.Type);
        if (op is "add" or "sub" or "mul")
        {
            if (common is NullType) common = DoubleType.Default;
            if (!IsNumber(common)) throw new ArgumentException($"'{op}' needs numeric operands.");
            var l = Coerce(left, common);
            var r = Coerce(right, common);
            var arithmetic = op switch
            {
                "add" => Expr.AddChecked(l, r),
                "sub" => Expr.SubtractChecked(l, r),
                _ => Expr.MultiplyChecked(l, r)
            };
            return AttachVectorArithmetic(new(common, arithmetic, nullable), op, left, right);
        }

        var comparison = Comparison(op);
        if (common is NullType) return new(BooleanType.Default, Expr.Constant(null, typeof(bool?)), true);
        if (common is BinaryType || common is FixedSizeBinaryType and not Decimal128Type)
            return CompareOrder(op, BinaryComparison(left, right), nullable);
        var lhs = Coerce(left, common);
        var rhs = Coerce(right, common);
        if (common is StringType or FloatType or DoubleType or BooleanType)
        {
            lhs = common switch
            {
                StringType => StringComparison(left, right),
                FloatType => Expr.Call(typeof(ScalarExpression), nameof(CompareFloats), null, lhs, rhs),
                DoubleType => Expr.Call(typeof(ScalarExpression), nameof(CompareDoubles), null, lhs, rhs),
                _ => Expr.Call(typeof(ScalarExpression), nameof(CompareBooleans), null, lhs, rhs)
            };
            rhs = Expr.Convert(Expr.Constant(0), typeof(int?));
        }
        return new(BooleanType.Default, Expr.MakeBinary(comparison, lhs, rhs, liftToNull: true, method: null), nullable);
    }

    private static ScalarExpression BindDistinctComparison(bool distinct, ScalarExpression left, ScalarExpression right)
    {
        if (ArrowValues.IsNested(left.Type) || ArrowValues.IsNested(right.Type))
            return BindStructDistinctComparison(distinct, left, right);
        if (left.Type is NullType && right.Type is NullType)
            return new(BooleanType.Default, Expr.Block(left.Body, right.Body, Expr.Constant((bool?)!distinct, typeof(bool?))), false);
        if (left.Type is NullType)
        {
            _ = BindBinary("eq", left, right);
            Expr isNull = Expr.Equal(right.Body, Expr.Constant(null, right.Body.Type));
            Expr result = distinct ? Expr.Not(isNull) : isNull;
            return new(BooleanType.Default, Expr.Block(left.Body, Expr.Convert(result, typeof(bool?))), false);
        }
        if (right.Type is NullType)
        {
            _ = BindBinary("eq", left, right);
            Expr isNull = Expr.Equal(left.Body, Expr.Constant(null, left.Body.Type));
            Expr result = distinct ? Expr.Not(isNull) : isNull;
            return new(BooleanType.Default, Expr.Block(right.Body, Expr.Convert(result, typeof(bool?))), false);
        }
        var lv = Expr.Variable(left.Body.Type, "leftVal");
        var rv = Expr.Variable(right.Body.Type, "rightVal");
        var eq = BindBinary("eq", left with { Body = lv, Column = -1 }, right with { Body = rv, Column = -1 });
        var lNull = Expr.Equal(lv, Expr.Constant(null, lv.Type));
        var rNull = Expr.Equal(rv, Expr.Constant(null, rv.Type));
        Expr bothNull = Expr.Constant((bool?)!distinct, typeof(bool?));
        Expr oneNull = Expr.Constant((bool?)distinct, typeof(bool?));
        Expr neitherNull = distinct ? Expr.Not(eq.Body) : eq.Body;
        var body = Expr.Block([lv, rv],
            Expr.Assign(lv, left.Body),
            Expr.Assign(rv, right.Body),
            Expr.Condition(Expr.AndAlso(lNull, rNull), bothNull,
                Expr.Condition(Expr.OrElse(lNull, rNull), oneNull, neitherNull)));
        return new(BooleanType.Default, body, false);
    }

    private static bool? IsNaN(double? value) => value.HasValue && double.IsNaN(value.Value);

    private static double? NaNToNull(double? value) => IsNaN(value) == true ? null : value;

    private static float? NaNToNullFloat(float? value) => value.HasValue && float.IsNaN(value.Value) ? null : value;

    private static ScalarExpression FillNa(ScalarExpression argument, ScalarExpression value)
    {
        // Spark fills both SQL null and IEEE NaN in floating-point columns.
        var input = argument.Type switch
        {
            FloatType => Expr.Call(typeof(ScalarExpression), nameof(NaNToNullFloat), null, argument.Body),
            DoubleType => Expr.Call(typeof(ScalarExpression), nameof(NaNToNull), null, argument.Body),
            _ => argument.Body
        };
        var replacement = Cast(value, argument.Type, false);
        bool inputMayBeMissing = argument.Nullable || argument.Type is FloatType or DoubleType;
        bool replacementNullable = replacement.Nullable || (value.Type, argument.Type) switch
        {
            (StringType, not StringType) => true,
            (FloatType or DoubleType, Int32Type or Int64Type) => true,
            (Int32Type, Decimal128Type d) => d.Precision - d.Scale < 10,
            (Int64Type, Decimal128Type d) => d.Precision - d.Scale < 20,
            (BooleanType, Decimal128Type d) => d.Precision == d.Scale,
            _ => false
        };
        return new(argument.Type, Expr.Coalesce(input, replacement.Body), inputMayBeMissing && replacementNullable);
    }

    private static ExpressionType Comparison(string? op) => op switch
    {
        "eq" => ExpressionType.Equal,
        "ne" => ExpressionType.NotEqual,
        "lt" => ExpressionType.LessThan,
        "le" => ExpressionType.LessThanOrEqual,
        "gt" => ExpressionType.GreaterThan,
        "ge" => ExpressionType.GreaterThanOrEqual,
        _ => throw new NotSupportedException($"Unknown expression operator '{op}'.")
    };

    internal static ScalarExpression Reference(Schema schema, int index)
    {
        var field = schema.GetFieldByIndex(index);
        var array = Expr.Call(Batch, ColumnAt, Expr.Constant(index));
        var body = ArrowValues.IsNested(field.DataType) ? array : ReadColumn(field.DataType, array);
        return new(field.DataType, body, field.IsNullable || field.DataType is NullType, index);
    }

    private static Expr ReadColumn(IArrowType type, Expr array) => ReadColumn(type, array, Row);

    private static Expr ReadColumn(IArrowType type, Expr array, Expr row)
    {
        // GetValue returns Nullable<T>. GetString handles Arrow offsets, UTF-8 decoding and nulls.
        return type switch
        {
            Int8Type => Expr.Call(Expr.Convert(array, typeof(Int8Array)), nameof(Int8Array.GetValue), null, row),
            Int16Type => Expr.Call(Expr.Convert(array, typeof(Int16Array)), nameof(Int16Array.GetValue), null, row),
            Int32Type => Expr.Call(Expr.Convert(array, typeof(Int32Array)), nameof(Int32Array.GetValue), null, row),
            Int64Type => Expr.Call(Expr.Convert(array, typeof(Int64Array)), nameof(Int64Array.GetValue), null, row),
            FloatType => Expr.Call(Expr.Convert(array, typeof(FloatArray)), nameof(FloatArray.GetValue), null, row),
            DoubleType => Expr.Call(Expr.Convert(array, typeof(DoubleArray)), nameof(DoubleArray.GetValue), null, row),
            BooleanType => Expr.Call(Expr.Convert(array, typeof(BooleanArray)), nameof(BooleanArray.GetValue), null, row),
            StringType => Expr.Call(Expr.Convert(array, typeof(StringArray)), nameof(StringArray.GetString), null, row,
                Expr.Constant(null, typeof(System.Text.Encoding))),
            BinaryType => Expr.Call(typeof(ScalarExpression), nameof(ReadBinary), null,
                Expr.Convert(array, typeof(BinaryArray)), row),
            Date32Type => Expr.Call(Expr.Convert(array, typeof(Date32Array)), nameof(Date32Array.GetValue), null, row),
            TimestampType => Expr.Call(Expr.Convert(array, typeof(TimestampArray)), nameof(TimestampArray.GetValue), null, row),
            Decimal128Type => Expr.Call(typeof(DecimalMath), nameof(DecimalMath.Read), null,
                Expr.Convert(array, typeof(Decimal128Array)), row),
            FixedSizeBinaryType => Expr.Call(typeof(ScalarExpression), nameof(ReadFixedBinary), null,
                Expr.Convert(array, typeof(FixedSizeBinaryArray)), row),
            NullType => Expr.Constant(null, typeof(object)),
            _ => throw new NotSupportedException($"Unsupported Arrow type '{type.Name}'.")
        };
    }

    private static byte[]? ReadBinary(BinaryArray array, int row) =>
        array.IsNull(row) ? null : array.GetBytes(row).ToArray();

    private static byte[]? ReadFixedBinary(FixedSizeBinaryArray array, int row) =>
        array.IsNull(row) ? null : array.GetBytes(row).ToArray();

    private static ScalarExpression Literal(JsonElement value) => value.ValueKind switch
    {
        JsonValueKind.Object => TypedLiteral(value),
        JsonValueKind.Null => new(NullType.Default, Expr.Constant(null), true),
        JsonValueKind.True or JsonValueKind.False => Constant(BooleanType.Default, value.GetBoolean()),
        JsonValueKind.Number when value.TryGetInt32(out var i) => Constant(Int32Type.Default, i),
        JsonValueKind.Number when value.TryGetInt64(out var l) => Constant(Int64Type.Default, l),
        JsonValueKind.Number when IsFloatLiteral(value) && double.IsFinite(value.GetDouble()) =>
            Constant(DoubleType.Default, value.GetDouble()),
        JsonValueKind.Number => throw new ArgumentOutOfRangeException(nameof(value), "Numeric literal outside the supported range."),
        JsonValueKind.String => new(StringType.Default, Expr.Constant(value.GetString(), typeof(string)), false),
        _ => throw new ArgumentException("Literals must be scalar.")
    };

    private static bool IsFloatLiteral(JsonElement value) => value.GetRawText().AsSpan().IndexOfAny('.', 'e', 'E') >= 0;

    private static ScalarExpression Constant<T>(IArrowType type, T value) where T : struct =>
        new(type, Expr.Convert(Expr.Constant(value), typeof(T?)), false);

    private static IArrowType CommonType(IArrowType a, IArrowType b)
    {
        if (b is NullType) return a;
        if (a is NullType) return b;
        if (a is FixedSizeBinaryType and not Decimal128Type || b is FixedSizeBinaryType and not Decimal128Type)
        {
            if (ArrowValues.SameType(a, b)) return a;
            if (a is BinaryType || b is BinaryType) return BinaryType.Default;
            throw new ArgumentException($"Incompatible scalar types '{a.Name}' and '{b.Name}'.");
        }
        if (a.TypeId == b.TypeId) return a;
        if (IsNumber(a) && IsNumber(b))
            return a is DoubleType or FloatType || b is DoubleType or FloatType ? DoubleType.Default : Int64Type.Default;
        throw new ArgumentException($"Incompatible scalar types '{a.Name}' and '{b.Name}'.");
    }

    private static bool IsNumber(IArrowType type) => type is Int8Type or Int16Type or Int32Type or Int64Type or FloatType or DoubleType;

    private static Expr Coerce(ScalarExpression operand, IArrowType to)
    {
        if (ArrowValues.SameType(operand.Type, to)) return operand.Body;
        var clrType = to switch
        {
            Int32Type or Date32Type => typeof(int?),
            Int64Type => typeof(long?),
            FloatType => typeof(float?),
            DoubleType => typeof(double?),
            BooleanType => typeof(bool?),
            StringType => typeof(string),
            BinaryType => typeof(byte[]),
            FixedSizeBinaryType when to is not Decimal128Type => typeof(byte[]),
            _ => throw new ArgumentException($"Cannot coerce to '{to.Name}'.")
        };
        return operand.Type is NullType ? RetypeNull(operand.Body, clrType) : Expr.Convert(operand.Body, clrType);
    }

    private static Expr AsBoolean(ScalarExpression expr) =>
        expr.Type is BooleanType or NullType ? Coerce(expr, BooleanType.Default)
            : throw new ArgumentException("Expected a boolean expression.");

    internal Func<RecordBatch, int, bool?> CompilePredicate() =>
        Expr.Lambda<Func<RecordBatch, int, bool?>>(AsBoolean(this), Batch, Row).Compile();

    private static int? CompareFloats(float? x, float? y) =>
        x.HasValue && y.HasValue ? ArrowValues.CompareDouble(x.Value, y.Value) : null;

    private static int? CompareDoubles(double? x, double? y) =>
        x.HasValue && y.HasValue ? ArrowValues.CompareDouble(x.Value, y.Value) : null;

    // String operands are UTF-8 Arrow columns or literals. Compile literals once and
    // compare buffer slices directly, including on platforms whose native strings use UTF-16.
    private static Expr StringComparison(ScalarExpression left, ScalarExpression right)
    {
        if (left.Type is NullType || right.Type is NullType) return Expr.Constant(null, typeof(int?));
        Expr ColumnArray(int index) => Expr.Convert(Expr.Call(Batch, ColumnAt, Expr.Constant(index)), typeof(StringArray));
        bool IsSimple(ScalarExpression expr) => expr.Column >= 0 || expr.Body is ConstantExpression { Value: string };
        if (!IsSimple(left) || !IsSimple(right))
            return Expr.Call(typeof(ScalarExpression), nameof(CompareStringValues), null, left.Body, right.Body);

        byte[] Bytes(ScalarExpression expr) => System.Text.Encoding.UTF8.GetBytes((string)((ConstantExpression)expr.Body).Value!);

        if (left.Column >= 0 && right.Column >= 0)
            return Expr.Call(typeof(ScalarExpression), nameof(CompareStringColumns), null,
                ColumnArray(left.Column), ColumnArray(right.Column), Row);
        if (left.Column < 0 && right.Column < 0)
            return Expr.Convert(Expr.Constant(Bytes(left).AsSpan().SequenceCompareTo(Bytes(right))), typeof(int?));
        bool reverse = left.Column < 0;
        return Expr.Call(typeof(ScalarExpression), nameof(CompareStringLiteral), null,
            ColumnArray(reverse ? right.Column : left.Column), Row,
            Expr.Constant(Bytes(reverse ? left : right)), Expr.Constant(reverse));
    }

    private static int? CompareStringValues(string? left, string? right) => left is null || right is null ? null :
        System.Text.Encoding.UTF8.GetBytes(left).AsSpan().SequenceCompareTo(System.Text.Encoding.UTF8.GetBytes(right));

    private static int? CompareStringColumns(StringArray left, StringArray right, int row) =>
        left.IsNull(row) || right.IsNull(row) ? null : left.GetBytes(row).SequenceCompareTo(right.GetBytes(row));

    private static int? CompareStringLiteral(StringArray column, int row, byte[] literal, bool reverse)
    {
        if (column.IsNull(row)) return null;
        var value = column.GetBytes(row);
        return reverse ? literal.AsSpan().SequenceCompareTo(value) : value.SequenceCompareTo(literal);
    }

    private static Expr BinaryComparison(ScalarExpression left, ScalarExpression right)
    {
        if (left.Type is NullType || right.Type is NullType) return Expr.Constant(null, typeof(int?));
        if (left.Type is FixedSizeBinaryType and not Decimal128Type ||
            right.Type is FixedSizeBinaryType and not Decimal128Type)
        {
            if (left.Column >= 0 && right.Column >= 0 &&
                left.Type is FixedSizeBinaryType and not Decimal128Type &&
                right.Type is FixedSizeBinaryType and not Decimal128Type)
                return Expr.Call(typeof(ScalarExpression), nameof(CompareFixedBinaryColumns), null,
                    Expr.Convert(Expr.Call(Batch, ColumnAt, Expr.Constant(left.Column)), typeof(FixedSizeBinaryArray)),
                    Expr.Convert(Expr.Call(Batch, ColumnAt, Expr.Constant(right.Column)), typeof(FixedSizeBinaryArray)),
                    Row);
            return Expr.Call(typeof(ScalarExpression), nameof(CompareBinaryValues), null, left.Body, right.Body);
        }
        Expr ColumnArray(int index) => Expr.Convert(Expr.Call(Batch, ColumnAt, Expr.Constant(index)), typeof(BinaryArray));
        bool IsSimple(ScalarExpression expr) => expr.Column >= 0 || expr.Body is ConstantExpression { Value: byte[] };
        if (!IsSimple(left) || !IsSimple(right))
            return Expr.Call(typeof(ScalarExpression), nameof(CompareBinaryValues), null, left.Body, right.Body);

        if (left.Column >= 0 && right.Column >= 0)
            return Expr.Call(typeof(ScalarExpression), nameof(CompareBinaryColumns), null,
                ColumnArray(left.Column), ColumnArray(right.Column), Row);
        if (left.Column < 0 && right.Column < 0)
            return Expr.Convert(Expr.Constant(((byte[])((ConstantExpression)left.Body).Value!).AsSpan()
                .SequenceCompareTo((byte[])((ConstantExpression)right.Body).Value!)), typeof(int?));
        bool reverse = left.Column < 0;
        return Expr.Call(typeof(ScalarExpression), nameof(CompareBinaryLiteral), null,
            ColumnArray(reverse ? right.Column : left.Column), Row,
            Expr.Constant((byte[])((ConstantExpression)(reverse ? left : right).Body).Value!), Expr.Constant(reverse));
    }

    private static int? CompareBinaryValues(byte[]? left, byte[]? right) =>
        left is null || right is null ? null : left.AsSpan().SequenceCompareTo(right);

    private static int? CompareFixedBinaryColumns(FixedSizeBinaryArray left, FixedSizeBinaryArray right, int row) =>
        left.IsNull(row) || right.IsNull(row) ? null : left.GetBytes(row).SequenceCompareTo(right.GetBytes(row));

    private static int? CompareBinaryColumns(BinaryArray left, BinaryArray right, int row) =>
        left.IsNull(row) || right.IsNull(row) ? null : left.GetBytes(row).SequenceCompareTo(right.GetBytes(row));

    private static int? CompareBinaryLiteral(BinaryArray column, int row, byte[] literal, bool reverse)
    {
        if (column.IsNull(row)) return null;
        var value = column.GetBytes(row);
        return reverse ? literal.AsSpan().SequenceCompareTo(value) : value.SequenceCompareTo(literal);
    }

    private static int? CompareBooleans(bool? x, bool? y) =>
        x.HasValue && y.HasValue ? x.Value.CompareTo(y.Value) : null;

    internal Func<RecordBatch, CancellationToken, IArrowArray> CompileProjection()
    {
        if (Column >= 0) return (batch, _) => ArrowArrayFactory.SliceShared(batch.Column(Column), 0, batch.Length);
        if (CustomProjection is not null) return CustomProjection;
        if (Path is not null) return Path.Project;
        if (LookupProjection is not null) return CompileCollectionProjection();
        if (Location is not null && ArrowValues.IsNested(Type)) return CompileLocationProjection();
        if (Type is StructType && StructPayload is not null) return CompileExtendedProjection();
        if (CompileTextTransformProjection() is { } textTransform) return textTransform;
        if (Type is StringType)
        {
            var read = Expr.Lambda<Func<RecordBatch, int, string?>>(Body, Batch, Row).Compile();
            return (batch, token) =>
            {
                var builder = new StringArray.Builder();
                builder.Reserve(batch.Length);
                for (int i = 0; i < batch.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    builder.Append(read(batch, i));
                }
                return builder.Build();
            };
        }
        return Type switch
        {
            Int32Type => CompileNumbers<int, Int32Array, Int32Array.Builder>(),
            Int64Type => CompileNumbers<long, Int64Array, Int64Array.Builder>(),
            FloatType => CompileNumbers<float, FloatArray, FloatArray.Builder>(),
            DoubleType => CompileNumbers<double, DoubleArray, DoubleArray.Builder>(),
            BooleanType => CompileNumbers<bool, BooleanArray, BooleanArray.Builder>(),
            Date32Type => CompileNumbers<int, Date32Array, ArrowValues.RawDateBuilder>(),
            Decimal128Type dec => CompileDecimalProjection(dec),
            TimestampType or BinaryType or FixedSizeBinaryType => CompileExtendedProjection(),
            NullType when Body is ConstantExpression => (batch, _) => new NullArray(batch.Length),
            NullType => CompileExtendedProjection(),
            _ => throw new NotSupportedException($"Unsupported Arrow type '{Type.Name}'.")
        };
    }

    private Func<RecordBatch, CancellationToken, IArrowArray> CompileNumbers<T, TArray, TBuilder>()
        where T : struct
        where TArray : IArrowArray
        where TBuilder : IArrowArrayBuilder<T, TArray, TBuilder>, new()
    {
        var read = Expr.Lambda<Func<RecordBatch, int, T?>>(Body, Batch, Row).Compile();
        return (batch, token) =>
        {
            var builder = new TBuilder();
            builder.Reserve(batch.Length);
            for (int i = 0; i < batch.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (read(batch, i) is T value) builder.Append(value);
                else builder.AppendNull();
            }
            return builder.Build(null);
        };
    }
}
