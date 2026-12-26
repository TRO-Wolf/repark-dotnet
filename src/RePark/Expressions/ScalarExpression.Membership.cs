using System.Linq.Expressions;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    private static ScalarExpression MembershipPredicate(JsonElement node, Schema schema, string op)
    {
        var argument = BindCore(node.GetProperty("arg"), schema, allowStruct: true);
        var choices = op == "between"
            ? new[] { BindCore(node.GetProperty("left"), schema, allowStruct: true), BindCore(node.GetProperty("right"), schema, allowStruct: true) }
            : node.GetProperty("args").EnumerateArray().Select(choice => BindCore(choice, schema, allowStruct: true)).ToArray();
        // Spark 4 rewrites SQL BETWEEN into two comparisons and coerces each one
        // separately. An integer literal bound beside a decimal value narrows to
        // its own digits, as SqlBinary does for equality, through a nullable cast.
        bool narrowedBound = op == "between" && SqlNumeric(node) && argument.Type is Decimal128Type &&
            choices.Any(choice => choice.Type is Int32Type && IntegerPrecision(choice, 10) < 10 ||
                                  choice.Type is Int64Type && IntegerPrecision(choice, 20) < 20);
        if (SqlNumeric(node) &&
            (argument.Type is FloatType or DoubleType || choices.Any(choice => choice.Type is FloatType or DoubleType)))
        {
            if (argument.Type is Decimal128Type) argument = Cast(argument, DoubleType.Default, false);
            for (int i = 0; i < choices.Length; i++)
                if (choices[i].Type is Decimal128Type) choices[i] = Cast(choices[i], DoubleType.Default, false);
        }
        // Bind every comparison, including unreachable candidates, using the
        // same strict type compatibility as ordinary scalar comparisons.
        for (int i = 0; i < choices.Length; i++)
            _ = BindBinary(op == "between" ? i == 0 ? "ge" : "le" : "eq", argument, choices[i]);
        if (choices.Length == 0)
            return new(BooleanType.Default, Expr.Block(argument.Body, Expr.Constant((bool?)false, typeof(bool?))), false);

        bool nullable = argument.Nullable || choices.Any(choice => choice.Nullable) || narrowedBound;
        if (op == "in" && TryLiteralMembership(argument, choices) is { } literalSet)
            return new(BooleanType.Default, literalSet, nullable);

        // Capturing the input also preserves exceptions/side effects in computed
        // expressions. A direct string column retains its original UTF-8 bytes.
        bool utf8 = argument.Type is StringType;
        bool isStruct = argument.Type is StructType;
        var value = Expr.Variable(utf8 ? typeof(MembershipUtf8) : isStruct ? typeof(object?[]) : argument.Body.Type, "membershipValue");
        var cached = isStruct
            ? argument with { Body = value, StructPayload = value, Column = -1, Path = null, Location = null }
            : argument with { Body = value, Column = -1 };
        var comparisons = choices.Select((choice, i) =>
        {
            string comparison = op == "between" ? i == 0 ? "ge" : "le" : "eq";
            return utf8
                ? CompareOrder(comparison, Expr.Call(typeof(ScalarExpression), nameof(CompareMembershipUtf8), null,
                    value, MembershipUtf8Input(choice)), argument.Nullable || choice.Nullable).Body
                : BindBinary(comparison, cached, choice).Body;
        }).ToArray();
        Expr result = op == "between" ? Expr.AndAlso(comparisons[0], comparisons[1])
            : BalancedMembershipOr(comparisons, 0, comparisons.Length);
        return new(BooleanType.Default, Expr.Block([value],
            Expr.Assign(value, utf8 ? MembershipUtf8Input(argument) : isStruct ? StructPayloadExpr(argument) : argument.Body), result), nullable);
    }

    private static Expr BalancedMembershipOr(Expr[] choices, int start, int length)
    {
        if (length == 1) return choices[start];
        int half = length / 2;
        return Expr.OrElse(BalancedMembershipOr(choices, start, half),
            BalancedMembershipOr(choices, start + half, length - half));
    }

    private static Expr? TryLiteralMembership(ScalarExpression argument, ScalarExpression[] choices)
    {
        var values = new object?[choices.Length];
        for (int i = 0; i < choices.Length; i++)
        {
            Expr body = choices[i].Body;
            if (body is UnaryExpression { NodeType: ExpressionType.Convert } convert) body = convert.Operand;
            if (body is not ConstantExpression constant) return null;
            values[i] = constant.Value;
        }
        bool hasNull = values.Any(value => value is null);
        Expr nulls = Expr.Constant(hasNull);
        Expr Call(string method, params Expr[] args) => Expr.Call(typeof(ScalarExpression), method, null, args);
        if (argument.Type is NullType)
            return Expr.Block(argument.Body, Expr.Constant(null, typeof(bool?)));
        if (argument.Type is StringType)
        {
            var strings = new MembershipUtf8Set(values.OfType<string>());
            return Call(nameof(ContainsMembershipUtf8), MembershipUtf8Input(argument), Expr.Constant(strings), nulls);
        }
        if (argument.Type is BinaryType || argument.Type is FixedSizeBinaryType and not Decimal128Type)
        {
            var binaries = new MembershipUtf8Set(values.OfType<byte[]>());
            return Call(nameof(ContainsMembershipBinary), argument.Body, Expr.Constant(binaries), nulls);
        }
        if (argument.Type is Int32Type or Int64Type)
        {
            // Keep floating comparisons separate: widening all integral
            // candidates to double would lose equality above 2^53.
            var numbers = new MembershipIntegralSet();
            for (int i = 0; i < values.Length; i++)
            {
                if (values[i] is double floating) numbers.Floating.Add(floating);
                else if (values[i] is float single) numbers.Floating.Add(single);
                else if (values[i] is not null)
                    numbers.Exact.Add(MembershipDecimal.Create(MembershipCoefficient(values[i]!),
                        choices[i].Type is Decimal128Type decimalType ? decimalType.Scale : 0));
            }
            return Call(nameof(ContainsMembershipIntegral), Coerce(argument, Int64Type.Default), Expr.Constant(numbers), nulls);
        }
        if (argument.Type is FloatType)
        {
            if (choices.All(choice => choice.Type is FloatType or NullType))
            {
                var singles = values.OfType<float>().ToHashSet();
                return CallGeneric(nameof(ContainsMembership), [typeof(float)], argument.Body, Expr.Constant(singles), nulls);
            }
            var widened = values.Where(value => value is not null).Select(value => Convert.ToDouble(value, Invariant)).ToHashSet();
            return CallGeneric(nameof(ContainsMembership), [typeof(double)], Coerce(argument, DoubleType.Default), Expr.Constant(widened), nulls);
        }
        if (argument.Type is DoubleType)
        {
            var numbers = values.Where(value => value is not null).Select(value => Convert.ToDouble(value, Invariant)).ToHashSet();
            return CallGeneric(nameof(ContainsMembership), [typeof(double)], argument.Body, Expr.Constant(numbers), nulls);
        }
        if (argument.Type is Decimal128Type type)
        {
            var numbers = new HashSet<MembershipDecimal>();
            for (int i = 0; i < values.Length; i++)
                if (values[i] is not null)
                    numbers.Add(MembershipDecimal.Create(MembershipCoefficient(values[i]!),
                        choices[i].Type is Decimal128Type decimalType ? decimalType.Scale : 0));
            return Call(nameof(ContainsMembershipDecimal), argument.Body, Expr.Constant(type.Scale), Expr.Constant(numbers), nulls);
        }
        if (argument.Type is Date32Type)
            return CallGeneric(nameof(ContainsMembership), [typeof(int)], argument.Body,
                Expr.Constant(values.OfType<int>().ToHashSet()), nulls);
        if (argument.Type is BooleanType)
            return CallGeneric(nameof(ContainsMembership), [typeof(bool)], argument.Body,
                Expr.Constant(values.OfType<bool>().ToHashSet()), nulls);
        if (argument.Type is TimestampType timestamp)
        {
            var epochs = new HashSet<Int128>();
            for (int i = 0; i < values.Length; i++)
                if (values[i] is long epoch)
                    epochs.Add((Int128)epoch * Nanoseconds(((TimestampType)choices[i].Type).Unit));
            return Call(nameof(ContainsMembershipTimestamp), argument.Body, Expr.Constant(Nanoseconds(timestamp.Unit)),
                Expr.Constant(epochs), nulls);
        }
        return null;

        Expr CallGeneric(string method, Type[] types, params Expr[] args) =>
            Expr.Call(typeof(ScalarExpression), method, types, args);
    }

    private static bool? ContainsMembership<T>(T? value, HashSet<T> values, bool hasNull) where T : struct =>
        value is null ? null : values.Contains(value.Value) ? true : hasNull ? null : false;

    private sealed class MembershipIntegralSet
    {
        internal readonly HashSet<MembershipDecimal> Exact = [];
        internal readonly HashSet<double> Floating = [];
    }

    private readonly record struct MembershipDecimal(Int128 Coefficient, int Scale)
    {
        internal static MembershipDecimal Create(Int128 value, int scale)
        {
            // Normalization never multiplies a coefficient, so even the largest
            // supported decimals can share a hash key without overflow/rounding.
            while (scale > 0 && value % 10 == 0) { value /= 10; scale--; }
            return new(value, scale);
        }
    }

    private static Int128 MembershipCoefficient(object value) => value switch
    {
        int integer => integer, long integer => integer, Int128 coefficient => coefficient,
        _ => throw new ArgumentException("Expected an integral or decimal membership literal.")
    };

    private static bool? ContainsMembershipIntegral(long? value, MembershipIntegralSet values, bool hasNull) =>
        value is null ? null : values.Exact.Contains(MembershipDecimal.Create(value.Value, 0)) ||
            values.Floating.Contains(value.Value) ? true : hasNull ? null : false;

    private static bool? ContainsMembershipDecimal(Int128? value, int scale, HashSet<MembershipDecimal> values, bool hasNull) =>
        value is null ? null : values.Contains(MembershipDecimal.Create(value.Value, scale)) ? true : hasNull ? null : false;

    private static bool? ContainsMembershipTimestamp(long? value, long factor, HashSet<Int128> values, bool hasNull) =>
        value is null ? null : values.Contains((Int128)value.Value * factor) ? true : hasNull ? null : false;

    private readonly record struct MembershipUtf8(ReadOnlyMemory<byte> Bytes, bool IsNull);

    private static Expr MembershipUtf8Input(ScalarExpression expression)
    {
        if (expression.Type is NullType)
            return Expr.Block(expression.Body, Expr.Constant(new MembershipUtf8(default, true)));
        if (expression.Column >= 0)
            return Expr.Call(typeof(ScalarExpression), nameof(ReadMembershipUtf8), null,
                Expr.Convert(Expr.Call(Batch, ColumnAt, Expr.Constant(expression.Column)), typeof(StringArray)), Row);
        if (expression.Body is ConstantExpression { Value: string value })
            return Expr.Constant(new MembershipUtf8(Encoding.UTF8.GetBytes(value), false));
        return Expr.Call(typeof(ScalarExpression), nameof(EncodeMembershipUtf8), null, expression.Body);
    }

    private static MembershipUtf8 ReadMembershipUtf8(StringArray array, int row)
    {
        if (array.IsNull(row)) return new(default, true);
        var offsets = array.ValueOffsets;
        return new(array.Data.Buffers[2].Memory.Slice(offsets[row], offsets[row + 1] - offsets[row]), false);
    }

    private static MembershipUtf8 EncodeMembershipUtf8(string? value) =>
        value is null ? new(default, true) : new(Encoding.UTF8.GetBytes(value), false);

    private static int? CompareMembershipUtf8(MembershipUtf8 left, MembershipUtf8 right) =>
        left.IsNull || right.IsNull ? null : left.Bytes.Span.SequenceCompareTo(right.Bytes.Span);

    private sealed class MembershipUtf8Set
    {
        private readonly Dictionary<int, byte[][]> buckets;

        internal MembershipUtf8Set(IEnumerable<string> values) => buckets = values.Distinct(StringComparer.Ordinal)
            .Select(Encoding.UTF8.GetBytes).GroupBy(value => Hash(value))
            .ToDictionary(group => group.Key, group => group.ToArray());

        internal MembershipUtf8Set(IEnumerable<byte[]> values) => buckets = values
            .GroupBy(value => Hash(value))
            .ToDictionary(group => group.Key, group => group.ToArray());

        internal bool Contains(ReadOnlySpan<byte> value)
        {
            if (buckets.TryGetValue(Hash(value), out var candidates))
                foreach (var candidate in candidates)
                    if (value.SequenceEqual(candidate)) return true;
            return false;
        }

        private static int Hash(ReadOnlySpan<byte> value)
        {
            var hash = new HashCode();
            hash.AddBytes(value);
            return hash.ToHashCode();
        }
    }

    private static bool? ContainsMembershipUtf8(MembershipUtf8 value, MembershipUtf8Set values, bool hasNull) =>
        value.IsNull ? null : values.Contains(value.Bytes.Span) ? true : hasNull ? null : false;

    private static bool? ContainsMembershipBinary(byte[]? value, MembershipUtf8Set values, bool hasNull) =>
        value is null ? null : values.Contains(value) ? true : hasNull ? null : false;
}
