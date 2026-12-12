using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace QEngine;

internal sealed partial record ScalarExpression
{
    private const int DaysPerGregorianCycle = 146_097;

    private static ScalarExpression StringFunction(string op, ScalarExpression argument)
    {
        if (argument.Type is not (StringType or NullType))
            throw new ArgumentException($"{op.ToUpperInvariant()} requires a string operand.");
        IArrowType type = op == "length" ? Int32Type.Default : StringType.Default;
        string method = op switch
        {
            "length" => nameof(StringLength),
            "upper" => nameof(UpperString),
            "lower" => nameof(LowerString),
            _ => nameof(TrimString)
        };
        return new(type, Expr.Call(typeof(ScalarExpression), method, null, Coerce(argument, StringType.Default)),
            argument.Nullable);
    }

    private static int? StringLength(string? value)
    {
        if (value is null) return null;
        int length = 0;
        foreach (var rune in value.EnumerateRunes()) length++;
        return length;
    }

    private static string? UpperString(string? value) => value is null ? null : UnicodeCasing.Convert(value, upper: true);
    private static string? LowerString(string? value) => value is null ? null : UnicodeCasing.Convert(value, upper: false);
    private static string? TrimString(string? value) => value?.Trim(' ');

    private static Expr CalendarDays(string op, ScalarExpression argument) => argument.Type switch
    {
        Date32Type or NullType => Expr.Convert(Coerce(argument, Date32Type.Default), typeof(long?)),
        TimestampType timestamp => Expr.Call(typeof(ScalarExpression), nameof(TimestampDays), null, argument.Body,
            Expr.Constant(86_400_000_000_000L / Nanoseconds(timestamp.Unit))),
        _ => throw new ArgumentException($"{op.ToUpperInvariant()} requires a date or timestamp operand.")
    };

    private static ScalarExpression CalendarFunction(string op, ScalarExpression argument)
    {
        Expr date = CalendarDays(op, argument);
        return new(Int32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(CalendarField), null, date,
            Expr.Constant(op)), argument.Nullable);
    }

    private static long? TimestampDays(long? value, long unitsPerDay)
    {
        if (value is null) return null;
        // Floor toward the previous day for instants before the epoch, including sub-microsecond values.
        long days = Math.DivRem(value.Value, unitsPerDay, out var remainder);
        return remainder < 0 ? days - 1 : days;
    }

    private static int? CalendarField(long? days, string op)
    {
        if (days is null) return null;
        // Shift by whole 400-year cycles so every Arrow date32 fits in DateOnly's range.
        long cycles = Math.DivRem(days.Value, DaysPerGregorianCycle, out var remainder);
        var date = EpochDate.AddDays((int)remainder);
        return op switch
        {
            "year" => checked((int)(date.Year + cycles * 400)),
            "month" => date.Month,
            _ => date.Day
        };
    }
}
