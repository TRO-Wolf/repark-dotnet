using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    private const int DaysPerGregorianCycle = 146_097;

    private static ScalarExpression StringFunction(string op, ScalarExpression argument)
    {
        if (op is "length" or "octet_length")
        {
            if (argument.Type is BinaryType || argument.Type is FixedSizeBinaryType and not Decimal128Type)
                return new(Int32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(BinaryLength), null, argument.Body),
                    argument.Nullable);
            if (argument.Type is not (StringType or NullType))
                throw new ArgumentException($"{op.ToUpperInvariant()} requires a string or binary operand.");
            string lenMethod = op == "octet_length" ? nameof(OctetLength) : nameof(StringLength);
            return new(Int32Type.Default, Expr.Call(typeof(ScalarExpression), lenMethod, null,
                Coerce(argument, StringType.Default)), argument.Nullable);
        }
        if (argument.Type is not (StringType or NullType))
            throw new ArgumentException($"{op.ToUpperInvariant()} requires a string operand.");
        string method = op switch
        {
            "upper" => nameof(UpperString),
            "lower" => nameof(LowerString),
            _ => nameof(TrimString)
        };
        return new(StringType.Default, Expr.Call(typeof(ScalarExpression), method, null, Coerce(argument, StringType.Default)),
            argument.Nullable);
    }

    private static int? StringLength(string? value)
    {
        if (value is null) return null;
        int length = 0;
        foreach (var rune in value.EnumerateRunes()) length++;
        return length;
    }

    private static int? OctetLength(string? value) => value is null ? null : Encoding.UTF8.GetByteCount(value);
    private static int? BinaryLength(byte[]? value) => value?.Length;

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
        var result = new ScalarExpression(Int32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(CalendarField), null, date,
            Expr.Constant(op)), argument.Nullable);
        if (BitConverter.IsLittleEndian && argument.Column >= 0 && argument.Type is Date32Type or TimestampType)
            return result with { CustomProjection = CompileCalendarProjection(op, argument.Column, argument.Type) };
        return result;
    }

    private static Func<RecordBatch, CancellationToken, IArrowArray> CompileCalendarProjection(string op, int column, IArrowType inputType)
    {
        int fieldKind = op == "year" ? 0 : op == "month" ? 1 : 2;
        long unitsPerDay = inputType is TimestampType ts ? 86_400_000_000_000L / Nanoseconds(ts.Unit) : 0;
        return (batch, token) =>
        {
            token.ThrowIfCancellationRequested();
            int len = batch.Length;
            if (len == 0) return new Int32Array.Builder().Build();
            var data = new byte[checked(len * sizeof(int))];
            var dst = MemoryMarshal.Cast<byte, int>(data.AsSpan());
            if (inputType is Date32Type)
            {
                var array = (Date32Array)batch.Column(column);
                var vals = array.Values;
                if (array.NullCount == 0)
                {
                    ExtractDate32NonNull(vals, dst, fieldKind, token);
                    return new Int32Array(new ArrowBuffer(data), ArrowBuffer.Empty, len, 0, 0);
                }
                var validity = new byte[(len + 7) >> 3];
                int nulls = ExtractDate32Nullable(array, vals, dst, validity, fieldKind, token);
                return new Int32Array(new ArrowBuffer(data), nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity), len, nulls, 0);
            }
            else
            {
                var array = (TimestampArray)batch.Column(column);
                var vals = array.Values;
                if (array.NullCount == 0)
                {
                    ExtractTimestampNonNull(vals, dst, unitsPerDay, fieldKind, token);
                    return new Int32Array(new ArrowBuffer(data), ArrowBuffer.Empty, len, 0, 0);
                }
                var validity = new byte[(len + 7) >> 3];
                int nulls = ExtractTimestampNullable(array, vals, dst, validity, unitsPerDay, fieldKind, token);
                return new Int32Array(new ArrowBuffer(data), nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity), len, nulls, 0);
            }
        };
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int CivilFieldFromDays(long days, int fieldKind)
    {
        // Exact proleptic Gregorian civil_from_days (Howard Hinnant).
        long z = days + 719468L;
        long era = (z >= 0 ? z : z - 146096L) / 146097L;
        uint doe = (uint)(z - era * 146097L);
        uint yoe = (doe - doe / 1460u + doe / 36524u - doe / 146096u) / 365u;
        long y = (long)yoe + era * 400L;
        uint doy = doe - (365u * yoe + yoe / 4u - yoe / 100u);
        uint mp = (5u * doy + 2u) / 153u;
        if (fieldKind == 2) return (int)(doy - (153u * mp + 2u) / 5u + 1u);
        int m = (int)(mp < 10u ? mp + 3u : mp - 9u);
        if (fieldKind == 1) return m;
        return checked((int)(y + (m <= 2 ? 1 : 0)));
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static void ExtractDate32NonNull(ReadOnlySpan<int> vals, Span<int> dst, int fieldKind, CancellationToken token)
    {
        for (int i = 0; i < vals.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            dst[i] = CivilFieldFromDays(vals[i], fieldKind);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static int ExtractDate32Nullable(Date32Array array, ReadOnlySpan<int> vals, Span<int> dst,
        byte[] validity, int fieldKind, CancellationToken token)
    {
        int nulls = 0;
        for (int i = 0; i < vals.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            if (array.IsValid(i))
            {
                dst[i] = CivilFieldFromDays(vals[i], fieldKind);
                validity[i >> 3] |= (byte)(1 << (i & 7));
            }
            else nulls++;
        }
        return nulls;
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static void ExtractTimestampNonNull(ReadOnlySpan<long> vals, Span<int> dst, long unitsPerDay,
        int fieldKind, CancellationToken token)
    {
        for (int i = 0; i < vals.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            long days = Math.DivRem(vals[i], unitsPerDay, out var rem);
            if (rem < 0) days--;
            dst[i] = CivilFieldFromDays(days, fieldKind);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static int ExtractTimestampNullable(TimestampArray array, ReadOnlySpan<long> vals, Span<int> dst,
        byte[] validity, long unitsPerDay, int fieldKind, CancellationToken token)
    {
        int nulls = 0;
        for (int i = 0; i < vals.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            if (array.IsValid(i))
            {
                long days = Math.DivRem(vals[i], unitsPerDay, out var rem);
                if (rem < 0) days--;
                dst[i] = CivilFieldFromDays(days, fieldKind);
                validity[i >> 3] |= (byte)(1 << (i & 7));
            }
            else nulls++;
        }
        return nulls;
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
