using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace QEngine;

internal sealed partial record ScalarExpression
{
    private static ScalarExpression DateArithmetic(string op, ScalarExpression[] args)
    {
        int arity = op == "last_day" ? 1 : 2;
        if (args.Length != arity) throw new ArgumentException($"{op} requires {arity} arguments.");
        var date = CalendarDays(op, args[0]);
        if (op == "datediff")
            return new(Int32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(DayDifference), null,
                date, CalendarDays(op, args[1])), args.Any(arg => arg.Nullable));
        if (arity == 2 && args[1].Type is not (Int32Type or Int64Type or NullType))
            throw new ArgumentException($"{op} requires an integer offset.");
        var amount = arity == 2 ? Coerce(args[1], Int64Type.Default) : Expr.Default(typeof(long?));
        return new(Date32Type.Default, Expr.Call(typeof(ScalarExpression), nameof(ShiftDate), null,
            date, amount, Expr.Constant(op)), args.Any(arg => arg.Nullable));
    }

    private static int? DayDifference(long? end, long? start) => checked((int?)(end - start));

    private static int? ShiftDate(long? days, long? amount, string op)
    {
        if (days is null || (op != "last_day" && amount is null)) return null;
        if (op == "date_add") return checked((int)(days.Value + amount!.Value));
        if (op == "date_sub") return checked((int)(days.Value - amount!.Value));

        // A 400-year shift preserves leap days. Keep intermediate dates in DateOnly's range
        // even for Arrow dates millions of years from the epoch.
        long cycles = Math.DivRem(days.Value, DaysPerGregorianCycle, out long day);
        var source = EpochDate.AddDays((int)day);
        DateOnly result;
        if (op == "last_day")
            result = new DateOnly(source.Year, source.Month, DateTime.DaysInMonth(source.Year, source.Month));
        else
        {
            cycles += Math.DivRem(amount!.Value, 4800L, out long months);
            result = source.AddMonths((int)months);
        }
        return checked((int)(cycles * DaysPerGregorianCycle + result.DayNumber - EpochDate.DayNumber));
    }
}
