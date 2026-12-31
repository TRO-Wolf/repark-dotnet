using System.Buffers.Binary;
using System.Reflection;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class NumericFilterKernelTests
{
    private static readonly Type Kernel = typeof(QueryEngine).Assembly.GetType("RePark.FilterKernel", true)!;
    private static readonly Type Scalar = typeof(QueryEngine).Assembly.GetType("RePark.ScalarExpression", true)!;
    private static readonly Func<Relation, EngineOptions, CancellationToken, Action<QueryMetrics>?, IEnumerable<RecordBatch>> Execute =
        typeof(QueryEngine).Assembly.GetType("RePark.QueryResources", true)!
            .GetMethod("Execute", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<Relation, EngineOptions, CancellationToken, Action<QueryMetrics>?, IEnumerable<RecordBatch>>>();
    private static readonly Int128[] Coefficients = [
        Int128.MinValue, Int128.MaxValue, -(Int128.One << 100), Int128.One << 100,
        -(Int128.One << 64) - 1, -(Int128.One << 64), -(Int128.One << 64) + 1,
        (Int128.One << 64) - 1, Int128.One << 64, (Int128.One << 64) + 1,
        long.MinValue, long.MaxValue, -101, -100, -99, -16, -15, -14, -6, -5, -4, -1,
        0, 1, 4, 5, 6, 14, 15, 16, 99, 100, 101
    ];

    private static JsonElement Expression(string expression) => JsonSerializer.SerializeToElement(
        SqlPlanner.Parse($"SELECT {expression} AS selected FROM t")).GetProperty("columns")[0].GetProperty("expr");

    private static object? NumericMask(JsonElement node, Schema schema) =>
        Kernel.GetMethod("NumericMask", BindingFlags.Static | BindingFlags.NonPublic)!
            .Invoke(null, [node, schema, null]);

    private static Func<RecordBatch, int, bool?> Predicate(JsonElement expression, Schema schema)
    {
        object bound = Scalar.GetMethod("Bind", BindingFlags.Static | BindingFlags.NonPublic)!
            .Invoke(null, [expression, schema])!;
        return (Func<RecordBatch, int, bool?>)Scalar.GetMethod("CompilePredicate", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(bound, null)!;
    }

    private static Func<RecordBatch, int[], CancellationToken, int> Selection(JsonElement expression, Schema schema, bool enabled)
    {
        var bound = (Delegate)Kernel.GetMethod("Bind", BindingFlags.Static | BindingFlags.NonPublic)!
            .Invoke(null, [expression, schema, enabled])!;
        return bound.Method.CreateDelegate<Func<RecordBatch, int[], CancellationToken, int>>(bound.Target);
    }

    private static int[] Select(RecordBatch input, JsonElement expression, bool enabled, out QueryMetrics metrics)
    {
        var select = Selection(expression, input.Schema, enabled);
        var selection = new int[input.Length];
        int count = 0;
        QueryMetrics? completed = null;
        var relation = new Relation(input.Schema, Read);
        foreach (var output in Execute(relation, new() { BatchPredicates = enabled }, default, m => completed = m))
            output.Dispose();
        metrics = completed!;
        return selection[..count];

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            count = select(input, selection, token);
            yield break;
        }
    }

    private static Decimal128Array Decimals(Decimal128Type type, int length, Func<int, Int128> coefficient,
        Func<int, bool>? present = null)
    {
        var values = new byte[length * 16];
        var validity = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int i = 0; i < length; i++)
        {
            bool valid = present?.Invoke(i) ?? true;
            BinaryPrimitives.WriteInt128LittleEndian(values.AsSpan(i * 16, 16), valid ? coefficient(i) : Int128.MaxValue);
            validity.Append(valid);
            if (!valid) nulls++;
        }
        return new(new ArrayData(type, length, nulls, 0, [validity.Build(), new ArrowBuffer(values)]));
    }

    private static Date32Array Dates(int length, Func<int, int> day, Func<int, bool>? present = null)
    {
        var values = new byte[length * 4];
        var validity = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int i = 0; i < length; i++)
        {
            bool valid = present?.Invoke(i) ?? true;
            BinaryPrimitives.WriteInt32LittleEndian(values.AsSpan(i * 4, 4), valid ? day(i) : int.MaxValue);
            validity.Append(valid);
            if (!valid) nulls++;
        }
        return new(new ArrayData(Date32Type.Default, length, nulls, 0, [validity.Build(), new ArrowBuffer(values)]));
    }

    private static void MatchesScalar(RecordBatch input, JsonElement expression, bool supported = true)
    {
        var scalar = Predicate(expression, input.Schema);
        int[] expected = Enumerable.Range(0, input.Length).Where(i => scalar(input, i) == true).ToArray();
        Assert.Equal(expected, Select(input, expression, true, out var fastMetrics));
        Assert.Equal(expected, Select(input, expression, false, out var scalarMetrics));
        Assert.Equal(supported ? input.Length : 0, fastMetrics.BatchPredicateRows);
        Assert.Equal(0, scalarMetrics.BatchPredicateRows);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(63)]
    [InlineData(64)]
    [InlineData(65)]
    [InlineData(197)]
    public void IntegerColumnMasksRespectIndependentSlicesAndNulls(int length)
    {
        var narrow = new Int32Array.Builder();
        var wide = new Int64Array.Builder();
        for (int i = 0; i < length + 11; i++)
        {
            if (i % 7 == 0) narrow.AppendNull();
            else narrow.Append(i % 3 == 0 ? int.MinValue : int.MaxValue);
            if (i % 11 == 0) wide.AppendNull();
            else wide.Append(i % 5 == 0 ? long.MaxValue : long.MinValue);
        }
        using var a = narrow.Build();
        using var b = wide.Build();
        var schema = new Schema([new Field("a", Int32Type.Default, true), new Field("b", Int32Type.Default, true),
            new Field("c", Int64Type.Default, true), new Field("d", Int64Type.Default, true)], null);
        using var input = new RecordBatch(schema, [a.Slice(1, length), a.Slice(8, length),
            b.Slice(3, length), b.Slice(9, length)], length);
        foreach (string op in new[] { "=", "!=", "<", "<=", ">", ">=" })
        {
            MatchesScalar(input, Expression($"a {op} b"));
            MatchesScalar(input, Expression($"NOT (c {op} d)"));
        }
        MatchesScalar(input, Expression("a < c"), supported: false);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(16)]
    [InlineData(17)]
    [InlineData(64)]
    public void DecimalConjunctionPreservesUnknownAndFalseAcrossSparseAndDenseWords(int kept)
    {
        const int length = 197;
        var type = new Decimal128Type(38, 2);
        var schema = new Schema([new Field("day", Date32Type.Default, true),
            new Field("d", type, true)], null);
        // The first word straddles the sparse threshold. The next two
        // include unknown on either side and independent bitmap offsets.
        using var days = Dates(length + 3, i => ((i - 3) & 63) < kept ? 1 : -1,
            i => i < 67 || i % 11 != 0);
        using var amounts = Decimals(type, length + 9, i => Coefficients[i % Coefficients.Length],
            i => i < 73 || i % 5 != 0);
        using var input = new RecordBatch(schema, [days.Slice(3, length), amounts.Slice(9, length)], length);
        const string gate = "day >= DATE '1970-01-01'";
        foreach (string predicate in new[] { "d < -0.015BD", "d <= 0", "0.05BD >= d", "d > 1",
            "d = 0.015BD", "d != 0.015BD", "d >= -0.05BD AND d <= 0.07BD",
            "d <= 0.07BD AND d >= -0.05BD", "d >= 0.05BD AND d <= 0.05BD",
            "d >= 0.07BD AND d <= 0.05BD", "d >= 0.015BD AND d <= 0.07BD",
            "d >= -999999999999999999999999999999999999.99BD AND d <= 999999999999999999999999999999999999.99BD",
            "d < 99999999999999999999999999999999999999BD" })
        {
            MatchesScalar(input, Expression($"{gate} AND {predicate}"));
            MatchesScalar(input, Expression($"NOT ({gate} AND {predicate})"));
        }
    }

    [Theory]
    [InlineData(0, 0, false)]
    [InlineData(2, 1, true)]
    [InlineData(20, 7, true)]
    [InlineData(38, 17, true)]
    public void DecimalMasksMatchScalarAcrossScalesSignsWordBoundariesAndSlices(int scale, int offset, bool nullable)
    {
        const int length = 197;
        var type = new Decimal128Type(38, scale);
        var schema = new Schema([new Field("d", type, false), new Field("day", Date32Type.Default, false)], null);
        using var decimals = Decimals(type, length + offset, i => Coefficients[i % Coefficients.Length], i => !nullable || i % 7 != 0);
        using var dates = Dates(length + offset, i => i - 100, i => !nullable || i % 11 != 0);
        using var input = new RecordBatch(schema, [decimals.Slice(offset, length), dates.Slice(offset, length)], length);
        string[] literals = ["0", "1", "-1", "9223372036854775807", "-9223372036854775808", "0.05BD", "-0.015BD",
            "99999999999999999999999999999999999999BD", "-99999999999999999999999999999999999999BD",
            "0.00000000000000000000000000000000000001BD"];
        foreach (string op in new[] { "=", "!=", "<", "<=", ">", ">=" })
        foreach (string literal in literals)
        foreach (string expression in new[] { $"d {op} {literal}", $"{literal} {op} d" })
        {
            var node = Expression(expression);
            Assert.NotNull(NumericMask(node, schema));
            MatchesScalar(input, node);
        }
        foreach (string expression in new[] {
            "NOT (d < -0.015BD)", "NOT (d = 0.015BD)",
            "NOT (d < 0.05BD AND day >= DATE '1970-01-01')",
            "NOT (d >= -0.015BD OR day < DATE '1970-01-01')" })
            MatchesScalar(input, Expression(expression));
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(7, 63)]
    [InlineData(17, 64)]
    [InlineData(3, 65)]
    [InlineData(1, 129)]
    public void DateMasksMatchScalarAtSignedLimitsAndPartialValidityWords(int offset, int length)
    {
        int[] values = [int.MinValue, int.MaxValue, -1, 0, 1, -100, 100];
        var schema = new Schema([new Field("day", Date32Type.Default, false)], null);
        using var dates = Dates(offset + length, i => values[i % values.Length], i => i % 5 != 0);
        using var input = new RecordBatch(schema, [dates.Slice(offset, length)], length);
        foreach (int boundary in values)
        foreach (string op in new[] { "eq", "ne", "lt", "le", "gt", "ge" })
        foreach (bool reverse in new[] { false, true })
        {
            object column = new { col = "day" };
            object literal = new { lit = new { type = "date32", days = boundary } };
            var expression = JsonSerializer.SerializeToElement(new { op, left = reverse ? literal : column, right = reverse ? column : literal });
            MatchesScalar(input, expression);
        }
    }

    [Theory]
    [InlineData(0, 0, 0, false)]
    [InlineData(1, 7, 1, true)]
    [InlineData(7, 17, 7, true)]
    [InlineData(17, 3, 63, true)]
    [InlineData(3, 1, 64, false)]
    [InlineData(1, 9, 65, true)]
    [InlineData(19, 5, 197, true)]
    public void DateColumnMasksMatchScalarAcrossIndependentSlicesAndNulls(int leftOffset, int rightOffset, int length, bool nullable)
    {
        int[] values = [int.MinValue, int.MaxValue, -1, 0, 1, -100, 100];
        var schema = new Schema([new Field("a", Date32Type.Default, true), new Field("b", Date32Type.Default, true)], null);
        using var left = Dates(leftOffset + length, i => values[i % values.Length], i => !nullable || i % 5 != 0);
        using var right = Dates(rightOffset + length, i => values[i / 3 % values.Length], i => !nullable || i % 11 != 0);
        using var input = new RecordBatch(schema, [left.Slice(leftOffset, length), right.Slice(rightOffset, length)], length);
        foreach (string op in new[] { "=", "!=", "<", "<=", ">", ">=" })
        foreach (string predicate in new[] { $"a {op} b", $"b {op} a", $"a {op} a" })
        {
            var node = Expression(predicate);
            Assert.NotNull(NumericMask(node, schema));
            MatchesScalar(input, node);
            MatchesScalar(input, Expression($"NOT ({predicate})"));
        }
        foreach (string predicate in new[] { "a < b AND b <= a", "a < b OR b <= a", "NOT (a = b OR a > b)" })
            MatchesScalar(input, Expression(predicate));
    }

    [Theory]
    [InlineData(0, 0, false)]
    [InlineData(1, 1, true)]
    [InlineData(7, 63, true)]
    [InlineData(17, 64, false)]
    [InlineData(3, 65, true)]
    [InlineData(1, 197, true)]
    public void FusedDateRangesPreserveExclusiveLimitsAndSqlTruth(int offset, int length, bool nullable)
    {
        int[] values = [int.MinValue, int.MinValue + 1, -100, -1, 0, 1, 100, int.MaxValue - 1, int.MaxValue];
        var schema = new Schema([new Field("day", Date32Type.Default, true)], null);
        using var dates = Dates(offset + length, i => values[i % values.Length], i => !nullable || i % 5 != 0);
        using var input = new RecordBatch(schema, [dates.Slice(offset, length)], length);
        foreach ((int lower, int upper) in new[] { (int.MinValue, int.MaxValue), (-1, 1), (0, 0), (1, -1),
            (int.MaxValue, int.MaxValue), (int.MinValue, int.MinValue) })
        foreach (bool lowerInclusive in new[] { false, true })
        foreach (bool upperInclusive in new[] { false, true })
        foreach (bool reverse in new[] { false, true })
        {
            object column = new { col = "day" };
            object low = new { lit = new { type = "date32", days = lower } };
            object high = new { lit = new { type = "date32", days = upper } };
            object lowComparison = new { op = reverse ? lowerInclusive ? "le" : "lt" : lowerInclusive ? "ge" : "gt",
                left = reverse ? low : column, right = reverse ? column : low };
            object highComparison = new { op = reverse ? upperInclusive ? "ge" : "gt" : upperInclusive ? "le" : "lt",
                left = reverse ? high : column, right = reverse ? column : high };
            var node = JsonSerializer.SerializeToElement(new { op = "and", left = reverse ? highComparison : lowComparison,
                right = reverse ? lowComparison : highComparison });
            Assert.NotNull(Kernel.GetMethod("NumericRangeMask", BindingFlags.Static | BindingFlags.NonPublic)!.Invoke(null, [node, schema]));
            MatchesScalar(input, node);
            MatchesScalar(input, JsonSerializer.SerializeToElement(new { op = "not", arg = node }));
        }
    }

    [Fact]
    public void Q12AndQ21DateShapesUseMasksAndMatchIndependentSelections()
    {
        const int length = 2081;
        var schema = new Schema([new Field("l_shipdate", Date32Type.Default, true),
            new Field("l_commitdate", Date32Type.Default, true), new Field("l_receiptdate", Date32Type.Default, true)], null);
        int first = new DateOnly(1994, 1, 1).DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;
        using var input = new RecordBatch(schema, [Dates(length, i => first + i % 700 - 100, i => i % 11 != 0),
            Dates(length, i => first + i % 700 - 100 + i % 5 - 2, i => i % 13 != 0),
            Dates(length, i => first + i % 700 - 100 + i % 7 - 2, i => i % 17 != 0)], length);
        string[] predicates = [
            "l_commitdate < l_receiptdate AND l_shipdate < l_commitdate AND l_receiptdate >= DATE '1994-01-01' " +
                "AND l_receiptdate < DATE '1995-01-01'",
            "l_receiptdate > l_commitdate"
        ];
        for (int query = 0; query < predicates.Length; query++)
        {
            int[] expected = Enumerable.Range(0, length).Where(i =>
            {
                int ship = i % 700 - 100, commit = ship + i % 5 - 2, receipt = ship + i % 7 - 2;
                return i % 13 != 0 && i % 17 != 0 && receipt > commit &&
                    (query == 1 || i % 11 != 0 && ship < commit && receipt is >= 0 and < 365);
            }).ToArray();
            var node = Expression(predicates[query]);
            Assert.Equal(expected, Select(input, node, true, out var metrics));
            Assert.Equal(length, metrics.BatchPredicateRows);
            MatchesScalar(input, node);
        }
    }

    [Fact]
    public void AllNullChunksAndUnsupportedArithmeticRetainSqlTruthAndShortCircuiting()
    {
        var type = new Decimal128Type(38, 2);
        var schema = new Schema([new Field("d", type, true), new Field("day", Date32Type.Default, true)], null);
        using var decimals = Decimals(type, 131, _ => Int128.MaxValue, _ => false);
        using var dates = Dates(131, _ => int.MinValue, _ => false);
        using var input = new RecordBatch(schema, [decimals.Slice(3, 128), dates.Slice(3, 128)], 128);
        foreach (string expression in new[] { "d = 0.05BD", "NOT (d != 0.015BD)", "d < 9223372036854775807",
            "NOT (day < DATE '1970-01-01')", "NOT (d < 0.05BD OR day >= DATE '1970-01-01')", "day = day",
            "NOT (day < day)", "NOT (day >= DATE '1970-01-01' AND day < DATE '1971-01-01')" })
            MatchesScalar(input, Expression(expression));
        // Casts and arithmetic are kept on the scalar path, where evaluation may throw.
        foreach (string expression in new[] { "d + 1 > 0.05BD", "day = CAST(day AS DATE)", "d > CAST(1 AS DECIMAL(3,2))" })
        {
            var node = Expression(expression);
            Assert.Null(NumericMask(node, schema));
            MatchesScalar(input, node, supported: false);
        }
    }

    [Fact]
    public void ActualQ6AndQ15DateRangesUseMasksAndMatchIndependentRevenue()
    {
        const int length = 2081;
        var type = new Decimal128Type(15, 2);
        int epoch = DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;
        int first = new DateOnly(1994, 1, 1).DayNumber - epoch;
        var schema = new Schema([new Field("l_shipdate", Date32Type.Default, false), new Field("l_discount", type, false),
            new Field("l_quantity", type, false), new Field("l_extendedprice", type, false)], null);
        using var input = new RecordBatch(schema, [Dates(length, i => first - 100 + i % 700), Decimals(type, length, i => i % 11),
            Decimals(type, length, i => (i % 50 + 1) * 100), Decimals(type, length, i => 10000 + i)], length);
        string path = Path.GetTempFileName();
        try
        {
            using (var writer = new ArrowStreamWriter(File.Create(path), schema))
            {
                writer.WriteStart(); writer.WriteRecordBatch(input); writer.WriteEnd();
            }
            string[] queries = [
                "SELECT SUM(l_extendedprice * l_discount) AS revenue FROM lineitem WHERE l_shipdate >= DATE '1994-01-01' " +
                "AND l_shipdate < DATE '1995-01-01' AND l_discount >= 0.05BD AND l_discount <= 0.07BD AND l_quantity < 24",
                "SELECT SUM(l_extendedprice * l_discount) AS revenue FROM lineitem WHERE l_shipdate >= DATE '1994-01-01' " +
                "AND l_shipdate < DATE '1994-04-01'"
            ];
            for (int query = 0; query < queries.Length; query++)
            {
                decimal expected = 0;
                for (int i = 0; i < length; i++)
                {
                    int day = i % 700 - 100;
                    bool selected = query == 0 ? day is >= 0 and < 365 && i % 11 is >= 5 and <= 7 && i % 50 + 1 < 24
                        : day is >= 0 and < 90;
                    if (selected) expected += (10000 + i) / 100m * (i % 11) / 100m;
                }
                foreach (bool enabled in new[] { false, true })
                {
                    QueryMetrics? metrics = null;
                    var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(queries[query]));
                    var relation = QueryEngine.Bind(plan, new Dictionary<string, string> { ["lineitem"] = path },
                        new(BatchSize: 79) { BatchPredicates = enabled }, m => metrics = m);
                    using var result = Assert.Single(relation.Read(default));
                    Assert.Equal(expected, ((Decimal128Array)result.Column(0)).GetValue(0));
                    Assert.Equal(enabled ? length : 0, metrics!.BatchPredicateRows);
                }
            }
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public void CheckedDecimalSubtreesKeepRowShortCircuiting()
    {
        var type = new Decimal128Type(38, 0);
        var schema = new Schema([new Field("d", type, false)], null);
        using var input = new RecordBatch(schema, [Decimals(type, 65, _ => 2)], 65);
        const string overflowing = "d * 99999999999999999999999999999999999999BD > 0BD";
        MatchesScalar(input, Expression($"d < 0BD AND ({overflowing})"), supported: false);
        MatchesScalar(input, Expression($"d >= 0BD OR ({overflowing})"), supported: false);
        MatchesScalar(input, Expression($"d < 0BD AND ({overflowing}) AND d >= 1BD AND d <= 3BD"), supported: false);
        foreach (bool enabled in new[] { false, true })
        {
            var expression = Expression($"d >= 0BD AND ({overflowing})");
            Assert.Throws<OverflowException>(() => Select(input, expression, enabled, out _));
            var emptyRange = Expression($"({overflowing}) AND d >= 3BD AND d <= 1BD");
            Assert.Throws<OverflowException>(() => Select(input, emptyRange, enabled, out _));
        }
    }
}
