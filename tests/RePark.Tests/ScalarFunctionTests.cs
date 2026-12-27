using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class ScalarFunctionTests : IDisposable
{
    private readonly string path = Path.GetTempFileName();

    public ScalarFunctionTests()
    {
        var schema = new Schema([new Field("text", StringType.Default, true)], null);
        using var writer = new ArrowStreamWriter(File.Create(path), schema);
        using var batch = new RecordBatch(schema,
            [new StringArray.Builder().Append("-12.34565").Append("malformed").AppendNull().Build()], 3);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private Relation Bind(string sql, EngineOptions? options = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["input"] = path }, options ?? new());

    [Fact]
    public void CastCoalesceAndConcatPreserveDecimalScaleAndNullability()
    {
        const string sql = """
            SELECT TRY_CAST(text AS DECIMAL(10,4)) AS amount,
                   COALESCE(TRY_CAST(text AS DECIMAL(10,4)), 0.0) AS fallback,
                   CONCAT(text, '-', 9, '-', TRUE) AS label
            FROM input WHERE CONCAT('prefix', 'suffix') = 'prefixsuffix'
            """;
        var bound = QueryEngine.BindPartition(sql, path, new());
        var amount = Assert.IsType<Decimal128Type>(bound.Schema[0].DataType);
        Assert.Equal((10, 4), (amount.Precision, amount.Scale));
        Assert.False(bound.Schema[1].IsNullable);
        Assert.True(bound.Schema[2].IsNullable);
        using var batch = Assert.Single(bound.Read(CancellationToken.None));
        Assert.Equal(-12.3457m, ((Decimal128Array)batch.Column(0)).GetValue(0));
        Assert.True(batch.Column(0).IsNull(1));
        Assert.Equal(0.0m, ((Decimal128Array)batch.Column(1)).GetValue(1));
        Assert.Equal("-12.34565-9-true", ((StringArray)batch.Column(2)).GetString(0));
        Assert.True(batch.Column(2).IsNull(2));
    }

    [Fact]
    public void StrictCastsRaiseAndCoalesceDoesNotEvaluateLaterArguments()
    {
        var strict = Bind("SELECT CAST(text AS DECIMAL(10,4)) AS amount FROM input");
        Assert.Throws<FormatException>(() => strict.Read(CancellationToken.None).ToList());
        var overflow = Bind("SELECT CAST('999999999999999999999' AS BIGINT) AS amount FROM input");
        Assert.Throws<OverflowException>(() => overflow.Read(CancellationToken.None).ToList());
        var lazy = Bind("SELECT COALESCE(24, CAST(text AS INT)) AS amount FROM input");
        using var batch = Assert.Single(lazy.Read(CancellationToken.None));
        Assert.Equal(24, ((Int32Array)batch.Column(0)).GetValue(1));
    }

    [Fact]
    public void StrictDoubleToDecimalReportsSparkNullabilityAndStillRaisesOnOverflow()
    {
        var bound = Bind("SELECT CAST(1.23456D AS DECIMAL(10,4)) AS amount FROM input");
        Assert.True(bound.Schema[0].IsNullable);
        using var batch = Assert.Single(bound.Read(CancellationToken.None));
        Assert.Equal(1.2346m, ((Decimal128Array)batch.Column(0)).GetValue(0));
        var overflow = Bind("SELECT CAST(1000000.0D AS DECIMAL(10,4)) AS amount FROM input");
        Assert.True(overflow.Schema[0].IsNullable);
        Assert.Throws<OverflowException>(() => overflow.Read(CancellationToken.None).ToList());
    }

    [Fact]
    public void TemporalCastsKeepMicrosecondsAndDistinguishInstantsFromWallClock()
    {
        var bound = Bind("""
            SELECT CAST('1970-01-02T01:01:01.123456+01:00' AS TIMESTAMP) AS instant,
                   CAST('1970-01-02T01:01:01.123456+01:00' AS TIMESTAMP_NTZ) AS wall,
                   CAST('1969-12-31T23:59:59.999999' AS TIMESTAMP) AS before_epoch,
                   CAST('1970-01-02' AS DATE) AS day
            FROM input
            """);
        Assert.Equal("UTC", Assert.IsType<TimestampType>(bound.Schema[0].DataType).Timezone);
        Assert.False(Assert.IsType<TimestampType>(bound.Schema[1].DataType).IsTimeZoneAware);
        using var batch = Assert.Single(bound.Read(CancellationToken.None));
        Assert.Equal(86_461_123_456L, ((TimestampArray)batch.Column(0)).GetValue(0));
        Assert.Equal(90_061_123_456L, ((TimestampArray)batch.Column(1)).GetValue(0));
        Assert.Equal(-1L, ((TimestampArray)batch.Column(2)).GetValue(0));
        Assert.Equal(1, ((Date32Array)batch.Column(3)).GetValue(0));
    }

    [Fact]
    public void StringFunctionsCountCodePointsAndTrimOnlySpaces()
    {
        var bound = QueryEngine.BindPartition("""
            SELECT LENGTH('  é😀é  ') AS code_points, LENGTH(NULL) AS missing_count,
                   UPPER('Café𐐨') AS upper_text, LOWER('CAFÉ𐐀') AS lower_text,
                   TRIM('   abc   ') AS trimmed, TRIM(NULL) AS missing_text
            FROM input
            """, path, new());
        Assert.False(bound.Schema[0].IsNullable);
        Assert.True(bound.Schema[1].IsNullable);
        using var batch = Assert.Single(bound.Read(CancellationToken.None));
        Assert.Equal(8, Assert.IsType<Int32Array>(batch.Column(0)).GetValue(0));
        Assert.Null(Assert.IsType<Int32Array>(batch.Column(1)).GetValue(0));
        Assert.Equal("CAFÉ𐐀", Assert.IsType<StringArray>(batch.Column(2)).GetString(0));
        Assert.Equal("café𐐨", Assert.IsType<StringArray>(batch.Column(3)).GetString(0));
        Assert.Equal("\u00a0abc\u00a0", Assert.IsType<StringArray>(batch.Column(4)).GetString(0));
        Assert.Null(Assert.IsType<StringArray>(batch.Column(5)).GetString(0));
    }

    [Fact]
    public void LinuxIcuStringCasingExpandsAndUsesContext()
    {
        if (!OperatingSystem.IsLinux()) return;
        var bound = Bind("SELECT UPPER('straßeﬃı') AS upper_text, LOWER('İΣΟΣ') AS lower_text, UPPER('ß\0İ') AS text_with_nul FROM input");
        using var batch = Assert.Single(bound.Read(CancellationToken.None));
        Assert.Equal("STRASSEFFII", Assert.IsType<StringArray>(batch.Column(0)).GetString(0));
        Assert.Equal("i\u0307σος", Assert.IsType<StringArray>(batch.Column(1)).GetString(0));
        Assert.Equal("SS\0İ", Assert.IsType<StringArray>(batch.Column(2)).GetString(0));
    }

    [Fact]
    public void CalendarFunctionsUseUtcAndPreserveNulls()
    {
        var bound = Bind("""
            SELECT YEAR(TIMESTAMP '2024-01-01T00:15:00+01:00') AS utc_year,
                   MONTH(TIMESTAMP '2024-01-01T00:15:00+01:00') AS utc_month,
                   DAYOFMONTH(DATE '2024-02-29') AS leap_day,
                   DAYOFMONTH(CAST('2024-03-01 00:00:00' AS TIMESTAMP_NTZ)) AS wall_day,
                   YEAR(CAST(NULL AS DATE)) AS missing_year
            FROM input
            """);
        Assert.False(bound.Schema[0].IsNullable);
        Assert.True(bound.Schema[4].IsNullable);
        using var batch = Assert.Single(bound.Read(CancellationToken.None));
        Assert.Equal(2023, Assert.IsType<Int32Array>(batch.Column(0)).GetValue(0));
        Assert.Equal(12, Assert.IsType<Int32Array>(batch.Column(1)).GetValue(0));
        Assert.Equal(29, Assert.IsType<Int32Array>(batch.Column(2)).GetValue(0));
        Assert.Equal(1, Assert.IsType<Int32Array>(batch.Column(3)).GetValue(0));
        Assert.Null(Assert.IsType<Int32Array>(batch.Column(4)).GetValue(0));
    }

    [Theory]
    [InlineData("s")]
    [InlineData("ms")]
    [InlineData("us")]
    [InlineData("ns")]
    public void CalendarFunctionsFloorPreEpochTimestampInEveryUnit(string unit)
    {
        var plan = JsonSerializer.Deserialize<JsonElement>($$"""
            {"op":"project","input":{"op":"scan","name":"input"},"columns":[
                {"name":"day","expr":{"op":"dayofmonth","arg":
                    {"lit":{"type":"timestamp","unit":"{{unit}}","timezone":"UTC","value":-1} } } }
            ]}
            """);
        var bound = QueryEngine.Bind(plan, new Dictionary<string, string> { ["input"] = path }, new());
        using var batch = Assert.Single(bound.Read(CancellationToken.None));
        Assert.Equal(31, Assert.IsType<Int32Array>(batch.Column(0)).GetValue(0));
    }

    [Theory]
    [InlineData("2024-01-31", 1, "2024-02-29", "2024-01-31")]
    [InlineData("2000-02-29", -12, "1999-02-28", "2000-02-29")]
    [InlineData("1900-02-12", -1, "1900-01-12", "1900-02-28")]
    [InlineData("1969-12-31", 4800, "2369-12-31", "1969-12-31")]
    [InlineData("1970-01-01", -4801, "1569-12-01", "1970-01-31")]
    public void DateMathClipsGregorianMonthsAcrossCycleBoundaries(string source, int shift, string target, string end)
    {
        var bound = Bind($"""
            SELECT DATEDIFF(ADD_MONTHS(DATE '{source}', {shift}), DATE '{target}') AS delta,
                   DATEDIFF(LAST_DAY(DATE '{source}'), DATE '{end}') AS last_delta,
                   DATE_ADD(DATE '1969-12-31', 1) AS epoch,
                   DATE_SUB(DATE '1970-01-01', -2) AS after_epoch,
                   ADD_MONTHS(DATE '{source}', NULL) AS missing
            FROM input
            """);
        using var batch = Assert.Single(bound.Read(CancellationToken.None));
        Assert.Equal(0, Assert.IsType<Int32Array>(batch.Column(0)).GetValue(0));
        Assert.Equal(0, Assert.IsType<Int32Array>(batch.Column(1)).GetValue(0));
        Assert.Equal(0, Assert.IsType<Date32Array>(batch.Column(2)).GetValue(0));
        Assert.Equal(2, Assert.IsType<Date32Array>(batch.Column(3)).GetValue(0));
        Assert.Equal(batch.Length, batch.Column(4).NullCount);
    }

    [Fact]
    public void SearchedCaseAndIfUseLazyBranchesAndTreatNullConditionAsFalse()
    {
        var bound = QueryEngine.BindPartition("""
            SELECT CASE WHEN text = 'malformed' THEN 2
                        WHEN text IS NULL THEN 3
                        WHEN text = '-12.34565' THEN CAST('1' AS INT)
                        ELSE CAST('unreachable' AS INT) END AS matched,
                   IF(NULL, CAST('unreachable' AS INT), 4000000000) AS fallback,
                   CASE WHEN text = 'malformed' THEN 'first' WHEN text IS NOT NULL THEN 'second' END AS label
            FROM input
            """, path, new());
        Assert.False(bound.Schema[0].IsNullable);
        Assert.False(bound.Schema[1].IsNullable);
        Assert.True(bound.Schema[2].IsNullable);
        using var batch = Assert.Single(bound.Read(CancellationToken.None));
        Assert.Equal(new int?[] { 1, 2, 3 }, Assert.IsType<Int32Array>(batch.Column(0)).ToArray());
        Assert.Equal(new long?[] { 4_000_000_000, 4_000_000_000, 4_000_000_000 },
            Assert.IsType<Int64Array>(batch.Column(1)).ToArray());
        var labels = Assert.IsType<StringArray>(batch.Column(2));
        Assert.Equal(new string?[] { "second", "first", null }, Enumerable.Range(0, batch.Length).Select(row => labels.GetString(row)));
    }

    [Fact]
    public void IfBindsBothBranchesAndEvaluatesSelectedConditionsEvenForNullOutput()
    {
        var selectedInvalidCast = Bind("SELECT IF(TRUE, CAST('invalid' AS INT), 0) FROM input");
        Assert.Throws<FormatException>(() => selectedInvalidCast.Read(CancellationToken.None).ToList());
        var evaluatedCondition = Bind("SELECT IF(CAST('invalid' AS INT) = 1, NULL, NULL) FROM input");
        Assert.Throws<FormatException>(() => evaluatedCondition.Read(CancellationToken.None).ToList());
        Assert.Throws<ArgumentException>(() => Bind("SELECT IF(TRUE, NULL, unknown) FROM input"));
    }

    [Fact]
    public void PartitionAnalysisRetainsInputsFromAllConditionalBranches()
    {
        var schema = new Schema([
            new Field("unused", StringType.Default, false),
            new Field("flag", BooleanType.Default, true),
            new Field("a", StringType.Default, false),
            new Field("b", StringType.Default, true),
            new Field("condition", StringType.Default, false)
        ], null);
        var analysis = QueryEngine.AnalyzePartition("""
            SELECT CASE WHEN flag THEN UPPER(a) ELSE TRIM(b) END AS label
            FROM input WHERE LENGTH(condition) > 0
            """, schema, new());
        Assert.Equal(new[] { 1, 2, 3, 4 }, analysis.RequiredColumns.Select(column => column.Index));
        Assert.True(analysis.OutputSchema[0].IsNullable);
    }

    [Theory]
    [InlineData("LENGTH(1)", "string or binary operand")]
    [InlineData("YEAR(text)", "date or timestamp operand")]
    [InlineData("IF(1, 2, 3)", "boolean expression")]
    [InlineData("IF(TRUE, 2, 'string')", "Incompatible scalar types")]
    public void ScalarFunctionsRejectIncompatibleArgumentTypes(string expression, string expected)
    {
        var error = Assert.Throws<ArgumentException>(() => Bind($"SELECT {expression} FROM input"));
        Assert.Contains(expected, error.Message);
    }

    [Fact]
    public void CurrentTimestampIsStableAcrossColumnsAndBatchesWithinOneExecution()
    {
        const string sql = "SELECT CURRENT_TIMESTAMP() AS first, CURRENT_TIMESTAMP() AS second FROM input";
        var bound = Bind(sql, new(BatchSize: 1));
        using var rows = bound.Read(CancellationToken.None).GetEnumerator();
        Assert.True(rows.MoveNext());
        using var first = rows.Current;
        var value = ((TimestampArray)first.Column(0)).GetValue(0);
        Assert.NotNull(value);
        Assert.Equal(value, ((TimestampArray)first.Column(1)).GetValue(0));
        Assert.True(rows.MoveNext());
        using var second = rows.Current;
        Assert.Equal(value, ((TimestampArray)second.Column(0)).GetValue(0));
        Assert.Throws<ArgumentException>(() => QueryEngine.BindPartition(sql, path, new()));
    }

    public void Dispose() => File.Delete(path);
}
