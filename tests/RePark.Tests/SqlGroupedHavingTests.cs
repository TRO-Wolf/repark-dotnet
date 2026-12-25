using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class SqlGroupedHavingTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-having-");
    private string PathName => Path.Combine(root.FullName, "input.arrows");

    public SqlGroupedHavingTests()
    {
        var schema = new Schema([new Field("k", StringType.Default, true), new Field("v", Int32Type.Default, true)], null);
        using var batch = new RecordBatch(schema, [
            new StringArray.Builder().Append("a").Append("b").Append("a").AppendNull().Append("b")
                .Append("c").Append("a").AppendNull().Append("c").Build(),
            new Int32Array.Builder().Append(1).Append(2).AppendNull().Append(3).Append(2)
                .Append(-1).Append(1).Append(4).AppendNull().Build()], 9);
        using var writer = new ArrowStreamWriter(File.Create(PathName), schema);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private Relation Bind(string sql, bool spill, Action<QueryMetrics>? completed = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = PathName },
            new(BatchSize: 2, MaxStateRows: spill ? 3 : 100, MaxMemoryBytes: 128 * 1024,
                SpillDirectory: spill ? Path.Combine(root.FullName, "spill") : null)
            { AdaptiveAggregation = false, PartialAggregation = false }, completed);

    private static string[] Snapshot(Relation query)
    {
        var rows = new List<string>();
        foreach (var batch in query.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    rows.Add(string.Join("|", batch.Arrays.Select(array => array switch
                    {
                        StringArray text => text.GetString(row) ?? "null",
                        Int32Array ints => ints.GetValue(row)?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "null",
                        Int64Array longs => longs.GetValue(row)?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "null",
                        DoubleArray doubles => doubles.GetValue(row)?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "null",
                        _ => throw new InvalidOperationException(array.Data.DataType.Name)
                    })));
        return rows.ToArray();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void HavingResolvesGroupingNamesAndSelectAliasesBeforeFinalProjection(bool spill)
    {
        const string sql = """
            SELECT k AS category,SUM(v) AS total,COUNT(*) AS n FROM t GROUP BY k
            HAVING total >= 2 AND n BETWEEN 2 AND 3 AND (k IS NULL OR category <> 'c')
            ORDER BY category
            """;
        QueryMetrics? metrics = null;
        var query = Bind(sql, spill, m => metrics = m);
        Assert.Equal(new[] { "category", "total", "n" }, query.Schema.FieldsList.Select(field => field.Name));
        Assert.Equal(new[] { "null|7|2", "a|2|3", "b|4|2" }, Snapshot(query));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void NonProjectedAggregatesFilterGroupsWithoutLeakingHiddenFields(bool spill)
    {
        var query = Bind("SELECT k AS category FROM t GROUP BY k HAVING SUM(v) > 2 AND MAX(v) > 1 ORDER BY category", spill);
        Assert.Equal("category", Assert.Single(query.Schema.FieldsList).Name);
        Assert.Equal(new[] { "null", "b" }, Snapshot(query));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AggregateExpressionsComposeWithScalarFunctionsAndArithmetic(bool spill)
    {
        var query = Bind("""
            SELECT k,SUM(v) + COUNT(v) AS adjusted,COALESCE(AVG(v),0.0) AS mean FROM t GROUP BY k
            HAVING SUM(v) + 1 > 2 ORDER BY k
            """, spill);
        Assert.Equal(new[] { "null|9|3.5", "a|4|1", "b|6|2" }, Snapshot(query));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void GlobalHavingSupportsHiddenMetricsConstantsAndEmptyInputs(bool spill)
    {
        Assert.Equal(new[] { "9" }, Snapshot(Bind("SELECT COUNT(*) AS n FROM t HAVING SUM(v) > 10 AND n = 9", spill)));
        Assert.Empty(Snapshot(Bind("SELECT COUNT(*) AS n FROM t HAVING SUM(v) > 100", spill)));
        Assert.Equal(new[] { "1" }, Snapshot(Bind("SELECT 1 AS one FROM t HAVING COUNT(*) > 0", spill)));
        Assert.Equal(new[] { "0" }, Snapshot(Bind("SELECT COUNT(*) FROM t WHERE v > 100 HAVING COUNT(*) = 0", spill)));
        Assert.Empty(Snapshot(Bind("SELECT COUNT(*) FROM t WHERE v > 100 HAVING SUM(v) > 0", spill)));
        Assert.Empty(Snapshot(Bind("SELECT k FROM t WHERE v > 100 GROUP BY k HAVING COUNT(*) > 0", spill)));
    }

    [Fact]
    public void GroupNamesTakePrecedenceOverCollidingAliases()
    {
        var query = Bind("SELECT k AS renamed,COUNT(*) AS k FROM t GROUP BY k HAVING k = 'a'", false);
        Assert.Equal(new[] { "a|3" }, Snapshot(query));
    }

    [Fact]
    public void DerivedQueriesUnionsAndDistinctKeepHavingInsideEachSelectTerm()
    {
        Assert.Equal(new[] { "b" }, Snapshot(Bind("""
            SELECT category FROM (SELECT k AS category,COUNT(*) AS n FROM t GROUP BY k HAVING n > 1) AS grouped
            WHERE category = 'b'
            """, false)));
        Assert.Equal(new[] { "a", "b" }, Snapshot(Bind("""
            SELECT DISTINCT k FROM t GROUP BY k HAVING k = 'a'
            UNION ALL SELECT k FROM t GROUP BY k HAVING k = 'b' ORDER BY k
            """, false)));
    }

    [Fact]
    public void VisibleMetricsStayDistinctWhileHavingReusesDefinitionsAndOutputNames()
    {
        var plan = SqlPlanner.Parse("SELECT k,SUM(v),SUM(v) AS again FROM t GROUP BY k HAVING SUM(v) > 0");
        var aggregate = FindAggregate(plan);
        Assert.Equal(2, aggregate["metrics"]!.AsArray().Count);
        var query = Bind("SELECT k,SUM(v),COUNT(*) FROM t GROUP BY k HAVING SUM(v) > 0 ORDER BY k", false);
        Assert.Equal(new[] { "k", "sum(v)", "count(*)" }, query.Schema.FieldsList.Select(field => field.Name));
        Assert.Equal(new[] { "null|7|2", "a|2|3", "b|4|2" }, Snapshot(query));
    }

    [Theory]
    [InlineData("SELECT k,COUNT(DISTINCT v) AS n FROM t GROUP BY k HAVING COUNT(DISTINCT v) > 0", "v")]
    [InlineData("SELECT COUNT(DISTINCT `odd name`) FROM t", "odd name")]
    public void CountDistinctLowersOneNamedColumnToTheNativeMetric(string sql, string column)
    {
        var plan = SqlPlanner.Parse(sql);
        var metric = Assert.Single(FindAggregate(plan)["metrics"]!.AsArray())!.AsObject();
        Assert.Equal("count_distinct", metric["fn"]!.GetValue<string>());
        Assert.Equal(column, metric["column"]!.GetValue<string>());
        Assert.False(metric.ContainsKey("expr"));
        Assert.DoesNotContain("aggregateName", plan.ToJsonString());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CountDistinctExecutesWithHavingMixedMetricsAndEmptyInputs(bool spill)
    {
        var query = Bind("""
            SELECT k,COUNT(DISTINCT v) AS n,COUNT(*) AS rows FROM t GROUP BY k
            HAVING COUNT(DISTINCT v) >= 1 ORDER BY k
            """, spill);
        Assert.Equal(new[] { "null|2|2", "a|1|3", "b|1|2", "c|1|2" }, Snapshot(query));
        Assert.Equal(new[] { "0" }, Snapshot(Bind(
            "SELECT COUNT(DISTINCT v) AS n FROM t WHERE v > 100 HAVING n = 0", spill)));
    }

    [Fact]
    public void InternalMetricNamesDoNotCollideWithProjectedAliases()
    {
        var plan = SqlPlanner.Parse("SELECT k AS __metric_0,SUM(v) AS __metric_1 FROM t GROUP BY k HAVING __metric_1 > 0");
        string name = Assert.Single(FindAggregate(plan)["metrics"]!.AsArray())!["name"]!.GetValue<string>();
        Assert.NotEqual("__metric_0", name);
        Assert.NotEqual("__metric_1", name);
        var query = Bind("SELECT k AS __metric_0,SUM(v) AS __metric_1 FROM t GROUP BY k HAVING __metric_1 > 0 ORDER BY __metric_0", false);
        Assert.Equal(new[] { "__metric_0", "__metric_1" }, query.Schema.FieldsList.Select(field => field.Name));
    }

    [Theory]
    [InlineData("SELECT v,COUNT(*) FROM t GROUP BY k")]
    [InlineData("SELECT k FROM t HAVING k = 'a'")]
    [InlineData("SELECT k FROM t GROUP BY k HAVING v > 0")]
    [InlineData("SELECT COUNT(*) FROM t HAVING __metric_0 > 0")]
    [InlineData("SELECT SUM(v) AS n,COUNT(*) AS n FROM t HAVING n > 0")]
    [InlineData("SELECT SUM(COUNT(v)) FROM t")]
    [InlineData("SELECT COUNT(DISTINCT v + 1) FROM t")]
    [InlineData("SELECT COUNT(DISTINCT v,k) FROM t")]
    [InlineData("SELECT COUNT(DISTINCT *) FROM t")]
    [InlineData("SELECT COUNT(DISTINCT) FROM t")]
    [InlineData("SELECT SUM(DISTINCT v) FROM t")]
    [InlineData("SELECT k FROM t WHERE SUM(v) > 0 GROUP BY k")]
    [InlineData("SELECT * FROM t GROUP BY k HAVING COUNT(*) > 0")]
    [InlineData("SELECT *,COUNT(*) FROM t GROUP BY k")]
    public void InvalidGroupedExpressionsProduceOffsetAwareParserErrors(string sql)
    {
        var error = Assert.Throws<FormatException>(() => SqlPlanner.Parse(sql));
        Assert.Contains("SQL offset", error.Message);
    }

    [Fact]
    public void HavingRetainsExpressionDepthAndTokenLimits()
    {
        string predicate = string.Join(" OR ", Enumerable.Repeat("COUNT(*) > 0", 100));
        Assert.Contains("deeply nested", Assert.Throws<FormatException>(() =>
            SqlPlanner.Parse("SELECT k FROM t GROUP BY k HAVING " + predicate)).Message);
        string huge = string.Join(" OR ", Enumerable.Repeat("COUNT(*) > 0", 700));
        Assert.Contains("4096-token", Assert.Throws<FormatException>(() =>
            SqlPlanner.Parse("SELECT k FROM t GROUP BY k HAVING " + huge)).Message);
    }

    private static JsonObject FindAggregate(JsonObject node)
    {
        while (node["op"]?.GetValue<string>() != "aggregate") node = node["input"]!.AsObject();
        return node;
    }

    public void Dispose() => root.Delete(recursive: true);
}
