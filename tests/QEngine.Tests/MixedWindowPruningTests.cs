using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed partial class RepeatedFieldPruningTests
{
    public static IEnumerable<object[]> MixedPositionCases() =>
        from source in new[] { "parquet", "snapshot", "iceberg" }
        from map in new[] { false, true }
        from aliases in new[] { false, true }
        from readers in new[] { 1, 4 }
        select new object[] { source, map, aliases, readers };

    [Theory]
    [MemberData(nameof(MixedPositionCases))]
    public async Task MixedPositionWindowsPruneGeneratedValuesAndKeepSourceNameCollisions(
        string source, bool map, bool aliases, int readers)
    {
        string position = aliases ? "position" : "pos", value = aliases ? "entry" : map ? "value" : "col";
        var schema = new Schema([new Field("id", Int32Type.Default, false),
            new Field(position, Int32Type.Default, false), new Field("items", map ? Lookup : Items, true)], null);
        object?[] Entries(params object?[] values) => map ? values.Select((item, index) =>
            (object?)new object?[] { "k" + index, item }).ToArray() : values;
        var (scan, sources) = await Source(source, schema, [[0, 100, null], [1, 101, System.Array.Empty<object?>()],
            [2, 102, Entries(null, new object?[] { 7L, "seven" })],
            [3, 103, Entries(new object?[] { 9L, "nine" }, new object?[] { null, "null" })]]);
        var generator = new JsonObject { ["op"] = "posexplode_outer", ["arg"] = Col("items") };
        if (aliases) generator["aliases"] = map ? new JsonArray(position, "mapKey", value) : new JsonArray(position, value);
        var mixed = WindowProject(scan, Named("source", Col(position)), Named("ignored", generator),
            Named("rank", Window("row_number", position, false, "id")));
        var plan = WindowProject(mixed, Named("value", Field(Col(value), "a.b")), Named("source", Col("source")),
            Named("position", Col(position)), Named("rank", Col("rank")));
        QueryMetrics? metrics = null;
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = readers }, done => metrics = done);
        var result = Read(relation);
        Assert.Equal(new object?[] { null, null, null, 7L, 9L, null }, result.Select(row => row[0]));
        Assert.Equal(new object?[] { 100, 101, 102, 102, 103, 103 }, result.Select(row => row[1]));
        Assert.Equal(new object?[] { null, null, 0, 1, 0, 1 }, result.Select(row => row[2]));
        Assert.Equal(new object?[] { 1, 1, 1, 2, 1, 2 }, result.Select(row => row[3]));
        Assert.True(relation.Schema[0].IsNullable);
        Assert.True(relation.Schema[2].IsNullable);
        Assert.False(relation.Schema[1].IsNullable);
        Assert.Equal(2 * (map ? 4 : 3), metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);

        // A whole consumer overrides the generated leaf request.
        plan["columns"]!.AsArray().Add(Named("whole", Col(value)));
        result = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = readers }, done => metrics = done));
        Assert.Equal(new object?[] { 7L, "seven" }, Assert.IsType<object?[]>(result[3][4]));
        Assert.Equal(2 * (map ? 5 : 4), metrics!.ParquetColumnChunksRead);
    }

    public static IEnumerable<object[]> MixedInlineCases() =>
        from source in new[] { "parquet", "snapshot", "iceberg" }
        from aliases in new[] { false, true }
        from outer in new[] { false, true }
        from readers in new[] { 1, 4 }
        select new object[] { source, aliases, outer, readers };

    [Theory]
    [MemberData(nameof(MixedInlineCases))]
    public async Task MixedInlineWindowsPruneWithoutAccessorsAndRemapGeneratedOrderNames(
        string source, bool aliases, bool outer, int readers)
    {
        string quantity = aliases ? "unused" : "a.b";
        var schema = new Schema([new Field("id", Int32Type.Default, false),
            new Field(quantity, Int64Type.Default, false), new Field("items", Items, true)], null);
        var (scan, sources) = await Source(source, schema, [[0, 100L, null], [1, 101L, System.Array.Empty<object?>()],
            [2, 102L, new object?[] { null, new object?[] { 7L, "seven" }, new object?[] { 3L, "three" } }]]);
        var renamed = WindowProject(scan, Named("id", Col("id")), Named(quantity, Col(quantity)), Named("values", Col("items")));
        var generator = new JsonObject { ["op"] = outer ? "inline_outer" : "inline", ["arg"] = Col("values") };
        if (aliases) generator["aliases"] = new JsonArray(quantity, "a.b");
        var mixed = WindowProject(renamed, Named("id", Col("id")), Named("source", Col(quantity)), Named("ignored", generator),
            Named("rank", Window("row_number", quantity, false, "id")));
        var plan = WindowProject(mixed, Named("id", Col("id")), Named("source", Col("source")),
            Named("rank", Col("rank")), Named("qty", Col(quantity)));
        QueryMetrics? metrics = null;
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = readers }, done => metrics = done);
        var result = Read(relation);
        Assert.Equal(outer ? new object?[] { 0, 1, 2, 2, 2 } : new object?[] { 2, 2, 2 }, result.Select(row => row[0]));
        Assert.Equal(outer ? new object?[] { 100L, 101L, 102L, 102L, 102L } : new object?[] { 102L, 102L, 102L },
            result.Select(row => row[1]));
        Assert.Equal(outer ? new object?[] { 1, 1, 1, 2, 3 } : new object?[] { 1, 2, 3 }, result.Select(row => row[2]));
        Assert.Equal(outer ? new object?[] { null, null, 3L, 7L, null } : new object?[] { 3L, 7L, null }, result.Select(row => row[3]));
        Assert.Equal(6, metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("snapshot")]
    [InlineData("iceberg")]
    public async Task MixedWindowsKeepUnusedSortsFiltersAndThrowingComputations(string source)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("items", Items, true),
            new Field("measure", Int64Type.Default, false)], null);
        var (scan, sources) = await Source(source, schema,
            [[0, new object?[] { new object?[] { 7L, "bad-number" }, new object?[] { 3L, "three" } }, 2L],
                [1, new object?[] { new object?[] { 9L, "nine" } }, 4L],
                [2, new object?[] { new object?[] { 11L, "eleven" } }, 8L]]);
        var before = new JsonObject { ["op"] = "filter", ["input"] = scan,
            ["predicate"] = new JsonObject { ["op"] = "ge", ["left"] = Col("id"), ["right"] = new JsonObject { ["lit"] = 1 } } };
        var lag = Window("lag", "pos", false, "id");
        lag["window"]!["column"] = "measure";
        var sum = Window("sum", "pos", false, "id");
        sum["window"]!["column"] = "measure";
        sum["window"]!["frame"] = new JsonObject { ["unit"] = "rows", ["start"] = long.MinValue, ["end"] = 0L };
        var mixed = WindowProject(before, Named("ignored", new JsonObject { ["op"] = "posexplode", ["arg"] = Col("items") }),
            Named("rank", Window("row_number", "id", true)), Named("lag", lag), Named("sum", sum));
        var after = new JsonObject { ["op"] = "filter", ["input"] = mixed,
            ["predicate"] = new JsonObject { ["op"] = "eq", ["left"] = Col("rank"), ["right"] = new JsonObject { ["lit"] = 1 } } };
        var plan = WindowProject(after, Named("value", Field(Col("col"), "a.b")), Named("previous", Col("lag")), Named("sum", Col("sum")));
        var result = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new EngineOptions(BatchSize: 1)));
        Assert.Equal(11L, Assert.Single(result)[0]);
        Assert.Null(result[0][1]);
        Assert.Equal(8L, result[0][2]);

        // The unused source cast runs after the mixed windows and before the
        // post-window filter can suppress its row.
        mixed["columns"]!.AsArray().Add(Named("throwing", new JsonObject { ["op"] = "cast",
            ["arg"] = Field(new JsonObject { ["op"] = "get", ["arg"] = Col("items"), ["key"] = new JsonObject { ["lit"] = 0 } }, "unused"),
            ["type"] = "long" }));
        Assert.Throws<FormatException>(() => Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new EngineOptions(BatchSize: 1))));
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("snapshot")]
    [InlineData("iceberg")]
    public async Task MixedWindowPruningValidatesDiscardedAliasesAndOriginalScopes(string source)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("items", Items, true)], null);
        var (scan, sources) = await Source(source, schema, [[0, new object?[] { new object?[] { 7L, "seven" } }]]);
        var mixed = WindowProject(scan, Named("ignored", new JsonObject { ["op"] = "inline", ["arg"] = Col("items") }),
            Named("rank", Window("rank", "a.b")));
        var plan = WindowProject(mixed, Named("qty", Col("a.b")), Named("rank", Col("rank")));
        var columns = mixed["columns"]!.AsArray();
        foreach (var invalid in new[] { Named("unused-column", Col("missing")), Named("a.b", Col("id")),
                     Named("unused-column", Field(Col("items"), "missing")), Named("bad-window", Window("rank", "missing")),
                     Named("bad-source", Col("a.b")) })
        {
            columns.Add(invalid);
            Assert.Throws<ArgumentException>(() => QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new()));
            columns.RemoveAt(columns.Count - 1);
        }
    }
}
