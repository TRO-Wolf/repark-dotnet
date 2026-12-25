using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed partial class RepeatedFieldPruningTests
{
    public static IEnumerable<object[]> OrderedLeafCases() =>
        from source in new[] { "parquet", "snapshot", "iceberg" }
        from list in new[] { false, true }
        from readers in new[] { 1, 4 }
        from aliases in new[] { false, true }
        select new object[] { source, list, readers, aliases };

    private static JsonObject Ordered(JsonObject input, params JsonObject[] keys) => new()
    {
        ["op"] = "sort", ["input"] = input, ["keys"] = new JsonArray(keys.Cast<JsonNode?>().ToArray())
    };

    private static JsonObject OrderKey(string column, bool descending = false, bool nullsFirst = false) => new()
    {
        ["column"] = column, ["descending"] = descending, ["nullsFirst"] = nullsFirst
    };

    [Theory]
    [MemberData(nameof(OrderedLeafCases))]
    public async Task OrderedConsumersPruneLeavesAndRetainDroppedKeysStableTiesAndNullPlacement(
        string source, bool list, int readers, bool aliases)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("p", Int32Type.Default, true),
            new Field("o", Int32Type.Default, true), new Field("payload", list ? Items : Item, true)], null);
        object? Payload(object? value, string sibling) => list
            ? new object?[] { new object?[] { value, sibling }, null } : new object?[] { value, sibling };
        var (scan, sources) = await Source(source, schema,
            [[0, 1, 2, Payload(20L, "twenty")], [1, 0, 1, null],
             [2, 1, 1, list ? System.Array.Empty<object?>() : Payload(10L, "ten")],
             [3, 0, 1, list ? new object?[] { null, new object?[] { 11L, "eleven" } } : Payload(11L, "eleven")],
             [4, null, null, Payload(null, "null")], [5, 0, null, Payload(99L, "last")]]);
        var input = aliases ? WindowProject(scan, Named("ordinal", Col("id")), Named("partition", Col("p")),
            Named("ordering", Col("o")), Named("renamed", Col("payload"))) : scan;
        input = Ordered(input, OrderKey(aliases ? "partition" : "p"), OrderKey(aliases ? "ordering" : "o", true, true));
        if (aliases) input = WindowProject(input, Named("id", Col("ordinal")), Named("payload", Col("renamed")));
        JsonObject value = Col("payload");
        if (list) value = new JsonObject { ["op"] = "get", ["arg"] = value, ["key"] = new JsonObject { ["lit"] = 0 } };
        var plan = WindowProject(input, Named("id", Col("id")), Named("value", Field(value, "a.b")));
        QueryMetrics? metrics = null;
        var options = new EngineOptions(BatchSize: 1) { ParquetParallelism = readers };
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, options, done => metrics = done);
        var result = Read(relation);
        int[] ids = [5, 1, 3, 0, 2, 4];
        object?[] values = list ? [20L, null, null, null, null, 99L] : [20L, null, 10L, 11L, null, 99L];
        Assert.Equal(ids.Select(id => (object?)id), result.Select(row => row[0]));
        Assert.Equal(ids.Select(id => values[id]), result.Select(row => row[1]));
        Assert.True(relation.Schema[1].IsNullable);
        Assert.Equal(12, metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);

        plan["columns"]!.AsArray().Add(Named("whole", Col("payload")));
        result = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, options, done => metrics = done));
        Assert.Equal(ids.Select(id => (object?)id), result.Select(row => row[0]));
        Assert.Equal(15, metrics!.ParquetColumnChunksRead);
    }

    [Theory]
    [InlineData("parquet", false)] [InlineData("parquet", true)]
    [InlineData("snapshot", false)] [InlineData("snapshot", true)]
    [InlineData("iceberg", false)] [InlineData("iceberg", true)]
    public async Task OrderedAggregateConsumersPreserveEncounterOrderThroughAliases(string source, bool aliases)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("parent", Item, true)], null);
        var (scan, sources) = await Source(source, schema,
            [[0, new object?[] { 7L, "seven" }], [2, new object?[] { 9L, "nine" }], [1, new object?[] { 8L, "eight" }]]);
        var input = aliases ? WindowProject(scan, Named("key", Col("id")), Named("payload", Col("parent"))) : scan;
        input = Ordered(input, OrderKey(aliases ? "key" : "id", true));
        var value = Field(Col(aliases ? "payload" : "parent"), "a.b");
        var plan = new JsonObject { ["op"] = "aggregate", ["input"] = input, ["keys"] = new JsonArray(),
            ["metrics"] = new JsonArray(new JsonObject { ["name"] = "total", ["fn"] = "sum", ["expr"] = value.DeepClone() },
                new JsonObject { ["name"] = "first", ["fn"] = "min_by", ["expr"] = value,
                    ["orderExpr"] = new JsonObject { ["lit"] = 1 } }) };
        QueryMetrics? metrics = null;
        Assert.Equal(new object?[] { 24L, 9L }, Assert.Single(Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = 4 }, done => metrics = done))));
        Assert.Equal(4, metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData("parquet")] [InlineData("snapshot")] [InlineData("iceberg")]
    public async Task OrderedFiltersKeepTheirOriginalPositionAndSourcePruning(string source)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("parent", Item, true)], null);
        var (scan, sources) = await Source(source, schema,
            Enumerable.Range(0, 6).Select(id => new object?[] { id, new object?[] { (long)id, "hidden" } }).ToArray());
        JsonObject Filtered(JsonObject input, int minimum) => new() { ["op"] = "filter", ["input"] = input,
            ["predicate"] = new JsonObject { ["op"] = "ge", ["left"] = Col("id"), ["right"] = new JsonObject { ["lit"] = minimum } } };
        var input = Filtered(Ordered(Filtered(scan, 2), OrderKey("id", true)), 4);
        var plan = WindowProject(input, Named("value", Field(Col("parent"), "a.b")));
        QueryMetrics? metrics = null;
        Assert.Equal(new object?[] { 5L, 4L }, Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1), done => metrics = done)).Select(row => row[0]));
        Assert.Equal(4, metrics!.ParquetColumnChunksRead); // only the source-adjacent filter prunes row groups
        Assert.Throws<StateLimitException>(() => Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1, MaxStateRows: 3))));
    }

    [Theory]
    [InlineData("parquet")] [InlineData("snapshot")] [InlineData("iceberg")]
    public async Task OrderedPruningPreservesScopeValidationAndDiscardedThrowingComputations(string source)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("parent", Item, true)], null);
        var (scan, sources) = await Source(source, schema, [[0, new object?[] { 7L, "bad-number" }]]);
        var aliases = WindowProject(scan, Named("key", Col("id")), Named("payload", Col("parent")));
        var sorted = Ordered(aliases, OrderKey("key"));
        var plan = WindowProject(sorted, Named("value", Field(Col("payload"), "a.b")));
        sorted["keys"]![0]!["column"] = "id";
        Assert.Throws<ArgumentException>(() => QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new()));
        sorted["keys"]![0]!["column"] = "payload";
        Assert.Equal([7L], Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new())).Select(row => row[0]));
        sorted["keys"]![0]!["column"] = "key";
        plan["columns"]![0]!["expr"]!["arg"] = Col("parent");
        Assert.Throws<ArgumentException>(() => QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new()));
        plan["columns"]![0]!["expr"]!["arg"] = Col("payload");
        aliases["columns"]!.AsArray().Add(Named("throwing", new JsonObject { ["op"] = "cast",
            ["arg"] = Field(Col("parent"), "unused"), ["type"] = "long" }));
        plan["input"] = new JsonObject { ["op"] = "filter", ["input"] = sorted.DeepClone(),
            ["predicate"] = new JsonObject { ["op"] = "lt", ["left"] = Col("key"), ["right"] = new JsonObject { ["lit"] = 0 } } };
        Assert.Throws<FormatException>(() => Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new())));
    }

    public static IEnumerable<object[]> OrderedMapCases() =>
        from source in new[] { "parquet", "snapshot", "iceberg" }
        from readers in new[] { 1, 4 }
        from spill in new[] { false, true }
        select new object[] { source, readers, spill };

    [Theory]
    [MemberData(nameof(OrderedMapCases))]
    public async Task OrderedMapLookupsRetainDynamicKeysAndNestedSortAliasesIncludingSpill(string source, int readers, bool spill)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("parent", Item, true),
            new Field("map", Lookup, true), new Field("lookup", StringType.Default, false)], null);
        var (scan, sources) = await Source(source, schema,
            [[0, new object?[] { 2L, "two" }, new object?[] { new object?[] { "k", new object?[] { 7L, "seven" } } }, "k"],
             [1, new object?[] { 1L, "one" }, null, "k"],
             [2, null, System.Array.Empty<object?>(), "k"],
             [3, new object?[] { 2L, "tie" }, new object?[] { new object?[] { "other", new object?[] { 9L, "nine" } } }, "other"]]);
        var aliases = WindowProject(scan, Named("id", Col("id")), Named("key", Field(Col("parent"), "a.b")),
            Named("payload", Col("map")), Named("lookup", Col("lookup")));
        var sorted = Ordered(aliases, OrderKey("key", nullsFirst: true));
        var plan = WindowProject(sorted, Named("id", Col("id")), Named("value", Field(new JsonObject {
            ["op"] = "getItem", ["arg"] = Col("payload"), ["key"] = Col("lookup") }, "a.b")));
        var options = new EngineOptions(BatchSize: 1, MaxStateRows: spill ? 2 : 100)
        {
            ParquetParallelism = readers,
            SpillDirectory = spill ? Path.Combine(directory, "spill-" + Guid.NewGuid()) : null
        };
        QueryMetrics? metrics = null;
        var result = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, options, done => metrics = done));
        Assert.Equal(new object?[] { 2, 1, 0, 3 }, result.Select(row => row[0]));
        Assert.Equal(new object?[] { null, null, 7L, 9L }, result.Select(row => row[1]));
        Assert.Equal(10, metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        if (spill) Assert.Empty(Directory.EnumerateFileSystemEntries(options.SpillDirectory!));
    }

    [Theory]
    [InlineData("parquet")] [InlineData("snapshot")] [InlineData("iceberg")]
    public async Task OrderedStarBoundariesUseTheOrdinaryFallback(string source)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("parent", Item, true)], null);
        var (scan, sources) = await Source(source, schema,
            [[1, new object?[] { 7L, "seven" }], [0, new object?[] { 3L, "three" }]]);
        var star = WindowProject(scan, new JsonObject { ["star"] = true });
        var plan = WindowProject(Ordered(star, OrderKey("id")), Named("value", Field(Col("parent"), "a.b")));
        QueryMetrics? metrics = null;
        Assert.Equal(new object?[] { 3L, 7L }, Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1), done => metrics = done)).Select(row => row[0]));
        Assert.Equal(3, metrics!.ParquetColumnChunksRead);
    }
}
