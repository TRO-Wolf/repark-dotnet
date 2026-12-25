using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed partial class RepeatedFieldPruningTests
{
    public static IEnumerable<object[]> InlineConsumerCases() =>
        from source in new[] { "parquet", "snapshot", "iceberg" }
        from outer in new[] { false, true }
        from aliases in new[] { false, true }
        from readers in new[] { 1, 4 }
        select new object[] { source, outer, aliases, readers };

    [Theory]
    [MemberData(nameof(InlineConsumerCases))]
    public async Task InlineConsumersPrunePrimitiveSiblingsAndRemapAliasesWithoutExplicitAccessors(
        string source, bool outer, bool aliases, int readers)
    {
        // Swap the generated aliases and retain a same-named source column.
        string selected = aliases ? "unused" : "a.b";
        var schema = new Schema([new Field("items", Items, true), new Field(selected, Int64Type.Default, false)], null);
        var (scan, sources) = await Source(source, schema,
            [[null, 100L], [System.Array.Empty<object?>(), 101L],
                [new object?[] { null, new object?[] { 7L, "seven" } }, 102L],
                [new object?[] { new object?[] { null, "null" } }, 103L],
                [new object?[] { new object?[] { 9L, "nine" }, new object?[] { 99L, "last" } }, 104L]]);
        var renamed = new JsonObject { ["op"] = "project", ["input"] = scan,
            ["columns"] = new JsonArray(Named("values", Col("items")), Named("source", Col(selected))) };
        var generator = new JsonObject { ["op"] = outer ? "inline_outer" : "inline", ["arg"] = Col("values") };
        if (aliases) generator["aliases"] = new JsonArray("unused", "a.b");
        var expanded = new JsonObject { ["op"] = "project", ["input"] = renamed,
            ["columns"] = new JsonArray(Named("source", Col("source")), Named("ignored", generator)) };
        var forwarded = new JsonObject { ["op"] = "project", ["input"] = expanded,
            ["columns"] = new JsonArray(Named("renamed", Col(selected)), Named("source", Col("source"))) };
        var columns = new JsonArray(Named("value", Col("renamed")), Named("source", Col("source")));
        var plan = new JsonObject { ["op"] = "project", ["input"] = forwarded, ["columns"] = columns };
        QueryMetrics? metrics = null;
        var options = new EngineOptions(BatchSize: 1) { ParquetParallelism = readers };
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, options, done => metrics = done);
        var result = Read(relation);
        Assert.Equal(outer ? new object?[] { null, null, null, 7L, null, 9L, 99L }
            : new object?[] { null, 7L, null, 9L, 99L }, result.Select(row => row[0]));
        Assert.Equal(outer ? new object?[] { 100L, 101L, 102L, 102L, 103L, 104L, 104L }
            : new object?[] { 102L, 102L, 103L, 104L, 104L }, result.Select(row => row[1]));
        Assert.True(relation.Schema[0].IsNullable);
        Assert.False(relation.Schema[1].IsNullable);
        Assert.Equal(6, metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);

        // A retained collection can require siblings the generator itself does
        // not consume; its aliases must still cover every surviving child.
        expanded["columns"]!.AsArray().Add(Named("whole", Col("values")));
        forwarded["columns"]!.AsArray().Add(Named("whole", Col("whole")));
        columns.Add(Named("whole", Col("whole")));
        result = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, options, done => metrics = done));
        Assert.Equal(9, metrics!.ParquetColumnChunksRead);
        var entries = Assert.IsType<object?[]>(result[outer ? 3 : 1][2]);
        Assert.Equal(new object?[] { 7L, "seven" }, Assert.IsType<object?[]>(entries[1]));
    }

    [Theory]
    [InlineData("parquet", false)]
    [InlineData("parquet", true)]
    [InlineData("snapshot", false)]
    [InlineData("snapshot", true)]
    [InlineData("iceberg", false)]
    [InlineData("iceberg", true)]
    public async Task InlineFiltersAndDiscardedComputationsKeepTheirDependenciesAndEvaluation(string source, bool outer)
    {
        var schema = new Schema([new Field("items", Items, true)], null);
        var (scan, sources) = await Source(source, schema,
            [[null], [System.Array.Empty<object?>()], [new object?[] { new object?[] { 7L, "keep" }, new object?[] { 9L, "drop" } }]]);
        var expanded = new JsonObject { ["op"] = "project", ["input"] = scan, ["columns"] = new JsonArray(
            Named("ignored", new JsonObject { ["op"] = outer ? "inline_outer" : "inline", ["arg"] = Col("items") })) };
        var filtered = new JsonObject { ["op"] = "filter", ["input"] = expanded,
            ["predicate"] = new JsonObject { ["op"] = "eq", ["left"] = Col("unused"), ["right"] = new JsonObject { ["lit"] = "keep" } } };
        var plan = new JsonObject { ["op"] = "project", ["input"] = filtered,
            ["columns"] = new JsonArray(Named("value", Col("a.b"))) };
        QueryMetrics? metrics = null;
        Assert.Equal(7L, Assert.Single(Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1), done => metrics = done)))[0]);
        Assert.Equal(4, metrics!.ParquetColumnChunksRead);

        // This computation must fail even though the outer project drops it.
        var computed = new JsonObject { ["op"] = "project", ["input"] = expanded.DeepClone(),
            ["columns"] = new JsonArray(Named("a.b", Col("a.b")), Named("throwing", new JsonObject {
                ["op"] = "cast", ["arg"] = Col("unused"), ["type"] = "long" })) };
        plan["input"] = computed;
        Assert.Throws<FormatException>(() => Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1))));
    }

    [Theory]
    [InlineData("parquet", false)]
    [InlineData("parquet", true)]
    [InlineData("snapshot", false)]
    [InlineData("snapshot", true)]
    [InlineData("iceberg", false)]
    [InlineData("iceberg", true)]
    public async Task InlineWithNoConsumedFieldsRetainsCardinalityAndFullValidation(string source, bool outer)
    {
        var schema = new Schema([new Field("items", Items, true)], null);
        var (scan, sources) = await Source(source, schema,
            [[null], [System.Array.Empty<object?>()], [new object?[] { null, new object?[] { 7L, "seven" } }]]);
        var generator = new JsonObject { ["op"] = outer ? "inline_outer" : "inline", ["arg"] = Col("items") };
        var columns = new JsonArray(Named("ignored", generator));
        var expanded = new JsonObject { ["op"] = "project", ["input"] = scan, ["columns"] = columns };
        var plan = new JsonObject { ["op"] = "aggregate", ["input"] = expanded, ["keys"] = new JsonArray(),
            ["metrics"] = new JsonArray(new JsonObject { ["fn"] = "count", ["name"] = "n" }) };
        Assert.Equal(outer ? 4L : 2L, Assert.Single(Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new())))[0]);
        foreach (var aliases in new[] { new JsonArray("only"), new JsonArray("same", "same") })
        {
            generator["aliases"] = aliases;
            Assert.Throws<ArgumentException>(() => QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new()));
        }
        generator.Remove("aliases");
        foreach (var invalid in new[] { Named("unused", Col("missing")), Named("a.b", new JsonObject { ["lit"] = 1 }) })
        {
            columns.Add(invalid);
            Assert.Throws<ArgumentException>(() => QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new()));
            columns.RemoveAt(columns.Count - 1);
        }
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("snapshot")]
    [InlineData("iceberg")]
    public async Task ChainedInlineConsumersPruneNestedStructFieldsThroughExplicitAliases(string source)
    {
        var branch = new StructType([new Field("children", Items, true), new Field("unused", StringType.Default, true)]);
        var values = new ListType(new Field("element", branch, true));
        var schema = new Schema([new Field("items", values, true)], null);
        var (scan, sources) = await Source(source, schema, [[null], [new object?[] { new object?[] {
            new object?[] { null, new object?[] { 7L, "seven" } }, "hidden" } }]]);
        var first = new JsonObject { ["op"] = "project", ["input"] = scan, ["columns"] = new JsonArray(Named("ignored",
            new JsonObject { ["op"] = "inline_outer", ["arg"] = Col("items"), ["aliases"] = new JsonArray("branches", "hidden") })) };
        var second = new JsonObject { ["op"] = "project", ["input"] = first, ["columns"] = new JsonArray(Named("ignored",
            new JsonObject { ["op"] = "inline_outer", ["arg"] = Col("branches"), ["aliases"] = new JsonArray("value", "hidden") })) };
        var plan = new JsonObject { ["op"] = "project", ["input"] = second,
            ["columns"] = new JsonArray(Named("value", Col("value"))) };
        QueryMetrics? metrics = null;
        Assert.Equal(new object?[] { null, null, 7L }, Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1), done => metrics = done)).Select(row => row[0]));
        Assert.Equal(1, metrics!.ParquetColumnChunksRead);
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("snapshot")]
    [InlineData("iceberg")]
    public async Task InlineNestedOutputsPruneSubtreesAndComputedArgumentsKeepTheirFullDependencies(string source)
    {
        var item = new StructType([new Field("value", Item, true), new Field("unused", StringType.Default, true)]);
        var items = new ListType(new Field("element", item, true));
        var schema = new Schema([new Field("items", items, true)], null);
        var (scan, sources) = await Source(source, schema,
            [[null], [System.Array.Empty<object?>()], [new object?[] { null,
                new object?[] { new object?[] { 7L, "seven" }, "hidden" } }]]);
        var expanded = new JsonObject { ["op"] = "project", ["input"] = scan, ["columns"] = new JsonArray(Named("ignored",
            new JsonObject { ["op"] = "inline_outer", ["arg"] = Col("items"), ["aliases"] = new JsonArray("entry", "hidden") })) };
        var columns = new JsonArray(Named("value", Field(Col("entry"), "a.b")));
        var plan = new JsonObject { ["op"] = "project", ["input"] = expanded, ["columns"] = columns };
        QueryMetrics? metrics = null;
        var options = new EngineOptions(BatchSize: 1) { ParquetParallelism = 4 };
        Assert.Equal(new object?[] { null, null, null, 7L }, Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            options, done => metrics = done)).Select(row => row[0]));
        Assert.Equal(2, metrics!.ParquetColumnChunksRead);
        columns.Add(Named("whole", Col("entry")));
        var rows = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, options, done => metrics = done));
        Assert.Equal(new object?[] { 7L, "seven" }, Assert.IsType<object?[]>(rows[^1][1]));
        Assert.Equal(4, metrics!.ParquetColumnChunksRead);

        var lookupSchema = new Schema([new Field("lookup", Lookup, true)], null);
        (scan, sources) = await Source(source, lookupSchema,
            [[null], [System.Array.Empty<object?>()], [new object?[] { new object?[] { "k", new object?[] { 7L, "seven" } } }]]);
        expanded = new JsonObject { ["op"] = "project", ["input"] = scan, ["columns"] = new JsonArray(Named("ignored",
            new JsonObject { ["op"] = "inline_outer", ["arg"] = new JsonObject { ["op"] = "map_values", ["arg"] = Col("lookup") },
                ["aliases"] = new JsonArray("entry", "hidden") })) };
        plan["input"] = expanded;
        plan["columns"] = new JsonArray(Named("value", Col("entry")));
        Assert.Equal(new object?[] { null, null, 7L }, Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            options, done => metrics = done)).Select(row => row[0]));
        Assert.Equal(6, metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task InlinePruningRevalidatesUnselectedSourceSiblings(int readers)
    {
        var schema = new Schema([new Field("items", Items, true)], null);
        var (scan, sources) = await Source("parquet", schema, [[new object?[] { new object?[] { 7L, "seven" } }]]);
        var expanded = new JsonObject { ["op"] = "project", ["input"] = scan, ["columns"] = new JsonArray(Named("ignored",
            new JsonObject { ["op"] = "inline", ["arg"] = Col("items"), ["aliases"] = new JsonArray("value", "hidden") })) };
        var plan = new JsonObject { ["op"] = "project", ["input"] = expanded,
            ["columns"] = new JsonArray(Named("value", Col("value"))) };
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = readers });
        Assert.Equal(7L, Assert.Single(Read(relation))[0]);
        var changed = new ListType(new Field("element", new StructType([new Field("a.b", Int64Type.Default, true),
            new Field("renamed", StringType.Default, true)]), true));
        var changedSchema = new Schema([new Field("items", changed, true)], null);
        using (var writer = new FileWriter(sources["t"], changedSchema))
        using (var batch = BatchViews.Build(changedSchema, 1, _ => ArrowValues.Build(changed,
            new object?[] { new object?[] { new object?[] { 7L, "seven" } } }))) writer.WriteRecordBatch(batch);
        Assert.Throws<InvalidDataException>(() => Read(relation));
    }
}
