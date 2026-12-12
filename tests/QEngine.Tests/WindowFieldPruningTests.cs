using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed partial class RepeatedFieldPruningTests
{
    public static IEnumerable<object[]> WindowLeafCases() =>
        from source in new[] { "parquet", "snapshot", "iceberg" }
        from list in new[] { false, true }
        from readers in new[] { 1, 4 }
        from consumerWindow in new[] { false, true }
        select new object[] { source, list, readers, consumerWindow };

    private static JsonObject Window(string function = "rank", string order = "o", bool descending = false,
        params string[] partition) => new() { ["window"] = new JsonObject {
            ["fn"] = function,
            ["partition"] = new JsonArray(partition.Select(name => (JsonNode?)JsonValue.Create(name)).ToArray()),
            ["order"] = new JsonArray(new JsonObject { ["column"] = order, ["descending"] = descending, ["nullsFirst"] = false }) } };

    private static JsonObject WindowProject(JsonObject input, params JsonObject[] columns) => new()
    {
        ["op"] = "project", ["input"] = input, ["columns"] = new JsonArray(columns.Cast<JsonNode?>().ToArray())
    };

    [Theory]
    [MemberData(nameof(WindowLeafCases))]
    public async Task WindowProjectionsPruneCarriedStructAndArrayLeavesWithoutChangingPeersOrOrder(
        string source, bool list, int readers, bool consumerWindow)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("p", Int32Type.Default, true),
            new Field("o", Int32Type.Default, true), new Field("payload", list ? Items : Item, true)], null);
        object? Payload(object? value, string sibling) => list
            ? new object?[] { new object?[] { value, sibling }, null } : new object?[] { value, sibling };
        object?[][] rows = [[0, 1, 2, Payload(20L, "twenty")], [1, 0, 1, null],
            [2, 1, 1, list ? System.Array.Empty<object?>() : Payload(10L, "ten")],
            [3, 0, 1, list ? new object?[] { null, new object?[] { 11L, "eleven" } } : Payload(11L, "eleven")],
            [4, null, null, Payload(null, "null")], [5, 0, null, Payload(99L, "last")]];
        var (scan, sources) = await Source(source, schema, rows);
        var renamed = WindowProject(scan, Named("id", Col("id")), Named("p", Col("p")),
            Named("o", Col("o")), Named("renamed", Col("payload")));
        var ranked = WindowProject(renamed, Named("id", Col("id")), Named("payload", Col("renamed")),
            Named("rank", Window("rank", "o", false, "p")), Named("dense", Window("dense_rank", "o", false, "p")),
            Named("position", Window("row_number", "o", false, "p")));
        JsonObject value = Col("payload");
        if (list) value = new JsonObject { ["op"] = "get", ["arg"] = value, ["key"] = new JsonObject { ["lit"] = 0 } };
        var plan = WindowProject(ranked, Named("id", Col("id")), Named("value", Field(value, "a.b")),
            Named("rank", Col("rank")), Named("dense", Col("dense")), Named("position", Col("position")));
        if (consumerWindow) plan["columns"]!.AsArray().Add(Named("consumer", Window("row_number", "id", true)));
        QueryMetrics? metrics = null;
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = readers }, done => metrics = done);
        var result = Read(relation);
        int[] ids = consumerWindow ? [5, 4, 3, 2, 1, 0] : [4, 1, 3, 5, 2, 0];
        int[] rank = [2, 1, 1, 1, 1, 3], dense = [2, 1, 1, 1, 1, 2], position = [2, 1, 1, 2, 1, 3];
        object?[] values = list ? [20L, null, null, null, null, 99L] : [20L, null, 10L, 11L, null, 99L];
        Assert.Equal(ids.Select(id => (object?)id), result.Select(row => row[0]));
        Assert.Equal(ids.Select(id => values[id]), result.Select(row => row[1]));
        Assert.Equal(ids.Select(id => (object?)rank[id]), result.Select(row => row[2]));
        Assert.Equal(ids.Select(id => (object?)dense[id]), result.Select(row => row[3]));
        Assert.Equal(ids.Select(id => (object?)position[id]), result.Select(row => row[4]));
        if (consumerWindow) Assert.Equal(Enumerable.Range(1, 6).Select(value => (object?)value), result.Select(row => row[5]));
        Assert.True(relation.Schema[1].IsNullable);
        Assert.False(relation.Schema[2].IsNullable);
        Assert.Equal(12, metrics!.ParquetColumnChunksRead); // id, partition, order, selected leaf in three groups
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("snapshot")]
    [InlineData("iceberg")]
    public async Task WindowConsumersCarryOffsetAndFrameDependenciesThroughAliases(string source)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("measure", Int64Type.Default, false),
            new Field("parent", Item, true)], null);
        var (scan, sources) = await Source(source, schema,
            [[2, 3L, new object?[] { 9L, "nine" }], [0, 1L, null], [1, 2L, new object?[] { 8L, "eight" }]]);
        var renamed = WindowProject(scan, Named("id", Col("id")), Named("measure", Col("measure")), Named("payload", Col("parent")));
        var lag = Window("lag", "id");
        lag["window"]!["column"] = "measure";
        var sum = Window("sum", "id");
        sum["window"]!["column"] = "measure";
        sum["window"]!["frame"] = new JsonObject { ["unit"] = "rows", ["start"] = long.MinValue, ["end"] = 0L };
        var plan = WindowProject(renamed, Named("value", Field(Col("payload"), "a.b")), Named("previous", lag), Named("sum", sum));
        QueryMetrics? metrics = null;
        var result = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1), done => metrics = done));
        Assert.Equal(new object?[] { null, 8L, 9L }, result.Select(row => row[0]));
        Assert.Equal(new object?[] { null, 1L, 2L }, result.Select(row => row[1]));
        Assert.Equal(new object?[] { 1L, 3L, 6L }, result.Select(row => row[2]));
        Assert.Equal(6, metrics!.ParquetColumnChunksRead);
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("snapshot")]
    [InlineData("iceberg")]
    public async Task WindowOutputsRemainOrderedWhenUnusedAndWholeConsumersRetainSiblings(string source)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("parent", Item, true)], null);
        var (scan, sources) = await Source(source, schema,
            [[0, new object?[] { 7L, "seven" }], [2, new object?[] { 9L, "nine" }], [1, null]]);
        var ranked = WindowProject(scan, Named("payload", Col("parent")), Named("unused", Window("row_number", "id", true)));
        var plan = WindowProject(ranked, Named("value", Field(Col("payload"), "a.b")));
        QueryMetrics? metrics = null;
        var options = new EngineOptions(BatchSize: 1);
        Assert.Equal(new object?[] { 9L, null, 7L }, Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            options, done => metrics = done)).Select(row => row[0]));
        Assert.Equal(4, metrics!.ParquetColumnChunksRead);
        plan["columns"]!.AsArray().Add(Named("whole", Col("payload")));
        var result = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, options, done => metrics = done));
        Assert.Equal(new object?[] { 9L, "nine" }, Assert.IsType<object?[]>(result[0][1]));
        Assert.Null(result[1][1]);
        Assert.Equal(6, metrics!.ParquetColumnChunksRead);
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("snapshot")]
    [InlineData("iceberg")]
    public async Task WindowFiltersRemainOnTheirOriginalSideOfRanking(string source)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("parent", Item, true)], null);
        var (scan, sources) = await Source(source, schema,
            Enumerable.Range(0, 6).Select(id => new object?[] { id, new object?[] { (long)id, "hidden" } }).ToArray());
        var filtered = new JsonObject { ["op"] = "filter", ["input"] = scan,
            ["predicate"] = new JsonObject { ["op"] = "ge", ["left"] = Col("id"), ["right"] = new JsonObject { ["lit"] = 2 } } };
        var ranked = WindowProject(filtered, Named("payload", Col("parent")), Named("n", Window("row_number", "id")));
        var after = new JsonObject { ["op"] = "filter", ["input"] = ranked,
            ["predicate"] = new JsonObject { ["op"] = "eq", ["left"] = Col("n"), ["right"] = new JsonObject { ["lit"] = 1 } } };
        var plan = WindowProject(after, Named("value", Field(Col("payload"), "a.b")));
        QueryMetrics? metrics = null;
        Assert.Equal(2L, Assert.Single(Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1), done => metrics = done)))[0]);
        Assert.Equal(4, metrics!.ParquetColumnChunksRead);
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("snapshot")]
    [InlineData("iceberg")]
    public async Task WindowPruningPreservesValidationAndDiscardedThrowingComputations(string source)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("parent", Item, true)], null);
        var (scan, sources) = await Source(source, schema, [[0, new object?[] { 7L, "bad-number" }]]);
        var ranked = WindowProject(scan, Named("payload", Col("parent")), Named("n", Window("rank", "id")));
        var columns = ranked["columns"]!.AsArray();
        var plan = WindowProject(ranked, Named("value", Field(Col("payload"), "a.b")));
        foreach (var invalid in new[] { Named("unused", Col("missing")), Named("payload", Col("parent")),
                     Named("unused", Field(Col("parent"), "missing")), Named("bad-window", Window("rank", "payload")) })
        {
            columns.Add(invalid);
            Assert.Throws<ArgumentException>(() => QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new()));
            columns.RemoveAt(columns.Count - 1);
        }
        columns.Add(Named("throwing", new JsonObject { ["op"] = "cast", ["arg"] = Field(Col("parent"), "unused"), ["type"] = "long" }));
        plan["input"] = new JsonObject { ["op"] = "filter", ["input"] = ranked.DeepClone(),
            ["predicate"] = new JsonObject { ["op"] = "eq", ["left"] = Col("n"), ["right"] = new JsonObject { ["lit"] = -1 } } };
        Assert.Throws<FormatException>(() => Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new())));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task WindowPruningKeepsMissingIcebergChildrenAndNullParents(int readers)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("parent", Item, true)], null);
        var (scan, sources) = await Source("iceberg", schema,
            [[2, new object?[] { 9L, "nine" }], [0, null], [1, new object?[] { null, "null" }]]);
        var pin = scan["pin"]!.Deserialize<IcebergScanPin>(JsonSerializerOptions.Web)!;
        var table = await pin.ReopenAsync(new IcebergLocalFileIO(sources["t"]));
        var metadata = JsonNode.Parse(table.Metadata.RawJson.GetRawText())!;
        int added = metadata["last-column-id"]!.GetValue<int>() + 1;
        metadata["schemas"]![0]!["fields"]![1]!["type"]!["fields"]!.AsArray().Add(new JsonObject {
            ["id"] = added, ["name"] = "added", ["required"] = false, ["type"] = "long" });
        metadata["last-column-id"] = added;
        string location = Path.Combine(Path.GetDirectoryName(new Uri(table.MetadataLocation).LocalPath)!, "window.metadata.json");
        File.WriteAllText(location, metadata.ToJsonString());
        table = await IcebergTable.LoadAsync(table.Files, new Uri(location).AbsoluteUri);
        scan["pin"] = JsonSerializer.SerializeToNode(IcebergScanPin.Create(table), JsonSerializerOptions.Web);
        var ranked = WindowProject(scan, Named("payload", Col("parent")), Named("n", Window("rank", "id")));
        var plan = WindowProject(ranked, Named("value", Field(Col("payload"), "a.b")),
            Named("added", Field(Col("payload"), "added")), Named("n", Col("n")));
        QueryMetrics? metrics = null;
        var result = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = readers }, done => metrics = done));
        Assert.Equal(new object?[] { null, null, 9L }, result.Select(row => row[0]));
        Assert.All(result, row => Assert.Null(row[1]));
        Assert.Equal(new object?[] { 1, 2, 3 }, result.Select(row => row[2]));
        Assert.Equal(4, metrics!.ParquetColumnChunksRead);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task WindowPruningRevalidatesUnselectedParquetSiblings(int readers)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("parent", Item, true)], null);
        var (scan, sources) = await Source("parquet", schema, [[0, new object?[] { 7L, "seven" }]]);
        var ranked = WindowProject(scan, Named("payload", Col("parent")), Named("n", Window("rank", "id")));
        var plan = WindowProject(ranked, Named("value", Field(Col("payload"), "a.b")));
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = readers });
        Assert.Equal(7L, Assert.Single(Read(relation))[0]);
        var changed = new StructType([new Field("a.b", Int64Type.Default, true), new Field("renamed", StringType.Default, true)]);
        var changedSchema = new Schema([schema[0], new Field("parent", changed, true)], null);
        using (var writer = new FileWriter(sources["t"], changedSchema))
        using (var batch = BatchViews.Build(changedSchema, 1, column => column == 0 ? ArrowValues.Build(Int32Type.Default, [0])
            : ArrowValues.Build(changed, new object?[] { new object?[] { 7L, "seven" } }))) writer.WriteRecordBatch(batch);
        Assert.Throws<InvalidDataException>(() => Read(relation));
    }
}
