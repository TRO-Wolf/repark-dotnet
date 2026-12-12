using System.Buffers.Binary;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed partial class RepeatedFieldPruningTests : IDisposable
{
    private readonly string directory = Directory.CreateTempSubdirectory("qengine-repeated-pruning-").FullName;
    private static readonly StructType Item = new([new Field("a.b", Int64Type.Default, true),
        new Field("unused", StringType.Default, true)]);
    private static readonly ListType Items = new(new Field("element", Item, true));
    private static readonly MapType Lookup = new(new Field("key", StringType.Default, false), new Field("value", Item, true));
    private static JsonObject Col(string name) => new() { ["col"] = name };
    private static JsonObject Field(JsonObject arg, string name) => new() { ["op"] = "getField", ["arg"] = arg, ["field"] = name };
    private static JsonObject Named(string name, JsonObject expression) => new() { ["name"] = name, ["expr"] = expression };

    public static IEnumerable<object[]> ConsumerCases() =>
        from source in new[] { "parquet", "snapshot", "iceberg" }
        from op in new[] { "explode", "explode_outer", "posexplode", "posexplode_outer" }
        from map in new[] { false, true }
        from aliases in new[] { false, true }
        select new object[] { source, op, map, aliases };

    [Theory]
    [MemberData(nameof(ConsumerCases))]
    public async Task GeneratorConsumersPruneStructSiblingsThroughAliasesAndRetainSourceCollisions(
        string source, string op, bool map, bool aliases)
    {
        var parent = new StructType([new Field("values", map ? Lookup : Items, true), new Field("unused", StringType.Default, true)]);
        var schema = new Schema([new Field("parent", parent, true), new Field("entry", Int64Type.Default, false)], null);
        object?[] Entries(params object?[] values) => map ? values.Select((value, i) =>
            (object?)new object?[] { "k" + i, value }).ToArray() : values;
        object?[][] rows = [[null, 100L], [new object?[] { System.Array.Empty<object?>(), "hidden" }, 101L],
            [new object?[] { Entries(null, new object?[] { 7L, "seven" }), "hidden" }, 102L],
            [new object?[] { Entries((object?)new object?[] { null, "null" }), "hidden" }, 103L],
            [new object?[] { Entries(new object?[] { 9L, "nine" }, new object?[] { 99L, "last" }), "hidden" }, 104L]];
        var (scan, sources) = await Source(source, schema, rows);
        var renamed = new JsonObject { ["op"] = "project", ["input"] = scan, ["columns"] = new JsonArray(
            Named("selected", Field(Col("parent"), "values")), Named("entry", Col("entry"))) };
        var generator = new JsonObject { ["op"] = op, ["arg"] = Col("selected") };
        bool positional = op.StartsWith("posexplode", StringComparison.Ordinal);
        string value = aliases ? "entry" : map ? "value" : "col";
        if (aliases)
            generator["aliases"] = new JsonArray((positional ? new[] { "position" } : System.Array.Empty<string>())
                .Concat(map ? new[] { "mapKey", value } : new[] { value }).Select(name => (JsonNode?)JsonValue.Create(name)).ToArray());
        var expanded = new JsonObject { ["op"] = "project", ["input"] = renamed, ["columns"] = new JsonArray(
            Named("source", Col("entry")), Named("ignored", generator)) };
        var columns = new JsonArray(Named("value", Field(Col(value), "a.b")), Named("source", Col("source")));
        if (positional) columns.Add(Named("position", Col(aliases ? "position" : "pos")));
        var plan = new JsonObject { ["op"] = "project", ["input"] = expanded, ["columns"] = columns };
        QueryMetrics? metrics = null;
        var options = new EngineOptions(BatchSize: 1) { ParquetParallelism = 4 };
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, options, done => metrics = done);
        var result = Read(relation);
        bool outer = op.EndsWith("_outer", StringComparison.Ordinal);
        Assert.Equal(outer ? new object?[] { null, null, null, 7L, null, 9L, 99L }
            : new object?[] { null, 7L, null, 9L, 99L }, result.Select(row => row[0]));
        Assert.Equal(outer ? new object?[] { 100L, 101L, 102L, 102L, 103L, 104L, 104L }
            : new object?[] { 102L, 102L, 103L, 104L, 104L }, result.Select(row => row[1]));
        if (positional) Assert.Equal(outer ? new object?[] { null, null, 0, 1, 0, 0, 1 }
            : new object?[] { 0, 1, 0, 0, 1 }, result.Select(row => row[2]));
        Assert.Equal(3 * (map ? 3 : 2), metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);

        columns.Add(Named("whole", Col(value)));
        result = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, options, done => metrics = done));
        Assert.Equal(new object?[] { 7L, "seven" }, Assert.IsType<object?[]>(result[outer ? 3 : 1][^1]));
        Assert.Equal(3 * (map ? 4 : 3), metrics!.ParquetColumnChunksRead);
    }

    [Theory]
    [InlineData("parquet", 1)]
    [InlineData("parquet", 4)]
    [InlineData("snapshot", 1)]
    [InlineData("snapshot", 4)]
    [InlineData("iceberg", 1)]
    [InlineData("iceberg", 4)]
    public async Task LookupAliasesRetainDynamicKeysAndUnusedComputedScalarDependencies(string source, int readers)
    {
        var schema = new Schema([new Field("items", Items, true), new Field("index", Int32Type.Default, false),
            new Field("dependency", Int64Type.Default, false)], null);
        var (scan, sources) = await Source(source, schema, [[null, 0, 1L], [System.Array.Empty<object?>(), 0, 2L],
            [new object?[] { null, new object?[] { 7L, "hidden" } }, 1, 3L]]);
        var aliases = new JsonObject { ["op"] = "project", ["input"] = scan, ["columns"] = new JsonArray(
            Named("renamed", Col("items")), Named("index", Col("index")), Named("unused", new JsonObject {
                ["op"] = "add", ["left"] = Col("dependency"), ["right"] = new JsonObject { ["lit"] = 1L } })) };
        var lookup = new JsonObject { ["op"] = "project", ["input"] = aliases, ["columns"] = new JsonArray(
            Named("entry", new JsonObject { ["op"] = "get", ["arg"] = Col("renamed"), ["key"] = Col("index") })) };
        var plan = new JsonObject { ["op"] = "project", ["input"] = lookup,
            ["columns"] = new JsonArray(Named("value", Field(Col("entry"), "a.b"))) };
        QueryMetrics? metrics = null;
        Assert.Equal(new object?[] { null, null, 7L }, Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = readers }, done => metrics = done)).Select(row => row[0]));
        Assert.Equal(6, metrics!.ParquetColumnChunksRead);
        // A discarded throwing computation must still run before its consumer.
        aliases["columns"]!.AsArray().Add(Named("throwing", new JsonObject { ["op"] = "element_at",
            ["arg"] = Col("items"), ["key"] = new JsonObject { ["lit"] = 0 } }));
        Assert.Throws<ArgumentOutOfRangeException>(() => Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = readers })));
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("snapshot")]
    [InlineData("iceberg")]
    public async Task IntermediatePruningCannotHideUnknownFieldsDuplicateAliasesOrScopeErrors(string source)
    {
        var schema = new Schema([new Field("items", Items, true)], null);
        var (scan, sources) = await Source(source, schema, [[new object?[] { new object?[] { 7L, "hidden" } }]]);
        var columns = new JsonArray(Named("renamed", Col("items")));
        var aliases = new JsonObject { ["op"] = "project", ["input"] = scan, ["columns"] = columns };
        var plan = new JsonObject { ["op"] = "project", ["input"] = aliases, ["columns"] = new JsonArray(Named("value",
            Field(new JsonObject { ["op"] = "get", ["arg"] = Col("renamed"), ["key"] = new JsonObject { ["lit"] = 0 } }, "a.b"))) };
        foreach (var invalid in new[] { Named("unused", Col("missing")), Named("renamed", Col("items")),
                     Named("unused", Field(Col("items"), "missing")) })
        {
            columns.Add(invalid);
            Assert.Throws<ArgumentException>(() => QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new()));
            columns.RemoveAt(columns.Count - 1);
        }
        plan["columns"]![0]!["expr"]!["arg"]!["arg"] = Col("items");
        Assert.Throws<ArgumentException>(() => QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new()));
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("snapshot")]
    [InlineData("iceberg")]
    public async Task AliasesKeepSourcePredicatePruningAndNestedAggregatePaths(string source)
    {
        var schema = new Schema([new Field("parent", Item, true), new Field("id", Int64Type.Default, false)], null);
        var (scan, sources) = await Source(source, schema, Enumerable.Range(0, 6).Select(i =>
            new object?[] { new object?[] { (long)i, "hidden" }, (long)i }).ToArray());
        var filtered = new JsonObject { ["op"] = "filter", ["input"] = scan, ["predicate"] = new JsonObject {
            ["op"] = "ge", ["left"] = Col("id"), ["right"] = new JsonObject { ["lit"] = 4L } } };
        var aliases = new JsonObject { ["op"] = "project", ["input"] = filtered,
            ["columns"] = new JsonArray(Named("renamed", Col("parent"))) };
        var plan = new JsonObject { ["op"] = "aggregate", ["input"] = aliases, ["keys"] = new JsonArray(),
            ["metrics"] = new JsonArray(new JsonObject { ["name"] = "total", ["fn"] = "sum", ["expr"] = Field(Col("renamed"), "a.b") }) };
        QueryMetrics? metrics = null;
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = 4 }, done => metrics = done);
        Assert.Equal(9L, Assert.Single(Read(relation))[0]);
        Assert.Equal(2, metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    public static IEnumerable<object[]> GeneratorCases() =>
        from source in new[] { "parquet", "snapshot", "iceberg" }
        from op in new[] { "explode", "explode_outer", "posexplode", "posexplode_outer", "inline", "inline_outer" }
        from map in op.StartsWith("inline", StringComparison.Ordinal) ? new[] { false } : new[] { false, true }
        select new object[] { source, op, map };

    [Theory]
    [MemberData(nameof(GeneratorCases))]
    public async Task ImplicitWindowNamesPruneUnusedRootsWithoutHidingSameNamedSourceValues(string source, string op, bool map)
    {
        bool inline = op.StartsWith("inline", StringComparison.Ordinal);
        string target = inline ? "a.b" : map ? "value" : "col";
        IArrowType collection = inline ? Items : map
            ? new MapType(new Field("key", StringType.Default, false), new Field("value", Int64Type.Default, true))
            : new ListType(new Field("element", Int64Type.Default, true));
        var schema = new Schema([new Field(target, Int64Type.Default, false), new Field("values", collection, true),
            new Field("unused", Items, true)], null);
        object?[] entries = inline ? [new object?[] { 7L, "seven" }, new object?[] { 3L, "three" }]
            : map ? [new object?[] { "seven", 7L }, new object?[] { "three", 3L }] : [7L, 3L];
        object?[][] rows = [[100L, entries, null], [101L, null, null], [102L, System.Array.Empty<object?>(), null]];
        var (scan, sources) = await Source(source, schema, rows);
        var window = new JsonObject { ["window"] = new JsonObject { ["fn"] = "row_number", ["partition"] = new JsonArray(),
            ["order"] = new JsonArray(new JsonObject { ["column"] = target, ["nullsFirst"] = false }) } };
        var plan = new JsonObject { ["op"] = "project", ["input"] = scan,
            ["columns"] = new JsonArray(Named("source", Col(target)),
                Named("ignored", new JsonObject { ["op"] = op, ["arg"] = Col("values") }), Named("rank", window)) };
        QueryMetrics? metrics = null;
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = 4 }, done => metrics = done);
        var result = Read(relation);
        Assert.Equal(op.EndsWith("_outer", StringComparison.Ordinal) ? 4 : 2, result.Length);
        int generated = relation.Schema.GetFieldIndex(target, StringComparer.Ordinal);
        Assert.Equal(new object?[] { 3L, 7L }, result.Take(2).Select(row => row[generated]));
        Assert.All(result.Take(2), row => Assert.Equal(100L, row[0]));
        Assert.Equal(Enumerable.Range(1, result.Length).Select(i => (object?)i), result.Select(row => row[^1]));
        Assert.Equal(2 * (1 + (inline || map ? 2 : 1)), metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("snapshot")]
    [InlineData("iceberg")]
    public async Task StarAndIdentityProjectionBoundariesRetainImplicitWindowCorrectness(string source)
    {
        var numbers = new ListType(new Field("element", Int64Type.Default, false));
        var schema = new Schema([new Field("values", numbers, false), new Field("id", Int64Type.Default, false)], null);
        var (scan, sources) = await Source(source, schema, [[new object?[] { 7L, 3L }, 100L]]);
        var generated = Named("ignored", new JsonObject { ["op"] = "explode", ["arg"] = Col("values") });
        var ranking = Named("rank", new JsonObject { ["window"] = new JsonObject { ["fn"] = "row_number",
            ["partition"] = new JsonArray(), ["order"] = new JsonArray(new JsonObject { ["column"] = "col" }) } });
        var plan = new JsonObject { ["op"] = "project", ["input"] = scan,
            ["columns"] = new JsonArray(new JsonObject { ["star"] = true }, generated, ranking) };
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new EngineOptions(BatchSize: 1));
        var rows = Read(relation);
        Assert.Equal(new[] { "values", "id", "col", "rank" }, relation.Schema.FieldsList.Select(field => field.Name));
        Assert.Equal(new object?[] { 3L, 7L }, rows.Select(row => row[2]));
        Assert.All(rows, row => Assert.Equal(new object?[] { 7L, 3L }, Assert.IsType<object?[]>(row[0])));
        plan["input"] = new JsonObject { ["op"] = "project", ["input"] = scan.DeepClone(),
            ["columns"] = new JsonArray(Named("values", Col("values"))) };
        plan["columns"]!.AsArray().RemoveAt(0);
        rows = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new EngineOptions(BatchSize: 1)));
        Assert.Equal(new object?[] { 3L, 7L }, rows.Select(row => row[0]));
    }

    [Theory]
    [InlineData("parquet", 1)]
    [InlineData("parquet", 4)]
    [InlineData("snapshot", 1)]
    [InlineData("snapshot", 4)]
    [InlineData("iceberg", 1)]
    [InlineData("iceberg", 4)]
    public async Task LookupsSelectRepeatedStructLeavesAndRetainOffsetsNullsKeysAndDynamicIndices(string source, int readers)
    {
        var parent = new StructType([new Field("items", Items, true), new Field("lookup", Lookup, true),
            new Field("unused", StringType.Default, true)]);
        var schema = new Schema([new Field("parent", parent, true), new Field("index", Int32Type.Default, false)], null);
        object?[][] rows =
        [
            [null, 0],
            [new object?[] { System.Array.Empty<object?>(), System.Array.Empty<object?>(), "hidden" }, 0],
            [new object?[] { new object?[] { null, new object?[] { 7L, "seven" } },
                new object?[] { new object?[] { "k", new object?[] { 70L, "seventy" } } }, "hidden" }, 1],
            [new object?[] { new object?[] { new object?[] { null, "null" } },
                new object?[] { new object?[] { "k", null } }, "hidden" }, 0],
            [new object?[] { new object?[] { new object?[] { 9L, "nine" }, new object?[] { 99L, "unused" } },
                new object?[] { new object?[] { "other", new object?[] { -1L, "unused" } },
                    new object?[] { "k", new object?[] { 90L, "ninety" } } }, "hidden" }, 0]
        ];
        var (scan, sources) = await Source(source, schema, rows);
        var array = new JsonObject { ["op"] = "get", ["arg"] = Field(Col("parent"), "items"), ["key"] = Col("index") };
        var map = new JsonObject { ["op"] = "getItem", ["arg"] = Field(Col("parent"), "lookup"),
            ["key"] = new JsonObject { ["lit"] = "k" } };
        var plan = new JsonObject { ["op"] = "project", ["input"] = scan,
            ["columns"] = new JsonArray(Named("array", Field(array, "a.b")), Named("map", Field(map, "a.b"))) };
        QueryMetrics? metrics = null;
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = readers }, done => metrics = done);
        var result = Read(relation);
        Assert.Equal(new object?[] { null, null, 7L, null, 9L }, result.Select(row => row[0]));
        Assert.Equal(new object?[] { null, null, 70L, null, 90L }, result.Select(row => row[1]));
        Assert.Equal(12, metrics!.ParquetColumnChunksRead); // three groups: list value, map key/value, dynamic index
        Assert.Equal(0, metrics.CurrentMemoryBytes);

        // A whole lookup result must keep both struct fields even when another
        // expression requests just one leaf of that same collection.
        plan["columns"]!.AsArray().Add(Named("whole", (JsonObject)array.DeepClone()));
        result = Read(QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources,
            new EngineOptions(BatchSize: 1) { ParquetParallelism = readers }, done => metrics = done));
        Assert.Equal(new object?[] { 7L, "seven" }, Assert.IsType<object?[]>(result[2][2]));
        Assert.Equal(15, metrics!.ParquetColumnChunksRead);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SparseRangesIncludeOnlySelectedRepeatedLeavesAndRemainReadable(bool map)
    {
        var schema = new Schema([new Field("items", map ? Lookup : Items, true)], null);
        object?[] values = map
            ? [new object?[] { "k", null }, new object?[] { "other", new object?[] { 7L, "hidden" } }]
            : [null, new object?[] { 7L, "hidden" }];
        var (scan, sources) = await Source("iceberg", schema, [[null], [System.Array.Empty<object?>()], [values]]);
        var pin = scan["pin"]!.Deserialize<IcebergScanPin>(JsonSerializerOptions.Web)!;
        var table = await pin.ReopenAsync(new IcebergLocalFileIO(sources["t"]));
        var lookup = new JsonObject { ["op"] = map ? "getItem" : "get", ["arg"] = Col("items"),
            ["key"] = new JsonObject { ["lit"] = map ? (JsonNode?)JsonValue.Create("k") : JsonValue.Create(0) } };
        var query = JsonSerializer.SerializeToElement(new JsonObject { ["op"] = "project", ["input"] = scan,
            ["columns"] = new JsonArray(Named("selected", Field(lookup, "a.b"))) });
        var input = query.GetProperty("input");
        var selection = IcebergFieldSelection.TryPlan(query, ref input, new());
        var ids = selection!.Resolve(table.Metadata.CurrentSchema);
        string path = Assert.Single(Directory.GetFiles(sources["t"], "*.parquet", SearchOption.AllDirectories));
        var file = new IcebergDataFile { Content = IcebergFileContent.Data, FilePath = new Uri(path).AbsoluteUri,
            FileFormat = "PARQUET", RecordCount = 3, FileSizeInBytes = new FileInfo(path).Length,
            Partition = new Dictionary<int, object?>() };
        int rootId = table.Metadata.CurrentSchema.Fields.Single().Id;
        var resources = new QueryResources(new());
        var ranges = IcebergParquetRangePlan.Create(path, file, table.Metadata.CurrentSchema.Fields.ToArray(),
            new HashSet<int> { rootId }, null, default, resources, selectedFieldIds: ids);
        using var reader = new FileReader(path);
        var root = IcebergParquetFieldMap.Read(reader).SelectRoot(rootId, ids);
        Assert.Equal(map ? 2 : 1, root.Columns.Length);
        using var parquet = reader.ParquetReader;
        long selectedBytes = 4;
        for (int group = 0; group < reader.NumRowGroups; group++)
        {
            using var rowGroup = parquet.RowGroup(group);
            foreach (int column in root.Columns)
            {
                using var chunk = rowGroup.MetaData.GetColumnChunkMetaData(column);
                selectedBytes += chunk.TotalCompressedSize;
            }
        }
        Assert.Equal(selectedBytes, ranges.Ranges.Sum(range => range.Length));
        byte[] bytes = File.ReadAllBytes(path);
        int footer = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(bytes.Length - 8));
        string sparse = Path.Combine(directory, Guid.NewGuid() + ".parquet");
        using (var output = File.Create(sparse))
        {
            output.SetLength(bytes.Length);
            foreach (var range in ranges.Ranges.Append(new(bytes.Length - footer - 8, footer + 8)))
            {
                output.Position = range.Offset;
                output.Write(bytes.AsSpan((int)range.Offset, (int)range.Length));
            }
        }
        var target = new IcebergParquetFile(new(sparse, bytes.Length, 3),
            new Dictionary<string, IcebergParquetFile.Column> { ["items"] = new(rootId, true) }) { SelectedFieldIds = ids };
        var relation = ParquetScan.Bind(sparse, ["items"], null, 1, target, parallelism: 4);
        var rows = Read(new Relation(relation.Schema, token => QueryResources.Execute(relation, new(), token, null)));
        Assert.Null(rows[0][0]);
        Assert.Empty(Assert.IsType<object?[]>(rows[1][0]));
        var entries = Assert.IsType<object?[]>(rows[2][0]);
        Assert.Equal(2, entries.Length);
        if (map)
        {
            Assert.Equal(new object?[] { "k", null }, Assert.IsType<object?[]>(entries[0]));
            var entry = Assert.IsType<object?[]>(entries[1]);
            Assert.Equal("other", entry[0]);
            Assert.Equal(new object?[] { 7L }, Assert.IsType<object?[]>(entry[1]));
        }
        else
        {
            Assert.Null(entries[0]);
            Assert.Equal(new object?[] { 7L }, Assert.IsType<object?[]>(entries[1]));
        }
    }

    private async Task<(JsonObject Scan, Dictionary<string, string> Sources)> Source(string source, Schema schema, object?[][] rows)
    {
        string root = Directory.CreateDirectory(Path.Combine(directory, Guid.NewGuid().ToString("N"))).FullName;
        Relation Input() => new(schema, _ => [BatchViews.Build(schema, rows.Length,
            column => ArrowValues.Build(schema[column].DataType, rows.Select(row => row[column])))]);
        if (source == "iceberg")
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["test"]);
            catalog.CreateNamespace("test");
            await catalog.WriteAsync(new(["test", "data"], IcebergWriteMode.Create, Guid.NewGuid(), IcebergDataWriter.SchemaJson(schema)),
                (target, spec, staging, token) =>
                {
                    var result = IcebergDataWriter.WriteWithDigest(Input(), target, spec, staging, token,
                        new IcebergDataWriteOptions { RowGroupRows = 2 });
                    return new(result.Files, result.InputSha256);
                });
            var table = await catalog.LoadTableAsync(["test", "data"]);
            return (new JsonObject { ["op"] = "iceberg", ["name"] = "t",
                ["pin"] = JsonSerializer.SerializeToNode(IcebergScanPin.Create(table), JsonSerializerOptions.Web) },
                new() { ["t"] = root });
        }
        string path = Path.Combine(root, "input.parquet");
        using (var writer = new FileWriter(path, schema))
        using (var batch = Input().Read(default).Single()) writer.WriteRecordBatch(batch, 2);
        if (source == "snapshot")
        {
            string metadata = Directory.CreateDirectory(Path.Combine(root, "_qengine")).FullName;
            string fragments = Directory.CreateDirectory(Path.Combine(metadata, "fragments")).FullName;
            string versions = Directory.CreateDirectory(Path.Combine(metadata, "versions")).FullName;
            string fragment = Guid.NewGuid().ToString("N") + ".parquet";
            File.Move(path, Path.Combine(fragments, fragment));
            using var bytes = new MemoryStream();
            using (var writer = new ArrowStreamWriter(bytes, schema, leaveOpen: true)) { writer.WriteStart(); writer.WriteEnd(); }
            path = Path.Combine(versions, "00000000000000000001.json");
            File.WriteAllText(path, JsonSerializer.Serialize(new { format = "qengine.parquet.snapshot", formatVersion = 1,
                version = 1, parent = 0, schema = Convert.ToBase64String(bytes.ToArray()), fragments = new[] { fragment } }));
        }
        return (new JsonObject { ["op"] = source, ["name"] = "t" }, new() { ["t"] = path });
    }

    private static object?[][] Read(Relation relation)
    {
        var rows = new List<object?[]>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    rows.Add(Enumerable.Range(0, batch.ColumnCount).Select(column => StructColumns.ReadPayload(batch.Column(column), row)).ToArray());
        return rows.ToArray();
    }

    public void Dispose() => Directory.Delete(directory, true);
}
