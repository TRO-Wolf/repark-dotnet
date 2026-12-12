using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;
using Array = System.Array;

namespace QEngine.Tests;

public sealed class IcebergCollectionRangeTests : IDisposable
{
    private const int Rows = 12;
    private readonly string directory = Directory.CreateTempSubdirectory("qengine-collection-ranges-").FullName;

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void WholeCollectionSparseReadsFetchAllTheirLeavesAndNoUnselectedSiblings(int parallelism)
    {
        string path = Write();
        var options = new EngineOptions(BatchSize: 1) { ParquetParallelism = parallelism };
        var predicate = JsonSerializer.SerializeToElement(new { op = "ge", left = new { col = "id" }, right = new { lit = 6 } });
        var plan = IcebergParquetRangePlan.Create(path, Descriptor(path), [], new HashSet<int> { 1, 10, 20 },
            predicate, default, new QueryResources(options));
        Assert.Equal([0, 1], plan.OmittedRowGroups!.Order().ToArray());
        AssertBytes(path, plan, [1, 10, 20], null, [2, 3]);
        string sparse = Materialize(path, plan);
        var target = new IcebergParquetFile(new(sparse, new FileInfo(path).Length, Rows),
            new Dictionary<string, IcebergParquetFile.Column>
            {
                ["items"] = new(10, true), ["entries"] = new(20, true), ["id"] = new(1, false)
            }) { OmittedGroups = plan.OmittedRowGroups.ToHashSet() };
        var relation = ParquetScan.Bind(sparse, ["items", "entries", "id"], predicate, 1, target, parallelism);
        CheckRows(relation);
        // Plain Parquet must select the same nested leaves in the original
        // file, without relying on Iceberg's field-ID projection.
        CheckRows(ParquetScan.Bind(path, ["items", "entries", "id"], predicate, 1, parallelism: parallelism));

        void CheckRows(Relation scan)
        {
            var ids = new List<int>();
            QueryMetrics? metrics = null;
            foreach (var batch in QueryResources.Execute(scan, options, default, result => metrics = result))
            {
                using (batch)
                {
                    int id = Assert.IsType<Int32Array>(batch.Column(2)).GetValue(0)!.Value;
                    ids.Add(id);
                    Assert.Equal(JsonSerializer.Serialize(ListRow(id)), JsonSerializer.Serialize(StructColumns.ReadPayload(batch.Column(0), 0)));
                    Assert.Equal(JsonSerializer.Serialize(MapRow(id)), JsonSerializer.Serialize(StructColumns.ReadPayload(batch.Column(1), 0)));
                }
            }
            Assert.Equal(Enumerable.Range(6, 6), ids);
            Assert.Equal(10, metrics!.ParquetColumnChunksRead);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void CollectionOnlyStructWitnessRetainsParentNullsIncludingNullAndEmptyChildren(int parallelism)
    {
        string path = Write();
        var selected = new HashSet<int> { 30, 99 };
        var options = new EngineOptions(BatchSize: 1) { ParquetParallelism = parallelism };
        var plan = IcebergParquetRangePlan.Create(path, Descriptor(path), [], new HashSet<int> { 30 },
            null, default, new QueryResources(options), selectedFieldIds: selected);
        AssertBytes(path, plan, [30], selected, [0, 1, 2, 3]);
        using (var reader = new FileReader(path))
        {
            var map = IcebergParquetFieldMap.Read(reader);
            Assert.Single(map.SelectRoot(30, selected).Columns);
            Assert.Equal(3, map.Roots[30].Columns.Length);
        }
        string sparse = Materialize(path, plan);
        var target = new IcebergParquetFile(new(sparse, new FileInfo(path).Length, Rows),
            new Dictionary<string, IcebergParquetFile.Column> { ["parent"] = new(30, true) }) { SelectedFieldIds = selected };
        var relation = ParquetScan.Bind(sparse, ["parent"], null, 1, target, parallelism);
        int count = 0;
        foreach (var batch in QueryResources.Execute(relation, options, default, null))
        {
            using (batch)
            {
                var parent = Assert.IsType<StructArray>(batch.Column(0));
                Assert.Equal(count != 7, parent.IsValid(0));
                Assert.Single(parent.Fields);
                Assert.IsType<ListArray>(parent.Fields[0]);
                if (count == 8) Assert.True(parent.Fields[0].IsNull(0));
                if (count == 9) Assert.Equal("[]", JsonSerializer.Serialize(StructColumns.ReadPayload(parent.Fields[0], 0)));
                count++;
            }
        }
        Assert.Equal(Rows, count);
    }

    [Theory]
    [InlineData("list")]
    [InlineData("map")]
    public void BindingPinsEveryCollectionDescendantEvenWhenItsSiblingIsNotDecoded(string kind)
    {
        string path = Write();
        long length = new FileInfo(path).Length;
        var target = new IcebergParquetFile(new(path, length, Rows),
            new Dictionary<string, IcebergParquetFile.Column> { [kind == "list" ? "items" : "entries"] = new(kind == "list" ? 10 : 20, true) });
        var relation = ParquetScan.Bind(path, [kind == "list" ? "items" : "entries"], null, 1, target);
        Write(kind);
        Assert.Equal(length, new FileInfo(path).Length);
        Assert.Throws<InvalidDataException>(() => relation.Read(default).ToArray());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task MissingNativeChildUsesACollectionWitnessWithoutLosingTheParent(int parallelism)
    {
        string source = Write();
        var catalog = IcebergLocalCatalog.OpenWritable(Path.Combine(directory, "warehouse"), ["test"]);
        catalog.CreateNamespace("test");
        const string initial = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"int"}]}""";
        await catalog.WriteAsync(new(["test", "table"], IcebergWriteMode.Create, Guid.NewGuid(), initial), (_, staging, _) =>
        {
            string path = Path.Combine(staging, "part.parquet");
            File.Copy(source, path);
            return new([Descriptor(path)], Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(path))));
        });
        var table = await catalog.LoadTableAsync(["test", "table"]);
        var metadata = JsonNode.Parse(table.Metadata.RawJson.GetRawText())!;
        metadata["schemas"]![0] = JsonNode.Parse("""{"type":"struct","schema-id":0,"fields":[{"id":30,"name":"parent","required":false,"type":{"type":"struct","fields":[{"id":99,"name":"added","required":false,"type":"long"}]}}]}""");
        metadata["last-column-id"] = 99;
        string location = Path.Combine(Path.GetDirectoryName(new Uri(table.MetadataLocation).LocalPath)!, "witness.metadata.json");
        File.WriteAllText(location, metadata.ToJsonString());
        table = await IcebergTable.LoadAsync(table.Files, new Uri(location).AbsoluteUri);
        var consumer = JsonSerializer.SerializeToElement(new
        {
            op = "project", columns = new[] { new { name = "added", expr = new { op = "getField", arg = new { col = "parent" }, field = "added" } } }
        });
        var input = JsonSerializer.SerializeToElement(new { op = "iceberg" });
        var selection = IcebergFieldSelection.TryPlan(consumer, ref input, new());
        Assert.NotNull(selection);
        var options = new EngineOptions(BatchSize: 1) { ParquetParallelism = parallelism };
        var relation = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), options, selection: selection);
        int count = 0;
        QueryMetrics? metrics = null;
        foreach (var batch in QueryResources.Execute(relation, options, default, result => metrics = result))
        {
            using (batch)
            {
                var parent = Assert.IsType<StructArray>(batch.Column(0));
                Assert.Equal(count != 7, parent.IsValid(0));
                Assert.True(Assert.Single(parent.Fields).IsNull(0));
                count++;
            }
        }
        Assert.Equal(Rows, count);
        Assert.Equal(4, metrics!.ParquetColumnChunksRead);
    }

    private string Write(string? changed = null)
    {
        var item = new StructType([Field("number", Int32Type.Default, 12, true), Field("text", StringType.Default, changed == "list" ? 14 : 13, true)]);
        var list = new ListType(Field("element", item, 11, true));
        var map = new MapType(Field("key", Int32Type.Default, 21),
            Field("value", new ListType(Field("element", StringType.Default, changed == "map" ? 24 : 23, true)), 22, true));
        var parent = new StructType([Field("small", new ListType(Field("element", Int32Type.Default, 32)), 31, true),
            Field("large", new MapType(Field("key", Int32Type.Default, 34), Field("value", Int32Type.Default, 35)), 33, true)]);
        var schema = new Schema([Field("items", list, 10, true), Field("entries", map, 20, true),
            Field("parent", parent, 30, true), Field("ignored", StringType.Default, 40), Field("id", Int32Type.Default, 1)], null);
        using var batch = new RecordBatch(schema,
            [ArrowValues.Build(list, Enumerable.Range(0, Rows).Select(ListRow)),
                ArrowValues.Build(map, Enumerable.Range(0, Rows).Select(MapRow)),
                ArrowValues.Build(parent, Enumerable.Range(0, Rows).Select(row => row == 7 ? null : new object?[]
                {
                    row == 8 ? null : row == 9 ? Array.Empty<object?>() : new object?[] { row },
                    new object?[] { new object?[] { row, row } }
                })),
                new StringArray.Builder().AppendRange(Enumerable.Repeat(new string('x', 4096), Rows)).Build(),
                new Int32Array.Builder().AppendRange(Enumerable.Range(0, Rows)).Build()], Rows);
        string path = Path.Combine(directory, "collections.parquet");
        using var writer = new FileWriter(path, schema);
        writer.WriteRecordBatch(batch, 3);
        return path;
    }

    private static object? ListRow(int row) => row == 7 ? null : row == 8 ? Array.Empty<object?>() :
        new object?[] { new object?[] { row, $"v{row}" }, row == 9 ? null : new object?[] { row + 100, "tail" } };
    private static object? MapRow(int row) => row == 7 ? null : row == 8 ? Array.Empty<object?>() :
        new object?[] { new object?[] { row, row == 9 ? null : new object?[] { $"v{row}", null } } };
    private static Field Field(string name, IArrowType type, int id, bool nullable = false) => new(name, type, nullable,
        new Dictionary<string, string> { ["PARQUET:field_id"] = id.ToString(System.Globalization.CultureInfo.InvariantCulture) });
    private static IcebergDataFile Descriptor(string path) => new()
    {
        Content = IcebergFileContent.Data, FilePath = new Uri(path).AbsoluteUri, FileFormat = "PARQUET",
        RecordCount = Rows, FileSizeInBytes = new FileInfo(path).Length, Partition = new Dictionary<int, object?>()
    };

    private static void AssertBytes(string path, IcebergSparseReadPlan plan, int[] roots, HashSet<int>? selection, int[] groups)
    {
        using var reader = new FileReader(path);
        var map = IcebergParquetFieldMap.Read(reader);
        int[] columns = roots.SelectMany(root => map.SelectRoot(root, selection).Columns).ToArray();
        using var parquet = reader.ParquetReader;
        long expected = 4;
        foreach (int group in groups)
        {
            using var rowGroup = parquet.RowGroup(group);
            foreach (int column in columns)
            {
                using var chunk = rowGroup.MetaData.GetColumnChunkMetaData(column);
                expected += chunk.TotalCompressedSize;
            }
        }
        Assert.Equal(expected, plan.Ranges.Sum(range => range.Length));
    }

    private string Materialize(string source, IcebergSparseReadPlan plan)
    {
        byte[] bytes = File.ReadAllBytes(source);
        int footer = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(bytes.Length - 8));
        string path = Path.Combine(directory, "sparse.parquet");
        using var output = File.Create(path);
        output.SetLength(bytes.Length);
        foreach (var range in plan.Ranges.Append(new(bytes.Length - 8 - footer, footer + 8)))
        {
            output.Position = range.Offset;
            output.Write(bytes.AsSpan((int)range.Offset, (int)range.Length));
        }
        return path;
    }

    public void Dispose() => Directory.Delete(directory, true);
}
