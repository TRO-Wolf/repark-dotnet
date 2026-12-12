using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergNestedProjectionTests : IDisposable
{
    private readonly string directory = Directory.CreateTempSubdirectory("qengine-nested-projection-").FullName;
    private const int Rows = 12;

    [Theory]
    [InlineData("struct")]
    [InlineData("list")]
    [InlineData("map")]
    public async Task RenamedReorderedPrimitiveSiblingsUseRootIdsAndFillMissingOptionalFields(string kind)
    {
        var table = await Table(kind);
        var options = new EngineOptions(BatchSize: 2) { ParquetParallelism = 3 };
        var complete = QueryEngine.BindIceberg(table, options);
        using (var first = complete.Read(default).First())
        {
            Assert.Equal(2, first.Length);
            Assert.Equal(kind, complete.Schema[0].DataType.Name);
            Assert.Equal("10", complete.Schema[0].Metadata["PARQUET:field_id"]);
            Assert.Equal(1, Assert.IsType<Int64Array>(first.Column(3)).GetValue(1));
        }
        var relation = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), options,
            new(StringComparer.Ordinal) { "id", "text", "added" });
        Assert.Equal(["text", "added", "id"], relation.Schema.FieldsList.Select(field => field.Name));
        Assert.Equal(["2", "3", "1"], relation.Schema.FieldsList.Select(field => field.Metadata["PARQUET:field_id"]));
        for (int action = 0; action < 2; action++)
        {
            var actual = new List<long?>();
            QueryMetrics? metrics = null;
            foreach (var batch in QueryResources.Execute(relation, options, default, done => metrics = done))
            {
                using (batch)
                {
                    Assert.InRange(batch.Length, 1, 2);
                    for (int row = 0; row < batch.Length; row++)
                    {
                        actual.Add(((Int64Array)batch.Column(2)).GetValue(row));
                        Assert.Equal($"value-{actual.Count - 1}", ((StringArray)batch.Column(0)).GetString(row));
                        Assert.True(batch.Column(1).IsNull(row));
                    }
                }
            }
            Assert.Equal(Enumerable.Range(0, Rows).Select(value => (long?)value), actual);
            Assert.Equal(8, metrics!.ParquetColumnChunksRead);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
        }
    }

    [Theory]
    [InlineData("struct")]
    [InlineData("list")]
    [InlineData("map")]
    public void SparseProjectionUsesPhysicalLeafOrdinalsAndNeverFetchesNestedChunks(string kind)
    {
        string path = Write(kind);
        var file = Descriptor(path);
        using var reader = new FileReader(path);
        var logical = LogicalFields("old_id", required: true);
        var predicate = JsonSerializer.SerializeToElement(new { op = "ge", left = new { col = "old_id" }, right = new { lit = 9 } });
        var plan = IcebergParquetRangePlan.Create(path, file, logical, new HashSet<int> { 1 }, predicate,
            default, new QueryResources(new()));
        Assert.Equal(new[] { 0, 1, 2 }, plan.OmittedRowGroups!.Order());
        int selected = reader.SchemaManifest.SchemaField(1).ColumnIndex;
        Assert.True(selected > 0);
        using var parquet = reader.ParquetReader;
        using var metadata = parquet.FileMetaData;
        using var selectedGroup = parquet.RowGroup(3);
        using var selectedChunk = selectedGroup.MetaData.GetColumnChunkMetaData(selected);
        Assert.Equal(4 + selectedChunk.TotalCompressedSize, plan.Ranges.Sum(range => range.Length));
        string sparse = Materialize(path, plan);
        var target = new IcebergParquetFile(new(sparse, file.FileSizeInBytes, Rows),
            new Dictionary<string, IcebergParquetFile.Column> { ["old_id"] = new(1, false) })
        { OmittedGroups = plan.OmittedRowGroups.ToHashSet() };
        var relation = ParquetScan.Bind(sparse, ["old_id"], predicate, 2, target);
        var values = new List<int?>();
        foreach (var batch in QueryResources.Execute(relation, new(), default, null))
            using (batch)
                values.AddRange(Enumerable.Range(0, batch.Length).Select(row => ((Int32Array)batch.Column(0)).GetValue(row)));
        Assert.Equal(new int?[] { 9, 10, 11 }, values);
    }

    [Theory]
    [InlineData("missing-root")]
    [InlineData("missing-child")]
    [InlineData("duplicate-root")]
    [InlineData("duplicate-child")]
    public async Task InvalidIdsInUnselectedNestedFieldsFailLocalAndSparseReads(string fault)
    {
        var table = await Table("struct", fault);
        var options = new EngineOptions();
        var relation = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), options, ["id"]);
        Assert.Throws<InvalidDataException>(() => QueryResources.Execute(relation, options, default, null).ToArray());
        string path = Assert.Single(Directory.GetFiles(directory, "part.parquet", SearchOption.AllDirectories));
        Assert.Throws<InvalidDataException>(() => IcebergParquetRangePlan.Create(path, Descriptor(path),
            LogicalFields("id"), new HashSet<int> { 1 }, null, default, new QueryResources(options)));
    }

    [Theory]
    [InlineData("struct")]
    [InlineData("list")]
    [InlineData("map")]
    public async Task NestedLeafWithTheRequestedIdCannotBindAsATopLevelField(string kind)
    {
        var table = await Table(kind, "nested-id");
        var relation = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), new(), ["id"]);
        Assert.Throws<NotSupportedException>(() => QueryResources.Execute(relation, new(), default, null).ToArray());
        string path = Assert.Single(Directory.GetFiles(directory, "part.parquet", SearchOption.AllDirectories));
        Assert.Throws<NotSupportedException>(() => IcebergParquetRangePlan.Create(path, Descriptor(path),
            LogicalFields("id"), new HashSet<int> { 1 }, null, default, new QueryResources(new())));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task StandaloneStructScanPreservesChildrenAfterEnumeratorDisposal(int readers)
    {
        var table = await Table("struct");
        var relation = QueryEngine.BindIceberg(table, new EngineOptions(BatchSize: 2) { ParquetParallelism = readers });
        using var first = relation.Read(default).First();
        Assert.Equal(2, first.Length);
        var nested = Assert.IsType<StructArray>(first.Column(0));
        var type = Assert.IsType<StructType>(relation.Schema[0].DataType);
        Assert.Equal(["11", "12"], type.Fields.Select(field => field.Metadata["PARQUET:field_id"]));
        Assert.Equal(101, Assert.IsType<Int32Array>(nested.Fields[0]).GetValue(1));
        Assert.Equal(200, Assert.IsType<Int32Array>(nested.Fields[1]).GetValue(0));
    }

    [Fact]
    public void SparseRenameDisablesNameBasedPruningAndChildIdsCannotBeSelectedAsRoots()
    {
        string path = Write("struct");
        var predicate = JsonSerializer.SerializeToElement(new { op = "ge", left = new { col = "id" }, right = new { lit = 9 } });
        var plan = IcebergParquetRangePlan.Create(path, Descriptor(path), LogicalFields("id"),
            new HashSet<int> { 1 }, predicate, default, new QueryResources(new()));
        Assert.Empty(plan.OmittedRowGroups!);
        using var reader = new FileReader(path);
        var map = IcebergParquetFieldMap.Read(reader);
        map.ValidateSelection([10]);
        Assert.Throws<NotSupportedException>(() => map.ValidateSelection([11]));
    }

    [Fact]
    public void SparseLegacyNameMappingValidatesUnselectedSubtreesAndRevalidatesTheReader()
    {
        string path = Write("struct", "legacy");
        var json = JsonNode.Parse(LogicalMetadata("old_id").RawJson.GetRawText())!.AsObject();
        json["properties"]!["schema.name-mapping.default"] = """
            [{"field-id":10,"names":["nested"],"fields":[{"field-id":11,"names":["a"]},{"field-id":12,"names":["b"]}]},
             {"field-id":1,"names":["old_id"]},{"field-id":2,"names":["text"]}]
            """;
        var metadata = IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(json.ToJsonString()));
        using (var reader = new FileReader(path))
            Assert.Throws<InvalidDataException>(() => IcebergParquetFieldMap.Read(reader));
        var options = new EngineOptions(BatchSize: 2) { ParquetParallelism = 3 };
        var plan = IcebergParquetRangePlan.Create(path, Descriptor(path), metadata.CurrentSchema.Fields.ToArray(),
            new HashSet<int> { 1 }, null, default, new QueryResources(options), nameMapping: metadata.NameMapping);
        string sparse = Materialize(path, plan);
        var target = new IcebergParquetFile(new(sparse, new FileInfo(path).Length, Rows),
            new Dictionary<string, IcebergParquetFile.Column> { ["old_id"] = new(1, false) })
        { NameMapping = metadata.NameMapping };
        var scan = ParquetScan.Bind(sparse, ["old_id"], null, 2, target, 3);
        var actual = new List<int?>();
        foreach (var batch in QueryResources.Execute(scan, options, default, null))
            using (batch)
                actual.AddRange(Enumerable.Range(0, batch.Length).Select(row => ((Int32Array)batch.Column(0)).GetValue(row)));
        Assert.Equal(Enumerable.Range(0, Rows).Select(value => (int?)value), actual);
    }

    private async Task<IcebergTable> Table(string kind, string? fault = null)
    {
        var catalog = IcebergLocalCatalog.OpenWritable(Path.Combine(directory, "warehouse"), ["test"]);
        catalog.CreateNamespace("test");
        string schema = """{"type":"struct","schema-id":0,"fields":[{"id":2,"name":"text","required":true,"type":"string"},{"id":3,"name":"added","required":false,"type":"long"},{"id":1,"name":"id","required":false,"type":"long"}]}""";
        await catalog.WriteAsync(new(["test", "table"], IcebergWriteMode.Create, Guid.NewGuid(), schema), (_, staging, _) =>
        {
            string path = Write(kind, fault, staging);
            return new([Descriptor(path)], Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(path))));
        });
        var table = await catalog.LoadTableAsync(["test", "table"]);
        // Represent a current schema retaining the physical nested root, while
        // primitive siblings have been renamed, reordered, promoted, or added.
        var metadata = JsonNode.Parse(table.Metadata.RawJson.GetRawText())!.AsObject();
        var type = kind switch
        {
            "struct" => """{"type":"struct","fields":[{"id":11,"name":"a","required":true,"type":"int"},{"id":12,"name":"b","required":true,"type":"int"}]}""",
            "list" => """{"type":"list","element-id":11,"element-required":true,"element":"int"}""",
            _ => """{"type":"map","key-id":11,"key":"int","value-id":12,"value-required":true,"value":"int"}"""
        };
        metadata["schemas"]![0]!["fields"]!.AsArray().Insert(0,
            new JsonObject { ["id"] = 10, ["name"] = "nested", ["required"] = true, ["type"] = JsonNode.Parse(type) });
        metadata["last-column-id"] = 12;
        string location = Path.Combine(Path.GetDirectoryName(new Uri(table.MetadataLocation).LocalPath)!, "projection.metadata.json");
        File.WriteAllText(location, metadata.ToJsonString());
        return await IcebergTable.LoadAsync(table.Files, new Uri(location).AbsoluteUri);
    }

    private string Write(string kind, string? fault = null, string? staging = null)
    {
        int rootId = fault is "missing-root" or "legacy" ? 0 : fault == "duplicate-root" ? 1 : 10;
        int childId = fault is "missing-child" or "legacy" ? 0 : fault is "duplicate-child" or "nested-id" ? 1 : 11;
        IArrowType nested = kind switch
        {
            "struct" => new StructType([Field("a", Int32Type.Default, childId), Field("b", Int32Type.Default, fault == "legacy" ? 0 : 12)]),
            "list" => new ListType(Field("element", Int32Type.Default, childId)),
            "map" => new MapType(Field("key", Int32Type.Default, childId), Field("value", Int32Type.Default, 12)),
            _ => throw new ArgumentException(nameof(kind))
        };
        var schema = new Schema([Field("nested", nested, rootId), Field("old_id", Int32Type.Default, fault == "legacy" ? 0 : fault == "nested-id" ? 4 : 1),
            Field("text", StringType.Default, fault == "legacy" ? 0 : 2)], null);
        var offsets = new ArrowBuffer.Builder<int>().AppendRange(Enumerable.Range(0, Rows + 1)).Build();
        IArrowArray values = nested switch
        {
            StructType structure => new StructArray(structure, Rows, [Numbers(100), Numbers(200)], ArrowBuffer.Empty),
            MapType map => new MapArray(map, Rows, offsets,
                new StructArray(map.KeyValueType, Rows, [Numbers(100), Numbers(200)], ArrowBuffer.Empty), ArrowBuffer.Empty),
            _ => new ListArray(nested, Rows, offsets, Numbers(100), ArrowBuffer.Empty)
        };
        string path = Path.Combine(staging ?? directory, "part.parquet");
        using (var writer = new FileWriter(path, schema))
        using (var batch = new RecordBatch(schema, [values, Numbers(0),
            new StringArray.Builder().AppendRange(Enumerable.Range(0, Rows).Select(row => $"value-{row}")).Build()], Rows))
            writer.WriteRecordBatch(batch, 3);
        return path;
    }

    private static Field Field(string name, IArrowType type, int id) => new(name, type, false,
        id <= 0 ? null : new Dictionary<string, string> { ["PARQUET:field_id"] = id.ToString(System.Globalization.CultureInfo.InvariantCulture) });
    private static Int32Array Numbers(int start) => new Int32Array.Builder().AppendRange(Enumerable.Range(start, Rows)).Build();
    private static IcebergDataFile Descriptor(string path) => new()
    {
        Content = IcebergFileContent.Data, FilePath = new Uri(path).AbsoluteUri, FileFormat = "PARQUET",
        RecordCount = Rows, FileSizeInBytes = new FileInfo(path).Length, Partition = new Dictionary<int, object?>()
    };
    private static IcebergNestedField[] LogicalFields(string name, bool required = false) =>
        LogicalMetadata(name, required).CurrentSchema.Fields.ToArray();

    private static IcebergTableMetadata LogicalMetadata(string name, bool required = false)
    {
        var json = """{"format-version":2,"table-uuid":"41004a7c-7576-45cd-a1f6-216c0060d089","location":"file:///tmp/synthetic-nested-projection","last-sequence-number":0,"last-updated-ms":0,"last-column-id":1,"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"$name","required":$required,"type":"int"}]}],"current-schema-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":999,"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,"properties":{}}"""
            .Replace("$name", name, StringComparison.Ordinal).Replace("$required", required ? "true" : "false", StringComparison.Ordinal);
        return IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(json));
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
            Assert.InRange(range.Offset, 0, bytes.Length);
            Assert.InRange(range.End, range.Offset, bytes.Length);
            output.Position = range.Offset;
            output.Write(bytes.AsSpan((int)range.Offset, (int)range.Length));
        }
        return path;
    }

    public void Dispose() => Directory.Delete(directory, true);
}
