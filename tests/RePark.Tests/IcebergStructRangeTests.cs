using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergStructRangeTests : IDisposable
{
    private const int Rows = 12;
    private readonly string directory = Directory.CreateTempSubdirectory("qengine-struct-ranges-").FullName;

    [Theory]
    [InlineData(1, false)]
    [InlineData(3, false)]
    [InlineData(1, true)]
    [InlineData(3, true)]
    public void SparseStructProjectionFetchesEveryLeafAndPreservesNestedValidity(int parallelism, bool largeStrings)
    {
        string path = Write(largeStrings: largeStrings);
        var file = Descriptor(path);
        using var expression = JsonDocument.Parse("""{"op":"ge","left":{"col":"id"},"right":{"lit":6}}""");
        var options = new EngineOptions(BatchSize: 2) { ParquetParallelism = parallelism };
        var plan = IcebergParquetRangePlan.Create(path, file, Logical(), new HashSet<int> { 1, 10 },
            expression.RootElement, default, new QueryResources(options));
        Assert.Equal(new[] { 0, 1 }, plan.OmittedRowGroups!.Order());
        using (var reader = new FileReader(path))
        {
            var map = IcebergParquetFieldMap.Read(reader);
            Assert.Equal(3, map.Roots[10].Columns.Length);
            Assert.Equal("11", Assert.IsType<StructType>(map.Roots[10].Field.DataType).Fields[0].Metadata["PARQUET:field_id"]);
            using var parquet = reader.ParquetReader;
            long expected = 4;
            foreach (int group in new[] { 2, 3 })
            {
                using var rowGroup = parquet.RowGroup(group);
                foreach (int column in map.Roots[10].Columns.Concat(map.Roots[1].Columns))
                {
                    using var chunk = rowGroup.MetaData.GetColumnChunkMetaData(column);
                    expected += chunk.TotalCompressedSize;
                }
            }
            Assert.Equal(expected, plan.Ranges.Sum(range => range.Length));
        }
        string sparse = Materialize(path, plan);
        var target = new IcebergParquetFile(new(sparse, file.FileSizeInBytes, Rows),
            new Dictionary<string, IcebergParquetFile.Column> { ["payload"] = new(10, true), ["id"] = new(1, false) })
        { OmittedGroups = plan.OmittedRowGroups.ToHashSet() };
        var relation = ParquetScan.Bind(sparse, ["payload", "id"], expression.RootElement, 2, target, parallelism);
        var payloadType = Assert.IsType<StructType>(relation.Schema.GetFieldByIndex(0).DataType);
        Assert.Equal("13", Assert.IsType<StructType>(payloadType.Fields[1].DataType).Fields[0].Metadata["PARQUET:field_id"]);
        CheckRows(relation);
        // Plain Parquet must select the same nested leaves in the original
        // file, without relying on Iceberg's field-ID projection.
        CheckRows(ParquetScan.Bind(path, ["payload", "id"], expression.RootElement, 2, parallelism: parallelism));

        void CheckRows(Relation scan)
        {
            QueryMetrics? metrics = null;
            var ids = new List<int>();
            foreach (var batch in QueryResources.Execute(scan, options, default, done => metrics = done))
            {
                using (batch)
                {
                    var payload = Assert.IsType<StructArray>(batch.Column(0));
                    for (int row = 0; row < batch.Length; row++)
                    {
                        int id = ((Int32Array)batch.Column(1)).GetValue(row)!.Value;
                        ids.Add(id);
                        Assert.Equal(id != 7, payload.IsValid(row));
                        if (payload.IsNull(row)) continue;
                        Assert.Equal($"value-{id}", Assert.IsType<StringArray>(payload.Fields[0]).GetString(row));
                        var nested = Assert.IsType<StructArray>(payload.Fields[1]);
                        Assert.Equal(id != 8, nested.IsValid(row));
                        if (nested.IsNull(row)) continue;
                        Assert.Equal(id + 100, ((Int32Array)nested.Fields[0]).GetValue(row));
                        Assert.Equal(id + 200, ((Int32Array)nested.Fields[1]).GetValue(row));
                    }
                }
            }
            Assert.Equal(Enumerable.Range(6, 6), ids);
            Assert.Equal(8, metrics!.ParquetColumnChunksRead);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
        }
    }

    [Fact]
    public void MissingLogicalIdWithReusedNameCannotPruneThePhysicalReplacement()
    {
        string path = Write();
        using var expression = JsonDocument.Parse("""{"op":"ge","left":{"col":"id"},"right":{"lit":99}}""");
        var logical = Logical(id: 99);
        var plan = IcebergParquetRangePlan.Create(path, Descriptor(path), logical, new HashSet<int> { 10, 99 },
            expression.RootElement, default, new QueryResources(new()));
        Assert.Empty(plan.OmittedRowGroups!);
    }

    [Fact]
    public void ChangedNestedFieldIdsAfterBindingFailEvenWhenFileSizeAndTypesMatch()
    {
        string path = Write();
        long size = new FileInfo(path).Length;
        var target = new IcebergParquetFile(new(path, size, Rows),
            new Dictionary<string, IcebergParquetFile.Column> { ["payload"] = new(10, true) });
        var relation = ParquetScan.Bind(path, ["payload"], null, 2, target);
        Write(childId: 15);
        Assert.Equal(size, new FileInfo(path).Length);
        Assert.Throws<InvalidDataException>(() => QueryResources.Execute(relation, new(), default, null).ToArray());
    }

    [Theory]
    [InlineData(1, false)]
    [InlineData(3, false)]
    [InlineData(1, true)]
    [InlineData(3, true)]
    public void SparseLeafSelectionUsesIdsAndOnlyFetchesSelectedChunks(int parallelism, bool reordered)
    {
        string path = Write(reordered: reordered);
        using var expression = JsonDocument.Parse("""{"op":"ge","left":{"col":"id"},"right":{"lit":6}}""");
        var selected = new HashSet<int> { 10, 12, 13 };
        var options = new EngineOptions(BatchSize: 2) { ParquetParallelism = parallelism };
        var plan = IcebergParquetRangePlan.Create(path, Descriptor(path), Logical(), new HashSet<int> { 1, 10 },
            expression.RootElement, default, new QueryResources(options), selectedFieldIds: selected);
        AssertSelectedBytes(path, plan, selected, [2, 3]);
        string sparse = Materialize(path, plan);
        var target = new IcebergParquetFile(new(sparse, new FileInfo(path).Length, Rows),
            new Dictionary<string, IcebergParquetFile.Column> { ["payload"] = new(10, true), ["id"] = new(1, false) })
        { SelectedFieldIds = selected, OmittedGroups = plan.OmittedRowGroups!.ToHashSet() };
        var relation = ParquetScan.Bind(sparse, ["payload", "id"], expression.RootElement, 2, target, parallelism);
        var payload = Assert.IsType<StructType>(relation.Schema[0].DataType);
        Assert.Equal("inner", Assert.Single(payload.Fields).Name);
        Assert.Equal("13", Assert.Single(Assert.IsType<StructType>(payload.Fields[0].DataType).Fields).Metadata["PARQUET:field_id"]);
        QueryMetrics? metrics = null;
        var ids = new List<int>();
        foreach (var batch in QueryResources.Execute(relation, options, default, done => metrics = done))
        {
            using (batch)
            {
                var parent = Assert.IsType<StructArray>(batch.Column(0));
                var inner = Assert.IsType<StructArray>(Assert.Single(parent.Fields));
                var values = Assert.IsType<Int32Array>(Assert.Single(inner.Fields));
                for (int row = 0; row < batch.Length; row++)
                {
                    int id = ((Int32Array)batch.Column(1)).GetValue(row)!.Value;
                    ids.Add(id);
                    Assert.Equal(id != 7, parent.IsValid(row));
                    if (parent.IsNull(row)) continue;
                    Assert.Equal(id != 8, inner.IsValid(row));
                    if (inner.IsValid(row)) Assert.Equal(id + 100, values.GetValue(row));
                }
            }
        }
        Assert.Equal(Enumerable.Range(6, 6), ids);
        Assert.Equal(4, metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(1, true)]
    [InlineData(3, true)]
    [InlineData(1, false)]
    [InlineData(3, false)]
    public void MissingSelectedChildReadsOneWitnessAtTheDeepestExistingStruct(int parallelism, bool innerExists)
    {
        string path = Write(largeStrings: !innerExists);
        var selected = innerExists ? new HashSet<int> { 10, 12, 99 } : new HashSet<int> { 10, 99 };
        var options = new EngineOptions(BatchSize: 2) { ParquetParallelism = parallelism };
        var plan = IcebergParquetRangePlan.Create(path, Descriptor(path), Logical(), new HashSet<int> { 10 },
            null, default, new QueryResources(options), selectedFieldIds: selected);
        AssertSelectedBytes(path, plan, selected, [0, 1, 2, 3], includeId: false);
        string sparse = Materialize(path, plan);
        var target = new IcebergParquetFile(new(sparse, new FileInfo(path).Length, Rows),
            new Dictionary<string, IcebergParquetFile.Column> { ["payload"] = new(10, true) }) { SelectedFieldIds = selected };
        var relation = ParquetScan.Bind(sparse, ["payload"], null, 2, target, parallelism);
        var type = Assert.IsType<StructType>(relation.Schema[0].DataType);
        Assert.Equal(innerExists ? "inner" : "old_text", Assert.Single(type.Fields).Name);
        int id = 0;
        QueryMetrics? metrics = null;
        foreach (var batch in QueryResources.Execute(relation, options, default, done => metrics = done))
        {
            using (batch)
            {
                var parent = Assert.IsType<StructArray>(batch.Column(0));
                for (int row = 0; row < batch.Length; row++, id++)
                {
                    Assert.Equal(id != 7, parent.IsValid(row));
                    if (parent.IsValid(row) && innerExists)
                        Assert.Equal(id != 8, Assert.IsType<StructArray>(Assert.Single(parent.Fields)).IsValid(row));
                    if (parent.IsValid(row) && !innerExists)
                        Assert.Equal($"value-{id}", Assert.IsType<StringArray>(Assert.Single(parent.Fields)).GetString(row));
                }
            }
        }
        Assert.Equal(Rows, id);
        Assert.Equal(4, metrics!.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void SelectionKeepsOriginalMapAndUnmentionedRootsWholeAndPinsUnselectedChildIds()
    {
        string path = Write();
        using (var reader = new FileReader(path))
        {
            var map = IcebergParquetFieldMap.Read(reader);
            Assert.Equal(3, map.SelectRoot(10, new HashSet<int> { 1 }).Columns.Length);
            Assert.Single(map.SelectRoot(10, new HashSet<int> { 10, 12, 13 }).Columns);
            Assert.Equal(3, map.Roots[10].Columns.Length);
        }
        long size = new FileInfo(path).Length;
        var target = new IcebergParquetFile(new(path, size, Rows),
            new Dictionary<string, IcebergParquetFile.Column> { ["payload"] = new(10, true) })
        { SelectedFieldIds = new HashSet<int> { 10, 12, 13 } };
        var relation = ParquetScan.Bind(path, ["payload"], null, 2, target);
        Write(otherChildId: 15);
        Assert.Equal(size, new FileInfo(path).Length);
        Assert.Throws<InvalidDataException>(() => QueryResources.Execute(relation, new(), default, null).ToArray());
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void MissingChildWitnessSkipsCollectionSiblingsAndStillPinsTheirIdentities(int parallelism)
    {
        string path = Path.Combine(directory, "part.parquet");
        WriteWithCollection(22);
        var selected = new HashSet<int> { 10, 99 };
        var plan = IcebergParquetRangePlan.Create(path, Descriptor(path), Logical(), new HashSet<int> { 10 },
            null, default, new QueryResources(new()), selectedFieldIds: selected);
        AssertSelectedBytes(path, plan, selected, [0, 1, 2, 3], includeId: false);
        string sparse = Materialize(path, plan);
        long size = new FileInfo(path).Length;
        var options = new EngineOptions(BatchSize: 2) { ParquetParallelism = parallelism };
        var relation = Bind(sparse);
        Assert.Equal("witness", Assert.Single(Assert.IsType<StructType>(relation.Schema[0].DataType).Fields).Name);
        int id = 0;
        QueryMetrics? metrics = null;
        foreach (var batch in QueryResources.Execute(relation, options, default, done => metrics = done))
        {
            using (batch)
            {
                var parent = Assert.IsType<StructArray>(batch.Column(0));
                for (int row = 0; row < batch.Length; row++, id++)
                {
                    Assert.Equal(id != 7, parent.IsValid(row));
                    if (parent.IsValid(row)) Assert.Equal(id, Assert.IsType<Int32Array>(Assert.Single(parent.Fields)).GetValue(row));
                }
            }
        }
        Assert.Equal(Rows, id);
        Assert.Equal(4, metrics!.ParquetColumnChunksRead);
        var pinned = Bind(path);
        WriteWithCollection(23);
        Assert.Equal(size, new FileInfo(path).Length);
        Assert.Throws<InvalidDataException>(() => QueryResources.Execute(pinned, options, default, null).ToArray());

        Relation Bind(string input) => ParquetScan.Bind(input, ["payload"], null, 2,
            new IcebergParquetFile(new(input, size, Rows),
                new Dictionary<string, IcebergParquetFile.Column> { ["payload"] = new(10, true) })
            { SelectedFieldIds = selected }, parallelism);

        void WriteWithCollection(int elementId)
        {
            var list = new ListType(Field("element", Int32Type.Default, elementId));
            var type = new StructType([Field("ignored", list, 21), Field("witness", Int32Type.Default, 11)]);
            var schema = new Schema([Field("payload", type, 10, true), Field("id", Int32Type.Default, 1)], null);
            var validity = new ArrowBuffer.BitmapBuilder();
            for (int row = 0; row < Rows; row++) validity.Append(row != 7);
            using var batch = new RecordBatch(schema,
                [new StructArray(type, Rows,
                    [new ListArray(list, Rows, new ArrowBuffer.Builder<int>().AppendRange(Enumerable.Range(0, Rows + 1)).Build(),
                        Numbers(100), ArrowBuffer.Empty), Numbers(0)], validity.Build(), 1), Numbers(0)], Rows);
            using var writer = new FileWriter(path, schema);
            writer.WriteRecordBatch(batch, 3);
        }
    }

    private static void AssertSelectedBytes(string path, IcebergSparseReadPlan plan, HashSet<int> selected,
        int[] groups, bool includeId = true)
    {
        using var reader = new FileReader(path);
        var map = IcebergParquetFieldMap.Read(reader);
        var columns = map.SelectRoot(10, selected).Columns.Concat(includeId ? map.Roots[1].Columns : []);
        using var parquet = reader.ParquetReader;
        long expected = 4;
        foreach (int index in groups)
        {
            using var group = parquet.RowGroup(index);
            foreach (int column in columns)
            {
                using var chunk = group.MetaData.GetColumnChunkMetaData(column);
                expected += chunk.TotalCompressedSize;
            }
        }
        Assert.Equal(expected, plan.Ranges.Sum(range => range.Length));
    }

    private string Write(int childId = 13, bool largeStrings = false, bool reordered = false, int otherChildId = 14)
    {
        var inner = new StructType(reordered
            ? [Field("y", Int32Type.Default, otherChildId), Field("x", Int32Type.Default, childId)]
            : [Field("x", Int32Type.Default, childId), Field("y", Int32Type.Default, otherChildId)]);
        var payload = new StructType([Field("old_text", largeStrings ? LargeStringType.Default : StringType.Default, 11),
            Field("inner", inner, 12, true)]);
        var schema = new Schema([Field("wide", StringType.Default, 20), Field("payload", payload, 10, true),
            Field("id", Int32Type.Default, 1)], null);
        var innerValidity = new ArrowBuffer.BitmapBuilder();
        var parentValidity = new ArrowBuffer.BitmapBuilder();
        for (int row = 0; row < Rows; row++)
        {
            innerValidity.Append(row != 8);
            parentValidity.Append(row != 7);
        }
        using var batch = new RecordBatch(schema,
            [new StringArray.Builder().AppendRange(Enumerable.Range(0, Rows).Select(row => new string((char)('A' + row), 4096))).Build(),
                new StructArray(payload, Rows,
                    [Text(),
                        new StructArray(inner, Rows, reordered ? [Numbers(200), Numbers(100)] : [Numbers(100), Numbers(200)],
                            innerValidity.Build(), 1)], parentValidity.Build(), 1), Numbers(0)], Rows);
        string path = Path.Combine(directory, "part.parquet");
        using var writer = new FileWriter(path, schema);
        writer.WriteRecordBatch(batch, 3);
        return path;

        IArrowArray Text()
        {
            var values = Enumerable.Range(0, Rows).Select(row => $"value-{row}");
            return largeStrings ? new LargeStringArray.Builder().AppendRange(values).Build()
                : new StringArray.Builder().AppendRange(values).Build();
        }
    }

    private string Materialize(string path, IcebergSparseReadPlan plan)
    {
        byte[] bytes = File.ReadAllBytes(path);
        int footer = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(bytes.Length - 8));
        string sparse = Path.Combine(directory, "sparse.parquet");
        using var output = File.Create(sparse);
        output.SetLength(bytes.Length);
        foreach (var range in plan.Ranges.Append(new(bytes.Length - 8 - footer, footer + 8)))
        {
            output.Position = range.Offset;
            output.Write(bytes.AsSpan((int)range.Offset, (int)range.Length));
        }
        return sparse;
    }

    private static Field Field(string name, IArrowType type, int id, bool nullable = false) => new(name, type, nullable,
        new Dictionary<string, string> { ["PARQUET:field_id"] = id.ToString(System.Globalization.CultureInfo.InvariantCulture) });
    private static Int32Array Numbers(int start) => new Int32Array.Builder().AppendRange(Enumerable.Range(start, Rows)).Build();
    private static IcebergDataFile Descriptor(string path) => new()
    {
        Content = IcebergFileContent.Data, FilePath = new Uri(path).AbsoluteUri, FileFormat = "PARQUET",
        RecordCount = Rows, FileSizeInBytes = new FileInfo(path).Length, Partition = new Dictionary<int, object?>()
    };
    private static IcebergNestedField[] Logical(int id = 1)
    {
        string json = """{"format-version":2,"table-uuid":"41004a7c-7576-45cd-a1f6-216c0060d089","location":"file:///tmp/synthetic-struct-ranges","last-sequence-number":0,"last-updated-ms":0,"last-column-id":99,"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":$id,"name":"id","required":false,"type":"int"},{"id":10,"name":"payload","required":false,"type":{"type":"struct","fields":[{"id":11,"name":"text","required":false,"type":"string"},{"id":12,"name":"inner","required":false,"type":{"type":"struct","fields":[{"id":13,"name":"x","required":true,"type":"int"},{"id":14,"name":"y","required":true,"type":"int"}]}}]}}]}],"current-schema-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":999,"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,"properties":{}}"""
            .Replace("$id", id.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparison.Ordinal);
        return IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(json)).CurrentSchema.Fields.ToArray();
    }

    public void Dispose() => Directory.Delete(directory, true);
}
