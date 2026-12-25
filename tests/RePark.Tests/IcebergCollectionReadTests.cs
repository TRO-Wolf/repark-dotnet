using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergCollectionReadTests : IDisposable
{
    private const int Rows = 8;
    private readonly string directory = Directory.CreateTempSubdirectory("qengine-collections-").FullName;
    private const string Logical = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":20,"name":"entries","required":false,"type":{"type":"map","key-id":21,"key":"long","value-id":22,"value-required":false,"value":{"type":"struct","fields":[
            {"id":24,"name":"counts","required":false,"type":{"type":"list","element-id":25,"element-required":false,"element":"long"}},
            {"id":23,"name":"score","required":true,"type":"double"},
            {"id":98,"name":"added","required":false,"type":"string"}]}}},
          {"id":30,"name":"missing","required":false,"type":{"type":"list","element-id":31,"element-required":true,"element":"string"}},
          {"id":10,"name":"items","required":false,"type":{"type":"list","element-id":11,"element-required":false,"element":{"type":"struct","fields":[
            {"id":13,"name":"text","required":false,"type":"string"},
            {"id":12,"name":"number","required":true,"type":"long"},
            {"id":99,"name":"added","required":false,"type":"long"}]}}},
          {"id":1,"name":"id","required":true,"type":"long"}]}
        """;

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task NativeCollectionsPreserveNullsEmptyOrderAndNestedEvolution(int parallelism)
    {
        var table = await Table();
        var options = new EngineOptions(BatchSize: 1) { ParquetParallelism = parallelism };
        var relation = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), options);
        Assert.Equal(["entries", "missing", "items", "id"], relation.Schema.FieldsList.Select(field => field.Name));
        var map = Assert.IsType<MapType>(relation.Schema[0].DataType);
        Assert.False(map.KeyField.IsNullable);
        Assert.Equal("21", map.KeyField.Metadata["PARQUET:field_id"]);
        Assert.Equal("11", Assert.IsType<ListType>(relation.Schema[2].DataType).ValueField.Metadata["PARQUET:field_id"]);
        for (int action = 0; action < 2; action++)
        {
            QueryMetrics? metrics = null;
            var actual = new List<string>();
            foreach (var batch in QueryResources.Execute(relation, options, default, done => metrics = done))
            {
                using (batch)
                {
                    Assert.Equal(1, batch.Length);
                    Assert.True(batch.Column(1).IsNull(0));
                    actual.Add(JsonSerializer.Serialize(new object?[]
                    {
                        StructColumns.ReadPayload(batch.Column(0), 0),
                        StructColumns.ReadPayload(batch.Column(2), 0),
                        ((Int64Array)batch.Column(3)).GetValue(0)
                    }));
                }
            }
            Assert.Equal(Expected(), actual);
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Equal(24, metrics.ParquetColumnChunksRead);
        }
        using var iterator = QueryEngine.BindIceberg(table, options).Read(default).GetEnumerator();
        for (int row = 0; row < 2; row++)
        {
            Assert.True(iterator.MoveNext());
            iterator.Current.Dispose();
        }
        Assert.True(iterator.MoveNext());
        using var first = iterator.Current;
        iterator.Dispose();
        Assert.Equal(Expected()[2], JsonSerializer.Serialize(new object?[]
        {
            StructColumns.ReadPayload(first.Column(0), 0), StructColumns.ReadPayload(first.Column(2), 0),
            ((Int64Array)first.Column(3)).GetValue(0)
        }));
        Assert.ThrowsAny<OperationCanceledException>(() => QueryEngine.BindIceberg(table, options).Read(new(true)).ToArray());
    }

    [Theory]
    [InlineData("parent")]
    [InlineData("element-id")]
    [InlineData("map-ids")]
    [InlineData("required-child")]
    [InlineData("incompatible")]
    public async Task InvalidDescendantIdentitiesRequirednessAndTypesFailBeforeRows(string fault)
    {
        var table = await Table(fault);
        var relation = QueryEngine.BindIceberg(table, new(BatchSize: 1));
        Assert.Throws<InvalidDataException>(() => relation.Read(default).ToArray());
    }

    private async Task<IcebergTable> Table(string? fault = null)
    {
        var catalog = IcebergLocalCatalog.OpenWritable(Path.Combine(directory, "warehouse"), ["test"]);
        catalog.CreateNamespace("test");
        string logical = fault switch
        {
            "required-child" => Logical.Replace("\"id\":99,\"name\":\"added\",\"required\":false", "\"id\":99,\"name\":\"added\",\"required\":true", StringComparison.Ordinal),
            "incompatible" => Logical.Replace("\"name\":\"number\",\"required\":true,\"type\":\"long\"", "\"name\":\"number\",\"required\":true,\"type\":\"string\"", StringComparison.Ordinal),
            _ => Logical
        };
        const string initial = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}""";
        await catalog.WriteAsync(new(["test", "table"], IcebergWriteMode.Create, Guid.NewGuid(), initial), (_, staging, _) =>
        {
            string path = Write(staging, fault);
            return new([Descriptor(path)], Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(path))));
        });
        var table = await catalog.LoadTableAsync(["test", "table"]);
        var metadata = JsonNode.Parse(table.Metadata.RawJson.GetRawText())!;
        metadata["schemas"]![0] = JsonNode.Parse(logical);
        metadata["last-column-id"] = 99;
        string location = Path.Combine(Path.GetDirectoryName(new Uri(table.MetadataLocation).LocalPath)!, "collections.metadata.json");
        File.WriteAllText(location, metadata.ToJsonString());
        return await IcebergTable.LoadAsync(table.Files, new Uri(location).AbsoluteUri);
    }

    private static string Write(string staging, string? fault)
    {
        var elementType = new StructType([Field("old_number", Int32Type.Default, fault == "parent" ? 15 : 12),
            Field("old_text", LargeStringType.Default, 13, true)]);
        var list = new ListType(Field("item", elementType, fault == "element-id" ? 16 : 11, true));
        var counts = new ListType(Field("element", Int32Type.Default, 25, true));
        var valueType = new StructType([Field("old_score", FloatType.Default, fault == "parent" ? 12 : 23),
            Field("old_counts", counts, 24, true)]);
        var map = new MapType(Field("key", Int32Type.Default, fault == "map-ids" ? 22 : 21),
            Field("value", valueType, fault == "map-ids" ? 21 : 22, true));
        var schema = new Schema([Field("old_items", list, 10, true), Field("old_id", Int32Type.Default, 1),
            Field("old_entries", map, 20, true)], null);
        var elements = new StructArray(elementType, 6,
            [Ints([0, 20, 30, 40, 41, 70]),
                new LargeStringArray.Builder().AppendRange(new[] { "hidden", "t20", "t30", null!, "t41", "t70" }).Build()],
            Bitmap([false, true, true, true, true, true]), 1);
        var values = new StructArray(valueType, 6,
            [new FloatArray.Builder().AppendRange(new[] { 0f, 2.25f, 3.25f, 5.25f, 7.25f, 7.5f }).Build(),
                new ListArray(counts, 6, Offsets([0, 1, 3, 3, 4, 6, 6]),
                    new Int32Array.Builder().Append(0).Append(20).AppendNull().Append(50).Append(70).Append(71).Build(),
                    Bitmap([true, true, true, false, true, true]), 1)],
            Bitmap([false, true, true, true, true, true]), 1);
        using var batch = new RecordBatch(schema,
            [new ListArray(list, Rows, Offsets([0, 0, 0, 2, 3, 5, 5, 5, 6]), elements,
                Bitmap([false, true, true, true, true, false, true, true]), 2),
                Ints(Enumerable.Range(0, Rows)),
                new MapArray(map, Rows, Offsets([0, 0, 0, 2, 3, 3, 4, 4, 6]),
                    new StructArray(map.KeyValueType, 6, [Ints([2, 2, 3, 5, 7, 7]), values], ArrowBuffer.Empty),
                    Bitmap([false, true, true, true, true, true, false, true]), 2)], Rows);
        string path = Path.Combine(staging, "part.parquet");
        using var writer = new FileWriter(path, schema);
        writer.WriteRecordBatch(batch, 2);
        return path;
    }

    private static string[] Expected() =>
    [
        "[null,null,0]", "[[],[],1]",
        "[[[2,null],[2,[[20,null],2.25,null]]],[null,[\"t20\",20,null]],2]",
        "[[[3,[[],3.25,null]]],[[\"t30\",30,null]],3]",
        "[[],[[null,40,null],[\"t41\",41,null]],4]",
        "[[[5,[null,5.25,null]]],null,5]", "[null,[],6]",
        "[[[7,[[70,71],7.25,null]],[7,[[],7.5,null]]],[[\"t70\",70,null]],7]"
    ];

    private static Field Field(string name, IArrowType type, int id, bool nullable = false) => new(name, type, nullable,
        new Dictionary<string, string> { ["PARQUET:field_id"] = id.ToString(System.Globalization.CultureInfo.InvariantCulture) });
    private static Int32Array Ints(IEnumerable<int> values) => new Int32Array.Builder().AppendRange(values).Build();
    private static ArrowBuffer Offsets(IEnumerable<int> values) => new ArrowBuffer.Builder<int>().AppendRange(values).Build();
    private static ArrowBuffer Bitmap(IEnumerable<bool> values)
    {
        var builder = new ArrowBuffer.BitmapBuilder();
        foreach (bool value in values) builder.Append(value);
        return builder.Build();
    }
    private static IcebergDataFile Descriptor(string path) => new()
    {
        Content = IcebergFileContent.Data, FilePath = new Uri(path).AbsoluteUri, FileFormat = "PARQUET",
        RecordCount = Rows, FileSizeInBytes = new FileInfo(path).Length, Partition = new Dictionary<int, object?>()
    };
    public void Dispose() => Directory.Delete(directory, true);
}
