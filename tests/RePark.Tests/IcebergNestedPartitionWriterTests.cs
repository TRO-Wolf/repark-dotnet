using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergNestedPartitionWriterTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-nested-routing-").FullName;
    private static readonly MapType Scores = new(new Field("key", StringType.Default, false),
        new Field("value", Int64Type.Default, true));
    private static readonly StructType Item = new([new Field("label", StringType.Default, true),
        new Field("scores", Scores, true)]);
    private static readonly Schema Schema = new([new Field("region", Int32Type.Default, false),
        new Field("items", new ListType(new Field("element", Item, true)), true)], null);

    private static object? Payload(int row) => (row % 5) switch
    {
        0 => null,
        1 => System.Array.Empty<object?>(),
        _ => new object?[] { null, new object?[] { $"row-{row}", new object?[]
            { new object?[] { "first", (long)row }, new object?[] { "last", null } } } }
    };

    [Theory]
    [InlineData(1, 1)]
    [InlineData(7, 1)]
    [InlineData(24, 1)]
    [InlineData(1, 1 << 20)]
    [InlineData(7, 1 << 20)]
    [InlineData(24, 1 << 20)]
    [InlineData(7, 24 << 10)]
    public async Task PartitionRoutingPreservesNestedRowsIdsAndInputOrderDigest(int batchRows, int maxBufferedBytes)
    {
        var metadata = Model(true);
        var target = metadata.CurrentSchema;
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        var result = IcebergDataWriter.WriteWithDigest(Input(batchRows), target, spec, root,
            options: new() { MaxBufferedBytes = maxBufferedBytes, MaxOpenFiles = 2, RowGroupRows = 6, MaxRowGroupsPerFile = 3 });
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(5), target), result.InputSha256);
        Assert.Equal(24, result.RecordCount);
        var actual = new Dictionary<int, List<string>>();
        foreach (var file in result.Files)
        {
            int region = Assert.IsType<int>(file.Partition[1000]);
            if (!actual.TryGetValue(region, out var rows)) actual[region] = rows = [];
            Assert.Equal(new[] { 1, 4, 6, 7 }, file.ColumnSizes!.Keys.Order());
            Assert.Equal([1], file.ValueCounts!.Keys);
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            using var stream = reader.GetRecordBatchReader();
            while (await stream.ReadNextRecordBatchAsync() is { } batch)
                using (batch)
                    for (int i = 0; i < batch.Length; i++)
                    {
                        Assert.Equal(region, ((Int32Array)batch.Column(0)).GetValue(i));
                        rows.Add(System.Text.Json.JsonSerializer.Serialize(StructColumns.ReadPayload(batch.Column(1), i)));
                    }
        }
        Assert.Equal(3, actual.Count);
        foreach (var (region, rows) in actual)
            Assert.Equal(Enumerable.Range(0, 24).Where(i => i % 3 == region)
                .Select(i => System.Text.Json.JsonSerializer.Serialize(Payload(i))), rows);
    }

    [Theory]
    [InlineData(5, 4096, 2)]
    [InlineData(64, 4096, 1)]
    [InlineData(64, 220, 0)]
    public void CoalescedGroupsRespectRowAndLogicalByteLimits(int maxRows, long maxBytes, int expectedGroups)
    {
        var metadata = Model(true);
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        var files = IcebergDataWriter.Write(Input(1), metadata.CurrentSchema, spec, root,
            options: new() { RowGroupRows = maxRows, RowGroupBytes = maxBytes });
        Assert.Equal(3, files.Count);
        foreach (var file in files)
        {
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            using var parquet = reader.ParquetReader;
            Assert.Equal(reader.NumRowGroups, file.SplitOffsets!.Count);
            Assert.All(file.SplitOffsets!.Zip(file.SplitOffsets!.Skip(1)), pair => Assert.True(pair.First < pair.Second));
            if (expectedGroups != 0) Assert.Equal(expectedGroups, reader.NumRowGroups);
            else Assert.InRange(reader.NumRowGroups, 2, 8);
            int row = (int)file.Partition[1000]!;
            for (int i = 0; i < reader.NumRowGroups; i++)
            {
                using var group = parquet.RowGroup(i);
                Assert.InRange(group.MetaData.NumRows, 1, maxRows);
                long bytes = 0;
                for (int j = 0; j < group.MetaData.NumRows; j++, row += 3)
                {
                    // Region + list frame. Populated lists have a null struct (24),
                    // a second struct with label and map, then two framed entries.
                    bytes += 24 + (row % 5 < 2 ? 0 : 24 + 8 + 8 + $"row-{row}".Length + 8 + 13 + 16 + 12 + 8);
                }
                Assert.InRange(bytes, 1, maxBytes);
            }
            Assert.Equal(24 + (int)file.Partition[1000]!, row);
        }
    }

    [Fact]
    public void BufferedFailureCleansPreviouslyWrittenAndPendingPartitions()
    {
        var metadata = Model(true);
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        var error = Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Input(1), metadata.CurrentSchema,
            spec, root, options: new() { RowGroupRows = 3, MaxFiles = 1 }));
        Assert.Contains("file count", error.Message);
        Assert.Empty(Directory.GetFiles(root));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void NestedQuotasCleanUpPartialFilesAndApplyToDigest(bool partitioned, bool singleValue)
    {
        var metadata = Model(partitioned);
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        var options = new IcebergDataWriteOptions { MaxValueBytes = singleValue ? 10 : 1024,
            RowGroupBytes = singleValue ? 4096 : 180, RowGroupRows = 1, MaxRowGroupsPerFile = 1 };
        string sentinel = Path.Combine(root, "keep");
        File.WriteAllText(sentinel, "unrelated");
        var input = Input(3, true);
        var error = Assert.Throws<InvalidDataException>(() =>
            IcebergDataWriter.Write(input, metadata.CurrentSchema, spec, root, options: options));
        Assert.Contains(singleValue ? "value size" : "row-group byte", error.Message);
        Assert.Equal([sentinel], Directory.GetFiles(root));
        Assert.Throws<InvalidDataException>(() =>
            IcebergDataWriter.ComputeInputDigest(input, metadata.CurrentSchema, options: options));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task WideHotRowsDoNotForceColdKeysIntoSeparateFiles(int openFiles)
    {
        var metadata = Model(true);
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        // Each cold partition has a row on either side of the wide partition.
        // FIFO used to flush all the cold groups and exhaust this file budget.
        var options = new IcebergDataWriteOptions { MaxBufferedBytes = 230 << 10, MaxOpenFiles = openFiles, MaxFiles = 9 };
        var input = new Relation(Schema, Read);
        var result = IcebergDataWriter.WriteWithDigest(input, metadata.CurrentSchema, spec, root, options: options);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(input, metadata.CurrentSchema), result.InputSha256);
        Assert.Equal(9, result.Files.Count);
        Assert.Equal(22, result.RecordCount);
        var byRegion = result.Files.ToDictionary(f => (int)f.Partition[1000]!);
        foreach (var (region, file) in byRegion)
        {
            Assert.Equal(region == 8 ? 6 : 2, file.RecordCount);
            if (region == 8) Assert.InRange(file.SplitOffsets!.Count, 2, 4);
            else Assert.Single(file.SplitOffsets!);
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            using var stream = reader.GetRecordBatchReader();
            var actual = new List<string>();
            while (await stream.ReadNextRecordBatchAsync() is { } batch)
                using (batch)
                    for (int row = 0; row < batch.Length; row++)
                        actual.Add(System.Text.Json.JsonSerializer.Serialize(StructColumns.ReadPayload(batch.Column(1), row)));
            var indices = region == 8 ? Enumerable.Range(8, 6) : new[] { region, region + 14 };
            Assert.Equal(indices.Select(i => System.Text.Json.JsonSerializer.Serialize(Value(i))), actual);
        }

        static object? Value(int i) => i is >= 8 and < 14
            ? new object?[] { new object?[] { new string((char)('a' + i), 32768), null } }
            : Payload(i);

        static IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (int i = 0; i < 22; i++)
            {
                token.ThrowIfCancellationRequested();
                var zone = new Int32Array.Builder().Append(i < 8 ? i : i < 14 ? 8 : i - 14).Build();
                var values = ArrowValues.Build(Schema[1].DataType, [Value(i)]);
                yield return new RecordBatch(Schema, [zone, values], 1);
            }
        }
    }

    [Fact]
    public void CancellationAfterPressureFlushReleasesAllOwnedFiles()
    {
        var metadata = Model(true);
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        using var stop = new CancellationTokenSource();
        var input = new Relation(Schema, Read);
        Assert.Throws<OperationCanceledException>(() => IcebergDataWriter.Write(input, metadata.CurrentSchema, spec,
            root, stop.Token, new() { MaxBufferedBytes = 25 << 10, MaxOpenFiles = 1 }));
        Assert.Empty(Directory.GetFiles(root));

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            foreach (var batch in Input(1).Read(token))
            {
                yield return batch;
                if (Directory.EnumerateFiles(root).Any()) stop.Cancel();
            }
        }
    }

    private static Relation Input(int batchRows, bool oversized = false)
    {
        return new(Schema, Read);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (int start = 0; start < 24; start += batchRows)
            {
                token.ThrowIfCancellationRequested();
                var range = Enumerable.Range(start, Math.Min(batchRows, 24 - start));
                var region = new Int32Array.Builder().AppendRange(range.Select(i => i % 3)).Build();
                var values = ArrowValues.Build(Schema[1].DataType, range.Select(i => oversized && i == 8
                    ? new object?[] { new object?[] { "ok", new object?[] { new object?[] { new string('é', 128), 0L } } } }
                    : Payload(i)));
                yield return new RecordBatch(Schema, [region, values], region.Length);
            }
        }
    }

    private static IcebergTableMetadata Model(bool partitioned)
    {
        var json = """
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///warehouse/test",
             "last-sequence-number":0,"last-updated-ms":0,"last-column-id":7,"current-schema-id":0,"schemas":[
            """ + IcebergDataWriter.SchemaJson(Schema) + """
            ],"default-spec-id":0,"last-partition-id":999,"partition-specs":[{"spec-id":0,"fields":[]}],
            "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """;
        var metadata = IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(json));
        return partitioned ? IcebergPartitionEvolution.Apply(metadata, [new("add", "region", "region", "identity")]) : metadata;
    }

    public void Dispose() => Directory.Delete(root, true);
}
