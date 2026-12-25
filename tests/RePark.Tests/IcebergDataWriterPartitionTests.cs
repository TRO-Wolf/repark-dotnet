using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergDataWriterPartitionTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-partition-writer-").FullName;
    private static readonly Schema Arrow = new([new Field("id", Int64Type.Default, false),
        new Field("event", Date32Type.Default, true), new Field("label", StringType.Default, true)], null);

    [Fact]
    public async Task RoutesDayAndNullPartitionsAndPreservesOrderedDigestAndPhysicalFieldIds()
    {
        var metadata = Model(Arrow);
        metadata = IcebergPartitionEvolution.Apply(metadata, [new("add", "event_day", "event", "day")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        object?[][] rows = [[1L, -1, "old"], [2L, 19782, "leap"], [3L, 19782, "again"], [4L, null, "missing"], [5L, 19783, "march"]];
        var result = IcebergDataWriter.WriteWithDigest(Input(Arrow, rows, 2), metadata.CurrentSchema, spec, _root);
        Assert.Equal(5, result.RecordCount);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(Arrow, rows, 1), metadata.CurrentSchema), result.InputSha256);
        Assert.Equal(4, result.Files.Select(file => file.Partition[1000]?.ToString() ?? "null").Distinct().Count());
        var ids = new List<long>();
        foreach (var file in result.Files)
        {
            Assert.Equal("event_day", file.PartitionFieldNames[1000]);
            Assert.Equal(file.RecordCount, file.ValueCounts![1]);
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            using var parquet = reader.ParquetReader;
            using var footer = parquet.FileMetaData;
            for (var column = 0; column < 3; column++)
            {
                using var node = footer.Schema.Column(column).SchemaNode;
                Assert.Equal(column + 1, node.FieldId);
            }
            using var batches = reader.GetRecordBatchReader();
            while (await batches.ReadNextRecordBatchAsync() is { } batch)
                using (batch)
                    for (var row = 0; row < batch.Length; row++)
                    {
                        ids.Add(((Int64Array)batch.Column(0)).GetValue(row)!.Value);
                        Assert.Equal(((Date32Array)batch.Column(1)).GetValue(row), file.Partition[1000]);
                    }
        }
        Assert.Equal(new long[] { 1, 2, 3, 4, 5 }, ids.Order());
    }

    [Fact]
    public void BoundsFanoutFilesAndRetainedKeysAndReclaimsOnlyOwnedFiles()
    {
        var metadata = IcebergPartitionEvolution.Apply(Model(Arrow), [new("add", "event_day", "event", "day")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        var sentinel = Path.Combine(_root, "keep.txt");
        File.WriteAllText(sentinel, "unrelated");
        foreach (var options in new[] { new IcebergDataWriteOptions { MaxPartitions = 1 }, new() { MaxFiles = 1 },
            new() { MaxPartitionKeyBytes = 1 }, new() { MaxStageBytes = 1 } })
        {
            Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Input(Arrow, [[1L, -1, "a"], [2L, 1, "b"]], 1),
                metadata.CurrentSchema, spec, _root, options: options));
            Assert.Equal(new[] { sentinel }, Directory.GetFiles(_root));
        }
    }

    [Fact]
    public void SupportsCompositeBucketUnicodeAndDecimalPartitionValues()
    {
        var arrow = new Schema([new Field("id", Int64Type.Default, false), new Field("text", StringType.Default, true),
            new Field("amount", new Decimal128Type(12, 2), true)], null);
        var metadata = IcebergPartitionEvolution.Apply(Model(arrow), [new("add", "id_bucket", "id", "bucket[4]"),
            new("add", "prefix", "text", "truncate[1]"), new("add", "amount_trunc", "amount", "truncate[10]")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        var output = IcebergDataWriter.Write(Input(arrow, [[34L, "😀abc", (Int128)(-1234)], [34L, "😀def", (Int128)(-1231)]], 2), metadata.CurrentSchema, spec, _root);
        var file = Assert.Single(output);
        Assert.Equal(2, file.RecordCount);
        Assert.Equal(3, file.Partition[1000]); // Published Iceberg Java hash(34) modulo four.
        Assert.Equal("😀", file.Partition[1001]);
        Assert.Equal(IcebergDecimal.Parse("-12.40"), IcebergSingleValue.Decode("decimal(12,2)", Assert.IsType<byte[]>(file.Partition[1002])));
    }

    [Fact]
    public void FloatPartitionsDistinguishSignedZeroAndNormalizeNan()
    {
        var arrow = new Schema([new Field("id", Int64Type.Default, false), new Field("rate", FloatType.Default, true)], null);
        var metadata = IcebergPartitionEvolution.Apply(Model(arrow), [new("add", "rate_partition", "rate", "identity")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        var files = IcebergDataWriter.Write(Input(arrow, [[1L, -0.0f], [2L, 0.0f], [3L, float.NaN],
            [4L, BitConverter.Int32BitsToSingle(0x7fc01234)], [5L, null]], 5), metadata.CurrentSchema, spec, _root);
        Assert.Equal(4, files.Count);
        Assert.Contains(files, file => file.Partition[1000] is float value && BitConverter.SingleToInt32Bits(value) == int.MinValue);
        Assert.Contains(files, file => file.Partition[1000] is float value && BitConverter.SingleToInt32Bits(value) == 0);
        var nan = Assert.Single(files, file => file.Partition[1000] is float value && float.IsNaN(value));
        Assert.Equal(2, nan.RecordCount);
        Assert.Equal(0x7fc00000, BitConverter.SingleToInt32Bits((float)nan.Partition[1000]!));
    }

    [Fact]
    public void PrimitiveRoutingAndCompactSlicedBuffersKeepTheFrozenV1Digest()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false), new Field("zone", Int32Type.Default, true),
            new Field("single", FloatType.Default, true), new Field("number", DoubleType.Default, true),
            new Field("flag", BooleanType.Default, true), new Field("day", Date32Type.Default, true),
            new Field("time", new TimestampType(TimeUnit.Microsecond, "UTC"), true),
            new Field("amount", new Decimal128Type(38, 2), true)], null);
        object?[][] rows =
        [
            [1L, -1, BitConverter.Int32BitsToSingle(0x7fc01234), BitConverter.Int64BitsToDouble(0x7ff8000000001234), true, -1, long.MinValue, (Int128)(-1234)],
            [2L, 0, -0.0f, -0.0, false, 0, 0L, (Int128)0],
            [3L, int.MaxValue, 0.0f, 0.0, null, int.MinValue, long.MaxValue, Int128.Parse("99999999999999999999999999999999999999")],
            [4L, null, null, null, null, null, null, null],
            [5L, -1, float.NaN, double.NaN, true, 1, -1L, (Int128)1234]
        ];
        var metadata = IcebergPartitionEvolution.Apply(Model(schema), [new("add", "single_partition", "single", "identity")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        Relation Sliced() => new(schema, Read);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            foreach (var row in rows)
            {
                using var owner = new BatchOwner(Input(schema, [row, row, row], 3).Read(token).Single());
                yield return owner.Slice(1, 1);
            }
        }
        // Frozen before the primitive digest fast path; this also exercises decimal fallback.
        const string expected = "180ade5fc85bdd88ad4ac7c16c6db97254f78df6adb77919bef1700341f5c03a";
        Assert.Equal(expected, IcebergDataWriter.ComputeInputDigest(Sliced(), metadata.CurrentSchema));
        Assert.Equal(expected, IcebergDataWriter.WriteWithDigest(Sliced(), metadata.CurrentSchema, Path.Combine(_root, "unpartitioned")).InputSha256);
        var result = IcebergDataWriter.WriteWithDigest(Sliced(), metadata.CurrentSchema, spec, _root);
        Assert.Equal(expected, result.InputSha256);
        Assert.Equal(4, result.Files.Count);
        Assert.Equal(2, Assert.Single(result.Files, file => file.Partition[1000] is float value && float.IsNaN(value)).RecordCount);
        var physical = result.Files.SelectMany(ReadFile).OrderBy(row => (long)row[0]!).ToArray();
        Assert.Equal(rows, physical);
        Assert.Equal(int.MinValue, BitConverter.SingleToInt32Bits((float)physical[1][2]!));
        Assert.Equal(long.MinValue, BitConverter.DoubleToInt64Bits((double)physical[1][3]!));
        Assert.Equal(0, BitConverter.SingleToInt32Bits((float)physical[2][2]!));
        Assert.Equal(0L, BitConverter.DoubleToInt64Bits((double)physical[2][3]!));
    }

    [Fact]
    public void CompactBuffersRespectLogicalGroupBytesRowsAndFileRolls()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false), new Field("zone", Int32Type.Default, false)], null);
        var metadata = IcebergPartitionEvolution.Apply(Model(schema), [new("add", "zone_partition", "zone", "identity")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        var rows = Enumerable.Range(0, 80).Select(row => new object?[] { (long)row, row % 2 }).ToArray();
        var result = IcebergDataWriter.WriteWithDigest(Input(schema, rows, 7), metadata.CurrentSchema, spec, _root,
            options: new() { RowGroupRows = 10, RowGroupBytes = 96, MaxRowGroupsPerFile = 3 });
        Assert.Equal(10, result.Files.Count);
        Assert.Equal(rows, result.Files.SelectMany(ReadFile).OrderBy(row => (long)row[0]!).ToArray());
        foreach (var file in result.Files)
        {
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            using var parquet = reader.ParquetReader;
            Assert.InRange(reader.NumRowGroups, 1, 3);
            for (var group = 0; group < reader.NumRowGroups; group++)
            {
                using var rowGroup = parquet.RowGroup(group);
                Assert.InRange(rowGroup.MetaData.NumRows, 1, 3);
            }
        }
    }

    [Theory]
    [InlineData(128)]
    [InlineData(512)]
    [InlineData(1024)]
    public void InterleavedHighFanoutKeepsOneFilePerPartitionAcrossTinyBatches(int partitions)
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false), new Field("zone", Int32Type.Default, false)], null);
        var metadata = IcebergPartitionEvolution.Apply(Model(schema), [new("add", "zone_partition", "zone", "identity")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        var total = partitions * 256;
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (var offset = 0; offset < total; offset += 127)
            {
                token.ThrowIfCancellationRequested();
                var length = Math.Min(127, total - offset);
                yield return new RecordBatch(schema,
                    [new Int64Array.Builder().AppendRange(Enumerable.Range(offset, length).Select(row => (long)row)).Build(),
                     new Int32Array.Builder().AppendRange(Enumerable.Range(offset, length).Select(row => row % partitions)).Build()], length);
            }
        }
        var result = IcebergDataWriter.WriteWithDigest(new Relation(schema, Read), metadata.CurrentSchema, spec, _root,
            options: new() { MaxFiles = partitions });
        Assert.Equal(total, result.RecordCount);
        Assert.Equal(partitions, result.Files.Count);
        foreach (var file in result.Files)
        {
            var zone = (int)file.Partition[1000]!;
            Assert.Equal(256, file.RecordCount);
            Assert.Single(file.SplitOffsets!);
            Assert.Equal((long)zone, IcebergSingleValue.Decode("long", file.LowerBounds![1]));
            Assert.Equal(zone + 255L * partitions, IcebergSingleValue.Decode("long", file.UpperBounds![1]));
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            Assert.Equal(1, reader.NumRowGroups);
        }
    }

    [Fact]
    public void ConsolidatesTinyBatchesAcrossPartitionsIntoFullGroupsAndFiles()
    {
        var metadata = IcebergPartitionEvolution.Apply(Model(Arrow), [new("add", "event_day", "event", "day")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        var rows = Enumerable.Range(0, 32_768).Select(row => new object?[] { (long)row, row % 2, row % 3 == 0 ? null : $"row-{row}" }).ToArray();
        var options = new IcebergDataWriteOptions { RowGroupRows = 1024, MaxRowGroupsPerFile = 8, MaxFiles = 4 };
        var result = IcebergDataWriter.WriteWithDigest(Input(Arrow, rows, 7), metadata.CurrentSchema, spec, _root, options: options);
        Assert.Equal(rows.Length, result.RecordCount);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(Arrow, rows, 111), metadata.CurrentSchema), result.InputSha256);
        Assert.Equal(4, result.Files.Count);
        Assert.All(result.Files.GroupBy(file => file.Partition[1000]), partition => Assert.Equal(2, partition.Count()));
        foreach (var file in result.Files)
        {
            Assert.Equal(8192, file.RecordCount);
            Assert.Equal(8, file.SplitOffsets!.Count);
            Assert.Equal(file.RecordCount, file.ValueCounts![1]);
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            using var parquet = reader.ParquetReader;
            for (var group = 0; group < reader.NumRowGroups; group++)
            {
                using var rowGroup = parquet.RowGroup(group);
                Assert.Equal(1024, rowGroup.MetaData.NumRows);
            }
            var selected = ReadFile(file).ToArray();
            Assert.Equal(selected.Min(row => (long)row[0]!), IcebergSingleValue.Decode("long", file.LowerBounds![1]));
            Assert.Equal(selected.Max(row => (long)row[0]!), IcebergSingleValue.Decode("long", file.UpperBounds![1]));
            Assert.Equal(selected.Count(row => row[2] is null), file.NullValueCounts![3]);
            Assert.All(selected, row => Assert.Equal(file.Partition[1000], row[1]));
        }
    }

    [Fact]
    public void TargetSizeRollsFilesOnlyAfterAccumulatingPartitionRowGroups()
    {
        var metadata = IcebergPartitionEvolution.Apply(Model(Arrow), [new("add", "event_day", "event", "day")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        var rows = Enumerable.Range(0, 8).Select(row => new object?[] { (long)row, row % 2, "value" }).ToArray();
        var result = IcebergDataWriter.WriteWithDigest(Input(Arrow, rows, 1), metadata.CurrentSchema, spec, _root,
            options: new() { RowGroupRows = 2, TargetFileSizeBytes = 1, MaxFiles = 4 });
        Assert.Equal(4, result.Files.Count);
        Assert.All(result.Files, file => { Assert.Equal(2, file.RecordCount); Assert.Single(file.SplitOffsets!); });
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(Arrow, rows, 3), metadata.CurrentSchema), result.InputSha256);
    }

    [Theory]
    [InlineData(4096)]
    [InlineData(1)]
    public void BufferPressureFlushesWithoutRetainingUpstreamBatches(long budget)
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false), new Field("region", Int32Type.Default, false)], null);
        var metadata = IcebergPartitionEvolution.Apply(Model(schema), [new("add", "region", "region", "identity")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        TrackedBatch? previous = null;
        var firstFileAt = int.MaxValue;
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (var row = 0; row < 64; row++)
            {
                token.ThrowIfCancellationRequested();
                if (previous is not null) Assert.True(previous.Disposed);
                if (Directory.GetFiles(_root).Length != 0) firstFileAt = Math.Min(firstFileAt, row);
                previous = new TrackedBatch(schema, [new Int64Array.Builder().Append(row).Build(), new Int32Array.Builder().Append(row % 2).Build()]);
                yield return previous;
            }
        }
        var result = IcebergDataWriter.WriteWithDigest(new Relation(schema, Read), metadata.CurrentSchema, spec, _root,
            options: new() { MaxBufferedBytes = budget, RowGroupRows = 1000, MaxFiles = 2 });
        Assert.Equal(64, result.RecordCount);
        Assert.Equal(2, result.Files.Count);
        Assert.InRange(firstFileAt, 1, 63);
        Assert.True(previous!.Disposed);
        Assert.Equal(Enumerable.Range(0, 64).Select(value => (long)value), result.Files.SelectMany(ReadFile).Select(row => (long)row[0]!).Order());
    }

    [Fact]
    public void EvictsLeastRecentlyUsedFilesAndBoundsOpenHandlesAndGlobalFileCount()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false), new Field("region", Int32Type.Default, false)], null);
        var metadata = IcebergPartitionEvolution.Apply(Model(schema), [new("add", "region", "region", "identity")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        var options = new IcebergDataWriteOptions { RowGroupRows = 1, MaxOpenFiles = 2, MaxFiles = 9 };
        var peakOpen = 0;
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (var row = 0; row < 9; row++)
            {
                token.ThrowIfCancellationRequested();
                var opened = 0;
                foreach (var path in Directory.GetFiles(_root, "*.parquet"))
                    try { using var probe = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.None); }
                    catch (IOException) { opened++; }
                peakOpen = Math.Max(peakOpen, opened);
                Assert.InRange(opened, 0, 2);
                yield return new RecordBatch(schema, [new Int64Array.Builder().Append(row).Build(), new Int32Array.Builder().Append(row % 3).Build()], 1);
            }
        }
        var result = IcebergDataWriter.WriteWithDigest(new Relation(schema, Read), metadata.CurrentSchema, spec, _root, options: options);
        Assert.Equal(2, peakOpen);
        Assert.Equal(9, result.Files.Count);
        Assert.Equal(Enumerable.Range(0, 9).Select(row => row % 3), result.Files.Select(file => (int)file.Partition[1000]!));
        var retained = Directory.GetFiles(_root).Order().ToArray();
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(new Relation(schema, Read), metadata.CurrentSchema, spec, _root,
            options: options with { MaxFiles = 8 }));
        Assert.Equal(retained, Directory.GetFiles(_root).Order());
    }

    [Fact]
    public void CancellationAfterOpeningMultipleFilesReclaimsOnlyTheFailedAttempt()
    {
        var metadata = IcebergPartitionEvolution.Apply(Model(Arrow), [new("add", "event_day", "event", "day")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        var retained = IcebergDataWriter.Write(Input(Arrow, [[1L, 0, "keep"]], 1), metadata.CurrentSchema, spec, _root);
        using var cancellation = new CancellationTokenSource();
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            foreach (var batch in Input(Arrow, [[2L, 0, "a"], [3L, 1, "b"]], 1).Read(token)) yield return batch;
            Assert.Equal(3, Directory.GetFiles(_root).Length);
            cancellation.Cancel();
        }
        Assert.ThrowsAny<OperationCanceledException>(() => IcebergDataWriter.Write(new Relation(Arrow, Read), metadata.CurrentSchema, spec, _root,
            cancellation.Token, new() { RowGroupRows = 1 }));
        Assert.Equal(retained.Select(file => new Uri(file.FilePath).LocalPath), Directory.GetFiles(_root));
    }

    [Fact]
    public void BufferBudgetIncludesPhysicalSlotsForNullDecimals()
    {
        var fields = new[] { new Field("id", Int64Type.Default, false), new Field("region", Int32Type.Default, false) }
            .Concat(Enumerable.Range(0, 16).Select(column => new Field($"amount{column}", new Decimal128Type(38, 2), true)));
        var schema = new Schema(fields, null);
        var metadata = IcebergPartitionEvolution.Apply(Model(schema), [new("add", "region", "region", "identity")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        TrackedBatch? batch = null;
        IEnumerable<RecordBatch> Read(CancellationToken _)
        {
            var arrays = new IArrowArray[] { new Int64Array.Builder().AppendRange(Enumerable.Range(0, 4096).Select(value => (long)value)).Build(),
                new Int32Array.Builder().AppendRange(Enumerable.Repeat(0, 4096)).Build() }
                .Concat(Enumerable.Range(0, 16).Select(column => ArrowValues.Build(schema.GetFieldByIndex(column + 2).DataType, Enumerable.Repeat<object?>(null, 4096)))).ToArray();
            batch = new TrackedBatch(schema, arrays);
            yield return batch;
            Assert.True(batch.Disposed);
            // Logical nulls need no value bytes, but gather retains 16-byte decimal slots.
            // This fragment exceeds 800 KiB and must be written before pulling again.
            Assert.Single(Directory.GetFiles(_root));
        }
        var result = IcebergDataWriter.Write(new Relation(schema, Read), metadata.CurrentSchema, spec, _root,
            options: new() { MaxBufferedBytes = 800 << 10 });
        Assert.True(batch!.Disposed);
        var file = Assert.Single(result);
        Assert.Equal(4096, file.RecordCount);
        for (var id = 3; id <= 18; id++) Assert.Equal(4096, file.NullValueCounts![id]);
    }

    [Fact]
    public void StagingBudgetCountsAllOpenFilesBeforeReadingMoreInput()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false)], null);
        var metadata = IcebergPartitionEvolution.Apply(Model(schema), [new("add", "by_id", "id", "identity")]);
        var spec = metadata.PartitionSpecs.Single(value => value.SpecId == metadata.DefaultSpecId);
        var options = new IcebergDataWriteOptions { RowGroupRows = 1 };
        var baseline = IcebergDataWriter.Write(Input(schema, [[1L]], 1), metadata.CurrentSchema, spec, _root, options: options);
        var retained = Directory.GetFiles(_root);
        var failed = Path.Combine(_root, "failed");
        var reachedEnd = false;
        IEnumerable<RecordBatch> Read(CancellationToken _)
        {
            for (var id = 0; id < 32; id++)
                yield return new RecordBatch(schema, [new Int64Array.Builder().Append(id).Build()], 1);
            reachedEnd = true;
        }
        // Partial files together exceed one complete file's quota before enumeration ends.
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(new Relation(schema, Read), metadata.CurrentSchema, spec, failed,
            options: options with { MaxStageBytes = baseline.Single().FileSizeInBytes }));
        Assert.False(reachedEnd);
        Assert.Empty(Directory.GetFiles(failed));
        Assert.Equal(retained, Directory.GetFiles(_root));
    }

    private static IEnumerable<object?[]> ReadFile(IcebergDataFile file)
    {
        using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
        using var batches = reader.GetRecordBatchReader();
        while (batches.ReadNextRecordBatchAsync().AsTask().GetAwaiter().GetResult() is { } batch)
            using (batch)
                for (var row = 0; row < batch.Length; row++)
                    yield return Enumerable.Range(0, batch.ColumnCount).Select(column => ArrowValues.Get(batch.Column(column), row)).ToArray();
    }

    private sealed class TrackedBatch(Schema schema, IArrowArray[] arrays) : RecordBatch(schema, arrays, arrays[0].Length)
    {
        internal bool Disposed { get; private set; }
        protected override void Dispose(bool disposing) { Disposed = true; base.Dispose(disposing); }
    }

    [Fact]
    public void RejectsUnknownTransformsBeforeInputOrFileCreation()
    {
        var metadata = Model(Arrow);
        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        root["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-id":1,"field-id":1000,"name":"future","transform":"future[4]"}]""");
        root["last-partition-id"] = 1000;
        var future = IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
        Assert.Throws<NotSupportedException>(() => IcebergDataWriter.Write(new Relation(Arrow, _ => throw new Exception("must not read")),
            future.CurrentSchema, future.PartitionSpecs[0], _root));
        Assert.Empty(Directory.GetFiles(_root));
    }

    [Fact]
    public async Task LocalPublicationReadsMixedWriterSpecsAndOverwritesThemAtomically()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(Path.Combine(_root, "catalog"), ["db"]);
        catalog.CreateNamespace("db");
        string[] name = ["db", "events"];
        async Task<IcebergWriteReceipt> Write(IcebergWriteMode mode, object?[][] rows, long? expected = null) =>
            await catalog.WriteAsync(new(name, mode, Guid.NewGuid(), IcebergDataWriter.SchemaJson(Arrow), ExpectedSnapshotId: expected),
                (schema, spec, directory, token) =>
                {
                    var output = IcebergDataWriter.WriteWithDigest(Input(Arrow, rows, 2), schema, spec, directory, token);
                    return new(output.Files, output.InputSha256);
                });
        async Task Evolve(params IcebergPartitionChange[] changes)
        {
            var table = await catalog.LoadTableAsync(name);
            await catalog.EvolvePartitionAsync(new(name, Guid.NewGuid(), table.Metadata.TableUuid, table.Metadata.CurrentSnapshotId,
                table.Metadata.CurrentSchemaId, table.Metadata.DefaultSpecId, changes));
        }
        await Write(IcebergWriteMode.Create, [[1L, -1, "old"], [2L, 19782, "leap"]]);
        await Evolve(new IcebergPartitionChange("add", "event_day", "event", "day"));
        await Write(IcebergWriteMode.Append, [[3L, 19782, "day"], [4L, 19783, "march"], [5L, null, "null"]]);
        await Evolve(new("remove", "event_day"), new("add", "event_month", "event", "month"));
        await Write(IcebergWriteMode.Append, [[6L, 19781, "feb"], [7L, 19784, "mar"], [8L, null, "null"]]);
        await Evolve(new("remove", "event_month"), new("add", "id_bucket", "id", "bucket[4]"));
        await Write(IcebergWriteMode.Append, [[9L, 19782, "bucket"], [10L, 19814, "apr"]]);
        var pinned = await catalog.LoadTableAsync(name);
        var tasks = new List<IcebergScanTask>();
        await foreach (var task in new IcebergScanPlanner().PlanAsync(pinned)) tasks.Add(task);
        Assert.Equal(new[] { 0, 1, 2, 3 }, tasks.Select(task => task.SpecId).Distinct().Order());
        Assert.Equal(Enumerable.Range(1, 10).Select(value => (long)value), ReadIds(pinned));
        var rewritten = await Write(IcebergWriteMode.Overwrite, [[20L, 19782, "replacement"]], pinned.Metadata.CurrentSnapshotId);
        var fresh = await catalog.LoadTableAsync(name);
        Assert.Equal(new long[] { 20 }, ReadIds(fresh));
        Assert.Equal(Enumerable.Range(1, 10).Select(value => (long)value), ReadIds(pinned));
        Assert.Equal(5, fresh.Metadata.Snapshots.Count);
        Assert.Equal(pinned.Metadata.TableUuid, rewritten.TableUuid);
        await foreach (var task in new IcebergScanPlanner().PlanAsync(fresh)) Assert.Equal(3, task.SpecId);
    }

    private static IEnumerable<long> ReadIds(IcebergTable table)
    {
        var result = new List<long>();
        foreach (var batch in QueryEngine.BindIceberg(table).Read(default))
            using (batch) result.AddRange(((Int64Array)batch.Column(0)).Values.ToArray());
        return result.Order();
    }
    private static IcebergTableMetadata Model(Schema schema)
    {
        var json = """
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///warehouse/table",
             "last-sequence-number":0,"last-updated-ms":0,"last-column-id":1000,"current-schema-id":0,"schemas":[
            """ + IcebergDataWriter.SchemaJson(schema) + """
            ],"default-spec-id":0,"last-partition-id":999,"partition-specs":[{"spec-id":0,"fields":[]}],
            "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """;
        return IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(json));
    }
    private static Relation Input(Schema schema, object?[][] rows, int batchRows)
    {
        return new(schema, Read);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (var offset = 0; offset < rows.Length; offset += batchRows)
            {
                token.ThrowIfCancellationRequested();
                var count = Math.Min(batchRows, rows.Length - offset);
                yield return new RecordBatch(schema, Enumerable.Range(0, schema.FieldsList.Count).Select(column =>
                    ArrowValues.Build(schema.GetFieldByIndex(column).DataType, rows.Skip(offset).Take(count).Select(row => row[column]))), count);
            }
        }
    }
    public void Dispose() => Directory.Delete(_root, recursive: true);
}
