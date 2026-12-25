using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergDataWriterVariableBufferTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-utf8-writer-").FullName;
    private static readonly Schema Arrow = new([new Field("id", Int64Type.Default, false),
        new Field("zone", Int32Type.Default, false), new Field("label", StringType.Default, true)], null);

    [Fact]
    public void SlicedMixedColumnsPreserveUtf8NullsEmptyValuesMetricsAndDigestAcrossGrowth()
    {
        var schema = new Schema(Arrow.FieldsList.Concat([new Field("other", StringType.Default, true),
            new Field("flag", BooleanType.Default, true), new Field("amount", new Decimal128Type(38, 2), true)]), null);
        var metadata = Model(schema);
        var rows = Enumerable.Range(0, 240).Select(row => new object?[]
        {
            (long)row, row % 3,
            row % 11 == 0 ? null : row % 7 == 0 ? "" : row % 5 == 0 ? "é😀\0" : new string('x', row % 53 + 1),
            row % 4 == 0 ? null : row < 100 ? "" : new string('界', row % 37 + 1),
            row % 9 == 0 ? null : row % 2 == 0,
            row % 8 == 0 ? null : (Int128)(row - 120)
        }).ToArray();
        var result = IcebergDataWriter.WriteWithDigest(Input(schema, rows, 7, sliced: true), metadata.CurrentSchema,
            metadata.PartitionSpecs[0], _root, options: new() { RowGroupRows = 37, RowGroupBytes = 1700, MaxRowGroupsPerFile = 2 });
        Assert.Equal(rows.Length, result.RecordCount);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(schema, rows, 13), metadata.CurrentSchema), result.InputSha256);
        Assert.Equal(rows, result.Files.SelectMany(ReadFile).OrderBy(row => (long)row[0]!).ToArray());
        foreach (var file in result.Files)
        {
            var physical = ReadFile(file).ToArray();
            Assert.All(physical, row => Assert.Equal(file.Partition[1000], row[1]));
            Assert.Equal(physical.Count(row => row[2] is null), file.NullValueCounts![3]);
            Assert.Equal(physical.Count(row => row[3] is null), file.NullValueCounts![4]);
            Assert.Equal(physical.Min(row => (long)row[0]!), IcebergSingleValue.Decode("long", file.LowerBounds![1]));
            Assert.Equal(physical.Max(row => (long)row[0]!), IcebergSingleValue.Decode("long", file.UpperBounds![1]));
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            using var parquet = reader.ParquetReader;
            Assert.InRange(reader.NumRowGroups, 1, 2);
            for (var group = 0; group < reader.NumRowGroups; group++)
            {
                using var rowGroup = parquet.RowGroup(group);
                Assert.InRange(rowGroup.MetaData.NumRows, 1, 37);
            }
        }
    }

    [Fact]
    public void Utf8PayloadGrowthChargesOldAndNewCapacityBeforeReadingMoreInput()
    {
        var metadata = Model(Arrow);
        TrackedBatch? previous = null;
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            foreach (var row in new object?[][] { [0L, 0, "a"], [1L, 0, new string('x', 64)] })
            {
                if (previous is not null) Assert.True(previous.Disposed);
                previous = new TrackedBatch(Arrow, Enumerable.Range(0, 3).Select(column =>
                    ArrowValues.Build(Arrow.GetFieldByIndex(column).DataType, [row[column]])).ToArray());
                yield return previous;
            }
            Assert.True(previous!.Disposed);
            // Each owner fits in 3 KiB; replacing the first owner with the grown
            // payload does not. The pending group must be written before growth.
            Assert.Single(Directory.GetFiles(_root));
            token.ThrowIfCancellationRequested();
        }
        var result = IcebergDataWriter.WriteWithDigest(new Relation(Arrow, Read), metadata.CurrentSchema,
            metadata.PartitionSpecs[0], _root, options: new() { MaxBufferedBytes = 3000, MaxFiles = 1 });
        var file = Assert.Single(result.Files);
        Assert.Equal(2, file.RecordCount);
        Assert.Equal(2, file.SplitOffsets!.Count);
        Assert.Equal(new object?[][] { [0L, 0, "a"], [1L, 0, new string('x', 64)] }, ReadFile(file).ToArray());
    }

    [Fact]
    public void MissingAndUntypedUtf8ColumnsUseOwnedNullOffsetsAfterReorderingAndPromotion()
    {
        var target = new Schema(Arrow.FieldsList.Concat([new Field("missing", StringType.Default, true)]), null);
        var source = new Schema([new Field("label", NullType.Default, true), new Field("zone", Int32Type.Default, false),
            new Field("id", Int32Type.Default, false)], null);
        var metadata = Model(target);
        var rows = Enumerable.Range(0, 80).Select(row => new object?[] { null, row % 2, row }).ToArray();
        var expected = rows.Select(row => new object?[] { (long)(int)row[2]!, row[1], null, null }).ToArray();
        var result = IcebergDataWriter.WriteWithDigest(Input(source, rows, 3, sliced: true), metadata.CurrentSchema,
            metadata.PartitionSpecs[0], _root);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(target, expected, 11), metadata.CurrentSchema), result.InputSha256);
        Assert.Equal(expected, result.Files.SelectMany(ReadFile).OrderBy(row => (long)row[0]!).ToArray());
        Assert.Equal(2, result.Files.Count);
        Assert.All(result.Files, file =>
        {
            Assert.Single(file.SplitOffsets!);
            Assert.Equal(40, file.NullValueCounts![3]);
            Assert.Equal(40, file.NullValueCounts![4]);
        });
    }

    [Fact]
    public void NullUtf8SourcePayloadIsDiscardedWhileOwnedOffsetsRemainBudgeted()
    {
        var metadata = Model(Arrow);
        var unused = new byte[1 << 20];
        var offsets = new byte[8];
        System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(offsets.AsSpan(4), unused.Length);
        TrackedBatch? previous = null;
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (var row = 0; row < 20; row++)
            {
                token.ThrowIfCancellationRequested();
                if (previous is not null) Assert.True(previous.Disposed);
                previous = new TrackedBatch(Arrow, [ArrowValues.Build(Int64Type.Default, [(long)row]),
                    ArrowValues.Build(Int32Type.Default, [0]), new StringArray(1, new ArrowBuffer(offsets),
                        new ArrowBuffer(unused), new ArrowBuffer(new byte[1]), 1, 0)]);
                yield return previous;
            }
        }
        var result = IcebergDataWriter.WriteWithDigest(new Relation(Arrow, Read), metadata.CurrentSchema,
            metadata.PartitionSpecs[0], _root, options: new() { MaxBufferedBytes = 2000, MaxValueBytes = 8, MaxFiles = 1 });
        Assert.True(previous!.Disposed);
        var file = Assert.Single(result.Files);
        // Sixteen null offset slots fit; the full replacement for 32 rows forces a
        // flush. The megabyte behind each null source value is never copied.
        Assert.Equal(2, file.SplitOffsets!.Count);
        Assert.Equal(20, file.NullValueCounts![3]);
        Assert.All(ReadFile(file), row => Assert.Null(row[2]));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4096)]
    public void Utf8PressureReleasesInputAndKeepsValuesThroughDirectWritesAndEvictions(long budget)
    {
        var metadata = Model(Arrow);
        var rows = Enumerable.Range(0, 64).Select(row => new object?[] { (long)row, row % 2,
            row % 5 == 0 ? null : row % 3 == 0 ? "" : "é😀" + new string('x', row * 3) }).ToArray();
        TrackedBatch? previous = null;
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            foreach (var row in rows)
            {
                token.ThrowIfCancellationRequested();
                if (previous is not null) Assert.True(previous.Disposed);
                previous = new TrackedBatch(Arrow, Enumerable.Range(0, 3).Select(column =>
                    ArrowValues.Build(Arrow.GetFieldByIndex(column).DataType, [row[column]])).ToArray());
                yield return previous;
            }
        }
        var result = IcebergDataWriter.WriteWithDigest(new Relation(Arrow, Read), metadata.CurrentSchema,
            metadata.PartitionSpecs[0], _root, options: new() { MaxBufferedBytes = budget, MaxFiles = 2 });
        Assert.True(previous!.Disposed);
        Assert.Equal(rows, result.Files.SelectMany(ReadFile).OrderBy(row => (long)row[0]!).ToArray());
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(Arrow, rows, 11), metadata.CurrentSchema), result.InputSha256);
    }

    [Fact]
    public void InterleavedNullableUtf8KeepsOneOwnedGroupPerPartitionAcrossTinyBatches()
    {
        const int partitions = 1024;
        const int total = partitions * 64;
        var metadata = Model(Arrow);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (var offset = 0; offset < total; offset += 127)
            {
                token.ThrowIfCancellationRequested();
                var rows = Enumerable.Range(offset, Math.Min(127, total - offset)).Select(row =>
                    new object?[] { (long)row, row % partitions, row % 5 == 0 ? null : $"é😀-{row}" }).ToArray();
                foreach (var batch in Input(Arrow, rows, 127).Read(token)) yield return batch;
            }
        }
        var result = IcebergDataWriter.WriteWithDigest(new Relation(Arrow, Read), metadata.CurrentSchema,
            metadata.PartitionSpecs[0], _root, options: new() { MaxFiles = partitions });
        Assert.Equal(total, result.RecordCount);
        Assert.Equal(partitions, result.Files.Count);
        foreach (var file in result.Files)
        {
            Assert.Equal(64, file.RecordCount);
            Assert.Single(file.SplitOffsets!);
            var zone = (int)file.Partition[1000]!;
            var expected = Enumerable.Range(0, 64).Select(row => (long)zone + row * partitions).ToArray();
            var physical = ReadFile(file).ToArray();
            Assert.Equal(expected, physical.Select(row => (long)row[0]!));
            Assert.All(physical, row => Assert.Equal((long)row[0]! % 5 == 0 ? null : $"é😀-{row[0]}", row[2]));
        }
    }

    [Fact]
    public void Utf8LimitsAndCancellationRemoveOnlyAttemptFilesAndReleaseInput()
    {
        var metadata = Model(Arrow);
        var keep = Path.Combine(_root, "keep.txt");
        File.WriteAllText(keep, "unrelated");
        foreach (var options in new[] { new IcebergDataWriteOptions { MaxValueBytes = 8 }, new() { RowGroupBytes = 48 } })
        {
            // The fixed columns need eight bytes each. Only the nine-byte UTF-8 value crosses either limit.
            Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Input(Arrow, [[0L, 0, "é😀界"]], 1),
                metadata.CurrentSchema, metadata.PartitionSpecs[0], _root, options: options));
            Assert.Equal([keep], Directory.GetFiles(_root));
        }
        using var cancellation = new CancellationTokenSource();
        TrackedBatch? previous = null;
        IEnumerable<RecordBatch> Read(CancellationToken _)
        {
            previous = new TrackedBatch(Arrow, [ArrowValues.Build(Int64Type.Default, [0L]),
                ArrowValues.Build(Int32Type.Default, [0]), ArrowValues.Build(StringType.Default, ["buffered"])]);
            yield return previous;
            Assert.True(previous.Disposed);
            Assert.Single(Directory.GetFiles(_root));
            cancellation.Cancel();
        }
        Assert.ThrowsAny<OperationCanceledException>(() => IcebergDataWriter.Write(new Relation(Arrow, Read), metadata.CurrentSchema,
            metadata.PartitionSpecs[0], _root, cancellation.Token));
        Assert.True(previous!.Disposed);
        Assert.Equal([keep], Directory.GetFiles(_root));
    }

    private static Relation Input(Schema schema, object?[][] rows, int batchRows, bool sliced = false)
    {
        return new(schema, Read);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (var offset = 0; offset < rows.Length; offset += batchRows)
            {
                token.ThrowIfCancellationRequested();
                var selected = rows.Skip(offset).Take(batchRows).ToArray();
                if (sliced) selected = [selected[0], .. selected, selected[^1]];
                var batch = new RecordBatch(schema, Enumerable.Range(0, schema.FieldsList.Count).Select(column =>
                    ArrowValues.Build(schema.GetFieldByIndex(column).DataType, selected.Select(row => row[column]))), selected.Length);
                if (!sliced) yield return batch;
                else
                {
                    using var owner = new BatchOwner(batch);
                    yield return owner.Slice(1, selected.Length - 2);
                }
            }
        }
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

    private static IcebergTableMetadata Model(Schema schema)
    {
        var json = """
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///warehouse/table",
             "last-sequence-number":0,"last-updated-ms":0,"last-column-id":1000,"current-schema-id":0,"schemas":[
            """ + IcebergDataWriter.SchemaJson(schema) + """
            ],"default-spec-id":0,"last-partition-id":1000,"partition-specs":[{"spec-id":0,"fields":[
             {"source-id":2,"field-id":1000,"name":"by_zone","transform":"identity"}]}],
             "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """;
        return IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(json));
    }

    private sealed class TrackedBatch(Schema schema, IArrowArray[] arrays) : RecordBatch(schema, arrays, arrays[0].Length)
    {
        internal bool Disposed { get; private set; }
        protected override void Dispose(bool disposing) { Disposed = true; base.Dispose(disposing); }
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);
}
