using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergBinaryTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-binary-").FullName;
    private static readonly Schema Arrow = new([new Field("id", Int64Type.Default, false),
        new Field("zone", Int32Type.Default, false), new Field("payload", BinaryType.Default, true),
        new Field("label", StringType.Default, true), new Field("amount", new Decimal128Type(38, 2), true),
        new Field("flag", BooleanType.Default, true)], null);

    [Theory]
    [InlineData(1)]
    [InlineData(4096)]
    [InlineData(1048576)]
    public void SlicedMixedWidthOwnedBuffersPreserveOpaqueBytesMetricsAndDigest(long budget)
    {
        var metadata = Model(Arrow);
        var rows = Enumerable.Range(0, 240).Select(row => new object?[] { (long)row, row % 3,
            row % 11 == 0 ? null : row % 7 == 0 ? System.Array.Empty<byte>() :
                Enumerable.Range(0, row % 83 + 1).Select(value => (byte)(255 - value)).ToArray(),
            row % 4 == 0 ? null : row % 5 == 0 ? "" : "é😀" + new string('界', row % 37),
            row % 8 == 0 ? null : (Int128)(row - 120), row % 9 == 0 ? null : row % 2 == 0 }).ToArray();
        var result = IcebergDataWriter.WriteWithDigest(Input(Arrow, rows, 7, sliced: true), metadata.CurrentSchema,
            metadata.PartitionSpecs[0], _root, options: new() { RowGroupRows = 37, RowGroupBytes = 1700,
                MaxRowGroupsPerFile = 2, MaxBufferedBytes = budget, MetricsDefaultMode = "full" });
        Assert.Equal(rows.Length, result.RecordCount);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(Arrow, rows, 13), metadata.CurrentSchema), result.InputSha256);
        AssertRows(rows, result.Files.SelectMany(ReadFile).OrderBy(row => (long)row[0]!).ToArray());
        foreach (var file in result.Files)
        {
            var physical = ReadFile(file).ToArray();
            Assert.All(physical, row => Assert.Equal(file.Partition[1000], row[1]));
            Assert.Equal(physical.Count(row => row[2] is null), file.NullValueCounts![3]);
            Assert.Equal(file.RecordCount, file.ValueCounts![3]);
            var values = physical.Select(row => row[2]).OfType<byte[]>().OrderBy(value => value, ByteComparer.Instance).ToArray();
            if (values.Length != 0)
            {
                Assert.Equal(values[0], file.LowerBounds![3]);
                Assert.Equal(values[^1], file.UpperBounds![3]);
            }
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            Assert.IsType<BinaryType>(reader.Schema.GetFieldByIndex(2).DataType);
            Assert.InRange(reader.NumRowGroups, 1, 2);
            using var parquet = reader.ParquetReader;
            using var node = parquet.FileMetaData.Schema.Column(2).SchemaNode;
            Assert.Equal(3, node.FieldId);
        }
    }

    [Fact]
    public void BinaryDigestDistinguishesNullEmptyValueAndOrderingAndOmitsOversizedBounds()
    {
        var arrow = new Schema([new Field("payload", BinaryType.Default, true)], null);
        var target = Model(arrow).CurrentSchema;
        object?[][] rows = [[null], [System.Array.Empty<byte>()], [new byte[] { 0, 255, 128 }], [new byte[] { 1, 0 }]];
        var first = IcebergDataWriter.ComputeInputDigest(Input(arrow, rows, 1, sliced: true), target);
        Assert.Equal(first, IcebergDataWriter.ComputeInputDigest(Input(arrow, rows, 9), target));
        Assert.NotEqual(first, IcebergDataWriter.ComputeInputDigest(Input(arrow, rows.Reverse().ToArray(), 2), target));
        var changed = rows.Select(row => row.ToArray()).ToArray();
        changed[0][0] = System.Array.Empty<byte>();
        Assert.NotEqual(first, IcebergDataWriter.ComputeInputDigest(Input(arrow, changed, 2), target));
        changed[0][0] = null;
        changed[2][0] = new byte[] { 0, 254, 128 };
        Assert.NotEqual(first, IcebergDataWriter.ComputeInputDigest(Input(arrow, changed, 2), target));
        var written = IcebergDataWriter.WriteWithDigest(Input(arrow, rows, 1), target, _root,
            options: new() { MaxBoundBytes = 2 });
        Assert.Equal(first, written.InputSha256);
        var file = Assert.Single(written.Files);
        Assert.False(file.LowerBounds!.ContainsKey(1));
        Assert.False(file.UpperBounds!.ContainsKey(1));
        Assert.Equal(1, file.NullValueCounts![1]);
        AssertRows(rows, ReadFile(file).ToArray());
    }

    [Fact]
    public void MissingAndUntypedNullBinaryColumnsNormalizeAfterNameBindingAndPromotion()
    {
        var target = new Schema(Arrow.FieldsList.Concat([new Field("missing", BinaryType.Default, true)]), null);
        var source = new Schema([new Field("zone", Int32Type.Default, false), new Field("id", Int32Type.Default, false),
            new Field("payload", NullType.Default, true)], null);
        var metadata = Model(target);
        var rows = Enumerable.Range(0, 80).Select(row => new object?[] { row % 2, row, null }).ToArray();
        var expected = rows.Select(row => new object?[] { (long)(int)row[1]!, row[0], null, null, null, null, null }).ToArray();
        var result = IcebergDataWriter.WriteWithDigest(Input(source, rows, 3, sliced: true), metadata.CurrentSchema,
            metadata.PartitionSpecs[0], _root);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(target, expected, 11), metadata.CurrentSchema), result.InputSha256);
        AssertRows(expected, result.Files.SelectMany(ReadFile).OrderBy(row => (long)row[0]!).ToArray());
        Assert.All(result.Files, file => { Assert.Equal(40, file.NullValueCounts![3]); Assert.Equal(40, file.NullValueCounts![7]); });
    }

    [Fact]
    public void BinaryDigestBindsNamesAndTargetTypesAcrossSourceOrderAndBatchBoundaries()
    {
        var target = new Schema(Arrow.FieldsList.Take(3), null);
        var metadata = Model(target);
        var reordered = new Schema([new Field("payload", BinaryType.Default, true),
            new Field("zone", Int32Type.Default, false), new Field("id", Int32Type.Default, false)], null);
        var rows = new object?[][] { [1L, 0, new byte[] { 0, 255, 128 }], [2L, 1, null], [3L, 0, System.Array.Empty<byte>()] };
        var other = rows.Select(row => new object?[] { row[2], row[1], (int)(long)row[0]! }).ToArray();
        var expected = IcebergDataWriter.ComputeInputDigest(Input(target, rows, 1), metadata.CurrentSchema);
        Assert.Equal(expected, IcebergDataWriter.ComputeInputDigest(Input(reordered, other, 2, sliced: true), metadata.CurrentSchema));
        var written = IcebergDataWriter.WriteWithDigest(Input(reordered, other, 3), metadata.CurrentSchema,
            metadata.PartitionSpecs[0], _root);
        Assert.Equal(expected, written.InputSha256);
        AssertRows(rows, written.Files.SelectMany(ReadFile).OrderBy(row => (long)row[0]!).ToArray());
    }

    [Fact]
    public async Task UnknownBinaryMergeKeyIsRejectedBeforeSourceRead()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(Path.Combine(_root, "catalog"), ["db"]);
        catalog.CreateNamespace("db");
        var input = new Relation(Arrow, _ => throw new InvalidOperationException("Must reject before reading."));
        var request = new IcebergMergeRequest(["db", "table"], Guid.NewGuid(), null, 1, ["missing"]);
        var error = await Assert.ThrowsAsync<ArgumentException>(() => IcebergMerge.MergeAsync(catalog, input, request));
        Assert.Contains("Unknown merge key", error.Message);
    }

    [Fact]
    public void NullBinaryPayloadIsDiscardedAndInputReleasedBeforeBufferGrowth()
    {
        var arrow = new Schema(Arrow.FieldsList.Take(3), null);
        var metadata = Model(arrow);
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
                previous = new TrackedBatch(arrow, [ArrowValues.Build(Int64Type.Default, [(long)row]),
                    ArrowValues.Build(Int32Type.Default, [0]), new BinaryArray(BinaryType.Default, 1, new ArrowBuffer(offsets),
                        new ArrowBuffer(unused), new ArrowBuffer(new byte[1]), 1, 0)]);
                yield return previous;
            }
        }
        var result = IcebergDataWriter.WriteWithDigest(new Relation(arrow, Read), metadata.CurrentSchema,
            metadata.PartitionSpecs[0], _root, options: new() { MaxBufferedBytes = 2000, MaxValueBytes = 8, MaxFiles = 1 });
        Assert.True(previous!.Disposed);
        var file = Assert.Single(result.Files);
        Assert.Equal(2, file.SplitOffsets!.Count);
        Assert.Equal(20, file.NullValueCounts![3]);
        Assert.All(ReadFile(file), row => Assert.Null(row[2]));
    }

    [Fact]
    public void BinaryLimitsCleanAttemptFilesAndOtherBinaryWidthsFailBeforeReading()
    {
        var arrow = new Schema([new Field("payload", BinaryType.Default, true)], null);
        var target = Model(arrow).CurrentSchema;
        var keep = Path.Combine(_root, "keep.txt");
        File.WriteAllText(keep, "unrelated");
        foreach (var options in new[] { new IcebergDataWriteOptions { MaxValueBytes = 8 }, new() { RowGroupBytes = 16 } })
        {
            Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Input(arrow, [[new byte[9]]], 1), target, _root, options: options));
            Assert.Equal([keep], Directory.GetFiles(_root));
        }
        foreach (var type in new IArrowType[] { LargeBinaryType.Default, new FixedSizeBinaryType(4), StringType.Default })
        {
            var source = new Schema([new Field("payload", type, true)], null);
            var input = new Relation(source, _ => throw new InvalidOperationException("Must reject before reading."));
            Assert.Throws<ArgumentException>(() => IcebergDataWriter.Write(input, target, _root));
        }
    }

    private static Relation Input(Schema schema, object?[][] rows, int batchRows, bool sliced = false)
    {
        return new(schema, Read);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            TrackedBatch? previous = null;
            for (var offset = 0; offset < rows.Length; offset += batchRows)
            {
                token.ThrowIfCancellationRequested();
                if (previous is not null) Assert.True(previous.Disposed);
                var selected = rows.Skip(offset).Take(batchRows).ToArray();
                if (sliced) selected = [selected[0], .. selected, selected[^1]];
                previous = new TrackedBatch(schema, Enumerable.Range(0, schema.FieldsList.Count).Select(column =>
                    ArrowValues.Build(schema.GetFieldByIndex(column).DataType, selected.Select(row => row[column]))).ToArray());
                if (!sliced) yield return previous;
                else
                {
                    using var owner = new BatchOwner(previous);
                    yield return owner.Slice(1, selected.Length - 2);
                }
            }
            if (previous is not null) Assert.True(previous.Disposed);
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

    private static void AssertRows(object?[][] expected, object?[][] actual)
    {
        Assert.Equal(expected.Length, actual.Length);
        for (var row = 0; row < expected.Length; row++)
            for (var column = 0; column < expected[row].Length; column++)
                if (expected[row][column] is byte[] bytes) Assert.Equal(bytes, Assert.IsType<byte[]>(actual[row][column]));
                else Assert.Equal(expected[row][column], actual[row][column]);
    }

    private static IcebergTableMetadata Model(Schema schema)
    {
        var partition = schema.FieldsList.Count > 1
            ? "{\"source-id\":2,\"field-id\":1000,\"name\":\"by_zone\",\"transform\":\"identity\"}" : "";
        var json = """
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///warehouse/table",
             "last-sequence-number":0,"last-updated-ms":0,"last-column-id":1000,"current-schema-id":0,"schemas":[
            """ + IcebergDataWriter.SchemaJson(schema) + """
            ],"default-spec-id":0,"last-partition-id":1000,"partition-specs":[{"spec-id":0,"fields":[
            """ + partition + """
            ]}],"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """;
        return IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(json));
    }

    private sealed class ByteComparer : IComparer<byte[]>
    {
        internal static readonly ByteComparer Instance = new();
        public int Compare(byte[]? x, byte[]? y) => x.AsSpan().SequenceCompareTo(y);
    }

    private sealed class TrackedBatch(Schema schema, IArrowArray[] arrays) : RecordBatch(schema, arrays, arrays[0].Length)
    {
        internal bool Disposed { get; private set; }
        protected override void Dispose(bool disposing) { Disposed = true; base.Dispose(disposing); }
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);
}
