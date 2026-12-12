using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergDataWriterBindingTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-writer-binding-").FullName;

    [Fact]
    public async Task ExactNamesDistinguishCaseAndBindReorderedColumns()
    {
        var target = new Schema([new Field("id", Int64Type.Default, false), new Field("ID", StringType.Default, true)], null);
        var source = new Schema([target.GetFieldByIndex(1), new Field("id", Int32Type.Default, true)], null);
        var schema = Model(target).CurrentSchema;
        var result = IcebergDataWriter.WriteWithDigest(Input(source, [["upper", 12], [null, -7]], 1), schema, _root);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(target, [[12L, "upper"], [-7L, null]], 2), schema), result.InputSha256);
        using var reader = new FileReader(new Uri(Assert.Single(result.Files).FilePath).LocalPath);
        using var batches = reader.GetRecordBatchReader();
        var values = new List<(long?, string?)>();
        while (await batches.ReadNextRecordBatchAsync() is { } batch)
            using (batch)
                for (var row = 0; row < batch.Length; row++)
                    values.Add((((Int64Array)batch.Column(0)).GetValue(row), ((StringArray)batch.Column(1)).GetString(row)));
        Assert.Equal(new[] { ((long?)12, "upper"), ((long?)-7, (string?)null) }, values);
    }

    [Fact]
    public void RejectsDuplicateExtraMissingAndWrongCaseNamesBeforeReadingEmptyInput()
    {
        var target = Model(new Schema([new Field("id", Int64Type.Default, false)], null)).CurrentSchema;
        foreach (var source in new[]
        {
            new Schema([new Field("id", Int64Type.Default, false), new Field("id", Int64Type.Default, false)], null),
            new Schema([new Field("id", Int64Type.Default, false), new Field("extra", Int64Type.Default, true)], null),
            new Schema([new Field("ID", Int64Type.Default, false)], null),
            new Schema([], null),
            new Schema([new Field("id", NullType.Default, true)], null)
        })
        {
            var input = new Relation(source, _ => throw new InvalidOperationException("Must bind before reading."));
            Assert.Throws<ArgumentException>(() => IcebergDataWriter.ComputeInputDigest(input, target));
            Assert.Throws<ArgumentException>(() => IcebergDataWriter.Write(input, target, _root));
        }
        Assert.Empty(Directory.GetFileSystemEntries(_root));
    }

    [Fact]
    public void RejectsLossyAndSemanticTypeChangesBeforeReadingEmptyInput()
    {
        (IArrowType Source, IArrowType Target)[] cases =
        [
            (Int64Type.Default, Int32Type.Default), (DoubleType.Default, FloatType.Default),
            (Int32Type.Default, DoubleType.Default), (Int64Type.Default, DoubleType.Default),
            (StringType.Default, Int64Type.Default), (LargeStringType.Default, StringType.Default),
            (new Decimal128Type(0, 0), new Decimal128Type(9, 0)),
            (new Decimal128Type(12, 2), new Decimal128Type(9, 2)),
            (new Decimal128Type(9, 1), new Decimal128Type(12, 2)),
            (new TimestampType(TimeUnit.Nanosecond, "UTC"), new TimestampType(TimeUnit.Microsecond, "UTC")),
            (new TimestampType(TimeUnit.Millisecond, "UTC"), new TimestampType(TimeUnit.Microsecond, "UTC")),
            (new TimestampType(TimeUnit.Microsecond, (string?)null), new TimestampType(TimeUnit.Microsecond, "UTC")),
            (new TimestampType(TimeUnit.Microsecond, "UTC"), new TimestampType(TimeUnit.Microsecond, (string?)null))
        ];
        foreach (var (sourceType, targetType) in cases)
        {
            var source = new Schema([new Field("value", sourceType, true)], null);
            var target = Model(new Schema([new Field("value", targetType, true)], null)).CurrentSchema;
            var input = new Relation(source, _ => throw new InvalidOperationException("Must bind before reading."));
            Assert.Throws<ArgumentException>(() => IcebergDataWriter.ComputeInputDigest(input, target));
            Assert.Throws<ArgumentException>(() => IcebergDataWriter.Write(input, target, _root));
        }
        Assert.Empty(Directory.GetFileSystemEntries(_root));
    }

    [Fact]
    public void EmptyInputChecksSchemaAndMissingOptionalEqualsTypedAndUntypedNulls()
    {
        var target = new Schema([new Field("id", Int64Type.Default, false), new Field("added", StringType.Default, true)], null);
        var schema = Model(target).CurrentSchema;
        var missing = new Schema([new Field("id", Int32Type.Default, true)], null);
        var untyped = new Schema([new Field("added", NullType.Default, true), missing.GetFieldByIndex(0)], null);
        var emptyDigest = IcebergDataWriter.ComputeInputDigest(Input(target, [], 1), schema);
        foreach (var source in new[] { target, missing, untyped })
        {
            var output = IcebergDataWriter.WriteWithDigest(Input(source, [], 1), schema, _root);
            Assert.Equal(emptyDigest, output.InputSha256);
            Assert.Equal(0, output.RecordCount);
            Assert.Empty(output.Files);
        }
        var digest = IcebergDataWriter.ComputeInputDigest(Input(target, [[1L, null], [2L, null]], 1), schema);
        Assert.Equal(digest, IcebergDataWriter.ComputeInputDigest(Input(missing, [[1], [2]], 2), schema));
        Assert.Equal(digest, IcebergDataWriter.ComputeInputDigest(Input(untyped, [[null, 1], [null, 2]], 1), schema));
        Assert.Empty(Directory.GetFileSystemEntries(_root));
    }

    [Fact]
    public void LosslessPromotionsPreserveBoundaryValuesAndDigestAcrossBatchAndFileSizes()
    {
        var target = new Schema([new Field("id", Int64Type.Default, true), new Field("rate", DoubleType.Default, true),
            new Field("amount", new Decimal128Type(38, 2), true)], null);
        var source = new Schema([new Field("amount", new Decimal128Type(9, 2), true), new Field("rate", FloatType.Default, true),
            new Field("id", Int32Type.Default, true)], null);
        object?[][] sourceRows = [[(Int128)999_999_999, 0.1f, int.MinValue], [(Int128)(-999_999_999), -0.0f, int.MaxValue], [null, null, null]];
        object?[][] targetRows = [[(long)int.MinValue, (double)0.1f, (Int128)999_999_999],
            [(long)int.MaxValue, -0.0, (Int128)(-999_999_999)], [null, null, null]];
        var schema = Model(target).CurrentSchema;
        var expected = IcebergDataWriter.ComputeInputDigest(Input(target, targetRows, 2), schema);
        var result = IcebergDataWriter.WriteWithDigest(Input(source, sourceRows, 3), schema, _root,
            options: new() { RowGroupRows = 1, MaxRowGroupsPerFile = 1 });
        Assert.Equal(expected, result.InputSha256);
        Assert.Equal(3, result.Files.Count);
        Assert.Equal((long)int.MinValue, IcebergSingleValue.Decode("long", result.Files[0].LowerBounds![1]));
        Assert.Equal(IcebergDecimal.Parse("9999999.99"), IcebergSingleValue.Decode("decimal(38,2)", result.Files[0].UpperBounds![3]));
    }

    [Fact]
    public async Task PartitionedZonedTimestampsCanonicalizeTypesWithoutShiftingEpochValues()
    {
        var target = new Schema([new Field("id", Int64Type.Default, false),
            new Field("event", new TimestampType(TimeUnit.Microsecond, "UTC"), true)], null);
        var source = new Schema([new Field("event", new TimestampType(TimeUnit.Microsecond, "America/New_York"), true),
            new Field("id", Int32Type.Default, true)], null);
        var metadata = Model(target, partitioned: true);
        object?[][] rows = [[-1L, 1], [0L, 2], [1_700_000_000_000_001L, 1], [null, 2], [long.MaxValue, 3]];
        var expected = IcebergDataWriter.ComputeInputDigest(Input(target, rows.Select(row => new[] { (object?)(long)(int)row[1]!, row[0] }).ToArray(), 1), metadata.CurrentSchema);
        var output = IcebergDataWriter.WriteWithDigest(Input(source, rows, 5), metadata.CurrentSchema, metadata.PartitionSpecs[0], _root,
            options: new() { RowGroupRows = 2 });
        Assert.Equal(expected, output.InputSha256);
        Assert.Equal(expected, IcebergDataWriter.ComputeInputDigest(Input(source, rows, 3), metadata.CurrentSchema));
        var actual = new List<long?>();
        foreach (var file in output.Files)
        {
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            Assert.Equal("UTC", Assert.IsType<TimestampType>(reader.Schema.GetFieldByIndex(1).DataType).Timezone);
            using var batches = reader.GetRecordBatchReader();
            while (await batches.ReadNextRecordBatchAsync() is { } batch)
                using (batch)
                    for (var row = 0; row < batch.Length; row++) actual.Add(((TimestampArray)batch.Column(1)).GetValue(row));
        }
        Assert.Equal(rows.Select(row => (long?)row[0]).Order(), actual.Order());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RejectsRuntimeNullabilityDriftEvenForZeroRows(bool partitioned)
    {
        var declared = new Schema([new Field("id", Int64Type.Default, false)], null);
        var changed = new Schema([new Field("id", Int64Type.Default, true)], null);
        var model = Model(declared, partitioned);
        IEnumerable<RecordBatch> Read(CancellationToken _)
        {
            yield return new RecordBatch(declared, [new Int64Array.Builder().Append(1).Build()], 1);
            yield return new RecordBatch(changed, [new Int64Array.Builder().Build()], 0);
        }
        var input = new Relation(declared, Read);
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.ComputeInputDigest(input, model.CurrentSchema));
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(input, model.CurrentSchema, model.PartitionSpecs[0], _root));
        Assert.Empty(Directory.GetFileSystemEntries(_root));
    }

    [Fact]
    public void PartitionedStreamingDisposesEveryBatchBeforePullingTheNext()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false)], null);
        var model = Model(schema, partitioned: true);
        TrackedBatch? previous = null;
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (var index = 0; index < 16; index++)
            {
                token.ThrowIfCancellationRequested();
                if (previous is not null) Assert.True(previous.Disposed);
                previous = new TrackedBatch(schema, new Int64Array.Builder().AppendRange([0L, 1L, 2L, 3L]).Build());
                yield return previous;
            }
        }
        var output = IcebergDataWriter.WriteWithDigest(new Relation(schema, Read), model.CurrentSchema, model.PartitionSpecs[0], _root,
            options: new() { RowGroupRows = 2, MaxPartitions = 4, MaxFiles = 64 });
        Assert.True(previous!.Disposed);
        Assert.Equal(64, output.RecordCount);
        Assert.Equal(4, output.Files.Count);
        Assert.All(output.Files, file => Assert.Equal(8, file.SplitOffsets!.Count));
        Assert.Equal(4, output.Files.Select(file => file.Partition[1000]).Distinct().Count());
    }

    [Fact]
    public void PartitionedStagingLimitIncludesAllFilesAndFootersAndReleasesInputOnFailure()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false)], null);
        var model = Model(schema, partitioned: true);
        object?[][] rows = [[1L], [2L], [3L]];
        var baseline = IcebergDataWriter.Write(Input(schema, rows, 3), model.CurrentSchema, model.PartitionSpecs[0], Path.Combine(_root, "baseline"));
        var total = baseline.Sum(file => file.FileSizeInBytes);
        Assert.True(baseline.All(file => file.FileSizeInBytes < total - 1));
        foreach (var options in new[] { new IcebergDataWriteOptions { MaxStageBytes = total - 1 }, new() { MaxFiles = 2 } })
        {
            var failed = Path.Combine(_root, Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(failed);
            var sentinel = Path.Combine(failed, "keep.txt");
            File.WriteAllText(sentinel, "unrelated");
            var batch = new TrackedBatch(schema, new Int64Array.Builder().AppendRange([1L, 2L, 3L]).Build());
            var input = new Relation(schema, _ => [batch]);
            Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(input, model.CurrentSchema, model.PartitionSpecs[0], failed, options: options));
            Assert.True(batch.Disposed);
            Assert.Equal(new[] { sentinel }, Directory.GetFiles(failed));
        }
        var exact = IcebergDataWriter.Write(Input(schema, rows, 1), model.CurrentSchema, model.PartitionSpecs[0], Path.Combine(_root, "exact"),
            options: new() { MaxStageBytes = total, MaxFiles = 3 });
        Assert.Equal(total, exact.Sum(file => file.FileSizeInBytes));
    }

    private static Relation Input(Schema schema, object?[][] rows, int batchRows) => new(schema, token => Read(schema, rows, batchRows, token));

    private static IEnumerable<RecordBatch> Read(Schema schema, object?[][] rows, int batchRows, CancellationToken token)
    {
        for (var offset = 0; offset < rows.Length; offset += batchRows)
        {
            token.ThrowIfCancellationRequested();
            var count = Math.Min(batchRows, rows.Length - offset);
            yield return new RecordBatch(schema, Enumerable.Range(0, schema.FieldsList.Count).Select(column =>
                ArrowValues.Build(schema.GetFieldByIndex(column).DataType, rows.Skip(offset).Take(count).Select(row => row[column]))), count);
        }
    }

    private static IcebergTableMetadata Model(Schema schema, bool partitioned = false)
    {
        var partition = partitioned ? """[{"source-id":1,"field-id":1000,"name":"by_id","transform":"identity"}]""" : "[]";
        var json = """
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///warehouse/table",
            "last-sequence-number":0,"last-updated-ms":0,"last-column-id":1000,"current-schema-id":0,"schemas":[
            """ + IcebergDataWriter.SchemaJson(schema) + """
            ],"default-spec-id":0,"last-partition-id":1000,"partition-specs":[{"spec-id":0,"fields":
            """ + partition + """
            }],"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """;
        return IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(json));
    }

    private sealed class TrackedBatch(Schema schema, IArrowArray values) : RecordBatch(schema, [values], values.Length)
    {
        internal bool Disposed { get; private set; }
        protected override void Dispose(bool disposing) { Disposed = true; base.Dispose(disposing); }
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);
}
