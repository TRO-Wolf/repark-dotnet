using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergDataWriterTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("qengine-iceberg-writer-").FullName;

    [Fact]
    public void StreamsByNameRollsFilesAndWritesDurableFieldIdsWithAccurateMetrics()
    {
        var target = Target((13, "id", "long", true), (27, "value", "string", false), (31, "added", "long", false));
        var input = new Schema([new Field("value", StringType.Default, true), new Field("id", Int32Type.Default, false)], null);
        object?[][] rows = [["z", 3], [null, 1], ["😀", 4], ["a", 2], ["", 5]];
        var relation = Input(input, rows, 3);
        var options = new IcebergDataWriteOptions { RowGroupRows = 2, MaxRowGroupsPerFile = 1 };
        var result = IcebergDataWriter.WriteWithDigest(relation, target, _directory, options: options);
        Assert.Equal(5, result.RecordCount);
        Assert.Equal(3, result.Files.Count);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(input, rows, 1), target), result.InputSha256);
        var actual = new List<(long, string?)>();
        foreach (var file in result.Files)
        {
            var path = new Uri(file.FilePath).LocalPath;
            Assert.Equal("file", new Uri(file.FilePath).Scheme);
            Assert.Equal(new FileInfo(path).Length, file.FileSizeInBytes);
            Assert.Equal(IcebergFileContent.Data, file.Content);
            Assert.Equal("PARQUET", file.FileFormat);
            Assert.Empty(file.Partition);
            Assert.All(file.ColumnSizes!.Values, size => Assert.True(size > 0));
            Assert.Equal(file.RecordCount, file.ValueCounts![13]);
            Assert.Equal(0, file.NullValueCounts![13]);
            Assert.Equal(file.RecordCount, file.NullValueCounts![31]);
            Assert.False(file.LowerBounds!.ContainsKey(31));
            Assert.Single(file.SplitOffsets!);
            Assert.True(file.SplitOffsets![0] >= 4);
            using var reader = new FileReader(path);
            Assert.Equal(["id", "value", "added"], reader.Schema.FieldsList.Select(field => field.Name));
            using var parquet = reader.ParquetReader;
            using var metadata = parquet.FileMetaData;
            Assert.Equal(file.RecordCount, metadata.NumRows);
            Assert.Equal(1, metadata.NumRowGroups);
            foreach (var (column, id) in new[] { (0, 13), (1, 27), (2, 31) })
            {
                using var node = metadata.Schema.Column(column).SchemaNode;
                Assert.Equal(id, node.FieldId);
            }
            foreach (var batch in Read(reader))
                using (batch)
                    for (var row = 0; row < batch.Length; row++)
                    {
                        Assert.True(batch.Column(2).IsNull(row));
                        actual.Add((((Int64Array)batch.Column(0)).GetValue(row)!.Value, ((StringArray)batch.Column(1)).GetString(row)));
                    }
            var fileRows = actual.TakeLast((int)file.RecordCount).Select(row => row.Item1).ToArray();
            Assert.Equal(fileRows.Min(), IcebergSingleValue.Decode("long", file.LowerBounds![13]));
            Assert.Equal(fileRows.Max(), IcebergSingleValue.Decode("long", file.UpperBounds![13]));
        }
        Assert.Equal(new[] { (3L, "z"), (1L, (string?)null), (4L, "😀"), (2L, "a"), (5L, "") }, actual);
    }

    [Fact]
    public void DigestIgnoresSourceColumnOrderAndBatchBoundariesButTracksValuesNullsAndRowOrder()
    {
        var target = Target((13, "id", "long", true), (27, "value", "string", false));
        var orderA = new Schema([new Field("id", Int64Type.Default, false), new Field("value", StringType.Default, true)], null);
        var orderB = new Schema([new Field("value", StringType.Default, true), new Field("id", Int32Type.Default, false)], null);
        var first = IcebergDataWriter.ComputeInputDigest(Input(orderA, [[1L, "a"], [2L, null]], 2), target);
        Assert.Equal(first, IcebergDataWriter.ComputeInputDigest(Input(orderB, [["a", 1], [null, 2]], 1), target));
        Assert.NotEqual(first, IcebergDataWriter.ComputeInputDigest(Input(orderA, [[2L, null], [1L, "a"]], 2), target));
        Assert.NotEqual(first, IcebergDataWriter.ComputeInputDigest(Input(orderA, [[1L, "a"], [2L, ""]], 2), target));
        var written = IcebergDataWriter.WriteWithDigest(Input(orderA, [[1L, "a"], [2L, null]], 1), target, _directory);
        Assert.Equal(first, written.InputSha256);
        var again = IcebergDataWriter.Write(Input(orderA, [[1L, "a"], [2L, null]], 2), target, _directory);
        Assert.NotEqual(written.Files[0].FilePath, again[0].FilePath);
    }

    [Fact]
    public void CollectsNanSignedZeroDecimalAndUtf8Bounds()
    {
        var target = Target((1, "number", "double", false), (2, "amount", "decimal(12,2)", false), (3, "text", "string", false));
        var arrow = new Schema([new Field("number", DoubleType.Default, true), new Field("amount", new Decimal128Type(9, 2), true),
            new Field("text", StringType.Default, true)], null);
        var relation = Input(arrow, [[double.NaN, (Int128)1250, "\ue000"], [-0.0, (Int128)(-5), "😀"], [0.0, null, null]], 2);
        var file = Assert.Single(IcebergDataWriter.Write(relation, target, _directory));
        Assert.Equal(1, file.NaNValueCounts![1]);
        Assert.Equal(1, file.NullValueCounts![2]);
        Assert.Equal("0000000000000080", Convert.ToHexStringLower(file.LowerBounds![1]));
        Assert.Equal("0000000000000000", Convert.ToHexStringLower(file.UpperBounds![1]));
        Assert.Equal(IcebergDecimal.Parse("-0.05"), IcebergSingleValue.Decode("decimal(12,2)", file.LowerBounds![2]));
        Assert.Equal(IcebergDecimal.Parse("12.50"), IcebergSingleValue.Decode("decimal(12,2)", file.UpperBounds![2]));
        Assert.Equal("\ue000", IcebergSingleValue.Decode("string", file.LowerBounds![3]));
        Assert.Equal("😀", IcebergSingleValue.Decode("string", file.UpperBounds![3]));
        Assert.Equal(2, file.SplitOffsets!.Count);
        Assert.True(file.SplitOffsets![1] > file.SplitOffsets[0]);
        using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
        Assert.Equal(12, Assert.IsType<Decimal128Type>(reader.Schema.GetFieldByIndex(1).DataType).Precision);
        var zeros = new List<long>();
        foreach (var batch in Read(reader))
            using (batch)
                for (var row = 0; row < batch.Length; row++)
                    if (((DoubleArray)batch.Column(0)).GetValue(row) is double number && !double.IsNaN(number))
                        zeros.Add(BitConverter.DoubleToInt64Bits(number));
        Assert.Equal(new[] { long.MinValue, 0L }, zeros);
    }

    [Fact]
    public void WritesFloatBitsMetricsAndPromotesToDoubleWithoutChangingLogicalValues()
    {
        var target = Target((1, "rate", "float", false));
        var arrow = new Schema([new Field("rate", FloatType.Default, true)], null);
        object?[][] rows = [[float.NaN], [-0.0f], [0.0f], [null]];
        var file = Assert.Single(IcebergDataWriter.Write(Input(arrow, rows, 2), target, _directory));
        Assert.Equal(1, file.NaNValueCounts![1]);
        Assert.Equal(1, file.NullValueCounts![1]);
        Assert.Equal("00000080", Convert.ToHexStringLower(file.LowerBounds![1]));
        Assert.Equal("00000000", Convert.ToHexStringLower(file.UpperBounds![1]));
        using (var reader = new FileReader(new Uri(file.FilePath).LocalPath))
        {
            Assert.IsType<FloatType>(reader.Schema.GetFieldByIndex(0).DataType);
            var bits = new List<int?>();
            foreach (var batch in Read(reader))
                using (batch)
                    for (var row = 0; row < batch.Length; row++)
                        bits.Add(((FloatArray)batch.Column(0)).GetValue(row) is float value ? BitConverter.SingleToInt32Bits(value) : null);
            Assert.True(float.IsNaN(BitConverter.Int32BitsToSingle(bits[0]!.Value)));
            Assert.Equal(int.MinValue, bits[1]);
            Assert.Equal(0, bits[2]);
            Assert.Null(bits[3]);
        }
        var doubleTarget = Target((1, "rate", "double", false));
        var doubles = new Schema([new Field("rate", DoubleType.Default, true)], null);
        var promoted = IcebergDataWriter.WriteWithDigest(Input(arrow, rows, 3), doubleTarget, _directory);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(doubles, [[double.NaN], [-0.0], [0.0], [null]], 1), doubleTarget), promoted.InputSha256);
        var promotedFile = Assert.Single(promoted.Files);
        Assert.Equal("0000000000000080", Convert.ToHexStringLower(promotedFile.LowerBounds![1]));
        Assert.Equal("0000000000000000", Convert.ToHexStringLower(promotedFile.UpperBounds![1]));
        using var promotedReader = new FileReader(new Uri(promotedFile.FilePath).LocalPath);
        Assert.IsType<DoubleType>(promotedReader.Schema.GetFieldByIndex(0).DataType);
    }

    [Fact]
    public void FloatArrowUtilitiesPreserveBitsNullsAndRejectUnqualifiedScalarExpressions()
    {
        var nan = BitConverter.Int32BitsToSingle(0x7fc01234);
        using var array = Assert.IsType<FloatArray>(ArrowValues.Build(FloatType.Default, [1.5f, -0.0f, null, nan]));
        Assert.True(ArrowValues.IsSupported(FloatType.Default));
        Assert.Equal(1.5f, ArrowValues.Get(array, 0));
        using var gathered = Assert.IsType<FloatArray>(ArrowValues.Gather(array, [3, 2, 1, 0], default));
        Assert.Equal(0x7fc01234, BitConverter.SingleToInt32Bits(gathered.GetValue(0)!.Value));
        Assert.Null(gathered.GetValue(1));
        Assert.Equal(int.MinValue, BitConverter.SingleToInt32Bits(gathered.GetValue(2)!.Value));
        Assert.Equal(1.5f, gathered.GetValue(3));
        Assert.True(ArrowValues.Compare(float.NaN, 1f) > 0);
        Assert.Equal(0, ArrowValues.Compare(-0f, 0f));
        var schema = new Schema([new Field("rate", FloatType.Default, true)], null);
        Assert.Throws<NotSupportedException>(() => ScalarExpression.Bind(JsonSerializer.SerializeToElement(new { col = "rate" }), schema));
    }

    [Fact]
    public void EmptyInputCreatesNoFilesAndHasARepeatableDigest()
    {
        var target = Target((1, "id", "int", true));
        var arrow = new Schema([new Field("id", Int32Type.Default, false)], null);
        var directory = Path.Combine(_directory, "empty");
        var result = IcebergDataWriter.WriteWithDigest(Input(arrow, [], 1), target, directory);
        Assert.Empty(result.Files);
        Assert.Equal(0, result.RecordCount);
        Assert.False(Directory.Exists(directory));
        Assert.Equal(result.InputSha256, IcebergDataWriter.ComputeInputDigest(Input(arrow, [], 3), target));
    }

    [Fact]
    public void RejectsBadSchemaBeforeReadingOrCreatingFiles()
    {
        var target = Target((1, "id", "long", true));
        var arrow = new Schema([new Field("wrong", Int64Type.Default, false)], null);
        var relation = new Relation(arrow, _ => throw new InvalidOperationException("must not enumerate"));
        Assert.Throws<ArgumentException>(() => IcebergDataWriter.Write(relation, target, Path.Combine(_directory, "bad")));
        var nested = new Schema([new Field("id", new StructType([new Field("value", Int64Type.Default, true)]), false)], null);
        var nestedTarget = FromSchemaJson(IcebergDataWriter.SchemaJson(nested));
        var unexpectedChild = new Schema([new Field("id", new StructType([new Field("other", Int64Type.Default, true)]), false)], null);
        var invalid = new Relation(unexpectedChild, _ => throw new InvalidOperationException("must not enumerate"));
        Assert.Throws<ArgumentException>(() => IcebergDataWriter.Write(invalid, nestedTarget, Path.Combine(_directory, "nested")));
        Assert.Empty(Directory.GetFileSystemEntries(_directory));
    }

    [Fact]
    public void FailuresAndCancellationCleanUpOnlyTheirOwnFiles()
    {
        var target = Target((1, "id", "long", true));
        var arrow = new Schema([new Field("id", Int64Type.Default, false)], null);
        var sentinel = Path.Combine(_directory, "keep.txt");
        File.WriteAllText(sentinel, "unrelated");
        IEnumerable<RecordBatch> Failing(CancellationToken _)
        {
            yield return new RecordBatch(arrow, [new Int64Array.Builder().Append(1).Build()], 1);
            throw new InvalidOperationException("source failed");
        }
        var options = new IcebergDataWriteOptions { MaxRowGroupsPerFile = 1 };
        Assert.Throws<InvalidOperationException>(() => IcebergDataWriter.Write(new Relation(arrow, Failing), target, _directory, options: options));
        using var cancellation = new CancellationTokenSource();
        IEnumerable<RecordBatch> Canceling(CancellationToken _)
        {
            yield return new RecordBatch(arrow, [new Int64Array.Builder().Append(1).Build()], 1);
            cancellation.Cancel();
            yield return new RecordBatch(arrow, [new Int64Array.Builder().Append(2).Build()], 1);
        }
        Assert.ThrowsAny<OperationCanceledException>(() => IcebergDataWriter.Write(new Relation(arrow, Canceling), target, _directory, cancellation.Token, options));
        Assert.Equal(new[] { sentinel }, Directory.GetFiles(_directory));
        Assert.ThrowsAny<OperationCanceledException>(() => IcebergDataWriter.Write(Input(arrow, [[1L]], 1), target, _directory, new(true)));
        Assert.Equal("unrelated", File.ReadAllText(sentinel));
    }

    [Fact]
    public void EnforcesStagingFilesValueAndRowGroupQuotasAndRequiredFields()
    {
        var target = Target((1, "id", "long", true));
        var arrow = new Schema([new Field("id", Int64Type.Default, true)], null);
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Input(arrow, [[null]], 1), target, _directory));
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Input(arrow, [[1L]], 1), target, _directory,
            options: new() { MaxStageBytes = 1 }));
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Input(arrow, [[1L], [2L]], 1), target, _directory,
            options: new() { MaxFiles = 1, MaxRowGroupsPerFile = 1 }));
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Input(arrow, [[1L]], 1), target, _directory,
            options: new() { RowGroupBytes = 8 }));
        var text = new Schema([new Field("text", StringType.Default, true)], null);
        var textTarget = Target((1, "text", "string", false));
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Input(text, [["too long"]], 1), textTarget, _directory,
            options: new() { MaxValueBytes = 3 }));
        Assert.Empty(Directory.GetFiles(_directory));
    }

    [Fact]
    public void OmitsOversizedBoundsWithoutChangingCounts()
    {
        var target = Target((1, "text", "string", false));
        var arrow = new Schema([new Field("text", StringType.Default, true)], null);
        var file = Assert.Single(IcebergDataWriter.Write(Input(arrow, [["a"], ["longer"], [null]], 1), target, _directory,
            options: new() { MaxBoundBytes = 3 }));
        Assert.Equal(3, file.ValueCounts![1]);
        Assert.Equal(1, file.NullValueCounts![1]);
        Assert.Empty(file.LowerBounds!);
        Assert.Empty(file.UpperBounds!);
    }

    [Fact]
    public void BoundsRowGroupsByBytesAndDisposesEachBatchBeforePullingAnother()
    {
        var target = Target((1, "id", "long", true));
        var arrow = new Schema([new Field("id", Int64Type.Default, false)], null);
        TrackedBatch? previous = null;
        var pulled = 0;
        IEnumerable<RecordBatch> Streaming(CancellationToken token)
        {
            for (var index = 0; index < 3; index++)
            {
                token.ThrowIfCancellationRequested();
                if (previous is not null) Assert.True(previous.Disposed);
                previous = new TrackedBatch(arrow, new Int64Array.Builder().AppendRange(Enumerable.Range(index * 10, 10).Select(value => (long)value)).Build());
                pulled++;
                yield return previous;
            }
        }
        var result = IcebergDataWriter.WriteWithDigest(new Relation(arrow, Streaming), target, _directory,
            options: new() { RowGroupRows = 100, RowGroupBytes = 64, MaxRowGroupsPerFile = 2 });
        Assert.Equal(30, result.RecordCount);
        Assert.Equal(3, pulled);
        Assert.True(previous!.Disposed);
        Assert.Equal(5, result.Files.Count);
        foreach (var file in result.Files)
        {
            using var reader = new FileReader(new Uri(file.FilePath).LocalPath);
            using var parquet = reader.ParquetReader;
            for (var group = 0; group < reader.NumRowGroups; group++)
            {
                using var rowGroup = parquet.RowGroup(group);
                Assert.InRange(rowGroup.MetaData.NumRows, 1, 4);
            }
        }
    }

    [Fact]
    public void RejectsRuntimeSchemaChangesAndIncludesFooterInStagingQuota()
    {
        var target = Target((1, "id", "long", true));
        var arrow = new Schema([new Field("id", Int64Type.Default, false)], null);
        var changed = new Schema([new Field("renamed", Int64Type.Default, false)], null);
        IEnumerable<RecordBatch> Wrong(CancellationToken _)
        {
            yield return new RecordBatch(changed, [new Int64Array.Builder().Append(1).Build()], 1);
        }
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(new Relation(arrow, Wrong), target, _directory));
        var file = Assert.Single(IcebergDataWriter.Write(Input(arrow, [[1L]], 1), target, _directory));
        var limited = Path.Combine(_directory, "limited");
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.Write(Input(arrow, [[1L]], 1), target, limited,
            options: new() { MaxStageBytes = file.FileSizeInBytes - 1 }));
        Assert.Empty(Directory.GetFiles(limited));
    }

    [Fact]
    public void SchemaJsonIncludesNestedIdsAndCanonicalTimestampSemantics()
    {
        var arrow = new Schema([
            new Field("id", Int64Type.Default, false),
            new Field("items", new ListType(new Field("item", new StructType([new Field("name", StringType.Default, false)]), true)), true),
            new Field("lookup", new MapType(StringType.Default, new Decimal128Type(12, 2)), true),
            new Field("local", new TimestampType(TimeUnit.Microsecond, (string?)null), true),
            new Field("utc", new TimestampType(TimeUnit.Microsecond, "America/New_York"), true)], null);
        var json = IcebergDataWriter.SchemaJson(arrow);
        var parsed = FromSchemaJson(json);
        Assert.Equal(0, parsed.SchemaId);
        for (var id = 1; id <= 9; id++) Assert.NotNull(parsed.FindField(id));
        Assert.Equal("timestamp", parsed.Fields[3].Type.Name);
        Assert.Equal("timestamptz", parsed.Fields[4].Type.Name);
        Assert.Throws<NotSupportedException>(() => IcebergDataWriter.SchemaJson(new Schema([new Field("bad", new TimestampType(TimeUnit.Nanosecond, "UTC"), false)], null)));
    }

    private static Relation Input(Schema schema, object?[][] rows, int batchRows)
    {
        return new Relation(schema, Read);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (var offset = 0; offset < rows.Length; offset += batchRows)
            {
                token.ThrowIfCancellationRequested();
                var count = Math.Min(batchRows, rows.Length - offset);
                var arrays = Enumerable.Range(0, schema.FieldsList.Count)
                    .Select(column => ArrowValues.Build(schema.GetFieldByIndex(column).DataType, rows.Skip(offset).Take(count).Select(row => row[column])));
                yield return new RecordBatch(schema, arrays, count);
            }
        }
    }
    private static IEnumerable<RecordBatch> Read(FileReader reader)
    {
        using var batches = reader.GetRecordBatchReader();
        while (batches.ReadNextRecordBatchAsync().AsTask().GetAwaiter().GetResult() is { } batch) yield return batch;
    }
    private sealed class TrackedBatch(Schema schema, IArrowArray values) : RecordBatch(schema, [values], values.Length)
    {
        internal bool Disposed { get; private set; }
        protected override void Dispose(bool disposing)
        {
            Disposed = true;
            base.Dispose(disposing);
        }
    }
    private static IcebergSchema Target(params (int Id, string Name, string Type, bool Required)[] fields) =>
        FromSchemaJson(JsonSerializer.Serialize(new { type = "struct", schema_id = 0, fields = fields.Select(field => new
        { id = field.Id, name = field.Name, type = field.Type, required = field.Required }) }).Replace("schema_id", "schema-id", StringComparison.Ordinal));
    private static IcebergSchema FromSchemaJson(string json)
    {
        var metadata = """
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///warehouse/table",
            "last-sequence-number":0,"last-updated-ms":0,"last-column-id":1000,"current-schema-id":0,"schemas":[
            """ + json + """
            ],"default-spec-id":0,"last-partition-id":999,"partition-specs":[{"spec-id":0,"fields":[]}],
            "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """;
        return IcebergTableMetadata.Parse(System.Text.Encoding.UTF8.GetBytes(metadata)).CurrentSchema;
    }
    public void Dispose() => Directory.Delete(_directory, recursive: true);
}
