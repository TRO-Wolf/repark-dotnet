using System.Buffers.Binary;
using System.Numerics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergDataWriterMetricsRegressionTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-metrics-regression-").FullName;
    private sealed record Column(int Id, string Name, string Type, IArrowType Arrow, bool Required = false);
    private static readonly Column[] Columns =
    [
        new(11, "id", "long", Int64Type.Default, true), new(23, "zone", "int", Int32Type.Default, true),
        new(31, "flag", "boolean", BooleanType.Default), new(43, "code", "int", Int32Type.Default),
        new(59, "count", "long", Int64Type.Default), new(61, "rate", "float", FloatType.Default),
        new(73, "measure", "double", DoubleType.Default), new(89, "day", "date", Date32Type.Default),
        new(97, "local", "timestamp", new TimestampType(TimeUnit.Microsecond, (string?)null)),
        new(101, "utc", "timestamptz", new TimestampType(TimeUnit.Microsecond, "UTC")),
        new(113, "amount", "decimal(38,2)", new Decimal128Type(38, 2)),
        new(127, "text_é", "string", StringType.Default), new(131, "payload", "binary", BinaryType.Default),
        new(149, "all_null", "string", StringType.Default), new(157, "all_nan", "float", FloatType.Default),
        new(163, "zero", "double", DoubleType.Default), new(181, "single_zero", "float", FloatType.Default),
        new(191, "double_nan", "double", DoubleType.Default)
    ];

    [Theory]
    [InlineData(false, 3, 1048576)]
    [InlineData(false, 8, 1048576)]
    [InlineData(false, 1024, 1048576)]
    [InlineData(true, 3, 1)]
    [InlineData(true, 8, 4096)]
    [InlineData(true, 1024, 1048576)]
    public void SlicedMixedColumnsMatchIndependentDigestAndEveryFileMetric(bool partitioned, int boundCap, long bufferBudget)
    {
        var model = Model(Columns);
        var rows = Enumerable.Range(0, 97).Select(Row).ToArray();
        var expected = Digest(Columns, rows);
        Assert.Equal(expected, IcebergDataWriter.ComputeInputDigest(Input(Columns, rows, 7, 9), model.CurrentSchema));
        var options = new IcebergDataWriteOptions { RowGroupRows = 17, RowGroupBytes = 4096,
            MaxRowGroupsPerFile = 2, MaxBoundBytes = boundCap, MaxBufferedBytes = bufferBudget };
        var result = Write(Input(Columns, rows, 13, 7), model, partitioned, options);
        Assert.Equal(expected, result.InputSha256);
        Assert.Equal(rows.Length, result.RecordCount);
        AssertFiles(result.Files, Columns, rows, partitioned, boundCap);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DigestFramesCrossThe32KiBBufferAndLargeValuesWithoutChangingMetrics(bool partitioned)
    {
        Column[] columns = [Columns[0], Columns[1], Columns[11], Columns[12], Columns[2]];
        int[] lengths = [32754, 32755, 32756, 32767, 32768, 32769, 65537];
        var rows = lengths.Select((length, i) => new object?[] { (long)i, i % 2,
            new string('x', length - 4) + "😀", Enumerable.Range(0, length).Select(n => (byte)n).ToArray(), i % 2 == 0 }).ToArray();
        // Repeated short frames also cross the buffer boundary inside a mixed row.
        rows = [.. rows, .. Enumerable.Range(7, 1300).Select(i => new object?[] { (long)i, i % 2,
            i % 3 == 0 ? null : "é\0😀", i % 5 == 0 ? null : new byte[] { 255, 0, 128 }, i % 7 == 0 ? null : i % 2 == 0 })];
        var model = Model(columns);
        var expected = Digest(columns, rows);
        Assert.Equal(expected, IcebergDataWriter.ComputeInputDigest(Input(columns, rows, 257, 1), model.CurrentSchema));
        var result = Write(Input(columns, rows, 129, 9), model, partitioned,
            new() { RowGroupRows = 257, MaxBoundBytes = 32768, MetricsDefaultMode = "full" });
        Assert.Equal(expected, result.InputSha256);
        AssertFiles(result.Files, columns, rows, partitioned, 32768);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RequiredNullsInEveryTypedAndFallbackColumnFailAndCleanUp(bool partitioned)
    {
        foreach (var column in Columns.Skip(2).Take(11))
        {
            Column[] columns = [Columns[0], Columns[1], column with { Required = true }];
            var model = Model(columns);
            var valid = Enumerable.Range(0, 11).Select(Row).Select(row => row[System.Array.IndexOf(Columns, column)]).First(value => value is not null);
            object?[][] rows = [[0L, 0, valid], [1L, 0, null]];
            var sentinel = Path.Combine(_root, "keep.txt");
            File.WriteAllText(sentinel, "unrelated");
            var digestError = Assert.Throws<InvalidDataException>(() =>
                IcebergDataWriter.ComputeInputDigest(Input(columns, rows, 1, 9), model.CurrentSchema));
            Assert.Contains(column.Name, digestError.Message, StringComparison.Ordinal);
            var writeError = Assert.Throws<InvalidDataException>(() => Write(Input(columns, rows, 1, 7), model, partitioned,
                new() { RowGroupRows = 1, MaxRowGroupsPerFile = 1 }));
            Assert.Contains(column.Name, writeError.Message, StringComparison.Ordinal);
            Assert.Equal([sentinel], Directory.GetFiles(_root));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RawUtf8RejectsMalformedValidValuesButIgnoresPayloadBehindNulls(bool partitioned)
    {
        Column[] columns = [Columns[0], Columns[1], Columns[11]];
        var model = Model(columns);
        object?[][] expected = [[0L, 0, null], [1L, 0, "é😀"], [2L, 0, ""]];
        var accepted = Write(RawUtf8([0xc3, 0x28], "é😀"u8.ToArray(), []), model, partitioned, new());
        Assert.Equal(Digest(columns, expected), accepted.InputSha256);
        AssertFiles(accepted.Files, columns, expected, partitioned, 16384);
        foreach (var malformed in new byte[][] { [0xc3, 0x28], [0xed, 0xa0, 0x80], [0xf4, 0x90, 0x80], [0xe2, 0x82] })
        {
            var before = Directory.GetFiles(_root).Order().ToArray();
            Assert.Throws<InvalidDataException>(() => IcebergDataWriter.ComputeInputDigest(
                RawUtf8([0xff], "valid"u8.ToArray(), malformed), model.CurrentSchema));
            Assert.Throws<InvalidDataException>(() => Write(RawUtf8([0xff], "valid"u8.ToArray(), malformed), model, partitioned, new()));
            Assert.Equal(before, Directory.GetFiles(_root).Order().ToArray());
        }

        Relation RawUtf8(byte[] hiddenNull, byte[] valid, byte[] last) => new(Arrow(columns), token => Read(hiddenNull, valid, last, token));
        IEnumerable<RecordBatch> Read(byte[] hiddenNull, byte[] valid, byte[] last, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            // A nonzero array offset also makes validity and variable offsets disagree
            // with row numbers unless both are interpreted relative to the slice.
            byte[][] values = ["padding"u8.ToArray(), hiddenNull, valid, last, "padding"u8.ToArray()];
            var offsets = new byte[24];
            for (var i = 0; i < values.Length; i++)
                BinaryPrimitives.WriteInt32LittleEndian(offsets.AsSpan((i + 1) * 4), values.Take(i + 1).Sum(value => value.Length));
            using var owner = new BatchOwner(new RecordBatch(Arrow(columns),
                [ArrowValues.Build(Int64Type.Default, [-1L, 0L, 1L, 2L, -1L]),
                 ArrowValues.Build(Int32Type.Default, [-1, 0, 0, 0, -1]),
                 new StringArray(5, new ArrowBuffer(offsets), new ArrowBuffer(values.SelectMany(value => value).ToArray()),
                     new ArrowBuffer(new byte[] { 0b0001_1101 }), 1, 0)], 5));
            yield return owner.Slice(1, 3);
        }
    }

    private static object?[] Row(int row)
    {
        float[] singles = [BitConverter.Int32BitsToSingle(unchecked((int)0xffc01234)), -0f, 0f, float.NegativeInfinity, float.PositiveInfinity, -1.25f, 1.25f];
        double[] doubles = [BitConverter.Int64BitsToDouble(unchecked((long)0xfff8000000001234)), -0d, 0d, double.NegativeInfinity, double.PositiveInfinity, -1.25d, 1.25d];
        object? Optional(int ordinal, object value) => (row + ordinal) % 11 == 0 ? null : value;
        return [(long)row, row % 3, Optional(2, row % 2 == 0), Optional(3, row % 2 == 0 ? int.MinValue + row : int.MaxValue - row),
            Optional(4, row % 2 == 0 ? long.MinValue + row : long.MaxValue - row), Optional(5, singles[row % singles.Length]),
            Optional(6, doubles[row % doubles.Length]), Optional(7, row % 2 == 0 ? int.MinValue + row : int.MaxValue - row),
            Optional(8, row % 2 == 0 ? long.MinValue + row : long.MaxValue - row), Optional(9, (long)row - 50),
            Optional(10, row % 3 == 0 ? Int128.Parse("99999999999999999999999999999999999999") : (Int128)(row - 48)),
            Optional(11, new[] { "", "a\0", "é", "\ue000", "😀", "abcdefgh" }[row % 6]),
            Optional(12, new byte[][] { [], [0], [128], [255, 0], [1, 0, 255, 128, 2, 3, 4, 5] }[row % 5]),
            null, row % 5 == 0 ? null : BitConverter.Int32BitsToSingle(0x7fc00001), row % 2 == 0 ? -0d : 0d,
            row % 2 == 0 ? -0f : 0f, row % 5 == 0 ? null : BitConverter.Int64BitsToDouble(0x7ff8000000000001)];
    }

    private IcebergDataWriteResult Write(Relation input, IcebergTableMetadata model, bool partitioned, IcebergDataWriteOptions options) =>
        partitioned ? IcebergDataWriter.WriteWithDigest(input, model.CurrentSchema, model.PartitionSpecs[0], _root, options: options)
            : IcebergDataWriter.WriteWithDigest(input, model.CurrentSchema, _root, options: options);

    private static void AssertFiles(IReadOnlyList<IcebergDataFile> files, Column[] columns, object?[][] rows, bool partitioned, int cap)
    {
        var seen = new List<long>();
        foreach (var file in files)
        {
            var physical = new List<object?[]>();
            var path = new Uri(file.FilePath).LocalPath;
            using var reader = new FileReader(path);
            using var batches = reader.GetRecordBatchReader();
            while (batches.ReadNextRecordBatchAsync().AsTask().GetAwaiter().GetResult() is { } batch)
                using (batch)
                    for (var row = 0; row < batch.Length; row++)
                        physical.Add(batch.Arrays.Select(array => ArrowValues.Get(array, row)).ToArray());
            var expected = physical.Select(row => rows[checked((int)(long)row[0]!)]).ToArray();
            seen.AddRange(expected.Select(row => (long)row[0]!));
            Assert.Equal(IcebergFileContent.Data, file.Content);
            Assert.Equal("PARQUET", file.FileFormat);
            Assert.Equal(0, file.SortOrderId);
            Assert.Equal(expected.Length, file.RecordCount);
            Assert.Equal(new FileInfo(path).Length, file.FileSizeInBytes);
            if (partitioned) Assert.All(expected, row => Assert.Equal(file.Partition[1000], row[1]));
            else Assert.Empty(file.Partition);
            Assert.Equal(columns.Select(column => column.Id).Order(), file.ValueCounts!.Keys.Order());
            Assert.Equal(columns.Select(column => column.Id).Order(), file.NullValueCounts!.Keys.Order());
            Assert.Equal(columns.Select(column => column.Id).Order(), file.ColumnSizes!.Keys.Order());
            Assert.Equal(columns.Where(column => column.Type is "float" or "double").Select(column => column.Id).Order(), file.NaNValueCounts!.Keys.Order());
            var bounds = new List<int>();
            using var parquet = reader.ParquetReader;
            using var metadata = parquet.FileMetaData;
            Assert.Equal(metadata.NumRowGroups, file.SplitOffsets!.Count);
            long nextSplit = 4; // Parquet magic, followed by contiguous compressed column chunks.
            for (var group = 0; group < metadata.NumRowGroups; group++)
            {
                Assert.Equal(nextSplit, file.SplitOffsets[group]);
                using var rowGroup = parquet.RowGroup(group);
                for (var column = 0; column < columns.Length; column++)
                {
                    using var chunk = rowGroup.MetaData.GetColumnChunkMetaData(column);
                    nextSplit += chunk.TotalCompressedSize;
                }
            }
            for (var column = 0; column < columns.Length; column++)
            {
                var field = columns[column];
                for (var row = 0; row < expected.Length; row++)
                    Assert.Equal(expected[row][column] is null ? null : Encode(field.Type, expected[row][column]!),
                        physical[row][column] is null ? null : Encode(field.Type, physical[row][column]!));
                Assert.Equal(expected.Length, file.ValueCounts[field.Id]);
                Assert.Equal(expected.Count(row => row[column] is null), file.NullValueCounts[field.Id]);
                if (field.Type is "float" or "double")
                    Assert.Equal(expected.Count(row => IsNaN(row[column])), file.NaNValueCounts[field.Id]);
                var values = expected.Select(row => row[column]).Where(value => value is not null && !IsNaN(value)).Cast<object>().ToArray();
                if (values.Length != 0 && values.All(value => Encode(field.Type, value).Length <= cap))
                {
                    System.Array.Sort(values, (left, right) => Compare(field.Type, left, right));
                    bounds.Add(field.Id);
                    Assert.Equal(Encode(field.Type, values[0]), file.LowerBounds![field.Id]);
                    Assert.Equal(Encode(field.Type, values[^1]), file.UpperBounds![field.Id]);
                }
                long size = 0;
                for (var group = 0; group < metadata.NumRowGroups; group++)
                {
                    using var rowGroup = parquet.RowGroup(group);
                    using var chunk = rowGroup.MetaData.GetColumnChunkMetaData(column);
                    size += chunk.TotalCompressedSize;
                }
                Assert.Equal(size, file.ColumnSizes![field.Id]);
            }
            Assert.Equal(bounds.Order(), file.LowerBounds!.Keys.Order());
            Assert.Equal(bounds.Order(), file.UpperBounds!.Keys.Order());
        }
        Assert.Equal(rows.Select(row => (long)row[0]!).Order(), seen.Order());
    }

    private static bool IsNaN(object? value) => value is float single && float.IsNaN(single) || value is double number && double.IsNaN(number);
    private static int Compare(string type, object left, object right) => type switch
    {
        "string" or "binary" => Encode(type, left).AsSpan().SequenceCompareTo(Encode(type, right)),
        "float" when (float)left == 0 && (float)right == 0 => BitConverter.SingleToInt32Bits((float)left).CompareTo(BitConverter.SingleToInt32Bits((float)right)),
        "double" when (double)left == 0 && (double)right == 0 => BitConverter.DoubleToInt64Bits((double)left).CompareTo(BitConverter.DoubleToInt64Bits((double)right)),
        _ => ((IComparable)left).CompareTo(right)
    };

    // Deliberately independent of IcebergSingleValue and writer helpers: assemble the
    // complete v1 byte stream using BinaryWriter, then hash it once with SHA256.
    private static string Digest(Column[] columns, object?[][] rows)
    {
        using var stream = new MemoryStream();
        using var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true);
        writer.Write("QEngine.Iceberg.input.v1"u8);
        writer.Write(17);
        writer.Write(columns.Length);
        foreach (var column in columns)
        {
            writer.Write(column.Id);
            Framed(Encoding.UTF8.GetBytes(column.Name));
            Framed(Encoding.UTF8.GetBytes(column.Type));
            writer.Write((byte)(column.Required ? 1 : 0));
        }
        foreach (var row in rows)
            for (var column = 0; column < columns.Length; column++)
            {
                writer.Write((byte)(row[column] is null ? 0 : 1));
                if (row[column] is { } value) Framed(Encode(columns[column].Type, value));
            }
        writer.Write((long)rows.Length);
        writer.Flush();
        return Convert.ToHexStringLower(SHA256.HashData(stream.ToArray()));
        void Framed(byte[] bytes) { writer.Write(bytes.Length); writer.Write(bytes); }
    }

    private static byte[] Encode(string type, object value)
    {
        using var stream = new MemoryStream();
        using var writer = new BinaryWriter(stream);
        switch (type)
        {
            case "boolean": writer.Write((byte)((bool)value ? 1 : 0)); break;
            case "int": case "date": writer.Write((int)value); break;
            case "long": case "timestamp": case "timestamptz": writer.Write((long)value); break;
            case "float": writer.Write(float.IsNaN((float)value) ? 0x7fc00000 : BitConverter.SingleToInt32Bits((float)value)); break;
            case "double": writer.Write(double.IsNaN((double)value) ? 0x7ff8000000000000 : BitConverter.DoubleToInt64Bits((double)value)); break;
            case "string": writer.Write(new UTF8Encoding(false, true).GetBytes((string)value)); break;
            case "binary": writer.Write((byte[])value); break;
            case "decimal(38,2)": writer.Write(((BigInteger)(Int128)value).ToByteArray(isUnsigned: false, isBigEndian: true)); break;
            default: throw new InvalidOperationException(type);
        }
        writer.Flush();
        return stream.ToArray();
    }

    private static Schema Arrow(Column[] columns) => new(columns.Select(column => new Field(column.Name, column.Arrow, true)), null);
    private static Relation Input(Column[] columns, object?[][] rows, int chunk, int padding) =>
        new(Arrow(columns), token => Read(columns, rows, chunk, padding, token));
    private static IEnumerable<RecordBatch> Read(Column[] columns, object?[][] rows, int chunk, int padding, CancellationToken token)
    {
        for (var offset = 0; offset < rows.Length; offset += chunk)
        {
            token.ThrowIfCancellationRequested();
            var selected = rows.Skip(offset).Take(chunk).ToArray();
            var padded = Enumerable.Repeat(selected[0], padding).Concat(selected).Append(selected[^1]).ToArray();
            using var owner = new BatchOwner(new RecordBatch(Arrow(columns), columns.Select((column, ordinal) =>
                ArrowValues.Build(column.Arrow, padded.Select(row => row[ordinal]))), padded.Length));
            yield return owner.Slice(padding, selected.Length);
        }
    }

    private static IcebergTableMetadata Model(Column[] columns)
    {
        var schema = JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["type"] = "struct", ["schema-id"] = 17,
            ["fields"] = columns.Select(column => new { id = column.Id, name = column.Name, type = column.Type, required = column.Required })
        });
        return IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes("""
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///synthetic/table",
            "last-sequence-number":0,"last-updated-ms":0,"last-column-id":191,"current-schema-id":17,"schemas":[
            """ + schema + """
            ],"default-spec-id":0,"last-partition-id":1000,"partition-specs":[{"spec-id":0,"fields":[
            {"source-id":23,"field-id":1000,"name":"zone_partition","transform":"identity"}]}],
            "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """));
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);
}
