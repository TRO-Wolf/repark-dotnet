using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;
using Xunit.Abstractions;

namespace QEngine.Tests;

public sealed class IcebergNestedWriterPerformanceTests(ITestOutputHelper output)
{
    private static readonly MethodInfo Bind = typeof(IcebergDataWriter).GetMethod("Bind", BindingFlags.Static | BindingFlags.NonPublic)!;
    private static readonly MethodInfo Normalize = typeof(IcebergDataWriter).GetMethod("NormalizeNested", BindingFlags.Static | BindingFlags.NonPublic)!;

    [Fact]
    public void CollectionGatherSkipsMaskedChildRangesAndPreservesReorderedRows()
    {
        var type = new ListType(new Field("element", Int64Type.Default, false));
        var schema = new Schema([new Field("items", type, true)], null);
        var binding = ((System.Array)((ITuple)Bind.Invoke(null, [schema, Model(schema)])!)[1]!).GetValue(0)!;
        // The hidden second list has a null required element. It cannot be
        // included in the selected range or validated as a visible value.
        using var source = new ListArray(type, 4, new ArrowBuffer.Builder<int>().AppendRange([0, 2, 3, 3, 4]).Build(),
            ArrowValues.Build(Int64Type.Default, [1L, 2L, null, 4L]), new ArrowBuffer(new byte[] { 13 }), 1);
        int[] rows = [3, 1, 0, 2, 3];
        using var result = (ListArray)Normalize.Invoke(null, [binding, source, 0, rows.Length, null, CancellationToken.None, rows])!;
        Assert.Equal([0, 1, 1, 3, 3, 4], result.ValueOffsets.ToArray());
        Assert.True(result.IsNull(1));
        Assert.True(result.IsValid(3));
        Assert.Equal([4L, 1L, 2L, 4L], ((Int64Array)result.Values).Values.ToArray());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ContiguousCollectionsDoNotAllocatePerElement(bool map)
    {
        const int rows = 32_768, width = 8, length = (rows + 2) * width;
        var offsets = new ArrowBuffer.Builder<int>();
        for (int i = 0; i <= rows + 2; i++) offsets.Append(i * width);
        var array = new Int64Array.Builder();
        for (int i = 0; i < length; i++) array.Append(i);
        var type = new MapType(new Field("key", Int64Type.Default, false), new Field("value", Int64Type.Default, true));
        using ListArray source = map
            ? new MapArray(type, rows + 2, offsets.Build(),
                new StructArray(type.KeyValueType, length, [array.Build(), array.Build()], ArrowBuffer.Empty), ArrowBuffer.Empty)
            : new ListArray(new ListType(Int64Type.Default), rows + 2, offsets.Build(), array.Build(), ArrowBuffer.Empty);
        var schema = new Schema([new Field("payload", source.Data.DataType, true)], null);
        var binding = ((System.Array)((ITuple)Bind.Invoke(null, [schema, Model(schema)])!)[1]!).GetValue(0)!;
        object?[] args = [binding, source, 1, rows, null, CancellationToken.None, null];
        using (var warmup = (ListArray)Normalize.Invoke(null, args)!) { }
        long before = GC.GetAllocatedBytesForCurrentThread();
        using var result = (ListArray)Normalize.Invoke(null, args)!;
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        output.WriteLine($"Map={map} managed bytes: {allocated}");
        var selected = map ? ((MapArray)result).Keys : result.Values;
        Assert.Equal(rows * width, selected.Length);
        Assert.Equal((long)width, ArrowValues.Get(selected, 0));
        Assert.Equal((long)length - width - 1, ArrowValues.Get(selected, selected.Length - 1));
        // Parent offsets and validity scale with rows. A child index vector alone
        // would allocate more than a megabyte for this slice.
        Assert.InRange(allocated, 0, 512 * 1024);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MaskedStructNormalizationAllocatesOnlyOutputBuffers(bool gathered)
    {
        const int rows = 60_007;
        using var source = MixedStruct(rows);
        var schema = new Schema([new Field("payload", source.Data.DataType, true)], null);
        var model = Model(schema);
        var binding = ((System.Array)((ITuple)Bind.Invoke(null, [schema, model])!)[1]!).GetValue(0)!;
        int[]? indices = gathered ? Enumerable.Range(0, rows).Reverse().ToArray() : null;
        object?[] arguments = [binding, source, 0, rows, null, CancellationToken.None, indices];
        using (var warmup = (IArrowArray)Normalize.Invoke(null, arguments)!) { }
        var elapsed = new List<double>();
        long allocated = 0;
        for (int iteration = 0; iteration < 5; iteration++)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            long start = Stopwatch.GetTimestamp();
            using var result = (IArrowArray)Normalize.Invoke(null, arguments)!;
            elapsed.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);
            allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            Assert.Equal(rows, result.Length);
        }
        elapsed.Sort();
        output.WriteLine($"{(gathered ? "gathered" : "contiguous")}: {rows:N0} rows; {allocated:N0} managed bytes; median {elapsed[2]:F3} ms");
        // This excludes source construction and native Parquet I/O. The budget covers
        // packed primitive buffers, compact UTF-8/binary data and validity, not boxed cells.
        Assert.InRange(allocated, 0, rows * 100L + 8192);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MaskedBuffersPreserveSlicesPromotionsAndHiddenDefaults(bool gathered)
    {
        using var full = MixedStruct(37, promotions: true);
        using var source = (StructArray)ArrowArrayFactory.SliceShared(full, 3, 30);
        var inputSchema = new Schema([new Field("payload", source.Data.DataType, true)], null);
        var sourceType = (StructType)source.Data.DataType;
        var targetType = new StructType(sourceType.Fields.Select((field, column) => new Field(field.Name, column switch
        {
            0 => Int64Type.Default,
            1 => DoubleType.Default,
            4 => new TimestampType(TimeUnit.Microsecond, "Etc/UTC"),
            5 => new Decimal128Type(28, 4),
            _ => field.DataType
        }, field.IsNullable)).ToArray());
        var model = Model(new Schema([new Field("payload", targetType, true)], null));
        var binding = ((System.Array)((ITuple)Bind.Invoke(null, [inputSchema, model])!)[1]!).GetValue(0)!;
        const int offset = 2, rows = 20;
        int[]? indices = gathered ? Enumerable.Range(offset, rows).Reverse().ToArray() : null;
        using var result = (StructArray)Normalize.Invoke(null, [binding, source, offset, rows, null, CancellationToken.None, indices])!;
        for (int row = 0; row < rows; row++)
        {
            int inputRow = indices is null ? offset + row : indices[row];
            Assert.Equal(source.IsValid(inputRow), result.IsValid(row));
            for (int column = 0; column < source.Fields.Count; column++)
            {
                object? expected = source.IsNull(inputRow) ? column == 0 ? 0L : null : ArrowValues.Get(source.Fields[column], inputRow);
                if (column == 0 && expected is int integer) expected = (long)integer;
                if (column == 1 && expected is float number) expected = (double)number;
                Assert.Equal(expected, ArrowValues.Get(result.Fields[column], row));
            }
        }
        Assert.Equal(new Decimal128Type(28, 4).Precision, ((Decimal128Type)result.Fields[5].Data.DataType).Precision);
        Assert.True(result.Fields[0].Data.Buffers[0].Span.IsEmpty);
        Assert.Equal(0, result.Fields[0].NullCount);
    }

    [Fact]
    public void EveryRequiredPrimitiveGetsNonnullPhysicalDefaultsOnlyUnderAbsentParents()
    {
        using var full = MixedStruct(2);
        var type = (StructType)full.Data.DataType;
        var required = new StructType(type.Fields.Select(field => new Field(field.Name, field.DataType, false)).ToArray());
        var inputSchema = new Schema([new Field("payload", type, true)], null);
        var model = Model(new Schema([new Field("payload", required, true)], null));
        var binding = ((System.Array)((ITuple)Bind.Invoke(null, [inputSchema, model])!)[1]!).GetValue(0)!;
        using var hidden = new StructArray(type, 2, full.Fields.Select(field => ArrowArrayFactory.SliceShared(field, 0, 2)).ToArray(),
            new ArrowBuffer(new byte[1]), 2);
        using var result = (StructArray)Normalize.Invoke(null, [binding, hidden, 0, 2, null, CancellationToken.None, null])!;
        object[] defaults = [0L, 0d, false, 0, 0L, (Int128)0, "", System.Array.Empty<byte>()];
        for (int row = 0; row < result.Length; row++)
        {
            Assert.True(result.IsNull(row));
            for (int column = 0; column < defaults.Length; column++)
            {
                Assert.Equal(0, result.Fields[column].NullCount);
                Assert.Equal(defaults[column], ArrowValues.Get(result.Fields[column], row));
            }
        }
        // Row zero contains optional child nulls in the source. Revealing that
        // parent must reject them rather than emit the hidden-parent defaults.
        using var present = new StructArray(type, 2, full.Fields.Select(field => ArrowArrayFactory.SliceShared(field, 0, 2)).ToArray(),
            ArrowBuffer.Empty);
        var error = Assert.Throws<TargetInvocationException>(() =>
            Normalize.Invoke(null, [binding, present, 0, 1, null, CancellationToken.None, new[] { 0 }]));
        Assert.IsType<InvalidDataException>(error.InnerException);
    }

    [Fact]
    public void MaskedUtf8IsValidatedOnlyForVisibleValuesAndDigestKeepsOriginalBytes()
    {
        var type = new StructType([new Field("text", StringType.Default, false)]);
        var schema = new Schema([new Field("payload", type, true)], null);
        var model = Model(schema);
        using var text = new StringArray(2, new ArrowBuffer.Builder<int>().AppendRange([0, 1, 7]).Build(),
            new ArrowBuffer(new byte[] { 0xff, 0xc3, 0xa9, 0xf0, 0x9f, 0x98, 0x80 }), ArrowBuffer.Empty, 0);
        using var hidden = new StructArray(type, 2, [ArrowArrayFactory.SliceShared(text, 0, 2)], new ArrowBuffer(new byte[] { 2 }), 1);
        using var expected = (StructArray)ArrowValues.Build(type, [null, new object?[] { "é😀" }]);
        Relation Input(StructArray array) => new(schema, _ =>
            [new RecordBatch(schema, [ArrowArrayFactory.SliceShared(array, 0, array.Length)], array.Length)]);
        Assert.Equal(IcebergDataWriter.ComputeInputDigest(Input(expected), model), IcebergDataWriter.ComputeInputDigest(Input(hidden), model));
        using var visible = new StructArray(type, 2, [ArrowArrayFactory.SliceShared(text, 0, 2)], ArrowBuffer.Empty);
        Assert.Throws<InvalidDataException>(() => IcebergDataWriter.ComputeInputDigest(Input(visible), model));
    }

    private static StructArray MixedStruct(int rows, bool promotions = false)
    {
        IArrowType[] types = [promotions ? Int32Type.Default : Int64Type.Default,
            promotions ? FloatType.Default : DoubleType.Default, BooleanType.Default, Date32Type.Default,
            new TimestampType(TimeUnit.Microsecond, "UTC"), new Decimal128Type(20, 4), StringType.Default, BinaryType.Default];
        var structure = new StructType(types.Select((type, index) => new Field($"value{index}", type, index != 0)).ToArray());
        object? Value(int row, int column) => column != 0 && row % 19 == 0 ? null : column switch
        {
            0 => promotions ? (object)row : (long)row,
            1 => promotions ? (object)(row * -0.25f) : row * -0.25,
            2 => row % 2 == 0,
            3 => row,
            4 => (long)row * 1000,
            5 => (Int128)row * 10001,
            6 => "abcdefghé😀",
            _ => new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 }
        };
        var children = types.Select((type, column) => ArrowValues.Build(type,
            Enumerable.Range(0, rows).Select(row => Value(row, column)))).ToArray();
        var validity = new ArrowBuffer.BitmapBuilder();
        for (int row = 0; row < rows; row++) validity.Append(row % 17 != 0);
        return new StructArray(structure, rows, children, validity.Build(), validity.UnsetBitCount);
    }

    private static IcebergSchema Model(Schema schema)
    {
        var json = """
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"file:///synthetic/nested-performance",
            "last-sequence-number":0,"last-updated-ms":0,"last-column-id":1000,"current-schema-id":0,"schemas":[
            """ + IcebergDataWriter.SchemaJson(schema) + """
            ],"default-spec-id":0,"last-partition-id":1000,"partition-specs":[{"spec-id":0,"fields":[]}],
            "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """;
        return IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(json)).CurrentSchema;
    }
}
