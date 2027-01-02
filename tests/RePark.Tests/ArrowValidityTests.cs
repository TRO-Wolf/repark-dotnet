using System.Reflection;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class ArrowValidityTests
{
    [Theory]
    [InlineData(4)]
    [InlineData(8)]
    [InlineData(16)]
    public void FixedGatherOwnsRepeatedValuesFromOffsetInputs(int width)
    {
        const int length = 1031;
        IArrowType type = width switch
        {
            4 => Int32Type.Default,
            8 => Int64Type.Default,
            _ => new Decimal128Type(38, 0)
        };
        byte[] data = new byte[(length + 2) * width];
        for (int row = 0; row < length + 2; row++)
            for (int b = 0; b < width - 1; b++)
                data[row * width + b] = (byte)(row * 7 + b);
        int[] rows = Enumerable.Range(0, length * 2).Select(i => (i * 61) % length).ToArray();
        IArrowArray output;
        using (var source = ArrowArrayFactory.BuildArray(new ArrayData(type, length + 2, 0, 0,
            [ArrowBuffer.Empty, new ArrowBuffer(data)])))
        using (var window = ArrowArrayFactory.SliceShared(source, 1, length))
        {
            Assert.Throws<OperationCanceledException>(() => ArrowValues.Gather(window, rows, new CancellationToken(true)));
            using var missing = ArrowValues.Gather(window, [1, -1, 0], default);
            Assert.True(missing.IsNull(1));
            Assert.Equal(1, missing.NullCount);
            output = ArrowValues.Gather(window, rows, default);
        }
        using (output)
        {
            Assert.Equal(rows.Length, output.Length);
            Assert.Equal(0, output.NullCount);
            var bytes = output.Data.Buffers[1].Span;
            for (int i = 0; i < rows.Length; i++)
                Assert.True(bytes.Slice(i * width, width).SequenceEqual(data.AsSpan((rows[i] + 1) * width, width)));
        }
    }

    [Fact]
    public void IntersectionCountsOnlyRequestedRowsAcrossIndependentOffsetsAndWordTails()
    {
        foreach (int length in new[] { 0, 1, 7, 8, 9, 63, 64, 65, 127, 130, 1029 })
        for (int firstOffset = 0; firstOffset < 8; firstOffset++)
        for (int secondOffset = 0; secondOffset < 8; secondOffset++)
        for (int outputOffset = 0; outputOffset < 8; outputOffset++)
        {
            using var first = Numbers(length, firstOffset, row => row % 5 != 1);
            using var second = Numbers(length, secondOffset, row => row % 7 != 2);
            using var third = Numbers(length, 11, row => row % 11 != 3);
            using var bitmap = ArrowValidity.Intersect([first, second, third], length, outputOffset, default, out int nulls);
            int expectedNulls = 0;
            for (int row = 0; row < length; row++)
            {
                bool valid = row % 5 != 1 && row % 7 != 2 && row % 11 != 3;
                if (!valid) expectedNulls++;
                if (bitmap.Length != 0) Assert.Equal(valid, BitUtility.GetBit(bitmap.Span, outputOffset + row));
            }
            Assert.Equal(expectedNulls, nulls);
            if (bitmap.Length == 0) continue;
            for (int bit = 0; bit < outputOffset; bit++) Assert.False(BitUtility.GetBit(bitmap.Span, bit));
            for (int bit = outputOffset + length; bit < bitmap.Length * 8; bit++)
                Assert.False(BitUtility.GetBit(bitmap.Span, bit));
        }
    }

    [Fact]
    public void IntersectionHandlesAllValidAllNullShortWindowsAndCancellation()
    {
        using var valid = Numbers(150, 3, _ => true);
        using var nulls = Numbers(150, 7, _ => false);
        using var outside = Numbers(150, 9, row => row < 130);
        using var allValid = ArrowValidity.Intersect([valid], 130, 5, default, out int validCount);
        Assert.Equal(0, validCount);
        Assert.Equal(0, allValid.Length);
        using var shortValid = ArrowValidity.Intersect([outside], 130, 5, default, out int shortCount);
        Assert.Equal(0, shortCount);
        Assert.Equal(0, shortValid.Length);
        using var allNull = ArrowValidity.Intersect([valid, nulls], 130, 5, default, out int nullCount);
        Assert.Equal(130, nullCount);
        Assert.All(allNull.Span.ToArray(), value => Assert.Equal((byte)0, value));
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Assert.Throws<OperationCanceledException>(() => ArrowValidity.Intersect([valid], 1, 0, cancelled.Token, out _));
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowValidity.Intersect([valid], 151, 0, default, out _));
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowValidity.Intersect([valid], -1, 0, default, out _));
        Assert.Throws<ArgumentOutOfRangeException>(() => ArrowValidity.Intersect([valid], 1, -1, default, out _));
        using var truncated = new Int32Array(valid.ValueBuffer.Retain(), new ArrowBuffer(new byte[] { 0xff }), 150, 1, 3);
        Assert.Throws<ArgumentException>(() => ArrowValidity.Intersect([truncated], 130, 0, default, out _));
    }

    [Theory]
    [InlineData(1, 3, 5, 130)]
    [InlineData(7, 2, 9, 129)]
    [InlineData(11, 13, 4, 65)]
    public void RecursiveFieldProjectionMergesIndependentMasksAndRetainsValueBuffers(int rootOffset,
        int nestedOffset, int valueOffset, int length)
    {
        var innerType = new StructType([new Field("value", Int32Type.Default, true)]);
        var outerType = new StructType([new Field("inner", innerType, true)]);
        var schema = new Schema([new Field("outer", outerType, true)], null);
        var expression = JsonSerializer.SerializeToElement(new
        {
            op = "getField", arg = new { op = "getField", arg = new { col = "outer" }, field = "inner" }, field = "value"
        });
        var project = ScalarExpression.Bind(expression, schema).CompileProjection();
        Int32Array projected;
        ReadOnlyMemory<byte> physicalValues;
        int effectiveValueOffset = rootOffset + nestedOffset + valueOffset;
        {
            var values = Numbers(length + rootOffset + nestedOffset, valueOffset, row => (row + valueOffset) % 11 != 3);
            physicalValues = values.ValueBuffer.Memory;
            var inner = Structure(innerType, length + rootOffset, nestedOffset, [values], row => (row + nestedOffset) % 7 != 2);
            using var outer = Structure(outerType, length, rootOffset, [inner], row => (row + rootOffset) % 5 != 1);
            using var batch = new RecordBatch(schema, [ArrowArrayFactory.SliceShared(outer, 0, length)], length);
            projected = Assert.IsType<Int32Array>(project(batch, default));
            Assert.Equal(physicalValues, projected.ValueBuffer.Memory);
            Assert.Equal(effectiveValueOffset, projected.Offset);
            using var cancelled = new CancellationTokenSource();
            cancelled.Cancel();
            Assert.Throws<OperationCanceledException>(() => project(batch, cancelled.Token));
        }
        using (projected)
        {
            int nulls = 0;
            for (int row = 0; row < length; row++)
            {
                bool valid = (rootOffset + row) % 5 != 1 &&
                    (rootOffset + nestedOffset + row) % 7 != 2 &&
                    (effectiveValueOffset + row) % 11 != 3;
                Assert.Equal(valid, projected.IsValid(row));
                if (valid) Assert.Equal(effectiveValueOffset + row, projected.GetValue(row));
                else nulls++;
            }
            Assert.Equal(nulls, projected.NullCount);
        }
    }

    [Fact]
    public void FieldProjectionHandlesAllValidAndAllNullAncestorsAndLeaves()
    {
        var type = new StructType([new Field("value", Int32Type.Default, true)]);
        var schema = new Schema([new Field("parent", type, true)], null);
        var expression = JsonSerializer.SerializeToElement(new { op = "getField", arg = new { col = "parent" }, field = "value" });
        var project = ScalarExpression.Bind(expression, schema).CompileProjection();
        Func<int, bool>[] patterns = [_ => true, _ => false, row => row % 5 != 1];
        foreach (var parentValid in patterns)
        foreach (var leafValid in patterns)
        {
            var leaf = Numbers(133, 5, leafValid);
            using var parent = Structure(type, 130, 3, [leaf], parentValid);
            using var batch = new RecordBatch(schema, [ArrowArrayFactory.SliceShared(parent, 0, 130)], 130);
            using var projected = Assert.IsType<Int32Array>(project(batch, default));
            Assert.Equal(leaf.ValueBuffer.Memory, projected.ValueBuffer.Memory);
            int nulls = 0;
            for (int row = 0; row < 130; row++)
            {
                bool valid = parentValid(row) && leafValid(row + 3);
                Assert.Equal(valid, projected.IsValid(row));
                if (!valid) nulls++;
            }
            Assert.Equal(nulls, projected.NullCount);
        }
    }

    [Fact]
    public void StructFieldProjectionKeepsDescendantMasksAndLifetimeAcrossAlternatingSlices()
    {
        var innerType = new StructType([new Field("value", Int32Type.Default, true)]);
        var outerType = new StructType([new Field("inner", innerType, true)]);
        var schema = new Schema([new Field("outer", outerType, true)], null);
        var expression = JsonSerializer.SerializeToElement(new { op = "getField", arg = new { col = "outer" }, field = "inner" });
        var project = ScalarExpression.BindCore(expression, schema, allowStruct: true).CompileProjection();
        var results = new List<(StructArray Array, int Offset)>();
        try
        {
            {
                var values = Numbers(148, 7, row => (row + 7) % 11 != 3);
                var inner = Structure(innerType, 143, 5, [values], row => (row + 5) % 7 != 2);
                using var outer = Structure(outerType, 140, 3, [inner], row => (row + 3) % 5 != 1);
                foreach (var (offset, length) in new[] { (63, 65), (0, 129), (7, 121), (1, 130), (0, 0) })
                {
                    using var batch = new RecordBatch(schema, [ArrowArrayFactory.SliceShared(outer, offset, length)], length);
                    var projected = Assert.IsType<StructArray>(project(batch, default));
                    results.Add((projected, offset));
                    Assert.Equal(values.ValueBuffer.Memory, Assert.IsType<Int32Array>(projected.Fields[0]).ValueBuffer.Memory);
                }
            }
            foreach (var (projected, offset) in results)
            {
                var values = Assert.IsType<Int32Array>(projected.Fields[0]);
                int nulls = 0;
                for (int row = 0; row < projected.Length; row++)
                {
                    bool valid = (3 + offset + row) % 5 != 1 && (8 + offset + row) % 7 != 2;
                    Assert.Equal(valid, projected.IsValid(row));
                    if (!valid) nulls++;
                    Assert.Equal((15 + offset + row) % 11 != 3, values.IsValid(row));
                    if (values.IsValid(row)) Assert.Equal(15 + offset + row, values.GetValue(row));
                }
                Assert.Equal(nulls, projected.NullCount);
            }
        }
        finally
        {
            foreach (var (array, _) in results) array.Dispose();
        }
    }

    [Fact]
    public void IcebergStructValidityRebasesSlicedMaskWithoutReadingChildValues()
    {
        var type = new StructType([new Field("value", Int32Type.Default, false)]);
        using var source = Structure(type, 150, 3, [Numbers(153, 0, _ => true)], row => (row + 3) % 5 != 1);
        var copy = typeof(NativeIcebergScan).GetMethod("StructValidity", BindingFlags.NonPublic | BindingFlags.Static)!;
        foreach (var (offset, length) in new[] { (0, 130), (1, 129), (7, 65), (63, 64) })
        {
            using var slice = (StructArray)ArrowArrayFactory.SliceShared(source, offset, length);
            using var bitmap = Assert.IsType<ArrowBuffer>(copy.Invoke(null, [slice, CancellationToken.None]));
            for (int row = 0; row < length; row++)
                Assert.Equal(slice.IsValid(row), BitUtility.GetBit(bitmap.Span, row));
            for (int bit = length; bit < bitmap.Length * 8; bit++) Assert.False(BitUtility.GetBit(bitmap.Span, bit));
        }
    }

    private static Int32Array Numbers(int length, int offset, Func<int, bool> valid)
    {
        var values = new ArrowBuffer.Builder<int>();
        var bitmap = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int row = 0; row < offset + length; row++)
        {
            values.Append(row);
            bool present = row < offset || valid(row - offset);
            bitmap.Append(present);
            if (row >= offset && !present) nulls++;
        }
        return new Int32Array(values.Build(), bitmap.Build(), length, nulls, offset);
    }

    private static StructArray Structure(StructType type, int length, int offset, IArrowArray[] children,
        Func<int, bool> valid)
    {
        var bitmap = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int row = 0; row < offset + length; row++)
        {
            bool present = row < offset || valid(row - offset);
            bitmap.Append(present);
            if (row >= offset && !present) nulls++;
        }
        return new StructArray(type, length, children, bitmap.Build(), nulls, offset);
    }
}
