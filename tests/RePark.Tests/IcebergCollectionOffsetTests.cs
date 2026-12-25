using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergCollectionOffsetTests
{
    [Theory]
    [InlineData("list")]
    [InlineData("large")]
    [InlineData("fixed")]
    public void SlicedPhysicalListsNormalizeTheirOwnOffsetsAndPromoteTheChildWindow(string kind)
    {
        var element = new Field("element", Int32Type.Default, true);
        var type = kind switch
        {
            "large" => (IArrowType)new LargeListType(element),
            "fixed" => new FixedSizeListType(element, 2),
            _ => new ListType(element)
        };
        using IArrowArray source = kind switch
        {
            "large" => new LargeListArray(type, 6,
                new ArrowBuffer.Builder<long>().AppendRange(new long[] { 0, 2, 4, 6, 8, 10, 12 }).Build(),
                Numbers(), Bitmap(), 1),
            "fixed" => new FixedSizeListArray(type, 6, Numbers(), Bitmap(), 1),
            _ => new ListArray(type, 6,
                new ArrowBuffer.Builder<int>().AppendRange(new[] { 0, 2, 4, 6, 8, 10, 12 }).Build(),
                Numbers(), Bitmap(), 1)
        };
        using var first = ArrowArrayFactory.SliceShared(source, 1, 5);
        using var sliced = ArrowArrayFactory.SliceShared(first, 1, 3);
        var target = new ListType(new Field("element", Int64Type.Default, true));
        using var projected = IcebergCollectionProjection.Project(sliced, target, (child, _) =>
            ArrowValues.Build(Int64Type.Default, Enumerable.Range(0, child.Length).Select(row =>
                ((Int32Array)child).GetValue(row) is int value ? (object?)(long)value : null)), default);
        Assert.Equal(0, projected.Offset);
        Assert.Equal(new[] { "[4,5]", "null", "[8,9]" }, Enumerable.Range(0, 3)
            .Select(row => JsonSerializer.Serialize(StructColumns.ReadPayload(projected, row))));
        Assert.Equal([0, 2, 4, 6], Assert.IsType<ListArray>(projected).ValueOffsets.ToArray());
        Assert.Equal(6, Assert.IsType<ListArray>(projected).Values.Length);
    }

    [Fact]
    public void NestedMapsUseEntryOffsetsOnceAndKeepDuplicateKeysAfterSlicing()
    {
        var list = new ListType(new Field("element", Int32Type.Default, true));
        var map = new MapType(new Field("key", Int32Type.Default, false), new Field("value", list, true));
        object?[] rows =
        [
            new object?[] { new object?[] { 0, new object?[] { 100 } } },
            null,
            new object?[] { new object?[] { 2, new object?[] { 20, null } }, new object?[] { 2, null } },
            System.Array.Empty<object?>(),
            new object?[] { new object?[] { 4, System.Array.Empty<object?>() } }
        ];
        using var source = ArrowValues.Build(map, rows);
        using var first = ArrowArrayFactory.SliceShared(source, 1, 4);
        using var slice = ArrowArrayFactory.SliceShared(first, 1, 3);
        using var projected = Normalize(slice, map);
        Assert.Equal(new[] { "[[2,[20,null]],[2,null]]", "[]", "[[4,[]]]" }, Enumerable.Range(0, 3)
            .Select(row => JsonSerializer.Serialize(StructColumns.ReadPayload(projected, row))));
        Assert.Equal([0, 2, 2, 3], Assert.IsType<MapArray>(projected).ValueOffsets.ToArray());
    }

    [Fact]
    public void PhysicalMapNullKeysAndCancellationAreRejected()
    {
        var map = new MapType(new Field("key", Int32Type.Default, false), new Field("value", Int32Type.Default, true));
        using var source = new MapArray(map, 1, new ArrowBuffer.Builder<int>().AppendRange(new[] { 0, 1 }).Build(),
            new StructArray(map.KeyValueType, 1,
                [new Int32Array.Builder().AppendNull().Build(), new Int32Array.Builder().Append(7).Build()], ArrowBuffer.Empty),
            ArrowBuffer.Empty);
        Assert.Throws<InvalidDataException>(() => Normalize(source, map));
        Assert.ThrowsAny<OperationCanceledException>(() => IcebergCollectionProjection.Project(source, map,
            (child, _) => ArrowArrayFactory.SliceShared(child, 0, child.Length), new(true)));
    }

    private static IArrowArray Normalize(IArrowArray source, IArrowType type) => type is ListType or MapType
        ? IcebergCollectionProjection.Project(source, type, (child, index) => Normalize(child,
            type is ListType list ? list.ValueField.DataType : index == 0
                ? ((MapType)type).KeyField.DataType : ((MapType)type).ValueField.DataType), default)
        : ArrowArrayFactory.SliceShared(source, 0, source.Length);

    private static Int32Array Numbers() => new Int32Array.Builder().AppendRange(Enumerable.Range(0, 12)).Build();
    private static ArrowBuffer Bitmap()
    {
        var builder = new ArrowBuffer.BitmapBuilder();
        for (int row = 0; row < 6; row++) builder.Append(row != 3);
        return builder.Build();
    }
}
