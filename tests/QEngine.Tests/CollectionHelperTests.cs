using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class CollectionHelperTests
{
    private static readonly ListType Numbers = new(new Field("element", Int32Type.Default, true));
    private static readonly MapType Lookup = new(new Field("key", StringType.Default, false),
        new Field("value", Numbers, true));
    private static object Col(string name = "value") => new { col = name };
    private static object Lit(object? value) => new { lit = value };
    private static object Helper(string op, object? arg = null) => new { op, arg = arg ?? Col() };
    private static object Get(object arg, object key) => new { op = "get", arg, key = Lit(key) };
    private static object Item(object arg, object key) => new { op = "getItem", arg, key = Lit(key) };
    private static object Field(object arg, string field) => new { op = "getField", arg, field };
    private static ScalarExpression Bind(object expression, Schema schema, bool nested = false) =>
        ScalarExpression.BindCore(JsonSerializer.SerializeToElement(expression), schema, nested);
    private static string[] Values(IArrowArray array) => Enumerable.Range(0, array.Length)
        .Select(row => JsonSerializer.Serialize(StructColumns.ReadPayload(array, row))).ToArray();
    private static string[] Values(object expression, RecordBatch batch)
    {
        using var array = Bind(expression, batch.Schema, true).CompileProjection()(batch, default);
        return Values(array);
    }
    private static RecordBatch Batch(IArrowType type, object?[] values, bool nullable = true) => new(
        new Schema([new Field("value", type, nullable)], null), [ArrowValues.Build(type, values)], values.Length);

    [Theory]
    [InlineData("size", false)]
    [InlineData("size", true)]
    [InlineData("cardinality", false)]
    [InlineData("cardinality", true)]
    [InlineData("array_size", false)]
    public void SizesCountEntriesAndPropagateNullsAcrossSlicedOffsets(string op, bool map)
    {
        IArrowType type = map ? Lookup : Numbers;
        object?[] populated = map
            ? [new object?[] { "dup", null }, new object?[] { "dup", new object?[] { 1 } }, new object?[] { "界", null }]
            : [1, null, 3];
        using var source = ArrowValues.Build(type, [populated, populated, null, System.Array.Empty<object?>(), populated]);
        var schema = new Schema([new Field("value", type, true)], null);
        using var batch = new RecordBatch(schema, [ArrowArrayFactory.SliceShared(source, 1, 4)], 4);
        var expression = Bind(Helper(op), schema);
        Assert.IsType<Int32Type>(expression.Type);
        Assert.True(expression.Nullable);
        Assert.Equal(new[] { "3", "null", "0", "3" }, Values(Helper(op), batch));
        object predicate = new { op = "gt", left = Helper(op), right = Lit(0) };
        foreach (bool vectorized in new[] { false, true })
        {
            var filter = FilterKernel.Bind(JsonSerializer.SerializeToElement(predicate), schema, vectorized);
            int[] rows = new int[batch.Length];
            Assert.Equal(2, filter(batch, rows, default));
            Assert.Equal(new[] { 0, 3 }, rows.Take(2));
        }
        using var required = Batch(type, [populated], nullable: false);
        Assert.False(Bind(Helper(op), required.Schema).Nullable);
    }

    [Theory]
    [InlineData("size")]
    [InlineData("cardinality")]
    [InlineData("array_size")]
    [InlineData("map_keys")]
    [InlineData("map_values")]
    public void LiteralNullsHaveSparkAnsiTypesAndRemainNull(string op)
    {
        using var batch = Batch(Int32Type.Default, [1, 2]);
        var expression = Bind(Helper(op, Lit(null)), batch.Schema, true);
        Assert.True(expression.Nullable);
        if (op.StartsWith("map_", StringComparison.Ordinal))
        {
            var list = Assert.IsType<ListType>(expression.Type);
            Assert.IsType<NullType>(list.ValueDataType);
            Assert.True(list.ValueField.IsNullable);
        }
        else Assert.IsType<Int32Type>(expression.Type);
        Assert.Equal(new[] { "null", "null" }, Values(Helper(op, Lit(null)), batch));
    }

    [Theory]
    [InlineData("map_keys")]
    [InlineData("map_values")]
    public void MapHelperArraysRetainTypesOrderDuplicatesAndIndependentOwnership(string op)
    {
        var map = new MapType(Lookup.KeyField, new Field("value", Int32Type.Default, false));
        var schema = new Schema([new Field("value", map, false)], null);
        IArrowArray projected;
        using (var source = ArrowValues.Build(map, [System.Array.Empty<object?>(),
            new object?[] { new object?[] { "dup", 1 }, new object?[] { "dup", 2 }, new object?[] { "界𝄞", 3 } },
            null, System.Array.Empty<object?>(), new object?[] { new object?[] { "last", 9 } }]))
        using (var first = ArrowArrayFactory.SliceShared(source, 1, 4))
        using (var batch = new RecordBatch(schema, [ArrowArrayFactory.SliceShared(first, 0, 4)], 4))
        {
            var expression = Bind(Helper(op), schema, true);
            Assert.False(expression.Nullable);
            var list = Assert.IsType<ListType>(expression.Type);
            Assert.True(list.ValueField.IsNullable);
            Assert.True(ArrowValues.SameType(op == "map_keys" ? StringType.Default : Int32Type.Default, list.ValueDataType));
            projected = expression.CompileProjection()(batch, default);
            Assert.IsType<ListArray>(projected);
        }
        using (projected)
            Assert.Equal(op == "map_keys"
                ? new[] { "[\"dup\",\"dup\",\"\\u754C\\uD834\\uDD1E\"]", "null", "[]", "[\"last\"]" }
                : ["[1,2,3]", "null", "[]", "[9]"], Values(projected));
    }

    [Fact]
    public void NestedValuesSupportChainedLookupsHelpersAndStructFields()
    {
        var item = new StructType([new Field("numbers", Numbers, true), new Field("map", Lookup, true)]);
        var map = new MapType(Lookup.KeyField, new Field("value", item, true));
        using var batch = Batch(map, [
            new object?[] { new object?[] { "first", new object?[] { new object?[] { 7, null },
                new object?[] { new object?[] { "inner", new object?[] { 9, 10 } } } } } },
            new object?[] { new object?[] { "first", null } },
            null, System.Array.Empty<object?>()]);
        object first = Get(Helper("map_values"), 0);
        object numbers = Field(first, "numbers");
        Assert.Equal(new[] { "[7,null]", "null", "null", "null" }, Values(numbers, batch));
        Assert.Equal(new[] { "2", "null", "null", "null" }, Values(Helper("array_size", numbers), batch));
        object inner = Get(Helper("map_values", Field(first, "map")), 0);
        Assert.Equal(new[] { "[9,10]", "null", "null", "null" }, Values(inner, batch));
        Assert.Equal(new[] { "10", "null", "null", "null" }, Values(Get(inner, 1), batch));
        Assert.Equal(new[] { "\"inner\"", "null", "null", "null" },
            Values(Get(Helper("map_keys", Field(first, "map")), 0), batch));
        Assert.Equal(new[] { "9", "null", "null", "null" },
            Values(Get(Item(Field(first, "map"), "inner"), 0), batch));
        Assert.Equal(new[] { "1", "1", "null", "0" }, Values(Helper("size", Helper("map_values")), batch));
    }

    [Fact]
    public void MapHelpersFollowArrayAndMapLookupsAndMaskNullStructParents()
    {
        var maps = new ListType(new Field("element", Lookup, true));
        using var batch = Batch(maps, [new object?[] {
            new object?[] { new object?[] { "a", new object?[] { 4, 5 } } } },
            new object?[] { null }, null]);
        object first = Get(Col(), 0);
        Assert.Equal(new[] { "[\"a\"]", "null", "null" }, Values(Helper("map_keys", first), batch));
        Assert.Equal(new[] { "[[4,5]]", "null", "null" }, Values(Helper("map_values", first), batch));

        var parentType = new StructType([new Field("map", Lookup, false)]);
        var schema = new Schema([new Field("value", parentType, true)], null);
        using var payload = ArrowValues.Build(Lookup, [new object?[] { new object?[] { "a", new object?[] { 4 } } },
            new object?[] { new object?[] { "hidden", new object?[] { 99 } } }]);
        using var parent = new StructArray(parentType, 2, [ArrowArrayFactory.SliceShared(payload, 0, 2)],
            new ArrowBuffer(new byte[] { 0b01 }), 1);
        using var masked = new RecordBatch(schema, [ArrowArrayFactory.SliceShared(parent, 0, 2)], 2);
        Assert.Equal(new[] { "[\"a\"]", "null" }, Values(Helper("map_keys", Field(Col(), "map")), masked));
        Assert.Equal(new[] { "1", "null" }, Values(Helper("size", Field(Col(), "map")), masked));
        var check = Bind(new { op = "isnull", arg = Helper("map_values", Field(Col(), "map")) }, schema).CompilePredicate();
        Assert.False(check(masked, 0));
        Assert.True(check(masked, 1));
    }

    [Fact]
    public void MapKeysAndValuesPreserveBinaryDecimalAndFloatArrowChildren()
    {
        var decimalType = new Decimal128Type(12, 2);
        var binaryMap = new MapType(new Field("key", BinaryType.Default, false), new Field("value", decimalType, true));
        using var binary = Batch(binaryMap,
            [new object?[] { new object?[] { new byte[] { 0, 255 }, (Int128)1234 }, new object?[] { new byte[] { 7 }, null } }]);
        using var keys = Assert.IsType<ListArray>(Bind(Helper("map_keys"), binary.Schema, true).CompileProjection()(binary, default));
        Assert.IsType<BinaryArray>(keys.Values);
        Assert.Equal(new byte[] { 0, 255 }, Assert.IsType<BinaryArray>(keys.Values).GetBytes(0).ToArray());
        using var values = Assert.IsType<ListArray>(Bind(Helper("map_values"), binary.Schema, true).CompileProjection()(binary, default));
        Assert.IsType<Decimal128Array>(values.Values);
        Assert.Equal((Int128)1234, DecimalMath.Read(Assert.IsType<Decimal128Array>(values.Values), 0));
        Assert.True(values.Values.IsNull(1));
        var floating = new MapType(Lookup.KeyField, new Field("value", FloatType.Default, false));
        using var floats = Batch(floating, [new object?[] { new object?[] { "zero", -0.0f } }]);
        using var selected = Bind(Get(Helper("map_values"), 0), floats.Schema, true).CompileProjection()(floats, default);
        Assert.Equal(int.MinValue, BitConverter.SingleToInt32Bits(Assert.IsType<FloatArray>(selected).GetValue(0)!.Value));
        Assert.Throws<NotSupportedException>(() => Bind(Get(Helper("map_values"), 0), floats.Schema));
    }

    [Fact]
    public void RepeatedLiteralMapLookupsAvoidPerRowChildViewAllocations()
    {
        const int count = 4096;
        var map = new MapType(Lookup.KeyField, new Field("value", Int32Type.Default, true));
        using var batch = Batch(map, Enumerable.Range(0, count)
            .Select(row => (object?)new object?[] { new object?[] { "first", row }, new object?[] { "hit", row + 1 } }).ToArray());
        object lookup = Item(Col(), "hit");
        var project = Bind(new { op = "add", left = lookup, right = lookup }, batch.Schema).CompileProjection();
        using (var warmup = project(batch, default)) { }
        long before = GC.GetAllocatedBytesForCurrentThread();
        using var result = Assert.IsType<Int32Array>(project(batch, default));
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.Equal(Enumerable.Range(1, count).Select(value => (int?)(value * 2)),
            Enumerable.Range(0, count).Select(result.GetValue));
        Assert.True(allocated < count * 32L, $"Repeated map lookup allocated {allocated} bytes for {count} rows.");
    }

    [Theory]
    [InlineData("size")]
    [InlineData("cardinality")]
    [InlineData("array_size")]
    [InlineData("map_keys")]
    [InlineData("map_values")]
    public void HelpersRejectWrongKindsDuringBindingAndObserveProjectionCancellation(string op)
    {
        using var scalar = Batch(Int32Type.Default, [1]);
        Assert.Throws<ArgumentException>(() => Bind(Helper(op), scalar.Schema, true));
        using var maps = Batch(Lookup, [new object?[] { new object?[] { "a", new object?[] { 1 } } }]);
        using var arrays = Batch(Numbers, [new object?[] { 1 }]);
        if (op == "array_size") Assert.Throws<ArgumentException>(() => Bind(Helper(op), maps.Schema));
        if (op.StartsWith("map_", StringComparison.Ordinal))
        {
            Assert.Throws<ArgumentException>(() => Bind(Helper(op), arrays.Schema, true));
            Assert.Throws<NotSupportedException>(() => Bind(Helper(op), maps.Schema));
        }
        var source = op == "array_size" ? arrays : maps;
        var project = Bind(Helper(op), source.Schema, true).CompileProjection();
        using var canceled = new CancellationTokenSource();
        canceled.Cancel();
        Assert.Throws<OperationCanceledException>(() => project(source, canceled.Token));
        using var empty = new RecordBatch(source.Schema, [ArrowValues.Build(source.Schema[0].DataType, [])], 0);
        using var projected = project(empty, default);
        Assert.Equal(0, projected.Length);
    }
}
