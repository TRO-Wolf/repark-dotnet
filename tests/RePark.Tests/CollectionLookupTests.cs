using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class CollectionLookupTests
{
    private static readonly ListType Numbers = new(new Field("element", Int32Type.Default, true));
    private static object Col(string name = "value") => new { col = name };
    private static object Lit(object? value) => new { lit = value };
    private static object Lookup(string op, object arg, object key) => new { op, arg, key };
    private static object Field(object arg, string field) => new { op = "getField", arg, field };
    private static ScalarExpression Bind(object expression, Schema schema, bool nested = false) =>
        ScalarExpression.BindCore(JsonSerializer.SerializeToElement(expression), schema, nested);
    private static object?[] Values(ScalarExpression expression, RecordBatch batch)
    {
        using var result = expression.CompileProjection()(batch, default);
        return Enumerable.Range(0, result.Length).Select(row => StructColumns.ReadPayload(result, row)).ToArray();
    }
    private static RecordBatch Batch(IArrowType type, object?[] values) => new(
        new Schema([new Field("value", type, true)], null), [ArrowValues.Build(type, values)], values.Length);

    [Theory]
    [InlineData("getItem", 0, 10)]
    [InlineData("getItem", 2, 30)]
    [InlineData("get", 0, 10)]
    [InlineData("get", 2, 30)]
    [InlineData("get", -1, null)]
    [InlineData("get", 3, null)]
    [InlineData("element_at", 1, 10)]
    [InlineData("element_at", 3, 30)]
    [InlineData("element_at", -1, 30)]
    [InlineData("element_at", -3, 10)]
    [InlineData("try_element_at", -1, 30)]
    [InlineData("try_element_at", -4, null)]
    [InlineData("try_element_at", 4, null)]
    public void ArrayIndexConventionsAreDistinct(string op, long index, int? expected)
    {
        using var batch = Batch(Numbers, [new object?[] { 10, null, 30 }]);
        Assert.Equal(new object?[] { expected }, Values(Bind(Lookup(op, Col(), Lit(index)), batch.Schema), batch));
    }

    [Theory]
    [InlineData("getItem", -1)]
    [InlineData("getItem", 3)]
    [InlineData("getItem", long.MinValue)]
    [InlineData("getItem", long.MaxValue)]
    [InlineData("element_at", 0)]
    [InlineData("element_at", 4)]
    [InlineData("element_at", -4)]
    [InlineData("element_at", long.MinValue)]
    [InlineData("element_at", long.MaxValue)]
    [InlineData("try_element_at", 0)]
    public void StrictIndicesAndZeroElementAtThrow(string op, long index)
    {
        using var batch = Batch(Numbers, [new object?[] { 10, null, 30 }]);
        var expression = Bind(Lookup(op, Col(), Lit(index)), batch.Schema);
        Assert.Throws<ArgumentOutOfRangeException>(() => Values(expression, batch));
    }

    [Theory]
    [InlineData("getItem")]
    [InlineData("get")]
    [InlineData("element_at")]
    [InlineData("try_element_at")]
    public void NullOperandsPropagateAndDynamicIndicesRespectSlicedOffsets(string op)
    {
        var schema = new Schema([new Field("value", Numbers, true), new Field("index", Int64Type.Default, true)], null);
        using var arrays = ArrowValues.Build(Numbers,
            [new object?[] { -1 }, new object?[] { 7, 8 }, null, new object?[] { 9 }, new object?[] { 10, null }, new object?[] { 11 }]);
        long offset = op is "element_at" or "try_element_at" ? 1 : 0;
        using var keys = new Int64Array.Builder().Append(99).Append(offset).Append(99).AppendNull().Append(offset + 1).Append(0).Build();
        using var batch = new RecordBatch(schema,
            [ArrowArrayFactory.SliceShared(arrays, 1, 4), ArrowArrayFactory.SliceShared(keys, 1, 4)], 4);
        Assert.Equal(new object?[] { 7, null, null, null }, Values(Bind(Lookup(op, Col(), Col("index")), schema), batch));
        Assert.All(Values(Bind(Lookup(op, Col(), Lit(null)), schema), batch), Assert.Null);
    }

    [Theory]
    [InlineData("getItem")]
    [InlineData("element_at")]
    [InlineData("try_element_at")]
    public void MapsUseDynamicStringKeysMissingNullAndFirstDuplicate(string op)
    {
        var map = new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true));
        var schema = new Schema([new Field("value", map, true), new Field("key", StringType.Default, true)], null);
        using var maps = ArrowValues.Build(map, [new object?[] { new object?[] { "padding", -1 } },
            new object?[] { new object?[] { "界𝄞", 7 }, new object?[] { "界𝄞", 8 } },
            new object?[] { new object?[] { "", 9 } }, new object?[] { new object?[] { "present", null } },
            System.Array.Empty<object?>(), null, new object?[] { new object?[] { "present", 10 } }]);
        using var keys = new StringArray.Builder().Append("padding").Append("界𝄞").Append("").Append("present")
            .Append("missing").Append("present").AppendNull().Build();
        using var batch = new RecordBatch(schema,
            [ArrowArrayFactory.SliceShared(maps, 1, 6), ArrowArrayFactory.SliceShared(keys, 1, 6)], 6);
        Assert.Equal(new object?[] { 7, 9, null, null, null, null }, Values(Bind(Lookup(op, Col(), Col("key")), schema), batch));
        Assert.Equal(new object?[] { 7, null, null, null, null, null }, Values(Bind(Lookup(op, Col(), Lit("界𝄞")), schema), batch));
    }

    [Fact]
    public void SourceBackedAndComposedUtf8KeysPreserveSlicesNullsAndExactEquality()
    {
        var map = new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true));
        var structure = new StructType([new Field("text", StringType.Default, true)]);
        var list = new ListType(StringType.Default);
        var schema = new Schema([new Field("value", map, true), new Field("key", StringType.Default, true),
            new Field("keyStruct", structure, true), new Field("keyList", list, true)], null);
        string?[] keys = ["padding", "界𝄞", "", "é", "e\u0301", null, "missing"];
        object?[] entries = [new object?[] { "界𝄞", 7 }, new object?[] { "界𝄞", 8 },
            new object?[] { "", 9 }, new object?[] { "é", 10 }, new object?[] { "e\u0301", 11 }];
        using var maps = ArrowValues.Build(map, keys.Select(_ => (object?)entries));
        using var strings = ArrowValues.Build(StringType.Default, keys);
        using var structures = ArrowValues.Build(structure, keys.Select(key => key is null ? null : (object?)new object?[] { key }));
        using var lists = ArrowValues.Build(list, keys.Select(key => (object?)new object?[] { key }));
        using var batch = new RecordBatch(schema, new[] { maps, strings, structures, lists }
            .Select(array => ArrowArrayFactory.SliceShared(array, 1, keys.Length - 1)), keys.Length - 1);
        object[] expressions = [Col("key"), Field(Col("keyStruct"), "text"), Lookup("get", Col("keyList"), Lit(0)),
            new { op = "concat", args = new[] { Col("key"), Lit("") } }];
        foreach (object key in expressions)
            Assert.Equal(new object?[] { 7, 9, 10, 11, null, null },
                Values(Bind(Lookup("getItem", Col(), key), schema), batch));
    }

    [Fact]
    public void DynamicUtf8MapLookupDoesNotAllocateDecodedKeysPerRow()
    {
        const int count = 16_384;
        const string key = "界𝄞";
        var map = new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true));
        var schema = new Schema([new Field("value", map, true), new Field("key", StringType.Default, false)], null);
        using var batch = new RecordBatch(schema,
            [ArrowValues.Build(map, Enumerable.Repeat<object?>(new object?[] { new object?[] { key, 7 } }, count)),
                ArrowValues.Build(StringType.Default, Enumerable.Repeat<object?>(key, count))], count);
        var project = Bind(Lookup("getItem", Col(), Col("key")), schema).CompileProjection();
        using (project(batch, default)) { }
        long before = GC.GetAllocatedBytesForCurrentThread();
        using var result = Assert.IsType<Int32Array>(project(batch, default));
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.Equal(7, result.GetValue(count - 1));
        Assert.True(allocated < count * 24, $"Lookup allocated {allocated} bytes for {count} rows.");
        using var canceled = new CancellationTokenSource();
        canceled.Cancel();
        Assert.Throws<OperationCanceledException>(() => project(batch, canceled.Token));
    }

    [Fact]
    public void DirectLookupProjectionsKeepPreparedChildrenLocalToConcurrentBatches()
    {
        var map = new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true));
        var schema = new Schema([new Field("value", map, true), new Field("key", StringType.Default, true),
            new Field("items", Numbers, true), new Field("index", Int64Type.Default, true)], null);
        RecordBatch Make(int value, string key) => new(schema,
            [ArrowValues.Build(map, [new object?[] { new object?[] { key, value }, new object?[] { key, -1 } },
                new object?[] { new object?[] { key, null } }, null, System.Array.Empty<object?>()]),
                ArrowValues.Build(StringType.Default, [key, key, key, null]),
                ArrowValues.Build(Numbers, [new object?[] { value }, new object?[] { null }, null, System.Array.Empty<object?>()]),
                ArrowValues.Build(Int64Type.Default, [0L, 0L, long.MaxValue, long.MinValue])], 4);
        using var first = Make(7, "é");
        using var second = Make(8, "e\u0301");
        var mapProject = Bind(Lookup("getItem", Col(), Col("key")), schema).CompileProjection();
        var listProject = Bind(Lookup("get", Col("items"), Col("index")), schema).CompileProjection();
        Parallel.For(0, 64, i =>
        {
            var batch = (i & 1) == 0 ? first : second;
            foreach (var project in new[] { mapProject, listProject })
            {
                using var result = Assert.IsType<Int32Array>(project(batch, default));
                Assert.Equal((i & 1) == 0 ? 7 : 8, result.GetValue(0));
                Assert.All(Enumerable.Range(1, 3), row => Assert.Null(result.GetValue(row)));
            }
        });
    }

    [Fact]
    public void MapIntegralCompatibilityPreservesPrecisionAndNeverNarrowsKeys()
    {
        var map = new MapType(new Field("key", Int32Type.Default, false), new Field("value", StringType.Default, true));
        var schema = new Schema([new Field("value", map, true), new Field("key", Int64Type.Default, false)], null);
        object?[] entries = [new object?[] { 1, "one" }, new object?[] { int.MaxValue, "max" }];
        using var batch = new RecordBatch(schema, [ArrowValues.Build(map, [entries, entries, entries]),
            new Int64Array.Builder().Append(1).Append(int.MaxValue).Append(4_294_967_297L).Build()], 3);
        Assert.Equal(new object?[] { "one", "max", null }, Values(Bind(Lookup("getItem", Col(), Col("key")), schema), batch));
        using var longBatch = Batch(new MapType(new Field("key", Int64Type.Default, false), map.ValueField),
            [new object?[] { new object?[] { 9_007_199_254_740_993L, "exact" }, new object?[] { 1L, "small" } }]);
        Assert.Equal(new object?[] { "small" }, Values(Bind(Lookup("element_at", Col(), Lit(1)), longBatch.Schema), longBatch));
        Assert.Equal(new object?[] { "exact" }, Values(Bind(Lookup("element_at", Col(), Lit(9_007_199_254_740_993L)), longBatch.Schema), longBatch));
        Assert.Equal(new object?[] { null }, Values(Bind(Lookup("element_at", Col(), Lit(9_007_199_254_740_992L)), longBatch.Schema), longBatch));
    }

    [Fact]
    public void BinaryAndFloatingMapKeysUseValueEquality()
    {
        var binary = new MapType(new Field("key", BinaryType.Default, false), new Field("value", BinaryType.Default, true));
        var schema = new Schema([new Field("value", binary, true), new Field("key", BinaryType.Default, true)], null);
        using var batch = new RecordBatch(schema,
            [ArrowValues.Build(binary, [new object?[] { new object?[] { new byte[] { 0, 255 }, new byte[] { 7, 8 } } }]),
                ArrowValues.Build(BinaryType.Default, [new byte[] { 0, 255 }])], 1);
        Assert.Equal(new byte[] { 7, 8 }, Assert.IsType<byte[]>(Values(Bind(Lookup("getItem", Col(), Col("key")), schema), batch)[0]));
        var floating = new MapType(new Field("key", DoubleType.Default, false), new Field("value", Int32Type.Default, true));
        using var doubles = Batch(floating, [new object?[] { new object?[] { double.NaN, 1 }, new object?[] { -0.0, 2 } }]);
        Assert.Equal(new object?[] { 1 }, Values(Bind(Lookup("getItem", Col(), Lit(new { type = "float64", value = "nan" })), doubles.Schema), doubles));
        Assert.Equal(new object?[] { 2 }, Values(Bind(Lookup("getItem", Col(),
            new { op = "cast", arg = Lit(0), type = "double" }), doubles.Schema), doubles));
    }

    [Fact]
    public void StructBracketNamesAreLiteralAndExactAndCanFollowCollectionLookups()
    {
        var structure = new StructType([new Field("a.b", Numbers, true), new Field("a", StringType.Default, true)]);
        var list = new ListType(new Field("element", structure, true));
        using var batch = Batch(list, [new object?[] { new object?[] { new object?[] { 3, 4 }, "other" } }, null,
            new object?[] { null }, new object?[] { new object?[] { null, "other" } }]);
        object selected = Lookup("get", Col(), Lit(0));
        object dotted = Lookup("getItem", selected, Lit("a.b"));
        object chained = Lookup("get", dotted, Lit(1));
        Assert.Equal(new object?[] { 4, null, null, null }, Values(Bind(chained, batch.Schema), batch));
        object field = Lookup("get", Field(selected, "a.b"), Lit(0));
        Assert.Equal(new object?[] { 3, null, null, null }, Values(Bind(field, batch.Schema), batch));
        Assert.Throws<ArgumentException>(() => Bind(Lookup("getItem", selected, Lit("A.b")), batch.Schema, true));
        Assert.Throws<ArgumentException>(() => Bind(Lookup("getItem", selected, Col()), batch.Schema, true));
    }

    [Fact]
    public void NestedResultsProjectWithIndependentOwnershipAndSupportValidityAndFilters()
    {
        var item = new StructType([new Field("text", StringType.Default, true), new Field("numbers", Numbers, true)]);
        var map = new MapType(new Field("key", StringType.Default, false), new Field("value", item, true));
        var schema = new Schema([new Field("value", map, true)], null);
        object selected = Lookup("getItem", Col(), Lit("hit"));
        IArrowArray projected;
        using (var batch = new RecordBatch(schema, [ArrowValues.Build(map,
            [new object?[] { new object?[] { "hit", new object?[] { "first", new object?[] { 1, null, 3 } } } },
                System.Array.Empty<object?>(), null, new object?[] { new object?[] { "hit", null } },
                new object?[] { new object?[] { "hit", new object?[] { null, System.Array.Empty<object?>() } } }])], 5))
        {
            projected = Bind(selected, schema, true).CompileProjection()(batch, default);
            var nulls = Bind(new { op = "isnull", arg = selected }, schema).CompilePredicate();
            Assert.Equal(new bool?[] { false, true, true, true, false }, Enumerable.Range(0, 5).Select(row => nulls(batch, row)));
            object number = Lookup("get", Field(selected, "numbers"), Lit(0));
            object predicate = new { op = "gt", left = new { op = "add", left = number, right = Lit(2) }, right = Lit(2) };
            foreach (bool vectorized in new[] { false, true })
            {
                var filter = FilterKernel.Bind(JsonSerializer.SerializeToElement(predicate), schema, vectorized);
                int[] rows = new int[5];
                Assert.Equal(1, filter(batch, rows, default));
                Assert.Equal(0, rows[0]);
            }
            Assert.Throws<NotSupportedException>(() => Bind(selected, schema));
        }
        using (projected)
        {
            Assert.Equal("[\"first\",[1,null,3]]", JsonSerializer.Serialize(StructColumns.ReadPayload(projected, 0)));
            Assert.Null(StructColumns.ReadPayload(projected, 1));
            Assert.Null(StructColumns.ReadPayload(projected, 2));
            Assert.Null(StructColumns.ReadPayload(projected, 3));
            Assert.Equal("[null,[]]", JsonSerializer.Serialize(StructColumns.ReadPayload(projected, 4)));
        }
    }

    [Fact]
    public void NullableGatherDoesNotCopyPayloadBytesIntoMissingRows()
    {
        string large = new('x', 1 << 20);
        using var strings = new StringArray.Builder().Append(large).Append("kept").Build();
        using var selected = Assert.IsType<StringArray>(ArrowValues.Gather(strings, [-1, 1, -1], default));
        Assert.Equal(4, selected.ValueBuffer.Length);
        Assert.Equal(new[] { 0, 0, 4, 4 }, selected.ValueOffsets.ToArray());
        Assert.Null(selected.GetString(0));
        Assert.Equal("kept", selected.GetString(1));
        using var binary = ArrowValues.Build(BinaryType.Default, [new byte[1 << 20], new byte[] { 1, 2 }]);
        using var selectedBinary = Assert.IsType<BinaryArray>(ArrowValues.Gather(binary, [-1, 1, -1], default));
        Assert.Equal(2, selectedBinary.ValueBuffer.Length);
        using var numbers = new Int32Array.Builder().Append(123).Build();
        using var selectedNumbers = Assert.IsType<Int32Array>(ArrowValues.Gather(numbers, [-1, 0, -1], default));
        Assert.Equal(new[] { 0, 123, 0 }, selectedNumbers.Values.ToArray());
        using var empty = new StringArray.Builder().Build();
        using var missing = ArrowValues.Gather(empty, [-1, -1], default);
        Assert.Equal(2, missing.NullCount);
    }

    [Fact]
    public void FloatCollectionPayloadsProjectAndBindScalarOperations()
    {
        var floats = new ListType(new Field("element", FloatType.Default, true));
        using var batch = Batch(floats, [new object?[] { -0.0f }, null]);
        object lookup = Lookup("get", Col(), Lit(0));
        using var projected = Assert.IsType<FloatArray>(Bind(lookup, batch.Schema, true).CompileProjection()(batch, default));
        Assert.Equal(int.MinValue, BitConverter.SingleToInt32Bits(projected.GetValue(0)!.Value));
        Assert.Null(projected.GetValue(1));
        var scalar = Bind(lookup, batch.Schema);
        Assert.IsType<FloatType>(scalar.Type);
    }

    [Fact]
    public void WrongKindsAndNonScalarKeysFailDuringBinding()
    {
        using var arrays = Batch(Numbers, [new object?[] { 1 }]);
        foreach (object key in new[] { Lit(true), Lit(1.5), Lit("0") })
            Assert.ThrowsAny<ArgumentException>(() => Bind(Lookup("get", Col(), key), arrays.Schema));
        Assert.Throws<NotSupportedException>(() => Bind(Lookup("get", Col(), Col()), arrays.Schema));
        var map = new MapType(new Field("key", StringType.Default, false), new Field("value", Int32Type.Default, true));
        using var maps = Batch(map, [System.Array.Empty<object?>()]);
        Assert.Throws<ArgumentException>(() => Bind(Lookup("get", Col(), Lit("key")), maps.Schema));
        Assert.Throws<ArgumentException>(() => Bind(Lookup("getItem", Col(), Lit(1)), maps.Schema));
        Assert.Throws<NotSupportedException>(() => Bind(Lookup("getItem", Col(), Col()), maps.Schema));
        var scalar = new Schema([new Field("value", Int32Type.Default, true)], null);
        Assert.Throws<ArgumentException>(() => Bind(Lookup("getItem", Col(), Lit(0)), scalar));
    }
}
