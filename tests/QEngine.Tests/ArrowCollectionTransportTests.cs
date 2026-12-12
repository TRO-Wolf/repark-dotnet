using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;
using Array = System.Array;

namespace QEngine.Tests;

public sealed class ArrowCollectionTransportTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-arrow-collections-").FullName;
    private static readonly ListType Numbers = new(new Field("element", Int32Type.Default, true));
    private static readonly MapType Lookup = new(new Field("key", StringType.Default, false), new Field("value", Numbers, true));
    private static readonly StructType Item = new([new Field("name", StringType.Default, true), new Field("lookup", Lookup, true)]);
    private static readonly ListType Items = new(new Field("element", Item, true));
    private static readonly Schema Schema = new([new Field("id", Int32Type.Default, false),
        new Field("items", Items, true), new Field("lookup", Lookup, true)], null);

    private static object? MapValue(int id) => (id % 5) switch
    {
        0 => null,
        1 => Array.Empty<object?>(),
        _ => new object?[] { new object?[] { "dup", new object?[] { id, null, -id } },
            new object?[] { "dup", Array.Empty<object?>() }, new object?[] { "α", null } }
    };

    private static object? ListValue(int id) => (id % 5) switch
    {
        0 => null,
        1 => Array.Empty<object?>(),
        _ => new object?[] { null, new object?[] { "界𝄞" + id, MapValue(id) },
            new object?[] { "", Array.Empty<object?>() } }
    };

    private static string Snapshot(object? value) => JsonSerializer.Serialize(value);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void GatherAndBuildPreserveNestedPayloadsAcrossSlicedOffsetsAndRepeatedRows(bool map)
    {
        IArrowType type = map ? Lookup : Items;
        object?[] rows = Enumerable.Range(0, 8).Select(id => map ? MapValue(id) : ListValue(id)).ToArray();
        using var input = ArrowValues.Build(type, rows);
        using var slice = ArrowArrayFactory.SliceShared(input, 1, 6);
        using var secondSlice = ArrowArrayFactory.SliceShared(slice, 1, 5);
        int[] selected = [4, 0, 3, 1, 2, 4];
        var gathered = ArrowValues.Gather(secondSlice, selected, default);
        // Results must remain valid after all source owners have been released.
        input.Dispose(); slice.Dispose(); secondSlice.Dispose();
        using (gathered)
        {
            Assert.Equal(selected.Select(row => Snapshot(rows[row + 2])),
                Enumerable.Range(0, gathered.Length).Select(row => Snapshot(StructColumns.ReadPayload(gathered, row))));
            using var rebuilt = ArrowValues.Build(type, Enumerable.Range(0, gathered.Length)
                .Select(row => StructColumns.ReadPayload(gathered, row)));
            Assert.True(ArrowValues.SameType(type, rebuilt.Data.DataType));
            Assert.Equal(Enumerable.Range(0, gathered.Length).Select(row => Snapshot(StructColumns.ReadPayload(gathered, row))),
                Enumerable.Range(0, rebuilt.Length).Select(row => Snapshot(StructColumns.ReadPayload(rebuilt, row))));
            using var empty = ArrowValues.Gather(gathered, [], default);
            Assert.Equal(0, empty.Length);
            var state = new RetainedSize.BatchTracker();
            using var batch = new RecordBatch(new Schema([new Field("payload", type, true)], null),
                [ArrowArrayFactory.SliceShared(gathered, 0, gathered.Length)], gathered.Length);
            for (int row = 0; row < batch.Length; row++)
                Assert.Equal(RetainedSize.Row([StructColumns.ReadPayload(gathered, row)]), RetainedSize.Row(batch, row));
            Assert.True(state.Add(batch) > 192 + 160 * 4);
            Assert.Equal(0, state.Add(batch));
            using var cancel = new CancellationTokenSource();
            cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() => ArrowValues.Gather(gathered, [0], cancel.Token));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void StructFieldProjectionMasksNullParentsAndRetainsCollectionBuffers(bool map)
    {
        IArrowType type = map ? Lookup : Items;
        var parentType = new StructType([new Field("payload", type, true)]);
        var schema = new Schema([new Field("parent", parentType, true)], null);
        var node = JsonSerializer.SerializeToElement(new { op = "getField", arg = new { col = "parent" }, field = "payload" });
        IArrowArray projected;
        using (var source = ArrowValues.Build(type, Enumerable.Range(2, 5).Select(id => map ? MapValue(id) : ListValue(id))))
        using (var parent = new StructArray(parentType, 5, [ArrowArrayFactory.SliceShared(source, 0, 5)],
            new ArrowBuffer(new byte[] { 0b1_1011 }), 1))
        using (var batch = new RecordBatch(schema, [ArrowArrayFactory.SliceShared(parent, 1, 3)], 3))
        {
            projected = ScalarExpression.BindCore(node, schema, allowStruct: true).CompileProjection()(batch, default);
            Assert.Equal(source.Data.Buffers[1].Memory, projected.Data.Buffers[1].Memory);
            Assert.True(projected.IsNull(1));
            var predicate = ScalarExpression.Bind(JsonSerializer.SerializeToElement(new { op = "isnull", arg = node }), schema).CompilePredicate();
            Assert.True(predicate(batch, 1));
            Assert.Throws<NotSupportedException>(() => ScalarExpression.Bind(node, schema));
        }
        using (projected)
        {
            Assert.Equal(Snapshot(map ? MapValue(3) : ListValue(3)), Snapshot(StructColumns.ReadPayload(projected, 0)));
            Assert.Null(StructColumns.ReadPayload(projected, 1));
            Assert.Null(StructColumns.ReadPayload(projected, 2)); // the physical collection at id 5 is null
        }
    }

    [Fact]
    public void TypeIdentityIncludesCollectionChildrenNullabilityAndMapOrdering()
    {
        Assert.True(ArrowValues.IsPayloadSupported(Items));
        Assert.False(ArrowValues.IsSupported(Items));
        Assert.False(ArrowValues.IsPayloadSupported(new ListType(new LargeListType(Int32Type.Default))));
        Assert.False(ArrowValues.IsPayloadSupported(new StructType([new Field("x", Numbers, true), new Field("x", Numbers, true)])));
        Assert.False(ArrowValues.IsPayloadSupported(new MapType(new Field("key", StringType.Default, true), Lookup.ValueField)));
        Assert.True(ArrowValues.SameType(Numbers, new ListType(new Field("element", Int32Type.Default, true))));
        Assert.False(ArrowValues.SameType(Numbers, new ListType(new Field("element", Int32Type.Default, false))));
        Assert.False(ArrowValues.SameType(Numbers, new ListType(new Field("renamed", Int32Type.Default, true))));
        Assert.False(ArrowValues.SameType(Numbers, new ListType(Int64Type.Default)));
        Assert.False(ArrowValues.SameType(Lookup, new MapType(Lookup.KeyField, Lookup.ValueField, true)));
        Assert.False(ArrowValues.SameType(Lookup, new MapType(Lookup.KeyField, new Field("value", Int32Type.Default, true))));
        Assert.False(ArrowValues.SameType(Lookup, new MapType(new Field("key", StringType.Default, true), Lookup.ValueField)));
    }

    private string WriteInput()
    {
        string path = Path.Combine(root, "input.arrows");
        using var writer = new ArrowStreamWriter(File.Create(path), Schema);
        writer.WriteStart();
        for (int first = 0; first < 41; first += 7)
        {
            int count = Math.Min(7, 41 - first);
            int[] ids = [99, .. Enumerable.Range(first, count).Select(id => 40 - id), 98];
            using var batch = new RecordBatch(Schema, [ArrowValues.Build(Int32Type.Default, ids.Cast<object?>()),
                ArrowValues.Build(Items, ids.Select(ListValue)), ArrowValues.Build(Lookup, ids.Select(MapValue))], ids.Length);
            using var slice = batch.Slice(1, count);
            writer.WriteRecordBatch(slice);
        }
        writer.WriteEnd();
        return path;
    }

    private Relation Bind(object plan, bool spill = false, Action<QueryMetrics>? complete = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), new Dictionary<string, string> { ["t"] = WriteInput() },
            new(BatchSize: 3, MaxStateRows: spill ? 7 : 1000, MaxMemoryBytes: spill ? 128 << 10 : 4 << 20,
                SpillDirectory: spill ? Path.Combine(root, "spill") : null), complete);

    private static List<(int Id, string Items, string Map)> Read(Relation relation)
    {
        // Hold outputs beyond source/reader disposal to expose ownership errors.
        var batches = relation.Read(default).ToList();
        try
        {
            return batches.SelectMany(batch => Enumerable.Range(0, batch.Length).Select(row => (
                ((Int32Array)batch.Column(0)).GetValue(row)!.Value,
                Snapshot(StructColumns.ReadPayload(batch.Column(1), row)),
                Snapshot(StructColumns.ReadPayload(batch.Column(2), row))))).ToList();
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void ResidentTopKAndSpillSortTransportCollections(bool spill, bool topK)
    {
        object sort = new { op = "sort", input = new { op = "scan", name = "t" }, keys = new[] { new { column = "id" } } };
        object plan = topK ? new { op = "limit", input = sort, count = 13 } : sort;
        QueryMetrics? metrics = null;
        var actual = Read(Bind(plan, spill, m => metrics = m));
        Assert.Equal(Enumerable.Range(0, topK ? 13 : 41).Select(id => (id, Snapshot(ListValue(id)), Snapshot(MapValue(id)))), actual);
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        if (spill && !topK) Assert.True(metrics.SpillRuns > 1);
        if (Directory.Exists(Path.Combine(root, "spill"))) Assert.Empty(Directory.EnumerateFileSystemEntries(Path.Combine(root, "spill")));
    }

    [Fact]
    public void FiltersAndUnionPreserveNullVersusEmptyCollections()
    {
        object scan = new { op = "scan", name = "t" };
        object filter = new { op = "filter", input = scan,
            predicate = new { op = "isnotnull", arg = new { col = "lookup" } } };
        var rows = Read(Bind(new { op = "union", left = filter, right = filter }));
        var expected = Enumerable.Range(0, 41).Reverse().Where(id => id % 5 != 0)
            .Select(id => (id, Snapshot(ListValue(id)), Snapshot(MapValue(id))));
        Assert.Equal(expected.Concat(expected), rows);
        Assert.Contains(rows, row => row.Map == "[]");
    }

    [Theory]
    [InlineData("items")]
    [InlineData("lookup")]
    public void ScalarSortGroupingAndAggregateKeysRejectCollections(string column)
    {
        object scan = new { op = "scan", name = "t" };
        Assert.Throws<NotSupportedException>(() => ScalarExpression.Bind(JsonSerializer.SerializeToElement(new { col = column }), Schema));
        Assert.Throws<NotSupportedException>(() => Bind(new { op = "sort", input = scan, keys = new[] { new { column } } }));
        Assert.Throws<NotSupportedException>(() => Bind(new { op = "distinct", input = scan }));
        Assert.Throws<NotSupportedException>(() => Bind(new { op = "intersect", left = scan, right = scan }));
        Assert.Throws<NotSupportedException>(() => Bind(new { op = "except", left = scan, right = scan }));
        Assert.Throws<NotSupportedException>(() => Bind(new { op = "join", how = "inner", keys = new[] { column }, left = scan, right = scan }));
        var planner = new RelationalOps.WindowPlanner(Schema, new HashSet<string>());
        Assert.Throws<NotSupportedException>(() => planner.Add(JsonSerializer.SerializeToElement(new { fn = "row_number",
            partition = Array.Empty<string>(), order = new[] { new { column } } })));
        Assert.Throws<NotSupportedException>(() => Bind(new { op = "aggregate", input = scan, keys = new[] { column },
            metrics = new[] { new { fn = "count", name = "n" } } }));
        Assert.Throws<NotSupportedException>(() => Bind(new { op = "aggregate", input = scan, keys = Array.Empty<string>(),
            metrics = new[] { new { fn = "min", name = "n", column } } }));
    }

    [Fact]
    public void CountAndWindowPayloadCarryKeepCollectionSemantics()
    {
        var aggregate = Bind(new { op = "aggregate", input = new { op = "scan", name = "t" }, keys = Array.Empty<string>(),
            metrics = new[] { new { fn = "count", name = "list_count", column = "items" },
                new { fn = "count", name = "map_count", column = "lookup" } } });
        using (var counts = Assert.Single(aggregate.Read(default)))
        {
            Assert.Equal(32, ((Int64Array)counts.Column(0)).GetValue(0));
            Assert.Equal(32, ((Int64Array)counts.Column(1)).GetValue(0));
        }
        var input = new Relation(Schema, _ => Enumerable.Range(0, 41).Reverse().Chunk(4).Select(ids =>
            new RecordBatch(Schema, [ArrowValues.Build(Int32Type.Default, ids.Cast<object?>()),
                ArrowValues.Build(Items, ids.Select(ListValue)), ArrowValues.Build(Lookup, ids.Select(MapValue))], ids.Length)));
        var planner = new RelationalOps.WindowPlanner(Schema, Schema.FieldsList.Select(field => field.Name).ToHashSet());
        planner.Add(JsonSerializer.SerializeToElement(new { fn = "lag", column = "items", partition = Array.Empty<string>(),
            order = new[] { new { column = "id" } } }));
        planner.Add(JsonSerializer.SerializeToElement(new { fn = "count", column = "lookup", partition = Array.Empty<string>(),
            order = new[] { new { column = "id" } }, frame = new { unit = "rows", start = long.MinValue, end = 0L } }));
        var options = new EngineOptions(BatchSize: 3, MaxStateRows: 1000, MaxMemoryBytes: 4 << 20);
        var relation = planner.Apply(input, options);
        var batches = QueryResources.Execute(relation, options, default, metrics => Assert.Equal(0, metrics.CurrentMemoryBytes)).ToList();
        try
        {
            int id = 0;
            foreach (var batch in batches)
                for (int row = 0; row < batch.Length; row++, id++)
                {
                    Assert.Equal(id, ((Int32Array)batch.Column(0)).GetValue(row));
                    Assert.Equal(Snapshot(ListValue(id)), Snapshot(StructColumns.ReadPayload(batch.Column(1), row)));
                    Assert.Equal(Snapshot(MapValue(id)), Snapshot(StructColumns.ReadPayload(batch.Column(2), row)));
                    Assert.Equal(Snapshot(id == 0 ? null : ListValue(id - 1)), Snapshot(StructColumns.ReadPayload(batch.Column(3), row)));
                    Assert.Equal(id - id / 5, ((Int64Array)batch.Column(4)).GetValue(row));
                }
            Assert.Equal(41, id);
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    public void Dispose() => Directory.Delete(root, true);
}
