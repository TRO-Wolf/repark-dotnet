using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;
using Array = System.Array;

namespace QEngine.Tests;

public sealed class GenerateProjectionTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-generate-").FullName;
    private static readonly ListType Numbers = new(new Field("element", Int32Type.Default, true));
    private static readonly StructType Item = new([new Field("label", StringType.Default, true), new Field("numbers", Numbers, true)]);
    private static readonly ListType Items = new(new Field("element", Item, true));
    private static readonly MapType Lookup = new(new Field("key", StringType.Default, false), new Field("value", Item, true));
    private static readonly Schema Schema = new([new Field("id", Int32Type.Default, false),
        new Field("numbers", Numbers, true), new Field("items", Items, true), new Field("lookup", Lookup, true)], null);
    private static readonly object?[][] Rows =
    [
        [0, null, null, null],
        [1, Array.Empty<object?>(), Array.Empty<object?>(), Array.Empty<object?>()],
        [2, new object?[] { 3, null, 5 }, new object?[] { null, new object?[] { "界𝄞", new object?[] { 4, null } } },
            new object?[] { new object?[] { "dup", new object?[] { "first", new object?[] { 1, null } } },
                new object?[] { "dup", null }, new object?[] { "α", new object?[] { "", Array.Empty<object?>() } } }],
        [3, new object?[] { 7 }, new object?[] { new object?[] { null, null } }, Array.Empty<object?>()],
        [4, new object?[] { 8, 9 }, new object?[] { new object?[] { "last", new object?[] { 9 } } },
            new object?[] { new object?[] { "last", new object?[] { "value", null } } }]
    ];

    private static JsonObject Scan() => new() { ["op"] = "scan", ["name"] = "t" };
    private static JsonObject Col(string name) => new() { ["col"] = name };
    private static JsonObject Named(string name, JsonObject expr) => new() { ["name"] = name, ["expr"] = expr };
    private static JsonObject Generator(string name, bool outer = false, params string[] aliases)
    {
        var expr = new JsonObject { ["op"] = outer ? "explode_outer" : "explode", ["arg"] = Col(name) };
        if (aliases.Length != 0) expr["aliases"] = new JsonArray(aliases.Select(alias => (JsonNode?)JsonValue.Create(alias)).ToArray());
        return Named("ignored", expr);
    }
    private static JsonObject GeneratorOp(string op, string name, params string[] aliases)
    {
        var result = Generator(name, false, aliases);
        result["expr"]!["op"] = op;
        return result;
    }
    private static JsonObject Project(params JsonObject[] columns) => new()
    {
        ["op"] = "project", ["input"] = Scan(), ["columns"] = new JsonArray(columns.Cast<JsonNode?>().ToArray())
    };
    private string WriteInput(Schema? schema = null, object?[][]? rows = null, int sourceBatchSize = 3)
    {
        schema ??= Schema;
        rows ??= Rows;
        string path = Path.Combine(root, Guid.NewGuid() + ".arrows");
        using var writer = new ArrowStreamWriter(File.Create(path), schema);
        writer.WriteStart();
        for (int first = 0; first < rows.Length; first += sourceBatchSize)
        {
            int count = Math.Min(sourceBatchSize, rows.Length - first);
            var padded = new[] { rows[first] }.Concat(rows.Skip(first).Take(count)).Append(rows[first]).ToArray();
            using var batch = BatchViews.Build(schema, padded.Length,
                col => ArrowValues.Build(schema[col].DataType, padded.Select(row => row[col])));
            using var slice = batch.Slice(1, count);
            writer.WriteRecordBatch(slice);
        }
        writer.WriteEnd();
        return path;
    }
    private Relation Bind(JsonObject plan, int batchSize = 2, long maxMemoryBytes = 4 << 20,
        int maxStateRows = 100, Action<QueryMetrics>? completed = null, string? source = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), new Dictionary<string, string> { ["t"] = source ?? WriteInput() },
            new EngineOptions(BatchSize: batchSize, MaxStateRows: maxStateRows, MaxMemoryBytes: maxMemoryBytes), completed);

    private static object?[][] Read(Relation relation)
    {
        var batches = relation.Read(default).ToList();
        try
        {
            return batches.SelectMany(batch => Enumerable.Range(0, batch.Length).Select(row =>
                Enumerable.Range(0, batch.ColumnCount).Select(col => StructColumns.ReadPayload(batch.Column(col), row)).ToArray())).ToArray();
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }
    private static string Snapshot(object? value) => JsonSerializer.Serialize(value);
    private static void EqualRows(IEnumerable<object?[]> expected, object?[][] actual) =>
        Assert.Equal(expected.Select(Snapshot), actual.Select(Snapshot));

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ArraysRepeatNeighborExpressionsAndKeepOrderAcrossSlicedBatches(bool outer)
    {
        var relation = Bind(Project(Named("id", Col("id")), Generator("numbers", outer),
            Named("next", new JsonObject { ["op"] = "add", ["left"] = Col("id"), ["right"] = new JsonObject { ["lit"] = 1 } })));
        Assert.Equal(new[] { "id", "col", "next" }, relation.Schema.FieldsList.Select(field => field.Name));
        Assert.True(relation.Schema[1].IsNullable);
        var expected = Rows.SelectMany(row => ((object?[]?)row[1] is { Length: > 0 } values ? values
            : outer ? new object?[] { null } : []).Select(value => new object?[] { row[0], value, (int)row[0]! + 1 }));
        EqualRows(expected, Read(relation));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MapsExposeTypedKeyValueOutputsAndPreserveDuplicateKeys(bool outer)
    {
        var relation = Bind(Project(Named("id", Col("id")), Generator("lookup", outer)));
        Assert.Equal(new[] { "id", "key", "value" }, relation.Schema.FieldsList.Select(field => field.Name));
        Assert.Equal(outer, relation.Schema[1].IsNullable);
        Assert.True(ArrowValues.SameType(Item, relation.Schema[2].DataType));
        var expected = Rows.SelectMany(row => ((object?[]?)row[3] is { Length: > 0 } values ? values
            : outer ? new object?[] { new object?[] { null, null } } : [])
            .Select(value => new object?[] { row[0], ((object?[])value!)[0], ((object?[])value!)[1] }));
        EqualRows(expected, Read(relation));
        var aliased = Bind(Project(Generator("lookup", outer, "k", "v")));
        Assert.Equal(new[] { "k", "v" }, aliased.Schema.FieldsList.Select(field => field.Name));
        EqualRows(expected.Select(row => row.Skip(1).ToArray()), Read(aliased));
    }

    [Fact]
    public void StarAndArrayOfNullableStructsRetainAllNestedPayloadsAfterSourceDisposal()
    {
        var relation = Bind(Project(new JsonObject { ["star"] = true }, Generator("items", true, "item")));
        Assert.Equal(new[] { "id", "numbers", "items", "lookup", "item" }, relation.Schema.FieldsList.Select(field => field.Name));
        var expected = Rows.SelectMany(row => ((object?[]?)row[2] is { Length: > 0 } values ? values : new object?[] { null })
            .Select(value => row.Concat(new[] { value }).ToArray()));
        EqualRows(expected, Read(relation));
    }

    [Fact]
    public void GeneratorAcceptsNestedFieldLookupWithNullParents()
    {
        var parent = new StructType([new Field("array", Numbers, true)]);
        var schema = new Schema([new Field("parent", parent, true)], null);
        object?[][] rows = [[null], [new object?[] { new object?[] { 1, null, 3 } }], [new object?[] { Array.Empty<object?>() }]];
        var generator = Generator("unused", true, "item");
        generator["expr"]!["arg"] = new JsonObject { ["op"] = "getField", ["arg"] = Col("parent"), ["field"] = "array" };
        EqualRows(new object?[][] { [null], [1], [null], [3], [null] },
            Read(Bind(Project(generator), source: WriteInput(schema, rows))));
    }

    [Theory]
    [InlineData("map_keys", true)]
    [InlineData("map_values", true)]
    public void GeneratorsComposeWithCollectionHelperExpressions(string function, bool nullable)
    {
        var generator = Generator("lookup", false, "item");
        generator["expr"]!["arg"] = new JsonObject { ["op"] = function, ["arg"] = Col("lookup") };
        var relation = Bind(Project(Named("id", Col("id")), generator));
        Assert.Equal(nullable, relation.Schema[1].IsNullable);
        int field = function == "map_keys" ? 0 : 1;
        var expected = Rows.SelectMany(row => ((object?[]?)row[3] ?? [])
            .Select(entry => new object?[] { row[0], ((object?[])entry!)[field] }));
        EqualRows(expected, Read(relation));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EmptyInputRetainsElementTypeAndInnerVersusOuterNullability(bool outer)
    {
        var type = new ListType(new Field("element", Int64Type.Default, false));
        var schema = new Schema([new Field("array", type, true)], null);
        var relation = Bind(Project(Generator("array", outer)), source: WriteInput(schema, []));
        Assert.IsType<Int64Type>(relation.Schema[0].DataType);
        Assert.Equal(outer, relation.Schema[0].IsNullable);
        Assert.Empty(Read(relation));
        using var empty = relation.EmptyBatch();
        Assert.IsType<Int64Array>(empty.Column(0));
    }

    [Fact]
    public void FiltersAndAggregatesUseExpandedCardinality()
    {
        var generated = Project(Named("id", Col("id")), Generator("numbers", true, "item"));
        var filtered = new JsonObject { ["op"] = "filter", ["input"] = generated,
            ["predicate"] = new JsonObject { ["op"] = "gt", ["left"] = Col("item"), ["right"] = new JsonObject { ["lit"] = 3 } } };
        var grouped = new JsonObject { ["op"] = "aggregate", ["input"] = filtered, ["keys"] = new JsonArray("id"),
            ["metrics"] = new JsonArray(new JsonObject { ["name"] = "n", ["fn"] = "count" }) };
        EqualRows(new object?[][] { [2, 1], [3, 1], [4, 2] }, Read(Bind(grouped)).OrderBy(row => row[0]).ToArray());
    }

    [Fact]
    public void MixedAndSeparateWindowsRankExpandedRows()
    {
        static JsonObject Ranking() => new() { ["window"] = new JsonObject { ["fn"] = "row_number",
            ["partition"] = new JsonArray(), ["order"] = new JsonArray(new JsonObject { ["column"] = "item", ["nullsFirst"] = false }) } };
        var mixed = Project(Generator("numbers", false, "item"), Named("n", Ranking()));
        EqualRows(new object?[][] { [3, 1], [5, 2], [7, 3], [8, 4], [9, 5], [null, 6] }, Read(Bind(mixed)));
        var separated = Project(Named("item", Col("item")), Named("n", Ranking()));
        separated["input"] = Project(Generator("numbers", false, "item"));
        EqualRows(new object?[][] { [3, 1], [5, 2], [7, 3], [8, 4], [9, 5], [null, 6] }, Read(Bind(separated)));
    }

    [Fact]
    public void WithColumnReplacesArrayInPlaceAndRejectsMapOutput()
    {
        var plan = new JsonObject { ["op"] = "withColumn", ["input"] = Scan(), ["name"] = "numbers",
            ["expr"] = Generator("numbers")["expr"]!.DeepClone() };
        var relation = Bind(plan);
        Assert.Equal(new[] { "id", "numbers", "items", "lookup" }, relation.Schema.FieldsList.Select(field => field.Name));
        Assert.IsType<Int32Type>(relation.Schema[1].DataType);
        EqualRows(Rows.SelectMany(row => ((object?[]?)row[1] ?? []).Select(value => new[] { row[0], value, row[2], row[3] })), Read(relation));
        plan["expr"]!["arg"] = Col("lookup");
        Assert.Throws<ArgumentException>(() => Bind(plan));
    }

    [Fact]
    public void OversizedSingleRowStreamsBoundedBatchesAndLimitDoesNotReadSuffix()
    {
        var schema = new Schema([new Field("numbers", Numbers, false)], null);
        object?[][] rows = [[Enumerable.Range(0, 100_003).Cast<object?>().ToArray()], [new object?[] { -1 }]];
        string source = WriteInput(schema, rows, sourceBatchSize: 1);
        QueryMetrics? metrics = null;
        var relation = Bind(Project(Generator("numbers")), batchSize: 17, maxStateRows: 1, completed: value => metrics = value, source: source);
        int count = 0;
        foreach (var batch in relation.Read(default))
            using (batch)
            {
                Assert.InRange(batch.Length, 1, 17);
                for (int row = 0; row < batch.Length; row++, count++)
                    Assert.Equal(count == 100_003 ? -1 : count, ((Int32Array)batch.Column(0)).GetValue(row));
            }
        Assert.Equal(100_004, count);
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        var limit = new JsonObject { ["op"] = "limit", ["count"] = 1, ["input"] = Project(Generator("numbers")) };
        EqualRows(new object?[][] { [0] }, Read(Bind(limit, batchSize: 17, completed: value => metrics = value, source: source)));
        Assert.Equal(1, metrics.ArrowBatchesRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void RepeatedLargeNeighborPayloadFlushesBeforeBatchRowLimit()
    {
        var schema = new Schema([new Field("numbers", Numbers, false)], null);
        object?[][] rows = [[Enumerable.Range(0, 200).Cast<object?>().ToArray()]];
        var relation = Bind(Project(new JsonObject { ["star"] = true }, Generator("numbers")),
            batchSize: 64, maxMemoryBytes: 16 << 10, source: WriteInput(schema, rows));
        int count = 0;
        foreach (var batch in relation.Read(default))
            using (batch)
            {
                Assert.Equal(1, batch.Length);
                Assert.Equal(count++, ((Int32Array)batch.Column(1)).GetValue(0));
                Assert.Equal(Snapshot(rows[0][0]), Snapshot(StructColumns.ReadPayload(batch.Column(0), 0)));
            }
        Assert.Equal(200, count);
    }

    [Fact]
    public void CancellationAndScratchBudgetReleaseResources()
    {
        QueryMetrics? metrics = null;
        var relation = Bind(Project(Generator("numbers")), completed: value => metrics = value);
        using var cancel = new CancellationTokenSource();
        using (var reader = relation.Read(cancel.Token).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            reader.Current.Dispose();
            cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        relation = Bind(Project(Generator("numbers")), maxMemoryBytes: 1, completed: value => metrics = value);
        Assert.Throws<StateLimitException>(() => Read(relation));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        cancel.Cancel();
        Assert.Throws<OperationCanceledException>(() => relation.Read(cancel.Token).ToList());
    }

    [Fact]
    public void RejectsMultipleNestedWrongTypeAndInvalidAliasGeneratorsBeforeReading()
    {
        Assert.Throws<ArgumentException>(() => Bind(Project(Generator("numbers"), Generator("items"))));
        Assert.Throws<ArgumentException>(() => Bind(Project(Generator("id"))));
        Assert.Throws<ArgumentException>(() => Bind(Project(Generator("numbers", false, "a", "b"))));
        Assert.Throws<ArgumentException>(() => Bind(Project(Generator("lookup", false, "a"))));
        Assert.Throws<ArgumentException>(() => Bind(Project(Generator("lookup", false, "a", "a"))));
        Assert.Throws<ArgumentException>(() => Bind(Project(Generator("numbers", false, ""))));
        Assert.Throws<ArgumentException>(() => Bind(Project(Named("col", Col("id")), Generator("numbers"))));
        var nested = Generator("numbers");
        nested["expr"]!["arg"] = Generator("numbers")["expr"]!.DeepClone();
        Assert.Throws<ArgumentException>(() => Bind(Project(nested)));
        var scalar = Named("bad", new JsonObject { ["op"] = "size", ["arg"] = Generator("numbers")["expr"]!.DeepClone() });
        Assert.Throws<ArgumentException>(() => Bind(Project(scalar)));
        var aliases = Generator("numbers");
        aliases["expr"]!["aliases"] = new JsonArray(1);
        Assert.Throws<ArgumentException>(() => Bind(Project(aliases)));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void PositionalGeneratorsUseRowRelativeInt32Positions(bool outer, bool map)
    {
        string op = outer ? "posexplode_outer" : "posexplode";
        var relation = Bind(Project(Named("id", Col("id")), GeneratorOp(op, map ? "lookup" : "numbers")));
        Assert.Equal(map ? new[] { "id", "pos", "key", "value" } : new[] { "id", "pos", "col" },
            relation.Schema.FieldsList.Select(field => field.Name));
        Assert.IsType<Int32Type>(relation.Schema[1].DataType);
        Assert.Equal(outer, relation.Schema[1].IsNullable);
        var expected = Rows.SelectMany(row =>
        {
            var values = (object?[]?)row[map ? 3 : 1];
            if (values is not { Length: > 0 })
                return outer ? new[] { map ? new object?[] { row[0], null, null, null } : new object?[] { row[0], null, null } } : [];
            return values.Select((value, position) => map
                ? new object?[] { row[0], position, ((object?[])value!)[0], ((object?[])value!)[1] }
                : new object?[] { row[0], position, value });
        });
        EqualRows(expected, Read(relation));
        var aliased = Bind(Project(GeneratorOp(op, map ? "lookup" : "numbers", map ? ["p", "k", "v"] : ["p", "v"])));
        EqualRows(expected.Select(row => row.Skip(1).ToArray()), Read(aliased));
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(0)]
    [InlineData(7)]
    [InlineData(8)]
    [InlineData(1023)]
    [InlineData(1030)]
    public void PositionalBufferRetainsSlicedOffsetsAndValidityAcrossByteBoundaries(int missing)
    {
        const int count = 1031;
        using var source = (ListArray)ArrowValues.Build(Numbers,
            new object?[] { new object?[] { -3, -2, -1 }, Enumerable.Range(0, count).Cast<object?>().ToArray() });
        using var slice = (ListArray)ArrowArrayFactory.SliceShared(source, 1, 1);
        var rows = new int[count];
        var entries = Enumerable.Range(slice.ValueOffsets[0], count).ToArray();
        if (missing >= 0) entries[missing] = -1;
        using var positions = QueryEngine.BuildGeneratorPositions(slice, rows, entries, default);
        Assert.Equal(missing >= 0 ? 1 : 0, positions.NullCount);
        for (int i = 0; i < count; i++)
            Assert.Equal(i == missing ? (int?)null : i, positions.GetValue(i));
        Assert.Equal(missing >= 0 ? (count + 7) / 8 : 0, positions.NullBitmapBuffer.Length);
    }

    [Fact]
    public void PositionalBufferOwnsItsPayloadAndRejectsCancellation()
    {
        var collection = (ListArray)ArrowValues.Build(Numbers,
            new object?[] { new object?[] { 5, null, 7 }, new object?[] { 8 } });
        Int32Array positions;
        using (collection)
        {
            using var cancel = new CancellationTokenSource();
            cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() =>
                QueryEngine.BuildGeneratorPositions(collection, [0], [0], cancel.Token));
            positions = QueryEngine.BuildGeneratorPositions(collection, [0, 0, 1, 1], [0, 1, -1, 3], default);
        }
        using (positions)
            Assert.Equal(new int?[] { 0, 1, null, 0 }, Enumerable.Range(0, positions.Length).Select(positions.GetValue));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void InlineEmitsStructFieldsAndNullStructRows(bool outer)
    {
        string op = outer ? "inline_outer" : "inline";
        var relation = Bind(Project(Named("id", Col("id")), GeneratorOp(op, "items")));
        Assert.Equal(new[] { "id", "label", "numbers" }, relation.Schema.FieldsList.Select(field => field.Name));
        Assert.True(relation.Schema[1].IsNullable);
        Assert.True(ArrowValues.SameType(Numbers, relation.Schema[2].DataType));
        var expected = Rows.SelectMany(row => ((object?[]?)row[2] is { Length: > 0 } values ? values : outer ? new object?[] { null } : [])
            .Select(value => new object?[] { row[0], ((object?[]?)value)?[0], ((object?[]?)value)?[1] }));
        EqualRows(expected, Read(relation));
        EqualRows(expected.Select(row => row.Skip(1).ToArray()), Read(Bind(Project(GeneratorOp(op, "items", "a", "b")))));
    }

    [Fact]
    public void InlineMasksNonNullChildPayloadUnderNullStructElements()
    {
        var item = new StructType([new Field("value", Int32Type.Default, false)]);
        var list = new ListType(new Field("element", item, true));
        var schema = new Schema([new Field("items", list, false)], null);
        string source = Path.Combine(root, "hidden.arrows");
        using (var writer = new ArrowStreamWriter(File.Create(source), schema))
        using (var batch = new RecordBatch(schema,
            [new ListArray(list, 1, new ArrowBuffer.Builder<int>().AppendRange([0, 2]).Build(),
                new StructArray(item, 2, [new Int32Array.Builder().AppendRange([123, 456]).Build()],
                    new ArrowBuffer(new byte[] { 2 }), 1), ArrowBuffer.Empty)], 1))
        {
            writer.WriteStart(); writer.WriteRecordBatch(batch); writer.WriteEnd();
        }
        var relation = Bind(Project(GeneratorOp("inline", "items")), source: source);
        Assert.True(relation.Schema[0].IsNullable);
        EqualRows(new object?[][] { [null], [456] }, Read(relation));
    }

    [Fact]
    public void MixedWindowsAvoidInputAndInternalAliasCollisions()
    {
        var ranking = new JsonObject { ["window"] = new JsonObject { ["fn"] = "row_number", ["partition"] = new JsonArray(),
            ["order"] = new JsonArray(new JsonObject { ["column"] = "id", ["nullsFirst"] = false }) } };
        var plan = Project(Named("source", Col("id")), GeneratorOp("posexplode", "numbers", "__qengine_generate_0", "id"),
            Named("__qengine_window_0", ranking));
        EqualRows(new object?[][] { [2, 0, 3, 1], [2, 2, 5, 2], [3, 0, 7, 3], [4, 0, 8, 4], [4, 1, 9, 5], [2, 1, null, 6] },
            Read(Bind(plan)));
    }

    [Theory]
    [InlineData("posexplode")]
    [InlineData("posexplode_outer")]
    [InlineData("inline")]
    [InlineData("inline_outer")]
    public void NewGeneratorsRejectInvalidShapesAndHonorCancellation(string op)
    {
        bool inline = op.StartsWith("inline", StringComparison.Ordinal);
        string name = inline ? "items" : "numbers";
        Assert.Throws<ArgumentException>(() => Bind(Project(GeneratorOp(op, "id"))));
        Assert.Throws<ArgumentException>(() => Bind(Project(GeneratorOp(op, name, "only"))));
        if (inline) Assert.Throws<ArgumentException>(() => Bind(Project(GeneratorOp(op, "numbers"))));
        Assert.Throws<ArgumentException>(() => Bind(Project(GeneratorOp(op, name), Generator("numbers"))));
        QueryMetrics? metrics = null;
        var relation = Bind(Project(GeneratorOp(op, name)), completed: value => metrics = value);
        using var cancel = new CancellationTokenSource();
        using (var reader = relation.Read(cancel.Token).GetEnumerator())
        {
            Assert.True(reader.MoveNext()); reader.Current.Dispose(); cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData("posexplode")]
    [InlineData("posexplode_outer")]
    [InlineData("inline")]
    [InlineData("inline_outer")]
    public void NewGeneratorsBoundLargeExpansionAndRetainEmptySchemaNullability(string op)
    {
        bool inline = op.StartsWith("inline", StringComparison.Ordinal);
        bool outer = op.EndsWith("_outer", StringComparison.Ordinal);
        var item = new StructType([new Field("value", Int32Type.Default, false)]);
        var type = new ListType(new Field("element", inline ? item : Int32Type.Default, false));
        var schema = new Schema([new Field("values", type, true)], null);
        var empty = Bind(Project(GeneratorOp(op, "values")), source: WriteInput(schema, []));
        Assert.Equal(outer, empty.Schema[0].IsNullable);
        Assert.Equal(outer, empty.Schema.FieldsList[^1].IsNullable);
        using (var batch = empty.EmptyBatch()) Assert.IsType<Int32Array>(batch.Column(0));
        const int count = 10_003;
        object?[][] rows = [[Enumerable.Range(0, count).Select(value => inline ? (object?)new object?[] { value } : value).ToArray()]];
        string source = WriteInput(schema, rows, sourceBatchSize: 1);
        QueryMetrics? metrics = null;
        var relation = Bind(Project(GeneratorOp(op, "values")), batchSize: 17, maxStateRows: 1,
            completed: value => metrics = value, source: source);
        int seen = 0;
        foreach (var batch in relation.Read(default))
            using (batch)
            {
                Assert.InRange(batch.Length, 1, 17);
                for (int row = 0; row < batch.Length; row++, seen++)
                {
                    Assert.Equal(seen, ((Int32Array)batch.Column(0)).GetValue(row));
                    Assert.Equal(seen, ((Int32Array)batch.Column(batch.ColumnCount - 1)).GetValue(row));
                }
            }
        Assert.Equal(count, seen);
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        var limit = new JsonObject { ["op"] = "limit", ["count"] = 1, ["input"] = Project(GeneratorOp(op, "values")) };
        EqualRows(inline ? new object?[][] { [0] } : new object?[][] { [0, 0] },
            Read(Bind(limit, source: source, completed: value => metrics = value)));
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        relation = Bind(Project(GeneratorOp(op, "values")), maxMemoryBytes: 1, source: source,
            completed: value => metrics = value);
        Assert.Throws<StateLimitException>(() => Read(relation));
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void MixedWindowsDoNotRepeatUnusedLargeInputPayloads()
    {
        var schema = new Schema([new Field("values", Numbers, false), new Field("unused", StringType.Default, false)], null);
        object?[][] rows = [[new object?[] { 5, 3 }, new string('x', 128 << 10)]];
        var window = new JsonObject { ["window"] = new JsonObject { ["fn"] = "row_number", ["partition"] = new JsonArray(),
            ["order"] = new JsonArray(new JsonObject { ["column"] = "item" }) } };
        EqualRows(new object?[][] { [3, 1], [5, 2] }, Read(Bind(Project(Generator("values", false, "item"), Named("n", window)),
            maxMemoryBytes: 16 << 10, source: WriteInput(schema, rows))));
    }

    [Theory]
    [InlineData("lag")]
    [InlineData("sum")]
    public void MixedValueWindowsResolveGeneratedPartitionOrderAndValueNames(string function)
    {
        var spec = new JsonObject { ["fn"] = function, ["column"] = "item", ["partition"] = new JsonArray("id"),
            ["order"] = new JsonArray(new JsonObject { ["column"] = "position" }) };
        if (function == "sum") spec["frame"] = new JsonObject { ["unit"] = "rows", ["start"] = long.MinValue, ["end"] = 0 };
        var plan = Project(Named("id", Col("id")), GeneratorOp("posexplode", "numbers", "position", "item"),
            Named("w", new JsonObject { ["window"] = spec }));
        object?[][] expected = function == "lag"
            ? [[2, 0, 3, null], [2, 1, null, 3], [2, 2, 5, null], [3, 0, 7, null], [4, 0, 8, null], [4, 1, 9, 8]]
            : [[2, 0, 3, 3], [2, 1, null, 3], [2, 2, 5, 8], [3, 0, 7, 7], [4, 0, 8, 8], [4, 1, 9, 17]];
        EqualRows(expected, Read(Bind(plan)));
    }

    public void Dispose() => Directory.Delete(root, true);
}
