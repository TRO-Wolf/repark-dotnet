using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;
using Xunit.Abstractions;

namespace QEngine.Tests;

public sealed class InlineOptimizationTests(ITestOutputHelper output) : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-inline-opt-").FullName;
    private static readonly ListType Numbers = new(new Field("element", Int32Type.Default, true));
    private static readonly StructType Item = new([new Field("n", Int32Type.Default, false),
        new Field("text", StringType.Default, true), new Field("numbers", Numbers, true)]);
    private static readonly ListType Items = new(new Field("element", Item, true));

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ContiguousInlineBorrowsPayloadAndRetainsSourceAfterEarlyReaderDisposal(bool computed)
    {
        IArrowType type = computed ? new MapType(new Field("key", StringType.Default, false),
            new Field("value", Item, true)) : Items;
        object?[] entries = Enumerable.Range(0, 12).Select(i => (object?)new object?[]
            { i, new string((char)('a' + i), 4096), new object?[] { i, null, i + 1 } }).ToArray();
        object?[] values = computed ? entries.Select((entry, i) => (object?)new object?[] { i.ToString(), entry }).ToArray() : entries;
        var relation = Bind(type, [values], outer: false, computed: computed, batchSize: 4);
        RecordBatch result;
        using (var reader = relation.Read(default).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            result = reader.Current;
        }
        var evaluated = Assert.IsAssignableFrom<ISourceView>(result).Source;
        Assert.NotNull(evaluated);
        using (result)
        {
            if (computed) Assert.IsNotAssignableFrom<ISourceView>(evaluated);
            else Assert.NotNull(Assert.IsAssignableFrom<ISourceView>(evaluated).Source);
            var list = Assert.IsAssignableFrom<ListArray>(evaluated.Column(0));
            var source = Assert.IsType<StructArray>(list.Values);
            var text = Assert.IsType<StringArray>(result.Column(1));
            Assert.Equal(((StringArray)source.Fields[1]).ValueBuffer.Memory, text.ValueBuffer.Memory);
            Assert.Equal(new string('a', 4096), text.GetString(0));
            Assert.Equal(new string('d', 4096), text.GetString(3));
            Assert.Equal(new object?[] { 3, null, 4 }, StructColumns.ReadPayload(result.Column(2), 3));
        }
        Assert.Null(Assert.IsAssignableFrom<ISourceView>(result).Source);
        if (!computed) Assert.Null(Assert.IsAssignableFrom<ISourceView>(evaluated).Source);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void InlineViewsRetainOnlyCollectionAcrossNeighborsAndCancellation(bool computed, bool cancel)
    {
        IArrowType type = computed ? new MapType(new Field("key", StringType.Default, false),
            new Field("value", Item, true)) : Items;
        object?[] entries = Enumerable.Range(0, 6).Select(i => (object?)new object?[]
            { i, "item" + i, new object?[] { i, null } }).ToArray();
        object?[] values = computed ? entries.Select((entry, i) => (object?)new object?[] { i.ToString(), entry }).ToArray() : entries;
        object?[] rows = [values[..3], values[3..]];
        using var cancellation = new CancellationTokenSource();
        RecordBatch first, second;
        using (var reader = Bind(type, rows, outer: false, computed, batchSize: 2, neighbors: true)
            .Read(cancellation.Token).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            first = reader.Current;
            Assert.True(reader.MoveNext());
            second = reader.Current;
            if (cancel)
            {
                cancellation.Cancel();
                Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
            }
            else while (reader.MoveNext()) reader.Current.Dispose();
        }
        using (first)
        using (second)
        {
            var evaluated = Assert.IsAssignableFrom<ISourceView>(first).Source!;
            Assert.Same(evaluated, Assert.IsAssignableFrom<ISourceView>(second).Source);
            Assert.Equal(1, evaluated.ColumnCount);
            Assert.IsAssignableFrom<ListArray>(evaluated.Column(0));
            if (computed) Assert.IsNotAssignableFrom<ISourceView>(evaluated);
            else Assert.Equal(2, Assert.IsAssignableFrom<ISourceView>(evaluated).Source!.ColumnCount);
            long retained = new RetainedSize.BatchTracker().Add(first);
            output.WriteLine($"Inline retained state: computed={computed}, canceled={cancel}, bytes={retained}; collection columns={evaluated.ColumnCount}.");
            // Two ordinary outputs own one repeated 8 KiB string per result row.
            // A computed collection must not additionally pin input padding or
            // either full-batch evaluated text transform (another 48 KiB).
            if (computed) Assert.InRange(retained, 32 * 1024, 40 * 1024);
            Assert.Equal(new string('P', 8192), ((StringArray)first.Column(0)).GetString(0));
            Assert.Equal(new string('p', 8192), ((StringArray)first.Column(4)).GetString(1));
            first.Dispose();
            first.Dispose();
            Assert.Equal("item2", ((StringArray)second.Column(2)).GetString(0));
            Assert.Equal("item3", ((StringArray)second.Column(2)).GetString(1));
            Assert.Equal(new object?[] { 3, null }, StructColumns.ReadPayload(second.Column(3), 1));
        }
        Assert.Null(Assert.IsAssignableFrom<ISourceView>(first).Source);
        Assert.Null(Assert.IsAssignableFrom<ISourceView>(second).Source);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void InlineHolesGatherMaskedNullsAndValidRunsRemainReadable(bool outer)
    {
        var relation = Bind(Items, [null, System.Array.Empty<object?>(), new object?[] { null,
            new object?[] { 7, "seven", new object?[] { 1, null } },
            new object?[] { 8, "eight", System.Array.Empty<object?>() },
            new object?[] { 9, "nine", null } }], outer, batchSize: 2);
        var batches = relation.Read(default).ToList();
        try
        {
            Assert.Equal(outer ? new int?[] { null, null, null, 7, 8, 9 } : new int?[] { null, 7, 8, 9 },
                batches.SelectMany(batch => Enumerable.Range(0, batch.Length)
                    .Select(row => ((Int32Array)batch.Column(0)).GetValue(row))));
            Assert.Contains(batches, batch => batch is ISourceView);
            Assert.Contains(batches, batch => batch is not ISourceView);
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    [Fact]
    public void NestedInlineViewsRetainOffsetsAcrossOutputBatches()
    {
        var nested = new StructType([new Field("label", StringType.Default, true)]);
        var map = new MapType(new Field("key", StringType.Default, false), new Field("value", Numbers, true));
        var item = new StructType([new Field("nested", nested, true), new Field("map", map, true)]);
        var items = new ListType(new Field("element", item, false));
        object?[] entries = Enumerable.Range(0, 7).Select(i => (object?)new object?[] {
            new object?[] { i.ToString() }, new object?[] { new object?[] { "k" + i, new object?[] { i, null } } } }).ToArray();
        var batches = Bind(items, [entries], outer: false, batchSize: 2).Read(default).ToList();
        try
        {
            int seen = 0;
            foreach (var batch in batches)
            {
                Assert.IsAssignableFrom<ISourceView>(batch);
                for (int row = 0; row < batch.Length; row++, seen++)
                {
                    Assert.Equal(new object?[] { seen.ToString() }, Assert.IsType<object?[]>(StructColumns.ReadPayload(batch.Column(0), row)));
                    var pair = Assert.IsType<object?[]>(Assert.Single(Assert.IsType<object?[]>(StructColumns.ReadPayload(batch.Column(1), row))));
                    Assert.Equal("k" + seen, pair[0]);
                    Assert.Equal(new object?[] { seen, null }, Assert.IsType<object?[]>(pair[1]));
                }
            }
            Assert.Equal(7, seen);
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    [Fact]
    public void SharedInlinePayloadAvoidsMaterializedGatherAllocation()
    {
        const int count = 1024;
        const int width = 1024;
        object?[] entries = Enumerable.Range(0, count).Select(i => (object?)new object?[] { i, new string('x', width), null }).ToArray();
        using var reader = Bind(Items, [entries], outer: false, batchSize: count).Read(default).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var result = reader.Current;
        var evaluated = Assert.IsAssignableFrom<ISourceView>(result).Source!;
        var source = ((StructArray)((ListArray)evaluated.Column(0)).Values).Fields[1];
        var indices = Enumerable.Range(0, result.Length).ToArray();
        // Warm both Arrow paths before counting their managed allocations.
        using (ArrowValues.Gather(source, indices, default)) { }
        using (ArrowArrayFactory.SliceShared(source, 0, indices.Length)) { }
        long before = GC.GetAllocatedBytesForCurrentThread();
        using (ArrowValues.Gather(source, indices, default)) { }
        long gather = GC.GetAllocatedBytesForCurrentThread() - before;
        before = GC.GetAllocatedBytesForCurrentThread();
        using (ArrowArrayFactory.SliceShared(source, 0, indices.Length)) { }
        long view = GC.GetAllocatedBytesForCurrentThread() - before;
        output.WriteLine($"Inline text selection: {result.Length} x {width} bytes; gather={gather} allocated bytes, shared view={view} allocated bytes.");
        Assert.Equal(((StringArray)source).ValueBuffer.Memory, ((StringArray)result.Column(1)).ValueBuffer.Memory);
        Assert.True(gather >= (long)result.Length * width);
        Assert.True(view < gather / 8);
    }

    private Relation Bind(IArrowType type, object?[] rows, bool outer, bool computed = false, int batchSize = 4, bool neighbors = false)
    {
        var schema = new Schema(neighbors ? [new Field("padding", StringType.Default, false), new Field("items", type, true)]
            : [new Field("items", type, true)], null);
        string path = Path.Combine(root, Guid.NewGuid() + ".arrows");
        using (var writer = new ArrowStreamWriter(File.Create(path), schema))
        using (var batch = BatchViews.Build(schema, rows.Length, i => neighbors && i == 0
            ? ArrowValues.Build(StringType.Default, Enumerable.Repeat<object?>(new string('p', 8192), rows.Length))
            : ArrowValues.Build(type, rows)))
        {
            writer.WriteStart(); writer.WriteRecordBatch(batch); writer.WriteEnd();
        }
        JsonObject argument = new() { ["col"] = "items" };
        if (computed) argument = new JsonObject { ["op"] = "map_values", ["arg"] = argument };
        var columns = new JsonArray(new JsonObject { ["name"] = "ignored", ["expr"] = new JsonObject {
            ["op"] = outer ? "inline_outer" : "inline", ["arg"] = argument } });
        if (neighbors)
        {
            columns.Insert(0, new JsonObject { ["name"] = "before", ["expr"] = new JsonObject {
                ["op"] = "upper", ["arg"] = new JsonObject { ["col"] = "padding" } } });
            columns.Add(new JsonObject { ["name"] = "after", ["expr"] = new JsonObject {
                ["op"] = "lower", ["arg"] = new JsonObject { ["col"] = "padding" } } });
        }
        var plan = new JsonObject { ["op"] = "project", ["input"] = new JsonObject { ["op"] = "scan", ["name"] = "t" },
            ["columns"] = columns };
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), new Dictionary<string, string> { ["t"] = path },
            new EngineOptions(BatchSize: batchSize));
    }

    public void Dispose() => Directory.Delete(root, true);
}
