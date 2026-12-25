using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;
using Xunit.Abstractions;

namespace QEngine.Tests;

public sealed class ColumnProjectionTests(ITestOutputHelper output)
{
    private static Relation Project(Relation input, params (string Name, string Source)[] columns) =>
        QueryEngine.Project(input, JsonSerializer.SerializeToElement(columns.Select(column =>
            new { name = column.Name, expr = new { col = column.Source } })));

    private static Relation Rename(Relation input, int depth)
    {
        for (int stage = 0; stage < depth; stage++)
            input = Project(input, input.Schema.FieldsList.Select((field, index) => ($"c{stage}_{index}", field.Name)).ToArray());
        return input;
    }

    [Fact]
    public void RenamesRetainDuplicateNestedSlicesAfterEnumeratorDisposal()
    {
        var item = new StructType([new Field("text", StringType.Default, true), new Field("value", Int32Type.Default, false)]);
        var items = new ListType(new Field("element", item, true));
        var lookup = new MapType(new Field("key", StringType.Default, false), new Field("value", items, true));
        var metadata = new Dictionary<string, string> { ["origin"] = "synthetic" };
        var schema = new Schema([new Field("id", Int64Type.Default, false, metadata),
            new Field("items", items, true), new Field("lookup", lookup, true),
            new Field("raw", BinaryType.Default, true), new Field("nil", NullType.Default, false)], null);
        object?[] nested = [new object?[] { "界𝄞", 7 }, null];
        object?[][] rows = [[-1L, null, null, null, null], [10L, nested,
            new object?[] { new object?[] { "β", nested } }, new byte[] { 0, 255 }, null],
            [20L, System.Array.Empty<object?>(), null, null, null], [-2L, null, null, null, null]];
        var source = new Relation(schema, Read);
        var relation = Rename(Project(source, ("first", "items"), ("id", "id"), ("second", "items"),
            ("map", "lookup"), ("bytes", "raw"), ("nil", "nil")), 32);
        Assert.Equal(metadata, relation.Schema[1].Metadata);
        Assert.False(relation.Schema[1].IsNullable);
        Assert.True(relation.Schema[5].IsNullable);
        RecordBatch batch;
        using (var reader = relation.Read(default).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            batch = reader.Current;
        }
        using (batch)
        {
            Assert.Equal(10L, ((Int64Array)batch.Column(1)).GetValue(0));
            Assert.Equal(20L, ((Int64Array)batch.Column(1)).GetValue(1));
            Assert.NotSame(batch.Column(0), batch.Column(2));
            Assert.Equal(JsonSerializer.Serialize(nested), JsonSerializer.Serialize(StructColumns.ReadPayload(batch.Column(0), 0)));
            Assert.Equal(JsonSerializer.Serialize(nested), JsonSerializer.Serialize(StructColumns.ReadPayload(batch.Column(2), 0)));
            Assert.Equal(JsonSerializer.Serialize(rows[1][2]), JsonSerializer.Serialize(StructColumns.ReadPayload(batch.Column(3), 0)));
            Assert.Equal(new byte[] { 0, 255 }, ((BinaryArray)batch.Column(4)).GetBytes(0).ToArray());
            Assert.True(batch.Column(4).IsNull(1));
            Assert.True(batch.Column(5).IsNull(0));
        }
        // Replaying the same binding must allocate and own a fresh source batch.
        foreach (var replay in relation.Read(default)) using (replay) Assert.Equal(2, replay.Length);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            using var owner = new BatchOwner(BatchViews.Build(schema, rows.Length,
                column => ArrowValues.Build(schema[column].DataType, rows.Select(row => row[column]))));
            yield return owner.Slice(1, 2);
        }
    }

    [Fact]
    public void BindingRetainsValidationOrderAndNullability()
    {
        var schema = new Schema([new Field("value", Int64Type.Default, false), new Field("nil", NullType.Default, false)], null);
        var input = new Relation(schema, _ => []);
        Assert.Same(input, Project(input, ("value", "value"), ("nil", "nil")));
        var renamed = Project(input, ("other", "nil"));
        Assert.True(renamed.Schema[0].IsNullable);
        Assert.Contains("Unknown column 'missing'", Assert.Throws<ArgumentException>(() =>
            Project(input, ("same", "value"), ("same", "missing"))).Message);
        Assert.Contains("Duplicate column 'same'", Assert.Throws<ArgumentException>(() =>
            Project(input, ("same", "value"), ("same", "nil"))).Message);
        Assert.Contains("Unknown column 'nil'", Assert.Throws<ArgumentException>(() => Project(renamed, ("bad", "nil"))).Message);
        var ambiguous = JsonSerializer.SerializeToElement(new[] { new { name = "bad", expr = new { col = "value", lit = 1 } } });
        Assert.Contains("exactly one", Assert.Throws<ArgumentException>(() => QueryEngine.Project(input, ambiguous)).Message);
        var ignored = JsonSerializer.SerializeToElement(new[] { new { name = "kept", expr = new { col = "value", ignored = true } } });
        Assert.Equal("kept", QueryEngine.Project(input, ignored).Schema[0].Name);
    }

    [Fact]
    public void RenamesDoNotBypassComputedExpressionsOrChangeTheirThrowOrder()
    {
        var schema = new Schema([new Field("value", Int64Type.Default, false)], null);
        var source = new Relation(schema, _ => Batches());
        var overflow = new { op = "add", left = new { col = "value" }, right = new { lit = 1L } };
        var badCast = new { op = "cast", arg = new { lit = "bad" }, type = "long" };
        var columns = JsonSerializer.SerializeToElement(new object[] { new { name = "value", expr = new { col = "value" } },
            new { name = "overflow", expr = overflow }, new { name = "cast", expr = badCast } });
        var relation = Rename(Project(QueryEngine.Project(source, columns), ("kept", "value")), 16);
        Assert.Throws<OverflowException>(() => relation.Read(default).ToList());

        IEnumerable<RecordBatch> Batches()
        {
            yield return new RecordBatch(schema, [new Int64Array.Builder().Append(long.MaxValue).Build()], 1);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ProfilingAndCancellationKeepEveryLogicalAliasStage(bool profiled)
    {
        string path = Path.GetTempFileName();
        try
        {
            var schema = new Schema([new Field("value", Int64Type.Default, false)], null);
            using (var writer = new ArrowStreamWriter(File.Create(path), schema))
            using (var batch = new RecordBatch(schema, [new Int64Array.Builder().AppendRange([10, 20, 30, 40]).Build()], 4))
            {
                writer.WriteStart(); writer.WriteRecordBatch(batch); writer.WriteEnd();
            }
            JsonNode plan = new JsonObject { ["op"] = "scan", ["name"] = "t" };
            string name = "value";
            for (int stage = 0; stage < 8; stage++)
            {
                string next = $"alias{stage}";
                plan = new JsonObject { ["op"] = "project", ["input"] = plan,
                    ["columns"] = new JsonArray(new JsonObject { ["name"] = next,
                        ["expr"] = new JsonObject { ["col"] = name } }) };
                name = next;
            }
            var reports = new List<QueryMetrics>();
            var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), new Dictionary<string, string> { ["t"] = path },
                new EngineOptions(BatchSize: 2) { ProfileOperators = profiled }, reports.Add);
            using var cancel = new CancellationTokenSource();
            RecordBatch first;
            using (var reader = relation.Read(cancel.Token).GetEnumerator())
            {
                Assert.True(reader.MoveNext());
                first = reader.Current;
                cancel.Cancel();
                Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
            }
            using (first) Assert.Equal(10L, ((Int64Array)first.Column(0)).GetValue(0));
            foreach (var batch in relation.Read(default)) using (batch) Assert.Equal(2, batch.Length);
            Assert.Equal(2, reports.Count);
            for (int run = 0; run < reports.Count; run++)
            {
                var metrics = reports[run];
                Assert.Equal(1, metrics.ArrowBatchesRead);
                Assert.Equal(0, metrics.CurrentMemoryBytes);
                if (!profiled) Assert.Empty(metrics.Operators);
                else
                {
                    Assert.Equal(Enumerable.Range(0, 9), metrics.Operators.Select(op => op.Id));
                    Assert.Equal(Enumerable.Range(0, 9), metrics.Operators.Select(op => op.Depth));
                    Assert.All(metrics.Operators, op => Assert.Equal(run == 0 ? 2L : 4L, op.Rows));
                    Assert.Equal(Enumerable.Repeat("project", 8).Append("scan"), metrics.Operators.Select(op => op.Name));
                }
            }
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public void ComposedRangesKeepSourceOrdinalsEstimatesAndUniqueKeyRules()
    {
        var schema = new Schema([new Field("a", Int64Type.Default, false), new Field("b", Int64Type.Default, false)], null);
        int requested = -1;
        var estimate = new RelationEstimate(1, 123, true, "synthetic");
        var source = new Relation(schema, _ => Read())
        {
            UniqueKey = 0,
            Estimate = _ => estimate,
            KeyRanges = (column, _) => { requested = column; return [new Relation(schema, _ => Read())]; }
        };
        var first = Project(source, ("x", "b"), ("y", "a"), ("z", "a"));
        var relation = Rename(Project(first, ("one", "z"), ("two", "x")), 8);
        // The original unique-key alias y was dropped; z must not introduce a
        // new proof merely because composition sees the same source ordinal.
        Assert.Null(relation.UniqueKey);
        Assert.Same(estimate, relation.Estimate!(default));
        foreach (var range in relation.KeyRanges!(1, default))
            foreach (var batch in range.Read(default))
                using (batch)
                {
                    Assert.Equal(10L, ((Int64Array)batch.Column(0)).GetValue(0));
                    Assert.Equal(20L, ((Int64Array)batch.Column(1)).GetValue(0));
                }
        Assert.Equal(1, requested);

        IEnumerable<RecordBatch> Read()
        {
            yield return new RecordBatch(schema, [new Int64Array.Builder().Append(10).Build(),
                new Int64Array.Builder().Append(20).Build()], 1);
        }
    }

    [Fact]
    public void ReplayAllocationsStayBoundedAcrossDeepAliasChains()
    {
        var schema = new Schema([new Field("value", Int64Type.Default, false)], null);
        var source = new Relation(schema, _ => Read());
        var shallow = Rename(source, 1);
        var deep = Rename(source, 64);
        Measure(shallow);
        Measure(deep);
        var shortRun = Measure(shallow);
        var longRun = Measure(deep);
        output.WriteLine($"64 batches, 1 alias: {shortRun.Bytes:N0} bytes, {shortRun.Milliseconds:F3} ms; 64 aliases: {longRun.Bytes:N0} bytes, {longRun.Milliseconds:F3} ms");
        Assert.InRange(longRun.Bytes, 0, shortRun.Bytes + 4096);

        (long Bytes, double Milliseconds) Measure(Relation relation)
        {
            long start = Stopwatch.GetTimestamp(), before = GC.GetAllocatedBytesForCurrentThread();
            long sum = 0;
            foreach (var batch in relation.Read(default)) using (batch) sum += ((Int64Array)batch.Column(0)).GetValue(0)!.Value;
            long bytes = GC.GetAllocatedBytesForCurrentThread() - before;
            Assert.Equal(64L * 7, sum);
            return (bytes, Stopwatch.GetElapsedTime(start).TotalMilliseconds);
        }
        IEnumerable<RecordBatch> Read()
        {
            for (int i = 0; i < 64; i++)
                yield return new RecordBatch(schema, [new Int64Array.Builder().Append(7).Build()], 1);
        }
    }
}
