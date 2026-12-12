using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetEstimateTests : IDisposable
{
    private readonly string directory = Directory.CreateTempSubdirectory("qengine-parquet-estimates-").FullName;
    private string Left => Path.Combine(directory, "left.parquet");
    private string Right => Path.Combine(directory, "right.parquet");

    [Fact]
    public void ExplainingProjectedFilterUsesPhysicalLeafStatsAndNoDataPages()
    {
        const int payloadLength = 4096;
        const int rows = 6;
        const int groupSize = 3;
        var nestedFields = new[] { new Field("a", Int32Type.Default, false), new Field("b", Int32Type.Default, false) };
        var nestedType = new StructType(nestedFields);
        var schema = new Schema([
            new Field("nested", nestedType, false),
            new Field("left_key", Int32Type.Default, false),
            new Field("payload", StringType.Default, false)], null);
        using (var writer = new FileWriter(Left, schema))
        using (var batch = new RecordBatch(schema, [
            new StructArray(nestedType, rows, [Numbers(rows), Numbers(rows)], ArrowBuffer.Empty),
            Numbers(rows),
            new StringArray.Builder().AppendRange(Enumerable.Repeat(new string('x', payloadLength), rows)).Build()], rows))
            writer.WriteRecordBatch(batch, groupSize);
        WriteKeys(Right, rows);

        var relation = Bind("""
            {"op":"project","columns":[{"name":"id","expr":{"col":"left_key"}},{"name":"payload","expr":{"col":"payload"}}],
             "input":{"op":"filter","predicate":{"op":"gt","left":{"col":"left_key"},"right":{"lit":3}},
                      "input":{"op":"parquet","name":"left"}}}
            """);
        var estimate = Assert.IsType<JoinCost>(Assert.Single(relation.ExplainJoins()).Left);
        Assert.Equal(groupSize, estimate.Rows);
        Assert.False(estimate.ExactRows);
        Assert.Equal("parquet-footer", estimate.Source);
        Assert.Equal(groupSize * (sizeof(int) + payloadLength) + (groupSize + 1) * sizeof(int), estimate.InputBytes);

        var keys = new List<int>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                    keys.Add(((Int32Array)batch.Column(0)).GetValue(i)!.Value);
        Assert.Equal(new[] { 4, 5 }, keys);

        // Leave the magic bytes and footer intact and overwrite every data page.
        byte[] contents = File.ReadAllBytes(Left);
        int footerLength = BinaryPrimitives.ReadInt32LittleEndian(contents.AsSpan(contents.Length - 8, 4));
        contents.AsSpan(4, contents.Length - footerLength - 12).Clear();
        File.WriteAllBytes(Left, contents);
        Assert.Equal(estimate, Assert.Single(relation.ExplainJoins()).Left);
    }

    [Fact]
    public void ReplanningChecksTheCurrentFooterAgainstTheBoundSchema()
    {
        WriteKeys(Left, 3);
        WriteKeys(Right, 8);
        var relation = Bind("""{"op":"parquet","name":"left"}""");
        var first = Assert.IsType<JoinCost>(Assert.Single(relation.ExplainJoins()).Left);
        Assert.Equal(3, first.Rows);
        Assert.Equal(3 * sizeof(int), first.InputBytes);
        Assert.True(first.ExactRows);

        ReplaceLeft(11);
        var second = Assert.IsType<JoinCost>(Assert.Single(relation.ExplainJoins()).Left);
        Assert.Equal(11, second.Rows);
        Assert.Equal(11 * sizeof(int), second.InputBytes);

        ReplaceLeft(4, wideKeys: true);
        Assert.Null(Assert.Single(relation.ExplainJoins()).Left);
        using var canceled = new CancellationTokenSource();
        canceled.Cancel();
        Assert.Throws<OperationCanceledException>(() => relation.ExplainJoins(canceled.Token));
    }

    [Fact]
    public void LegacyStringChunksProvideAnEstimatedWidth()
    {
        const int rows = 5;
        string?[] values = ["short", null, "longer", null, "text"];
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("text", StringType.Default, true)], null);
        using var builder = new WriterPropertiesBuilder();
        using var properties = builder.SetSizeStatisticsLevel(SizeStatisticsLevel.None).Build();
        using (var writer = new FileWriter(Left, schema, properties))
        using (var batch = new RecordBatch(schema, [Numbers(rows),
            new StringArray.Builder().AppendRange(values).Build()], rows))
            writer.WriteRecordBatch(batch, rows);
        WriteKeys(Right, rows);

        var relation = Bind("""{"op":"parquet","name":"left"}""");
        var estimate = Assert.IsType<JoinCost>(Assert.Single(relation.ExplainJoins()).Left);
        Assert.True(estimate.ExactRows);
        Assert.Equal(rows, estimate.Rows);
        int bytes = rows * sizeof(int) + (rows + 1) * sizeof(int) + 1 + values.Sum(value => value?.Length ?? 0);
        Assert.True(estimate.InputBytes >= bytes);
    }

    private Relation Bind(string left)
    {
        using var plan = JsonDocument.Parse($$"""
            {"op":"join","how":"inner","keys":["id"],"left":{{left}},"right":{"op":"parquet","name":"right"} }
            """);
        return QueryEngine.Bind(plan.RootElement.Clone(), new Dictionary<string, string> { ["left"] = Left, ["right"] = Right },
            new EngineOptions(BatchSize: 8));
    }

    [Fact]
    public void BoundChainRefreshesCostsAndDoesNotShareExecutionCounts()
    {
        string fact = Path.Combine(directory, "fact.parquet");
        WriteKeys(fact, 8);
        WriteKeys(Left, 70);
        WriteKeys(Right, 4);
        var observed = new List<QueryMetrics>();
        var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(new
        {
            op = "join", how = "inner", keys = new[] { "id" },
            left = new
            {
                op = "join", how = "inner", keys = new[] { "id" },
                left = new { op = "parquet", name = "fact" },
                right = new { op = "parquet", name = "first" }
            },
            right = new { op = "parquet", name = "second" }
        }), new Dictionary<string, string> { ["fact"] = fact, ["first"] = Left, ["second"] = Right },
            new EngineOptions(BatchSize: 2), observed.Add);

        var initial = Assert.Single(query.ExplainJoinPlan().Orders);
        Assert.Equal([2, 1], initial.Steps.Select(step => step.Input));
        Assert.Equal(4, Count());
        ReplaceLeft(1);
        Assert.Equal(1, Count());
        var after = Assert.Single(query.ExplainJoinPlan().Orders);
        Assert.Equal([1, 2], after.Steps.Select(step => step.Input));
        Assert.All(initial.Steps.Concat(after.Steps), step => Assert.Null(step.OutputRows));
        Assert.Equal(4L, Assert.Single(observed[0].JoinOrders).Steps[1].OutputRows);
        Assert.Equal(1L, Assert.Single(observed[1].JoinOrders).Steps[1].OutputRows);
        Assert.All(observed, m => Assert.Equal(0, m.CurrentMemoryBytes));
        using var stop = new CancellationTokenSource();
        stop.Cancel();
        Assert.Throws<OperationCanceledException>(() => query.ExplainJoinPlan(stop.Token));

        int Count()
        {
            int count = 0;
            foreach (var batch in query.Read(default))
                using (batch) count += batch.Length;
            return count;
        }
    }

    private void ReplaceLeft(int rows, bool wideKeys = false)
    {
        string replacement = Path.Combine(directory, "replacement.parquet");
        WriteKeys(replacement, rows, wideKeys);
        File.Move(replacement, Left, overwrite: true);
    }

    private static void WriteKeys(string path, int rows, bool wideKeys = false)
    {
        IArrowType type = wideKeys ? Int64Type.Default : Int32Type.Default;
        var schema = new Schema([new Field("id", type, false)], null);
        using var writer = new FileWriter(path, schema);
        using var batch = new RecordBatch(schema, [wideKeys
            ? new Int64Array.Builder().AppendRange(Enumerable.Range(0, rows).Select(i => (long)i)).Build()
            : Numbers(rows)], rows);
        writer.WriteRecordBatch(batch, 3);
    }

    private static Int32Array Numbers(int rows) => new Int32Array.Builder().AppendRange(Enumerable.Range(0, rows)).Build();

    public void Dispose() => Directory.Delete(directory, recursive: true);
}
