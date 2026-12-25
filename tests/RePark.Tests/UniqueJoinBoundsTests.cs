using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class UniqueJoinBoundsTests : IDisposable
{
    private readonly string directory = Directory.CreateTempSubdirectory("qengine-unique-join-bounds-").FullName;

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void GroupedFilteredAliasesBoundUnknownInputsWithoutInventingCosts(bool spill, bool enabled)
    {
        var fact = Write("fact", "id", [1, 1, 2, null, 3, 99]);
        var first = Write("first", "raw", [1, 1, 2, null, null, -1]);
        var second = Write("second", "raw", [1, 2, 2, null]);
        object Group(object input) => new
        {
            op = "filter", predicate = new { op = "gt", left = new { col = "id" }, right = new { lit = 0 } },
            input = new
            {
                op = "project", columns = new[] { new { name = "id", expr = new { col = "raw" } } },
                input = new { op = "aggregate", keys = new[] { "raw" }, metrics = System.Array.Empty<object>(), input }
            }
        };
        var options = new EngineOptions(BatchSize: 2, SpillDirectory: spill ? Path.Combine(directory, "spill") : null)
            { UniqueJoinBounds = enabled };
        QueryMetrics? metrics = null;
        var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(Join(Join(fact, Group(first), "id"), Group(second), "id")),
            Sources, options, m => metrics = m);
        var explanation = query.ExplainJoinPlan();
        var order = Assert.Single(explanation.Orders);
        Assert.Equal("unknown-input", order.Reason);
        Assert.Equal([1, 2], order.Steps.Select(step => step.Input));
        Assert.All(order.Steps, step => Assert.Equal(enabled ? 6L : null, step.OutputRowsUpperBound));
        Assert.All(explanation.Decisions, decision =>
        {
            Assert.Null(decision.Right);
            Assert.Equal(spill ? "unique-key" : "unknown-input", decision.Reason);
        });
        Assert.Null(explanation.Decisions[1].Left);
        Assert.Equal(3, Count(query));
        Assert.Equal(3L, Assert.Single(metrics!.JoinOrders).Steps[^1].OutputRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void UnknownUniqueLeftBoundsKnownRight(bool spill)
    {
        var order = Explain(new EngineOptions(SpillDirectory: spill ? directory : null), ["id", "id"],
            Metadata(null, 0, "id"), Metadata(7, null, "id"), Metadata(3, 0, "id")).Orders.Single();
        Assert.Equal("unknown-input", order.Reason);
        Assert.Equal([1, 2], order.Steps.Select(step => step.Input));
        Assert.Equal([7L, 7L], order.Steps.Select(step => step.OutputRowsUpperBound!.Value));
        Assert.Null(order.Steps[0].OutputRows);
    }

    [Fact]
    public void BothUniqueInputsTakeTheSmallerBoundAndNeverClaimExactRows()
    {
        var explanation = Explain(new EngineOptions { ReorderJoins = false }, ["id", "id"],
            Metadata(40, 0, "id"), Metadata(3, 0, "id"), Metadata(7, 0, "id"));
        Assert.Equal([3L, 3L], explanation.Orders.Single().Steps.Select(step => step.OutputRowsUpperBound!.Value));
        var prefix = Assert.IsType<JoinCost>(explanation.Decisions[1].Left);
        Assert.Equal(3, prefix.Rows);
        Assert.False(prefix.ExactRows);
        Assert.Equal(80, prefix.InputBytes); // Both sides' known widths remain available.
    }

    [Fact]
    public void UniqueProofMustBeIncludedInEqualityAndCannotSurviveRepeatedUnprovenKeys()
    {
        var options = new EngineOptions { ReorderJoins = false };
        var order = Explain(options, ["k", "id"], Metadata(5, 0, "id", "k"),
            Metadata(6, 1, "k", "right_id"), Metadata(2, null, "id")).Orders.Single();
        Assert.Equal([30L, 60L], order.Steps.Select(step => step.OutputRowsUpperBound!.Value));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RepeatedUnprovenInputsClearGroupedUniquenessBeforeNextJoin(bool spill)
    {
        var fact = Write("fact", "id", [1, 1, 2, null, null]);
        var first = Write("first", "id", [1, 1, 2, null]);
        var second = Write("second", "id", [1, 1, null]);
        object grouped = new { op = "aggregate", keys = new[] { "id" }, metrics = System.Array.Empty<object>(), input = fact };
        var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(Join(Join(grouped, first, "id"), second, "id")),
            Sources, new EngineOptions(BatchSize: 2, SpillDirectory: spill ? Path.Combine(directory, "spill") : null));
        var order = Assert.Single(query.ExplainJoinPlan().Orders);
        Assert.Equal([4L, 12L], order.Steps.Select(step => step.OutputRowsUpperBound!.Value));
        Assert.Equal(4, Count(query));
    }

    [Fact]
    public void UniquePayloadSurvivesOnlyWhenOppositeEqualityPreventsMultiplication()
    {
        var options = new EngineOptions { ReorderJoins = false };
        var left = Explain(options, ["k", "id"], Metadata(5, 0, "id", "k"),
            Metadata(6, 0, "k"), Metadata(2, null, "id")).Orders.Single();
        Assert.Equal([5L, 2L], left.Steps.Select(step => step.OutputRowsUpperBound!.Value));
        var right = Explain(options, ["k", "id"], Metadata(5, 0, "k"),
            Metadata(6, 1, "k", "id"), Metadata(2, null, "id")).Orders.Single();
        Assert.Equal([6L, 2L], right.Steps.Select(step => step.OutputRowsUpperBound!.Value));
    }

    [Fact]
    public void CartesianOverflowStaysUnknownButProvenMultiplicityAvoidsOverflow()
    {
        var options = new EngineOptions { ReorderJoins = false };
        var unproven = Explain(options, ["id", "id"], Metadata(long.MaxValue, null, "id"),
            Metadata(2, null, "id"), Metadata(1, null, "id"));
        Assert.All(unproven.Orders.Single().Steps, step => Assert.Null(step.OutputRowsUpperBound));
        var unique = Explain(options, ["id", "id"], Metadata(long.MaxValue, 0, "id"),
            Metadata(long.MaxValue, 0, "id"), Metadata(2, 0, "id"));
        Assert.Equal([long.MaxValue, 2L], unique.Orders.Single().Steps.Select(step => step.OutputRowsUpperBound!.Value));
        Assert.False(Assert.IsType<JoinCost>(unique.Decisions[1].Left).ExactRows);
        var control = Explain(options with { UniqueJoinBounds = false }, ["id", "id"], Metadata(long.MaxValue, 0, "id"),
            Metadata(long.MaxValue, 0, "id"), Metadata(2, 0, "id"));
        Assert.All(control.Orders.Single().Steps, step => Assert.Null(step.OutputRowsUpperBound));
    }

    [Fact]
    public void ByteBoundsSaturateWithoutOverflowingProvenRowBounds()
    {
        var huge = new RelationEstimate(long.MaxValue, long.MaxValue, true, "test-metadata");
        var left = Metadata(long.MaxValue, 0, "id") with { Estimate = _ => huge };
        var right = Metadata(long.MaxValue, 0, "id") with { Estimate = _ => huge };
        var explanation = Explain(new EngineOptions { ReorderJoins = false }, ["id", "id"],
            left, right, Metadata(2, 0, "id"));
        Assert.Equal([long.MaxValue, 2L], explanation.Orders.Single().Steps.Select(step => step.OutputRowsUpperBound!.Value));
        var prefix = Assert.IsType<JoinCost>(explanation.Decisions[1].Left);
        Assert.Equal(long.MaxValue, prefix.InputBytes);
        Assert.Equal(long.MaxValue, prefix.BuildBytes);
    }

    [Fact]
    public void UnknownUniqueSuffixDoesNotMoveAcrossTheCostedPrefix()
    {
        var explanation = Explain(new EngineOptions(SpillDirectory: directory), ["id", "id", "id"],
            Metadata(80, null, "id"), Metadata(400, null, "id"), Metadata(2, null, "id"), Metadata(null, 0, "id"));
        var order = Assert.Single(explanation.Orders);
        Assert.Equal("costed-prefix", order.Reason);
        Assert.Equal([2, 1, 3], order.Steps.Select(step => step.Input));
        Assert.Equal([160L, 64000L, 64000L], order.Steps.Select(step => step.OutputRowsUpperBound!.Value));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EmptyBoundsBeatUnknownInputsAndZeroPredictionsNeverDivide(bool enabled)
    {
        var options = new EngineOptions { ReorderJoins = false, UniqueJoinBounds = enabled };
        var empty = Explain(options, ["id", "id"], Metadata(null, 0, "id"), Metadata(0, null, "id"), Metadata(null, null, "id"));
        Assert.All(empty.Orders.Single().Steps, step => Assert.Equal(0L, step.OutputRowsUpperBound));
        var predicted = Metadata(12, null, "id") with
        {
            Estimate = _ => new RelationEstimate(12, 40, false, "test-metadata") { PredictedRows = 0 }
        };
        var nonempty = Explain(options, ["id", "id"], predicted, Metadata(3, null, "id"), Metadata(2, null, "id"));
        Assert.Equal([36L, 72L], nonempty.Orders.Single().Steps.Select(step => step.OutputRowsUpperBound!.Value));
    }

    [Fact]
    public void OptOutRetainsCartesianBoundsAndEstablishedCostChoices()
    {
        var options = new EngineOptions { ReorderJoins = false };
        var sources = new[] { Metadata(3, null, "id"), Metadata(80, null, "id"), Metadata(9, null, "id") };
        var enabled = Explain(options, ["id", "id"], sources);
        var disabled = Explain(options with { UniqueJoinBounds = false }, ["id", "id"], sources);
        Assert.Equal(enabled.Decisions.Select(decision => (decision.BuildSide, decision.Reason, decision.Left, decision.Right)),
            disabled.Decisions.Select(decision => (decision.BuildSide, decision.Reason, decision.Left, decision.Right)));
        Assert.Equal([240L, 2160L], enabled.Orders.Single().Steps.Select(step => step.OutputRowsUpperBound!.Value));
    }

    private Dictionary<string, string> Sources { get; } = [];

    private object Write(string name, string column, int?[] values)
    {
        string path = Path.Combine(directory, name + ".arrows");
        var schema = new Schema([new Field(column, Int32Type.Default, true)], null);
        var numbers = new Int32Array.Builder();
        foreach (int? value in values)
            if (value.HasValue) numbers.Append(value.Value);
            else numbers.AppendNull();
        using (var stream = File.Create(path))
        using (var writer = new ArrowStreamWriter(stream, schema))
        using (var batch = new RecordBatch(schema, [numbers.Build()], values.Length))
        {
            writer.WriteStart();
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        Sources.Add(name, path);
        return new { op = "scan", name, stagedRows = values.Length, stagedBytes = new FileInfo(path).Length };
    }

    private static object Join(object left, object right, string key) => new { op = "join", how = "inner", keys = new[] { key }, left, right };

    // Synthetic metadata covers unrepresentable cardinalities without reading
    // or allocating impossible inputs. All ordinary execution uses real groups.
    private static Relation Metadata(long? rows, int? unique, params string[] columns)
    {
        return new Relation(new Schema(columns.Select(name => new Field(name, Int32Type.Default, true)), null),
            _ => throw new InvalidOperationException("Explain must not read source data."))
        {
            UniqueKey = unique,
            Estimate = rows is long count ? _ => new RelationEstimate(count, 40, true, "test-metadata") : null
        };
    }

    private static JoinExplanation Explain(EngineOptions options, string[] keys, params Relation[] sources)
    {
        object node = new { op = "scan", name = "0" };
        for (int i = 1; i < sources.Length; i++) node = Join(node, new { op = "scan", name = i.ToString() }, keys[i - 1]);
        var explanations = new List<Func<CancellationToken, JoinExplanation>>();
        Func<JsonElement, Relation> bind = source => sources[int.Parse(source.GetProperty("name").GetString()!)];
        var result = JoinSequence.TryBind(JsonSerializer.SerializeToElement(node), bind, options, explanations);
        Assert.NotNull(result);
        return Assert.Single(explanations)(default);
    }

    private static int Count(Relation relation)
    {
        int count = 0;
        foreach (var batch in relation.Read(default)) using (batch) count += batch.Length;
        return count;
    }

    public void Dispose() => Directory.Delete(directory, recursive: true);
}
