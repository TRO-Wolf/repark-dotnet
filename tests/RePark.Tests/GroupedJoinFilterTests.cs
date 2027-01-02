using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class GroupedJoinFilterTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-grouped-join-");
    private EngineOptions Options => new(BatchSize: 8, MaxMemoryBytes: 8 << 20, SpillDirectory: root.FullName);
    private QueryMetrics? metrics;

    private Relation Bind(EngineOptions options, int?[] keys, bool overflow = false, bool filtered = true,
        List<Func<CancellationToken, JoinExplanation>>? explain = null, bool singleKey = false)
    {
        // The shared key is at three different ordinals. The footer covers
        // the unfiltered dimension, including rows absent from its output.
        var factSchema = new Schema([new Field("id", Int32Type.Default, false),
            new Field("supplier", Int64Type.Default, false), new Field("k", Int32Type.Default, true)], null);
        var fact = new Relation(factSchema, _ => [new RecordBatch(factSchema,
            [ArrowValues.Build(Int32Type.Default, Enumerable.Range(0, 16).Cast<object>()),
             ArrowValues.Build(Int64Type.Default, Enumerable.Repeat<object>(7L, 16)),
             ArrowValues.Build(Int32Type.Default, [1, 1, 2, 3, 4, null, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14])], 16)])
        {
            Estimate = _ => new RelationEstimate(16, 256, true, "parquet-footer")
        };
        var dimensionSchema = new Schema([new Field("k", Int32Type.Default, true)], null);
        var dimension = new Relation(dimensionSchema, _ => keys.Length == 0 ? [] :
            [new RecordBatch(dimensionSchema, [ArrowValues.Build(Int32Type.Default, keys.Cast<object?>())], keys.Length)])
        {
            Estimate = _ => new RelationEstimate(filtered ? 8 : keys.Length, 32, !filtered, "parquet-footer")
        };

        var type = new Decimal128Type(38, 2);
        var schema = new Schema([new Field("supplier", Int64Type.Default, false),
            new Field("k", Int32Type.Default, true), new Field("amount", type, true)], null);
        var shipments = new Relation(schema, _ =>
        {
            var amounts = new Decimal128Array.Builder(type);
            DecimalMath.Append(amounts, 10);
            DecimalMath.Append(amounts, 20);
            amounts.AppendNull();
            DecimalMath.Append(amounts, overflow ? Int128.Parse(new string('9', 38)) : 5);
            DecimalMath.Append(amounts, 1);
            DecimalMath.Append(amounts, 6);
            DecimalMath.Append(amounts, 7);
            return [new RecordBatch(schema, [
                ArrowValues.Build(Int64Type.Default, [7L, 7L, 7L, 7L, 7L, 8L, 7L]),
                ArrowValues.Build(Int32Type.Default, [1, 1, 2, 3, 3, 1, null]), amounts.Build()], 7)];
        });
        var sum = new { fn = "sum", column = "amount", name = "total" };
        var plan = JsonSerializer.SerializeToElement(new
        {
            op = "join", how = "inner", keys = singleKey ? ["k"] : new[] { "k", "supplier" },
            left = new
            {
                op = "join", how = "inner", keys = new[] { "k" },
                left = new { op = "fact" }, right = new { op = "dimension" }
            },
            right = new
            {
                op = "aggregate", keys = singleKey ? ["k"] : new[] { "supplier", "k" },
                metrics = singleKey
                    ? [sum, new { fn = "count", column = "amount", name = "n" }]
                    : new[] { sum }
            }
        });
        return JoinSequence.TryBind(plan, node => node.GetProperty("op").GetString() switch
        {
            "fact" => fact,
            "dimension" => dimension,
            _ => RelationalOps.Aggregate(node, shipments, options)
        }, options, explain ?? [])!;
    }

    private List<(int Id, Int128? Total)> Read(Relation plan, EngineOptions options)
    {
        var rows = new List<(int, Int128?)>();
        foreach (var batch in QueryResources.Execute(plan, options, default, m => metrics = m))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                    rows.Add((((Int32Array)batch.Column(0)).GetValue(i)!.Value,
                        DecimalMath.Read((Decimal128Array)batch.Column(3), i)));
        return rows.Order().ToList();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SharesIndexAcrossBothInputsWithoutLosingDuplicatesOrNullSums(bool resident)
    {
        int?[] keys = [1, 1, 2, null];
        var options = resident ? Options with { SpillDirectory = null } : Options;
        var plan = Bind(options, keys);
        Assert.Equal(["id", "supplier", "k", "total"], plan.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal(2, Assert.IsType<Decimal128Type>(plan.Schema[3].DataType).Scale);
        var actual = Read(plan, options);
        Assert.Equal([(0, 30), (0, 30), (1, 30), (1, 30), (2, null)], actual);
        Assert.Equal("filtered-group-keys", Assert.Single(metrics!.JoinOrders).Reason);
        Assert.Equal(21, metrics.JoinChainFilterRows);
        Assert.Equal(15, metrics.JoinChainFilterRejectedRows);
        Assert.Equal(actual, Read(plan, options));
        foreach (var fallback in new[] { options with { RuntimeJoinFilters = false },
            options with { JoinStrategy = JoinStrategy.BuildRight }, options with { ReorderJoins = false },
            options with { BatchJoinProbe = false }, Options with { ArrowJoinSpill = false } })
        {
            Assert.Equal(actual, Read(Bind(fallback, keys), fallback));
            Assert.NotEqual("filtered-group-keys", Assert.Single(metrics!.JoinOrders).Reason);
        }
        Assert.Equal(actual, Read(Bind(options, keys, filtered: false), options));
        Assert.NotEqual("filtered-group-keys", Assert.Single(metrics!.JoinOrders).Reason);
    }

    [Fact]
    public void FiltersCompletedTotalsAndCountsOnASingleKey()
    {
        int?[] keys = [1, 1, 2, null];
        var plan = Bind(Options, keys, singleKey: true);
        Assert.Equal(["id", "supplier", "k", "total", "n"], plan.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal(2, Assert.IsType<Decimal128Type>(plan.Schema[3].DataType).Scale);
        Assert.IsType<Int64Type>(plan.Schema[4].DataType);
        var rows = new List<(int Id, Int128? Sum, long? Count)>();
        foreach (var batch in QueryResources.Execute(plan, Options, default, m => metrics = m))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                    rows.Add((((Int32Array)batch.Column(0)).GetValue(i)!.Value,
                        DecimalMath.Read((Decimal128Array)batch.Column(3), i),
                        ((Int64Array)batch.Column(4)).GetValue(i)));
        Assert.Equal([(0, 36, 3), (0, 36, 3), (1, 36, 3), (1, 36, 3), (2, null, 0)], rows.Order());
        var order = Assert.Single(metrics!.JoinOrders);
        Assert.Equal("filtered-group-keys", order.Reason);
        Assert.Equal([2, 1], order.Steps.Select(step => step.Input));
        Assert.Equal(2, metrics.SpillJoinDecisions[1].BuildRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        var reference = Options with { ReorderJoins = false };
        Assert.Equal(rows.Select(r => (r.Id, r.Sum)).Order(),
            Read(Bind(reference, keys, singleKey: true), reference));
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(1, false)]
    [InlineData(2, false)]
    [InlineData(0, true)]
    [InlineData(1, true)]
    [InlineData(2, true)]
    public void EmptyOrUnmatchedDimensionStillEvaluatesOverflow(int count, bool singleKey)
    {
        int?[] keys = [null, 1];
        keys = keys[..count];
        if (count < 2) Assert.Empty(Read(Bind(Options, keys, singleKey: singleKey), Options));
        foreach (bool reorder in new[] { false, true })
        foreach (string? directory in new[] { null, root.FullName })
        {
            var options = Options with { ReorderJoins = reorder, SpillDirectory = directory };
            Assert.Throws<OverflowException>(() => Read(Bind(options, keys, overflow: true, singleKey: singleKey), options));
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void PartialReadReleasesTheIndexBeforeReusingThePlan(bool cancel, bool resident)
    {
        var options = Options with { BatchSize = 2, SpillDirectory = resident ? null : root.FullName };
        var plan = Bind(options, [1, 1, 2]);
        using var stop = new CancellationTokenSource();
        using (var reader = QueryResources.Execute(plan, options, stop.Token, m => metrics = m).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            reader.Current.Dispose();
            if (cancel)
            {
                stop.Cancel();
                Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
            }
        }
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(root.EnumerateFileSystemInfos());
        Assert.Equal(5, Read(plan, options).Count);
        Assert.Equal(21, metrics.JoinChainFilterRows);
    }

    [Theory]
    [InlineData(1, "unknown-input", 1)]
    [InlineData(2, "filtered-group-keys", 2)]
    [InlineData(int.MaxValue, "filtered-group-keys", 2)]
    public void FooterBoundRequiresRoomForAtLeastAQuarterOfTheKeys(int limit, string reason, int first)
    {
        var explain = new List<Func<CancellationToken, JoinExplanation>>();
        Bind(Options with { MaxStateRows = limit }, [1], explain: explain);
        var order = Assert.Single(Assert.Single(explain)(default).Orders);
        Assert.Equal(reason, order.Reason);
        Assert.Equal(first, order.Steps[0].Input);
    }

    [Theory]
    [InlineData(7, 8388608, false)]
    [InlineData(8, 4096, false)]
    [InlineData(8, 8388608, true)]
    public void ResidentBuildRequiresRoomForTheWholeDimension(int rows, long bytes, bool share)
    {
        var options = Options with { SpillDirectory = null, MaxStateRows = rows, MaxMemoryBytes = bytes };
        var explain = new List<Func<CancellationToken, JoinExplanation>>();
        Bind(options, [1], explain: explain);
        var order = Assert.Single(Assert.Single(explain)(default).Orders);
        Assert.Equal(share, order.Reason == "filtered-group-keys");
        Assert.Equal(share ? 2 : 1, order.Steps[0].Input);
    }

    [Fact]
    public void PartitionedDimensionNeverInstallsAPartialIndex()
    {
        int?[] keys = [4, 5, 6, 7, 8, 9, 2, 1];
        var options = Options with { MaxStateRows = 4 };
        var expected = Read(Bind(Options, keys), Options);
        Assert.Equal(expected, Read(Bind(options, keys), options));
        Assert.Equal("filtered-group-keys", Assert.Single(metrics!.JoinOrders).Reason);
        Assert.True(metrics.SpillJoinDecisions[0].BuildSpilled);
        Assert.Equal(0, metrics.JoinChainFilterRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(root.EnumerateFileSystemInfos());
    }

    public void Dispose() => root.Delete(true);
}
