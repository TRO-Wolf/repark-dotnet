using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class PairJoinFilterTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-pair-filter-");
    private readonly Dictionary<string, string> sources = [];
    private EngineOptions Options => new(BatchSize: 4, MaxStateRows: 8, MaxMemoryBytes: 8 << 20,
        SpillDirectory: root.FullName);
    private QueryMetrics? metrics;

    public PairJoinFilterTests()
    {
        var type = new Decimal128Type(38, 3);
        var amounts = new Decimal128Array.Builder(type);
        for (int i = 0; i < 16; i++)
            if (i == 2) amounts.AppendNull();
            else DecimalMath.Append(amounts, i - 1);

        Write("fact", ("id", ArrowValues.Build(Int32Type.Default, Enumerable.Range(0, 32).Cast<object>())),
            ("supplier", ArrowValues.Build(Int64Type.Default, Enumerable.Repeat<object>(7L, 32))),
            ("k", ArrowValues.Build(Int32Type.Default, [1, 1, 2, null, .. Enumerable.Range(4, 28).Cast<object>()])));
        Write("dimension", ("k", ArrowValues.Build(Int32Type.Default, [1, 1, 2, null, 5, 6, 7, 8])));
        Write("pairs", ("supplier", ArrowValues.Build(Int64Type.Default,
                [7L, 7L, 7L, 8L, .. Enumerable.Repeat<object>(7L, 12)])),
            ("k", ArrowValues.Build(Int32Type.Default, [1, 1, 2, 1, null, .. Enumerable.Range(5, 11).Cast<object>()])),
            ("amount", amounts.Build()));
        Write("labels", ("supplier", ArrowValues.Build(Int64Type.Default, [7L])),
            ("label", ArrowValues.Build(Int32Type.Default, [42])));
    }

    private void Write(string name, params (string Name, IArrowArray Values)[] columns)
    {
        string path = Path.Combine(root.FullName, name + ".parquet");
        sources.Add(name, path);
        var schema = new Schema(columns.Select(c => new Field(c.Name, c.Values.Data.DataType, true)), null);
        using var batch = new RecordBatch(schema, columns.Select(c => c.Values), columns[0].Values.Length);
        using var writer = new ParquetSharp.Arrow.FileWriter(path, schema);
        writer.WriteRecordBatch(batch);
    }

    private List<(int Id, Int128? Amount)> Read(EngineOptions options, int below = 3)
    {
        static object Table(string name) => new { op = "parquet", name };
        static object Join(object left, object right, params string[] keys) => new { op = "join", how = "inner", left, right, keys };
        var dimension = new { op = "filter", input = Table("dimension"),
            predicate = new { op = "lt", left = new { col = "k" }, right = new { lit = below } } };
        var pairs = Join(Join(Table("fact"), dimension, "k"), Table("pairs"), "k", "supplier");
        var query = JsonSerializer.SerializeToElement(Join(pairs, Table("labels"), "supplier"));
        var plan = QueryEngine.Bind(query, sources, options, m => metrics = m);
        Assert.Equal(["id", "supplier", "k", "amount", "label"], plan.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal(3, Assert.IsType<Decimal128Type>(plan.Schema[3].DataType).Scale);
        var rows = new List<(int, Int128?)>();
        foreach (var batch in plan.Read(default))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                {
                    Assert.Equal(42, ((Int32Array)batch.Column(4)).GetValue(i));
                    rows.Add((((Int32Array)batch.Column(0)).GetValue(i)!.Value,
                        DecimalMath.Read((Decimal128Array)batch.Column(3), i)));
                }
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(root.EnumerateDirectories());
        return rows.Order().ToList();
    }

    [Fact]
    public void FiltersBeforePartitioningAndRestoresLogicalColumns()
    {
        var actual = Read(Options);
        Assert.Equal([(0, -1), (0, -1), (0, 0), (0, 0), (1, -1), (1, -1), (1, 0), (1, 0), (2, null)], actual);
        var order = Assert.Single(metrics!.JoinOrders);
        Assert.Equal("filtered-pair-keys", order.Reason);
        Assert.Equal([3, 2, 1], order.Steps.Select(s => s.Input));
        var build = Assert.Single(metrics.SpillJoinDecisions, d => d.Keys.Count == 2);
        Assert.False(build.Right!.ExactRows);
        Assert.Equal(4, build.BuildRows);
        Assert.False(build.BuildSpilled);
        Assert.Equal(0, metrics.SpillRuns);
        Assert.Equal(actual, Read(Options with { ReorderJoins = false }));
        Assert.True(Assert.Single(metrics!.SpillJoinDecisions, d => d.Keys.Count == 2).BuildSpilled);
        foreach (var fallback in new[] { Options with { RuntimeJoinFilters = false },
            Options with { MaxStateRows = 16 }, Options with { ArrowJoinSpill = false },
            Options with { JoinStrategy = JoinStrategy.BuildRight } })
        {
            Assert.Equal(actual, Read(fallback));
            Assert.NotEqual("filtered-pair-keys", Assert.Single(metrics!.JoinOrders).Reason);
        }
    }

    [Fact]
    public void SpilledKeyBuildCannotRejectMatchesFromOtherPartitions()
    {
        Assert.Empty(Read(Options, below: 0));
        var expected = Read(Options with { ReorderJoins = false }, below: 9);
        Assert.Equal(expected, Read(Options with { MaxStateRows = 4 }, below: 9));
        Assert.Equal("filtered-pair-keys", Assert.Single(metrics!.JoinOrders).Reason);
        Assert.True(metrics.SpillJoinDecisions[0].BuildSpilled);
        // The ordinary inner join still skips the null key.
        Assert.Equal(15, Assert.Single(metrics.SpillJoinDecisions, d => d.Keys.Count == 2).BuildRows);
    }

    public void Dispose() => root.Delete(true);
}
