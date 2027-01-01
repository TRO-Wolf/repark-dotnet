using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class ParquetJoinFilterTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-parquet-filter-");
    private readonly Dictionary<string, string> sources = [];
    private EngineOptions Options => new(BatchSize: 4, MaxStateRows: 8, MaxMemoryBytes: 8 << 20,
        SpillDirectory: root.FullName);
    private QueryMetrics? metrics;

    public ParquetJoinFilterTests()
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

    private static object Table(string name) => new { op = "parquet", name };
    private static object Join(object left, object right, params string[] keys) =>
        new { op = "join", how = "inner", left, right, keys };

    private List<(int Id, Int128? Amount)> Read(EngineOptions options, int below = 3)
    {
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

    [Fact]
    public void FilteredPairBuildStillEnforcesItsSpillQuota()
    {
        // Seven non-null key rows fit, but eight pair rows pass membership.
        var options = Options with { MaxStateRows = 7, MaxSpillBytes = 1 };
        var error = Assert.Throws<StateLimitException>(() => Read(options, below: 9));
        Assert.Contains("maxSpillBytes", error.Message);
        Assert.Equal("filtered-pair-keys", Assert.Single(metrics!.JoinOrders).Reason);
        Assert.False(metrics.SpillJoinDecisions[0].BuildSpilled);
        Assert.True(metrics.JoinChainFilterRejectedRows > 0);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(root.EnumerateDirectories());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ChecksSelectedRowsBeforeGatheringProjectedColumns(bool profile)
    {
        Write("products", ("sku", ArrowValues.Build(Int32Type.Default, [1, 1, 2, 4, 5, 6, 17, 31])),
            ("region", ArrowValues.Build(Int32Type.Default, [1, 1, 1, 3, 4, 5, 2, 3])));
        Write("regions", ("region", ArrowValues.Build(Int32Type.Default, [1, 1, 2, 3, 4, 5])));
        // Drop the predicate column and move the nullable key from raw
        // ordinal 2 to output ordinal 0. The first fact is filtered out.
        var selected = new { op = "filter", input = Table("fact"),
            predicate = new { op = "ge", left = new { col = "id" }, right = new { lit = 1 } } };
        var fact = new { op = "project", input = selected, columns = new[]
        {
            new { name = "sku", expr = new { col = "k" } },
            new { name = "label", expr = new { col = "supplier" } }
        } };
        object Chain(string comparison, int bound = 3)
        {
            var regions = new { op = "filter", input = Table("regions"),
                predicate = new { op = comparison, left = new { col = "region" }, right = new { lit = bound } } };
            return Join(Join(fact, Table("products"), "sku"), regions, "region");
        }

        List<int> Run(EngineOptions options, object? plan = null)
        {
            var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan ?? Chain("lt")),
                sources, options, m => metrics = m);
            var rows = new List<int>();
            foreach (var batch in query.Read(default))
                using (batch)
                    for (int i = 0; i < batch.Length; i++)
                    {
                        Assert.Equal(7L, ((Int64Array)batch.Column(1)).GetValue(i));
                        rows.Add(((Int32Array)batch.Column(0)).GetValue(i)!.Value);
                    }
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
            return rows.Order().ToList();
        }

        var options = Options with { ProfileOperators = profile, BatchSize = 8 };
        var actual = Run(options);
        Assert.Equal([1, 1, 1, 1, 2, 2, 17], actual);
        Assert.Equal(0, Assert.Single(metrics!.JoinOrders).Steps[0].CanFilterInput);
        Assert.Equal(39, metrics.JoinChainFilterRows);
        Assert.Equal(32, metrics.JoinChainFilterRejectedRows);

        var resident = options with { SpillDirectory = null, MaxStateRows = 128 };
        Assert.Equal(actual, Run(resident));
        Assert.Equal(0, Assert.Single(metrics!.JoinOrders).Steps[0].CanFilterInput);
        Assert.Equal(39, metrics.JoinChainFilterRows);
        Assert.Equal(32, metrics.JoinChainFilterRejectedRows);
        Assert.Equal(0, metrics.SpillRuns);
        Assert.Equal(actual, Run(resident with { SparseJoinProbe = false }));
        Assert.Equal(8, metrics!.JoinChainFilterRows);
        Assert.Equal(actual, Run(resident with { RuntimeJoinFilters = false }));
        Assert.Equal(0, metrics!.JoinChainFilterRows);
        Assert.Equal(actual, Run(options with { RuntimeJoinFilters = false }));
        Assert.Equal(0, metrics!.JoinChainFilterRows);
        Assert.Equal(actual, Run(options with { MaxStateRows = 3 }));
        Assert.Equal(8, metrics!.JoinChainFilterRows);
        Assert.Equal(31, metrics.JoinFilterProbeRows);
        Assert.Equal(28, metrics.JoinFilterRejectedRows);
        if (profile) Assert.DoesNotContain(metrics.Operators, op => op.Rows == 31);
        Assert.Equal(actual, Run(options with { BatchJoinProbe = false }));
        Assert.Equal(actual, Run(options with { SparseJoinProbe = false }));
        Assert.Equal(8, metrics!.JoinChainFilterRows);

        // All seven distinct keys fit a sparse map, but exceed half of the
        // eight input rows. The first join must use ordinary probing.
        var broad = Chain("lt", 6);
        var expected = Run(options with { RuntimeJoinFilters = false }, broad);
        Assert.Equal(expected, Run(resident, broad));
        Assert.Equal(8, metrics!.JoinChainFilterRows);
        Assert.Equal(expected, Run(options, broad));
        Assert.Equal(8, metrics!.JoinChainFilterRows);

        // A shared scan must preserve rows rejected by the first consumer.
        var both = new { op = "union", left = Chain("lt"), right = Chain("ge") };
        int[] combined = [1, 1, 1, 1, 2, 2, 4, 5, 6, 17, 31];
        Assert.Equal(combined, Run(options, both));
        Assert.Equal(combined, Run(resident, both));

        // Replay a shared predicate mask with two different sparse indexes.
        // The final consumer still needs keys rejected by the middle one.
        var triple = new { op = "union", left = both, right = Chain("lt") };
        Assert.Equal(combined.Concat(actual).Order(), Run(options with { ReuseParquetPages = false }, triple));
        Assert.Equal(64, metrics!.ParquetFilterReuseRows);
        // All three consumers narrow their own positions. Even the one
        // creating the mask filters 31 eligible facts before gathering.
        Assert.Equal(3 * 39, metrics.JoinChainFilterRows);
        Assert.True(metrics.JoinChainFilterRejectedRows >= 28);
        Assert.Equal(0, metrics.ParquetPageReuseRows);

        // A complete page prefix must keep both sets of keys.
        Assert.Equal(combined, Run(options with { MaxStateRows = 64 }, both));
        Assert.InRange(metrics!.ParquetPageReuseRows, 31L, 39L);

        // Decline pages after a dense sample. The first index rejects
        // the last row, but replay must still visit it with the second.
        const int count = 81_921;
        Write("dense", ("id", ArrowValues.Build(Int32Type.Default, Enumerable.Range(0, count).Cast<object>())),
            ("supplier", ArrowValues.Build(Int64Type.Default, Enumerable.Repeat<object>(7L, count))),
            ("k", ArrowValues.Build(Int32Type.Default, Enumerable.Range(0, count).Select(i =>
                (object)(i == 1 ? 1 : i == count - 1 ? 4 : 90)))));
        sources["fact"] = sources["dense"];
        Assert.Equal([1, 1, 1, 1, 4], Run(options with { BatchSize = 4096, MaxStateRows = 4096 }, both));
        Assert.Equal(1, metrics!.ParquetPageCacheBypasses);
        Assert.Equal(count, metrics.ParquetFilterReuseRows);
        Assert.InRange(metrics.ParquetPageReuseRows, 0L, 8L);
        Assert.True(metrics.JoinChainFilterRows > count + 8192);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SpilledSelectionChecksCompleteBuildAndStillReplaysHashCollisions(bool reuse)
    {
        // 1 and 2^32 have the same Int64 hash. Only 1 should match.
        Write("events", ("id", ArrowValues.Build(Int32Type.Default, Enumerable.Range(0, 96).Cast<object>())),
            ("sku", ArrowValues.Build(Int64Type.Default,
                [1L, 1L, null, 1L << 32, 2L, .. Enumerable.Range(100, 90).Select(i => (object)(long)i), -9L])));
        Write("products", ("sku", ArrowValues.Build(Int64Type.Default,
                [1L, 1L, 2L, 5L, 6L, 7L, 8L, 9L, 10L, 11L, 12L, -9L])),
            ("region", ArrowValues.Build(Int32Type.Default, [1, 1, 2, 4, 4, 4, 4, 4, 4, 4, 4, 2])));
        Write("regions", ("region", ArrowValues.Build(Int32Type.Default, [1, 1, 2, 3, 4, 5])));
        var events = new { op = "filter", input = Table("events"),
            predicate = new { op = "ge", left = new { col = "id" }, right = new { lit = 1 } } };
        var regions = new { op = "filter", input = Table("regions"),
            predicate = new { op = "lt", left = new { col = "region" }, right = new { lit = 3 } } };
        object chain = Join(Join(events, Table("products"), "sku"), regions, "region");
        object plan = reuse ? new { op = "union", left = chain, right = chain } : chain;
        var options = Options with { MaxStateRows = 3, BatchSize = 8, ProfileOperators = true };

        int[] Run(EngineOptions settings)
        {
            var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, settings, m => metrics = m);
            var ids = new List<int>();
            foreach (var batch in query.Read(default))
                using (batch)
                    for (int i = 0; i < batch.Length; i++)
                        ids.Add(((Int32Array)batch.Column(0)).GetValue(i)!.Value);
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
            Assert.Empty(root.EnumerateDirectories());
            return ids.Order().ToArray();
        }

        int[] expected = [1, 1, 1, 1, 4, 95];
        if (reuse) expected = expected.Concat(expected).Order().ToArray();
        var resident = options with { SpillDirectory = null, MaxStateRows = 128 };
        Assert.Equal(expected, Run(resident));
        Assert.Equal(0, metrics!.SpillRuns);
        // The three distinct resident keys span 11, below the sparse
        // threshold of 12. The ordinary probe must reject the collision.
        if (!reuse) Assert.Contains(metrics.Operators, op => op.Rows == 95);
        Assert.Equal(expected, Run(options with { SparseJoinProbe = false }));
        Assert.Contains(metrics!.Operators, op => op.Rows == 95);
        Assert.Equal(expected, Run(options));
        int copies = reuse ? 2 : 1;
        Assert.Equal(95 * copies, metrics!.JoinFilterProbeRows);
        Assert.Equal(91 * copies, metrics.JoinFilterRejectedRows);
        Assert.Contains(metrics.SpillJoinDecisions, d => d.BuildSpilled == true && d.BuildRows == 4);
        if (!reuse) Assert.DoesNotContain(metrics.Operators, op => op.Rows == 95);
    }

    [Fact]
    public void FilteredBuildBorrowsBitsetAndKeepsOtherBaseFilters()
    {
        // A wide key domain rules out a sparse slot map. Keep 66 distinct
        // keys, including two rows matching key 1, and filter out the tail.
        int[] keys = [1, 1, 2, .. Enumerable.Range(1, 64).Select(i => i * 10_000),
            .. Enumerable.Range(700_000, 600)];
        Write("items", ("k", ArrowValues.Build(Int32Type.Default, keys.Cast<object>())),
            ("region", ArrowValues.Build(Int32Type.Default, Enumerable.Repeat<object>(1, keys.Length))));
        Write("regions", ("region", ArrowValues.Build(Int32Type.Default, [1, 1])));
        Write("ids", ("id", ArrowValues.Build(Int32Type.Default, [1, 1, 8, 15])));
        object Below(string name, string column, int bound) => new { op = "filter", input = Table(name),
            predicate = new { op = "lt", left = new { col = column }, right = new { lit = bound } } };

        List<int> Run(EngineOptions options, int bound = 700_000)
        {
            var first = Join(Below("fact", "id", 31), Below("items", "k", bound), "k");
            var plan = Join(Join(first, Table("regions"), "region"), Below("ids", "id", 10), "id");
            var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, options, m => metrics = m);
            var rows = new List<int>();
            foreach (var batch in query.Read(default))
                using (batch) rows.AddRange(((Int32Array)batch.Column(0)).Values.ToArray());
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
            return rows;
        }

        var options = Options with { BatchSize = 128, MaxStateRows = 1024, ReorderJoins = false };
        var expected = Run(options with { RuntimeJoinFilters = false });
        Assert.Equal(Enumerable.Repeat(1, 8), expected);
        Assert.Equal(expected, Run(options));
        // The scan checks 31 positions. The later id filter sees only three.
        Assert.Equal(67 + 31 + 3, metrics!.JoinChainFilterRows);
        Assert.Equal(28 + 2, metrics.JoinChainFilterRejectedRows);
        Assert.Equal(expected, Run(options with { MaxStateRows = 16 }));
        Assert.True(metrics!.SpillRuns > 0);
        Assert.Equal(expected, Run(options, 700_100));
        Assert.Equal(167 + 31, metrics!.JoinChainFilterRows);
        Assert.Empty(root.EnumerateDirectories());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SparseDownstreamKeysNarrowFilteredBuildBeforeProjection(bool wide)
    {
        IArrowArray Keys(params long?[] values) => wide
            ? ArrowValues.Build(Int64Type.Default, values.Cast<object?>())
            : ArrowValues.Build(Int32Type.Default, values.Select(v => (object?)(int?)v));

        // The predicate drops a key at its exact date boundary and a null
        // date. Both the intermediate and final builds have duplicate keys.
        Write("purchases",
            ("day", ArrowValues.Build(Date32Type.Default, [-1, -1, -1, -1, -1, 0, null, -1, -1, 1, -1, 0])),
            ("member", Keys(-9, -9, null, 100, 33, 1, 1, 1, 99, 1, 1, 100)),
            ("id", ArrowValues.Build(Int32Type.Default, [1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11])));
        Write("selected", ("account", Keys(-9, -9, 100, 1)));
        Write("other", ("account", Keys(33, 99)));
        object Chain(string table)
        {
            var filtered = new { op = "filter", input = Table("purchases"),
                predicate = new { op = "lt", left = new { col = "day" },
                    right = new { lit = new { type = "date32", days = 0 } } } };
            var projected = new { op = "project", input = filtered, columns = new[]
            {
                new { name = "id", expr = new { col = "id" } },
                new { name = "account", expr = new { col = "member" } }
            } };
            return Join(Join(Table("fact"), projected, "id"), Table(table), "account");
        }

        var options = Options with { ProfileOperators = true, BatchSize = 12, MaxStateRows = 64,
            JoinStrategy = JoinStrategy.BuildRight };
        int[] Run(EngineOptions settings, object plan)
        {
            var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, settings, m => metrics = m);
            var ids = new List<int>();
            foreach (var batch in query.Read(default))
                using (batch) ids.AddRange(((Int32Array)batch.Column(0)).Values.ToArray());
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
            Assert.Empty(root.EnumerateDirectories());
            return ids.Order().ToArray();
        }

        int[] expected = [1, 1, 1, 1, 3, 7, 10];
        var chain = Chain("selected");
        Assert.Equal(expected, Run(options with { SparseJoinProbe = false }, chain));
        Assert.Contains(metrics!.Operators, op => op.Rows == 8);
        Assert.Equal(expected, Run(options, chain));
        Assert.Equal(8, metrics!.JoinChainFilterRows);
        Assert.Equal(3, metrics.JoinChainFilterRejectedRows);
        Assert.DoesNotContain(metrics.Operators, op => op.Rows == 8);
        Assert.Contains(metrics.Operators, op => op.Rows == 5);
        Assert.Equal(expected, Run(options with { RuntimeJoinFilters = false }, chain));

        // The second consumer must see the rows rejected by the first.
        var both = new { op = "union", left = chain, right = Chain("other") };
        foreach (bool pages in new[] { true, false })
        {
            Assert.Equal(expected.Concat([4, 8]).Order(), Run(options with { ReuseParquetPages = pages }, both));
            Assert.Equal(16, metrics!.JoinChainFilterRows);
            Assert.Equal(9, metrics.JoinChainFilterRejectedRows);
        }
    }

    [Theory]
    [InlineData(1, 5)] // Includes null and non-member keys.
    [InlineData(3, 2)] // All keys match, but a larger parent is still live.
    [InlineData(3, 2, 2)] // Full batches keep the existing slice.
    public void NarrowedBuildRechecksCachedSlices(int start, int length, int batchSize = 8)
    {
        var schema = new Schema([new Field("id", Int32Type.Default, true)], null);
        IEnumerable<RecordBatch> Cached(ProbeSelection selection, CancellationToken token)
        {
            Assert.Equal(0, selection.Ordinal);
            // A cached prefix was produced before the index became active.
            // It can contain both nulls and keys missing from the index.
            var keys = ArrowValues.Build(Int32Type.Default, [99, 3, null, 7, 7, 4, 99]);
            using var owner = new BatchOwner(new RecordBatch(schema, [keys], 7));
            yield return owner.Slice(start, length);
        }

        var source = new Relation(schema, _ => throw new InvalidOperationException("Expected probe read"))
        {
            ReadProbe = Cached
        };
        using var filter = new JoinChainFilter(0, 1, batchSize);
        var plan = filter.Apply(source);
        filter.ActivateSelection((_, _, _, _) => throw new InvalidOperationException("Already cached"));
        filter.Activate<int>(key => key == 7);
        using var result = Assert.Single(QueryResources.Execute(plan, Options, default, m => metrics = m));
        Assert.Equal(length == batchSize, result is ISourceView);
        Assert.Equal([7, 7], ((Int32Array)result.Column(0)).Values.ToArray());
        Assert.Equal(length, metrics!.JoinChainFilterRows);
        Assert.Equal(length - 2, metrics.JoinChainFilterRejectedRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    public void Dispose() => root.Delete(true);
}
