using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class FilteredDistinctCountTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-filtered-distinct-");
    private readonly record struct Row(long? A, long? B);
    private string Spill => Path.Combine(root.FullName, "spill");
    private string Input => Path.Combine(root.FullName, "input.arrows");

    private EngineOptions Options(bool resident = false) => new(BatchSize: 1, MaxStateRows: 64,
        MaxMemoryBytes: 4 * 1024 * 1024, SpillDirectory: resident ? null : Spill,
        MaxSpillBytes: 32 * 1024 * 1024) { ProfileOperators = true };

    [Theory]
    [InlineData(false, false, false, 0)]
    [InlineData(false, false, true, 1)]
    [InlineData(false, true, false, 1)]
    [InlineData(false, true, true, 0)]
    [InlineData(true, false, false, 1)]
    [InlineData(true, false, true, 0)]
    [InlineData(true, true, false, 0)]
    [InlineData(true, true, true, 1)]
    public void ExactCountsAliasesNullsWidthsAndKeyOrderMatchForcedFallback(bool resident, bool wideA,
        bool wideB, int first)
    {
        var schema = PairSchema(wideA, wideB);
        var rows = Fixture(wideA, wideB, first);
        Write(rows, schema);
        // Dropping the other tuple field before grouping must still count the
        // complete DISTINCT tuple, including its null value.
        var input = Project(Distinct(), ("key", first == 0 ? "a" : "b"),
            ("same", first == 0 ? "a" : "b"));
        var aggregate = Aggregate(input, ["key", "same"], repeatedCount: true);
        var renamed = Project(aggregate, ("renamed", "key"), ("again", "same"),
            ("count", "n"), ("duplicate", "duplicate"));
        var filtered = Filter(renamed, Compare("gt", Col("count"), Lit(1)));
        filtered = Filter(filtered, Compare("ne", Lit(3), Col("duplicate")));
        var plan = Project(filtered, ("answer", "again"), ("also", "renamed"));
        var options = Options(resident);
        QueryMetrics? control = null, metrics = null;
        var expected = Bind(plan, options with { FilterDistinctCount = false }, m => control = m);
        var actual = Bind(plan, options, m => metrics = m);
        Assert.Equal(Schema(expected), Schema(actual));
        Assert.Equal(Read(expected), Read(actual));
        Assert.Equal(6, metrics!.FilteredDistinctCountGroups);
        Assert.Equal(3, metrics.FilteredDistinctCountRejectedGroups);
        Assert.Equal(rows.Length, metrics.DistinctCountInputRows);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        Assert.Equal(control!.DistinctCountUniqueRows, metrics.DistinctCountUniqueRows);
        Assert.Equal(0, control.FilteredDistinctCountGroups);
        Assert.Contains(metrics.Operators, stage => stage.Name == "filteredDistinctCount");
        Assert.DoesNotContain(metrics.Operators, stage => stage.Name == "distinctCount");
        AssertClean(metrics, options);
        AssertClean(control, options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ResidentClusteredKeyAliasesKeepTheOriginalTightBudget(bool wide)
    {
        Write([new Row(null, 1)], PairSchema(wide, true));
        var plan = Project(Filter(Aggregate(Distinct(), ["a"]), Compare("eq", Col("n"), Lit(1))),
            ("first", "a"), ("again", "a"));
        var options = Options(true) with { MaxMemoryBytes = 448 };
        QueryMetrics? metrics = null;
        var candidate = Bind(plan, options, m => metrics = m);
        var control = Bind(plan, options with { FilterDistinctCount = false });
        Assert.Equal(Schema(control), Schema(candidate));
        Assert.Equal(Read(control), Read(candidate));
        Assert.Equal(1, metrics!.FilteredDistinctCountGroups);
        Assert.Equal(1, metrics.ClusteredDistinctCountRows);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(false, 16384)]
    [InlineData(true, 2048)]
    public void RepeatedAliasesDoNotReserveOneOutputBufferPerName(bool resident, long limit)
    {
        Write([new Row(1, null)], PairSchema(false, true));
        var keys = Project(Distinct(), ("one", "a"), ("other", "b"));
        var filtered = Filter(Aggregate(keys, ["one", "other"]), Compare("eq", Col("n"), Lit(1)));
        var plan = Project(filtered, Enumerable.Range(0, 128)
            .Select(i => ($"key_{i}", i % 2 == 0 ? "other" : "one")).ToArray());
        var options = Options(resident) with { MaxMemoryBytes = limit };
        QueryMetrics? metrics = null;
        var candidate = Bind(plan, options, m => metrics = m);
        var control = Bind(plan, options with { FilterDistinctCount = false });
        Assert.Equal(Schema(control), Schema(candidate));
        var actual = Read(candidate);
        Assert.Single(actual);
        Assert.Equal(Read(control), actual);
        Assert.Equal(1, metrics!.FilteredDistinctCountGroups);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData("eq", 1, false)]
    [InlineData("ne", 2, true)]
    [InlineData("lt", 3, false)]
    [InlineData("le", 2, true)]
    [InlineData("gt", 1, false)]
    [InlineData("ge", 2, true)]
    [InlineData("eq", long.MinValue, false)]
    [InlineData("le", long.MaxValue, false)]
    public void SupportedComparisonsAndBooleanCombinationsUseExactInt64Counts(string operation, long value,
        bool reversed)
    {
        var rows = Fixture(false, true, 0);
        Write(rows, PairSchema(false, true));
        var comparison = reversed ? Compare(operation, Lit(value), Col("n"))
            : Compare(operation, Col("n"), Lit(value));
        var predicate = Compare("or", comparison, new JsonObject
        {
            ["op"] = "not", ["arg"] = Compare("le", Col("n"), Lit(3))
        });
        var plan = Project(Filter(Aggregate(Distinct(), ["a"]), predicate), ("a", "a"));
        foreach (bool resident in new[] { false, true })
        {
            var options = Options(resident);
            QueryMetrics? metrics = null;
            Assert.Equal(Read(Bind(plan, options with { FilterDistinctCount = false })),
                Read(Bind(plan, options, m => metrics = m)));
            Assert.Equal(6, metrics!.FilteredDistinctCountGroups);
            Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
            AssertClean(metrics, options);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ProjectingOneOfTwoKeysPreservesDuplicateMultiplicityAndEmptyInput(bool resident)
    {
        var rows = Fixture(true, false, 0);
        Write(rows, PairSchema(true, false));
        var plan = Project(Filter(Aggregate(Distinct(), ["b", "a"]), Compare("eq", Col("n"), Lit(1))),
            ("only", "a"));
        var options = Options(resident) with { BatchSize = 3 };
        QueryMetrics? metrics = null;
        var result = Read(Bind(plan, options, m => metrics = m));
        Assert.Equal(Read(Bind(plan, options with { FilterDistinctCount = false })), result);
        Assert.Equal(rows.Distinct().LongCount(), result.Length);
        Assert.True(result.Distinct().Count() < result.Length);
        Assert.Equal(result.Length, metrics!.FilteredDistinctCountGroups);
        Assert.Equal(0, metrics.FilteredDistinctCountRejectedGroups);
        AssertClean(metrics, options);

        Write([], PairSchema(true, false));
        Assert.Empty(Read(Bind(plan, options, m => metrics = m)));
        Assert.Equal(0, metrics!.FilteredDistinctCountGroups);
        Assert.Equal(0, metrics.DistinctCountInputRows);
        AssertClean(metrics, options);
    }

    [Fact]
    public void UnsupportedFiltersCountOutputsLimitAndSortKeepTheOrdinaryPipeline()
    {
        Write(Fixture(false, true, 0), PairSchema(false, true));
        var countFilter = Filter(Aggregate(Distinct(), ["a"]), Compare("gt", Col("n"), Lit(1)));
        var plans = new JsonObject[]
        {
            Project(countFilter.DeepClone(), ("a", "a"), ("count", "n")),
            Project(Filter(Aggregate(Distinct(), ["a"]),
                Compare("gt", Compare("add", Col("n"), Lit(1)), Lit(2))), ("a", "a")),
            Project(Filter(Aggregate(Distinct(), ["a"]), Compare("eq", Col("n"), Lit(null))), ("a", "a")),
            Project(Filter(Aggregate(Distinct(), ["a"]), Compare("gt", Col("n"), Floating(1.5))), ("a", "a")),
            Project(Filter(Aggregate(Distinct(), ["a"]), Compare("gt", Col("a"), Lit(0))), ("a", "a")),
            Project(new JsonObject { ["op"] = "limit", ["input"] = countFilter.DeepClone(), ["count"] = 1 }, ("a", "a")),
            Project(new JsonObject { ["op"] = "sort", ["input"] = countFilter.DeepClone(),
                ["keys"] = new JsonArray(new JsonObject { ["column"] = "a", ["descending"] = true }) }, ("a", "a"))
        };
        var bounded = Aggregate(Distinct(), ["a"]);
        for (int i = 0; i < 34; i++) bounded = Filter(bounded, Compare("gt", Col("n"), Lit(0)));
        foreach (var plan in plans.Append(Project(bounded, ("a", "a"))))
        {
            QueryMetrics? metrics = null;
            Assert.Equal(Read(Bind(plan, Options() with { FilterDistinctCount = false })),
                Read(Bind(plan, Options(), m => metrics = m)));
            Assert.Equal(0, metrics!.FilteredDistinctCountGroups);
            AssertClean(metrics, Options());
        }

        var supported = Project(countFilter.DeepClone(), ("a", "a"));
        foreach (var disabled in new[] { Options() with { TypedDistinctCount = false },
            Options() with { FuseDistinctCount = false } })
        {
            QueryMetrics? metrics = null;
            // The unfused aggregate can emit groups in a different order.
            var result = Read(Bind(supported, disabled, m => metrics = m));
            Assert.Equal(Read(Bind(supported, disabled with { FilterDistinctCount = false })), result);
            Assert.Equal(new[] { "-2147483648", "-1", "0", "2147483647" },
                result.OrderBy(value => int.Parse(value)));
            Assert.Equal(0, metrics!.FilteredDistinctCountGroups);
            AssertClean(metrics, disabled);
        }
    }

    [Fact]
    public void EarlierFiltersPreserveShortCircuitErrorsAndBindingValidation()
    {
        Write(Fixture(false, true, 0), PairSchema(false, true));
        foreach (bool enabled in new[] { false, true })
        {
            var options = Options() with { FilterDistinctCount = enabled };
            var rejected = Filter(Aggregate(Distinct(), ["a"]), Compare("eq", Col("n"), Lit(0)));
            var overflow = Compare("gt", Compare("add", Col("n"), Lit(long.MaxValue)), Lit(0));
            var safe = Project(Filter(rejected, overflow.DeepClone()), ("a", "a"));
            Assert.Empty(Read(Bind(safe, options)));
            var unsafeInput = Filter(Aggregate(Distinct(), ["a"]), overflow.DeepClone());
            var unsafePlan = Project(Filter(unsafeInput, Compare("eq", Col("n"), Lit(0))), ("a", "a"));
            Assert.Throws<OverflowException>(() => Read(Bind(unsafePlan, options)));

            var badPredicate = Project(Filter(Aggregate(Distinct(), ["a"]),
                Compare("gt", Col("missing"), Lit(1))), ("a", "a"));
            Assert.Throws<ArgumentException>(() => Bind(badPredicate, options));
            var duplicateNames = Project(Filter(Aggregate(Distinct(), ["a"]), Compare("gt", Col("n"), Lit(1))),
                ("same", "a"), ("same", "a"));
            Assert.Throws<ArgumentException>(() => Bind(duplicateNames, options));
        }
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public void RejectedGroupsAcrossRetriesGenericSortAndSpillKeepExactStatistics(bool direct, bool pairSort)
    {
        var rows = ManyGroups();
        Write(rows, PairSchema(false, true));
        var plan = Project(Filter(Aggregate(Distinct(), ["a"]), Compare("eq", Col("n"), Lit(2))), ("a", "a"));
        var options = Options() with { DirectPairReduction = direct, ClusteredPairSort = pairSort,
            MaxStateRows = pairSort ? 64 : 17 };
        QueryMetrics? control = null, metrics = null;
        Assert.Equal(Read(Bind(plan, options with { FilterDistinctCount = false }, m => control = m)),
            Read(Bind(plan, options, m => metrics = m)));
        Assert.Equal(1103, metrics!.FilteredDistinctCountGroups);
        Assert.Equal(1103 - Enumerable.Range(0, 1103).Count(i => i % 4 + 1 == 2),
            metrics.FilteredDistinctCountRejectedGroups);
        Assert.Equal(rows.Length, metrics.DistinctCountInputRows);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        Assert.True(metrics.SpillRuns > 1);
        if (!pairSort) Assert.Equal(0, metrics.IntegerPairSortRows);
        AssertClean(metrics, options);
        AssertClean(control, options);

        var none = Project(Filter(Aggregate(Distinct(), ["a"]), Compare("eq", Col("n"), Lit(0))), ("a", "a"));
        Assert.Empty(Read(Bind(none, options, m => metrics = m)));
        Assert.Equal(1103, metrics!.FilteredDistinctCountGroups);
        Assert.Equal(1103, metrics.FilteredDistinctCountRejectedGroups);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void QuotasCancellationDisposalAndRetryReleaseStateAndKeepOwnedOutput(bool cancel)
    {
        var rows = ManyGroups();
        Write(rows, PairSchema(false, true));
        var plan = Project(Filter(Aggregate(Distinct(), ["a"]), Compare("eq", Col("n"), Lit(2))), ("a", "a"));
        var options = Options();
        foreach (var limited in new[] { options with { MaxMemoryBytes = 128 }, options with { MaxSpillBytes = 1 },
            Options(true) with { MaxStateRows = 10 } })
        {
            QueryMetrics? failed = null;
            Assert.Throws<StateLimitException>(() => Read(Bind(plan, limited, m => failed = m)));
            AssertClean(failed, limited);
        }
        QueryMetrics? metrics = null;
        var relation = Bind(plan, options, m => metrics = m);
        using var cancellation = new CancellationTokenSource();
        using var iterator = relation.Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var retained = iterator.Current;
        var expected = Values(retained);
        Assert.True(iterator.MoveNext());
        iterator.Current.Dispose();
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        iterator.Dispose();
        Assert.Equal(expected, Values(retained));
        Assert.Equal(6, metrics!.FilteredDistinctCountGroups);
        Assert.Equal(4, metrics.FilteredDistinctCountRejectedGroups);
        AssertClean(metrics, options);
        Assert.Equal(Read(Bind(plan, options with { FilterDistinctCount = false })), Read(relation));
        Assert.Equal(1103, metrics!.FilteredDistinctCountGroups);
        Assert.Equal(1103 - Enumerable.Range(0, 1103).Count(i => i % 4 + 1 == 2),
            metrics.FilteredDistinctCountRejectedGroups);
        Assert.Equal(expected, Values(retained));
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(false, 0, 1025, true, false)]
    [InlineData(true, 1, 2048, true, false)]
    [InlineData(false, 1, 1025, true, true)]
    [InlineData(true, 0, 1024, false, false)]
    [InlineData(false, 1, 2049, false, false)]
    public void DrainCanRejectCompletedGroupsBeforeStaging(bool wide, int first, int rows, bool prunes, bool allNull)
    {
        var key = new Field("k", wide ? Int64Type.Default : Int32Type.Default, true);
        var schema = new Schema([key], null);
        var pairSchema = PairSchema(first != 0 || wide, first == 0 || wide);
        var counts = new Schema([key, new Field("n", Int64Type.Default, false)], null);
        var options = Options() with { BatchSize = 512, MaxStateRows = 4096, MaxMemoryBytes = 64L << 20 };
        long min = wide ? long.MinValue : int.MinValue;
        long?[] probes = allNull ? [null] : [null, min, 0, 0, -1, 1, 2, 3, 100_000];
        long?[] keys = [null, min, .. Enumerable.Range(-3000, 6000).Select(i => (long?)i)];
        var expected = Run(false);
        var actual = Run(true);
        Assert.Equal(expected.Rows, actual.Rows);
        Assert.Equal(Enumerable.Range(0, rows).Count(i => probes[i % probes.Length] is { } k &&
            (k == min || k == -1 || k == 0 || k == 1 || k == 2)), actual.Rows.Length);
        Assert.Equal(0, expected.Metrics.DistinctCountProbeRejectedGroups);
        Assert.Equal(keys.Length, actual.Metrics.FilteredDistinctCountGroups);
        Assert.Equal(1, actual.Metrics.FilteredDistinctCountRejectedGroups);
        Assert.Equal(expected.Metrics.DistinctCountUniqueRows, actual.Metrics.DistinctCountUniqueRows);
        // The count predicate rejects key 3 first. Null forms a group but
        // cannot match, even when the entire left prefix is null.
        int matchedKeys = allNull ? 0 : 5;
        Assert.Equal(prunes ? keys.Length - 1 - matchedKeys : 0, actual.Metrics.DistinctCountProbeRejectedGroups);

        (string[] Rows, QueryMetrics Metrics) Run(bool filters)
        {
            var settings = options with { RuntimeJoinFilters = filters };
            var left = new Relation(schema, ReadLeft)
            {
                Estimate = _ => new RelationEstimate(rows, 128_000, false, "inner-join")
            };
            var plan = new RelationalOps.DistinctCountPlan(new Relation(pairSchema, ReadPairs), [first], counts, settings);
            var predicate = JsonSerializer.SerializeToElement(Compare("eq", Col("n"), Lit(1)));
            var right = plan.Filter(predicate)!.Project(schema, [0]).Reduce();
            var join = RelationalOps.InnerJoin(left, right, ["k"], settings);
            QueryMetrics? metrics = null;
            var output = new List<string>();
            foreach (var batch in QueryResources.Execute(join, settings, default, m => metrics = m))
                using (batch) output.AddRange(Values(batch));
            AssertClean(metrics, settings);
            return (output.ToArray(), metrics!);
        }

        IEnumerable<RecordBatch> ReadLeft(CancellationToken ct)
        {
            foreach (var chunk in Enumerable.Range(0, rows).Chunk(512))
                yield return new RecordBatch(schema, [Column(chunk.Select(i => probes[i % probes.Length]), wide)], chunk.Length);
        }

        IEnumerable<RecordBatch> ReadPairs(CancellationToken ct)
        {
            // Duplicate tuples across spill runs and a late second value
            // for an otherwise matching key must participate in the count.
            foreach (var chunk in keys.Concat(keys.Reverse()).Chunk(512))
            {
                var groups = Column(chunk, wide);
                var values = Column(Enumerable.Repeat<long?>(null, chunk.Length), true);
                yield return new RecordBatch(pairSchema, first == 0 ? [groups, values] : [values, groups], chunk.Length);
            }
            var lastKey = Column([3L], wide);
            var lastValue = Column([7L], true);
            yield return new RecordBatch(pairSchema, first == 0 ? [lastKey, lastValue] : [lastValue, lastKey], 1);
        }
    }

    private Relation Bind(JsonNode plan, EngineOptions options, Action<QueryMetrics>? completed = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), new Dictionary<string, string> { ["t"] = Input },
            options, completed);

    private static JsonObject Distinct() => new()
    {
        ["op"] = "distinct", ["input"] = new JsonObject { ["op"] = "scan", ["name"] = "t" }
    };

    private static JsonObject Aggregate(JsonNode input, string[] keys, bool repeatedCount = false)
    {
        var metrics = new JsonArray(new JsonObject { ["name"] = "n", ["fn"] = "count" });
        if (repeatedCount) metrics.Add(new JsonObject { ["name"] = "duplicate", ["fn"] = "count" });
        return new JsonObject { ["op"] = "aggregate", ["input"] = input,
            ["keys"] = new JsonArray(keys.Select(key => (JsonNode?)JsonValue.Create(key)).ToArray()), ["metrics"] = metrics };
    }

    private static JsonObject Project(JsonNode input, params (string Name, string Column)[] columns) => new()
    {
        ["op"] = "project", ["input"] = input,
        ["columns"] = new JsonArray(columns.Select(column => (JsonNode?)new JsonObject
            { ["name"] = column.Name, ["expr"] = Col(column.Column) }).ToArray())
    };

    private static JsonObject Filter(JsonNode input, JsonNode predicate) => new()
        { ["op"] = "filter", ["input"] = input, ["predicate"] = predicate };
    private static JsonObject Compare(string operation, JsonNode left, JsonNode right) => new()
        { ["op"] = operation, ["left"] = left, ["right"] = right };
    private static JsonObject Col(string name) => new() { ["col"] = name };
    private static JsonObject Lit(long? value) => new() { ["lit"] = value };
    private static JsonObject Floating(double value) => new() { ["lit"] = value };

    private static Schema PairSchema(bool wideA, bool wideB) => new([
        new Field("a", wideA ? Int64Type.Default : Int32Type.Default, true),
        new Field("b", wideB ? Int64Type.Default : Int32Type.Default, true)
    ], null);

    private static Row[] Fixture(bool wideA, bool wideB, int first)
    {
        bool wideKey = first == 0 ? wideA : wideB, wideValue = first == 0 ? wideB : wideA;
        long?[] keys = [null, wideKey ? long.MinValue : int.MinValue, -1, 0, 1,
            wideKey ? long.MaxValue : int.MaxValue];
        long?[] values = [null, wideValue ? long.MinValue : int.MinValue, 0,
            wideValue ? long.MaxValue : int.MaxValue];
        return keys.SelectMany((key, index) => values.Take(index % 4 + 1).Select(value => first == 0
            ? new Row(key, value) : new Row(value, key))).SelectMany(row => new[] { row, row, row }).Reverse().ToArray();
    }

    private static Row[] ManyGroups() => Enumerable.Range(0, 1103).SelectMany(key =>
        Enumerable.Range(0, key % 4 + 1).Select(value => new Row(key == 0 ? null : key,
            value == 0 ? null : long.MinValue + value))).SelectMany(row => new[] { row, row, row })
        .Concat([new Row(1, null)]).ToArray();

    private void Write(Row[] rows, Schema schema)
    {
        using var file = File.Create(Input);
        using var writer = new ArrowStreamWriter(file, schema);
        writer.WriteStart();
        foreach (var chunk in rows.Chunk(17))
        {
            using var batch = new RecordBatch(schema, [Column(chunk.Select(row => row.A), schema[0].DataType is Int64Type),
                Column(chunk.Select(row => row.B), schema[1].DataType is Int64Type)], chunk.Length);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    private static IArrowArray Column(IEnumerable<long?> values, bool wide)
    {
        if (wide)
        {
            var builder = new Int64Array.Builder();
            foreach (var value in values) if (value.HasValue) builder.Append(value.Value); else builder.AppendNull();
            return builder.Build();
        }
        var narrow = new Int32Array.Builder();
        foreach (var value in values) if (value.HasValue) narrow.Append(checked((int)value.Value)); else narrow.AppendNull();
        return narrow.Build();
    }

    private static string[] Schema(Relation relation) => relation.Schema.FieldsList.Select(field =>
        $"{field.Name}|{field.DataType.TypeId}|{field.IsNullable}").ToArray();

    private static string[] Read(Relation relation)
    {
        var values = new List<string>();
        foreach (var batch in relation.Read(default)) using (batch) values.AddRange(Values(batch));
        return values.ToArray();
    }

    private static string[] Values(RecordBatch batch) => Enumerable.Range(0, batch.Length).Select(row => string.Join("|",
        Enumerable.Range(0, batch.ColumnCount).Select(column => batch.Column(column) switch
        {
            Int32Array ints => ints.GetValue(row)?.ToString() ?? "NULL",
            Int64Array longs => longs.GetValue(row)?.ToString() ?? "NULL",
            _ => throw new InvalidOperationException()
        }))).ToArray();

    private void AssertClean(QueryMetrics? metrics, EngineOptions options)
    {
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 0, options.MaxMemoryBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    public void Dispose() => root.Delete(recursive: true);
}
