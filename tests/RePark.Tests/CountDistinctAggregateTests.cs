using System.Numerics;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class CountDistinctAggregateTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-count-distinct-");
    private string InputPath => Path.Combine(root.FullName, "input.arrows");
    private string SpillPath => Path.Combine(root.FullName, "spill");

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void BufferedTextGroupsMatchPageReductionAcrossBatchesAndSpill(bool spill)
    {
        const int length = 1937;
        var labels = new object?[] { "z", "a😀", "a\ue000", "", null, "a😀x" };
        var rows = Enumerable.Range(0, length).ToArray();
        Write([new("v", Int64Type.Default, true), new("key", Int32Type.Default, true),
            new("label", StringType.Default, true)],
            [rows.Select(i => i / 7 % 6 == 4 || i % 11 == 0 ? null :
                (object?)(i % 3 == 0 ? long.MinValue : long.MaxValue)).ToArray(),
             rows.Select(i => i / 7 % 5 == 0 ? null : (object?)(i / 7 % 17)).ToArray(),
             rows.Select(i => labels[i / 7 % labels.Length]).ToArray()], frameSize: 29);
        var metrics = new[] { Metric("count_distinct", "v", "n") };
        string[] keys = ["label", "key"];
        var options = Options(true) with { MaxStateRows = spill ? 57 : 4096, MaxMemoryBytes = 8 << 20 };
        var reference = Bind(metrics, keys, options with { CompactStringGroups = false });
        QueryMetrics? observed = null;
        var candidate = Bind(metrics, keys, options, m => observed = m);
        Assert.Equal(Read(reference), Read(candidate));
        Assert.Equal(spill, observed!.SpillRuns > 0);
        AssertClean(observed);
        using var stop = new CancellationTokenSource();
        using var reader = candidate.Read(stop.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var first = reader.Current;
        stop.Cancel();
        Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        reader.Dispose();
        Assert.InRange(first.Length, 1, options.BatchSize);
        Assert.Equal(0, ((Int64Array)first.Column(2)).GetValue(0));
        AssertClean(observed);
        AssertNoSpillFiles();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SpilledCompositeGroupsMatchHashAcrossPagesAndRetainOutput(bool duplicateAlias)
    {
        const int size = 385;
        var rows = Enumerable.Range(0, size).ToArray();
        var labels = new object?[] { null, "", "a", "a😀", "a\ue000" };
        var keys = new object?[] { null, 0L, long.MinValue, long.MaxValue };
        Write([new("label", StringType.Default, true), new("k", Int64Type.Default, true),
            new("v", Int32Type.Default, true)],
            [rows.Select(i => labels[i % labels.Length]).ToArray(),
                rows.Select(i => keys[i % keys.Length]).ToArray(),
                rows.Select(i => i % 5 == 0 || i % 13 == 0 ? null : (object?)(i % 3)).ToArray()], frameSize: 11);
        var count = Metric("count_distinct", "v", "suppliers");
        Dictionary<string, object>[] metrics = duplicateAlias
            ? [count, Metric("count_distinct", "v", "again")] : [count];
        var expected = Read(Bind(metrics, ["label", "k"], Options(false)));
        QueryMetrics? counters = null;
        var query = Bind(metrics, ["label", "k"], Options(true), m => counters = m);
        Assert.Equal(expected, Read(query));
        Assert.True(counters!.SpillRuns > 0);
        AssertClean(counters);
        AssertNoSpillFiles();

        using var pages = query.Read(default).GetEnumerator();
        Assert.True(pages.MoveNext());
        using var first = pages.Current;
        pages.Dispose();
        Assert.Equal("suppliers", first.Schema[2].Name);
        Assert.False(first.Schema[2].IsNullable);
        Assert.True(first.Length > 0);
        Assert.InRange(((Int64Array)first.Column(2)).GetValue(0)!.Value, 0L, 3L);
        AssertClean(counters);
        AssertNoSpillFiles();
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void GlobalAndGroupedCountsExcludeNullsRetainAllNullGroupsAndShareAliases(bool grouped, bool spill)
    {
        const int length = 377;
        var keys = Enumerable.Range(0, length).Select(i => i % 17 == 0 ? null : (object?)(i % 7)).ToArray();
        var labels = Enumerable.Range(0, length).Select(i => i % 5 == 0 ? null : (object?)(i % 2 == 0 ? "a" : "b")).ToArray();
        var values = Enumerable.Range(0, length).Select(i => i % 7 == 6 || i % 11 == 0 ? null : (object?)(i % 19)).ToArray();
        Write([new("k", Int32Type.Default, true), new("g", StringType.Default, true), new("v", Int32Type.Default, true)],
            [keys, labels, values]);
        var definitions = new[] { Metric("count_distinct", "v", "unique"), Metric("count_distinct", "v", "again"),
            Metric("count", "v", "present"), Metric("count", null, "rows") };
        QueryMetrics? counters = null;
        var query = Bind(definitions, grouped ? ["k", "g"] : [], Options(spill), m => counters = m);
        Assert.False(query.Schema[grouped ? 2 : 0].IsNullable);
        var actual = Read(query);
        var groups = Enumerable.Range(0, length).GroupBy(i => grouped ? (keys[i], labels[i]) : (null, null));
        var expected = groups.Select(group => string.Join("|", (grouped
            ? new[] { Text(group.Key.Item1), Text(group.Key.Item2) } : []).Concat(new[] {
                group.Select(i => values[i]).Where(v => v is not null).Distinct().LongCount().ToString(),
                group.Select(i => values[i]).Where(v => v is not null).Distinct().LongCount().ToString(),
                group.LongCount(i => values[i] is not null).ToString(), group.LongCount().ToString() })))
            .Order(StringComparer.Ordinal).ToArray();
        Assert.Equal(expected, actual);
        AssertClean(counters!);
        if (spill) Assert.True(counters!.SpillRuns > 0);
    }

    [Theory]
    [InlineData("int", false)] [InlineData("int", true)]
    [InlineData("long", false)] [InlineData("long", true)]
    [InlineData("double", false)] [InlineData("double", true)]
    [InlineData("string", false)] [InlineData("string", true)]
    [InlineData("boolean", false)] [InlineData("boolean", true)]
    [InlineData("decimal", false)] [InlineData("decimal", true)]
    [InlineData("date", false)] [InlineData("date", true)]
    [InlineData("timestamp", false)] [InlineData("timestamp", true)]
    [InlineData("null", false)] [InlineData("null", true)]
    public void SupportedScalarTypesMatchExactEqualityAcrossSlicedBatches(string kind, bool spill)
    {
        IArrowType type = kind switch
        {
            "int" => Int32Type.Default, "long" => Int64Type.Default, "double" => DoubleType.Default,
            "string" => StringType.Default, "boolean" => BooleanType.Default, "decimal" => new Decimal128Type(38, 20),
            "date" => Date32Type.Default, "timestamp" => new TimestampType(TimeUnit.Nanosecond, "UTC"),
            _ => NullType.Default
        };
        Int128 wide = (Int128)BigInteger.Pow(10, 37);
        object?[] pattern = kind switch
        {
            "int" or "date" => [null, int.MinValue, 7, 7, int.MaxValue],
            "long" or "timestamp" => [null, long.MinValue + 1, 7L, 7L, long.MaxValue],
            "double" => [null, 0.0, -0.0, double.NaN, BitConverter.Int64BitsToDouble(unchecked((long)0xfff8000000000001)),
                double.PositiveInfinity, double.NegativeInfinity, 7.0, 7.0],
            "string" => [null, "", "a.b", "🍎", "a.b", "é", "e\u0301"],
            "boolean" => [null, true, false, true],
            "decimal" => [null, wide, wide, -wide, (Int128)1],
            _ => [null]
        };
        var values = Enumerable.Range(0, 179).Select(i => pattern[i % pattern.Length]).ToArray();
        Write([new("v", type, true)], [values], 43);
        QueryMetrics? counters = null;
        using var batch = Assert.Single(Bind([Metric("count_distinct", "v", "n")], [], Options(spill),
            m => counters = m).Read(default));
        Assert.Equal(values.Where(v => v is not null).Distinct().LongCount(), ((Int64Array)batch.Column(0)).GetValue(0));
        AssertClean(counters!);
    }

    [Theory]
    [InlineData(false)] [InlineData(true)]
    public void MixedMetricsKeepFloatingAdditionAndOrderedTieEncounterOrder(bool spill)
    {
        object?[] values = [2, 0, 1, 1, 0, 2];
        object?[] doubles = [1e16, 1.0, -1e16, 1e16, 1.0, -1e16];
        object?[] payloads = ["first", "second", "third", "fourth", "fifth", "sixth"];
        Write([new("v", Int32Type.Default, false), new("d", DoubleType.Default, false),
            new("p", StringType.Default, false), new("o", Int32Type.Default, false)],
            [values, doubles, payloads, Enumerable.Repeat<object?>(1, 6).ToArray()]);
        var ordinary = new[] { Metric("sum", "d", "s"), Metric("avg", "d", "a"),
            Metric("min_by", "p", "first", "o"), Metric("max_by", "p", "also_first", "o"), Metric("count", null, "rows") };
        string expected = Assert.Single(Read(Bind(ordinary, [], Options(spill))));
        string actual = Assert.Single(Read(Bind([Metric("count_distinct", "v", "unique"), .. ordinary], [], Options(spill))));
        Assert.Equal("3|" + expected, actual);
        Assert.EndsWith("first|first|6", actual);
    }

    [Theory]
    [InlineData(false)] [InlineData(true)]
    public void MixedIntegerPrefixOverflowIsNeverHiddenByValueSorting(bool spill)
    {
        Write([new("v", Int32Type.Default, false), new("n", Int64Type.Default, false)],
            [[2, 0, 1], [long.MaxValue, 1L, -1L]]);
        QueryMetrics? counters = null;
        var query = Bind([Metric("count_distinct", "v", "u"), Metric("sum", "n", "s")], [], Options(spill),
            m => counters = m);
        Assert.Throws<OverflowException>(() => Read(query));
        AssertClean(counters!);
        AssertNoSpillFiles();
    }

    [Theory]
    [InlineData(false, false)] [InlineData(false, true)]
    [InlineData(true, false)] [InlineData(true, true)]
    public void EmptyInputsHaveOneZeroGlobalAndNoGroupedRows(bool grouped, bool spill)
    {
        Write([new("k", Int32Type.Default, true), new("v", Int64Type.Default, true)], [[], []]);
        var query = Bind([Metric("count_distinct", "v", "u"), Metric("count", null, "n"), Metric("sum", "v", "s")],
            grouped ? ["k"] : [], Options(spill));
        Assert.Equal(grouped ? [] : new[] { "0|0|null" }, Read(query));
    }

    [Fact]
    public void HashStateIsBoundedAndSpillingHandlesMoreDistinctValues()
    {
        Write([new("v", Int32Type.Default, false)], [Enumerable.Range(0, 257).Cast<object?>().ToArray()]);
        QueryMetrics? counters = null;
        var definitions = new[] { Metric("count_distinct", "v", "n") };
        Assert.Throws<StateLimitException>(() => Read(Bind(definitions, [], Options(false) with { MaxStateRows = 8 },
            m => counters = m)));
        AssertClean(counters!);
        Assert.Equal(["257"], Read(Bind(definitions, [], Options(true) with { MaxStateRows = 8 }, m => counters = m)));
        Assert.True(counters!.SpillRuns > 1);
        AssertClean(counters);
        AssertNoSpillFiles();
        Assert.Throws<StateLimitException>(() => Read(Bind(definitions, [], Options(true) with
            { MaxMemoryBytes = 64 }, m => counters = m)));
        AssertClean(counters!);
        Assert.Throws<StateLimitException>(() => Read(Bind(definitions, [], Options(true) with
            { MaxSpillBytes = 128 }, m => counters = m)));
        AssertClean(counters!);
        AssertNoSpillFiles();
    }

    [Fact]
    public void CancellationAndEarlyDisposalReleaseSnapshotsAndSortRuns()
    {
        var values = Enumerable.Range(0, 513).Cast<object?>().ToArray();
        Write([new("k", Int32Type.Default, false), new("v", Int32Type.Default, false)], [values, values]);
        var definitions = new[] { Metric("count_distinct", "v", "u"), Metric("count", null, "n") };
        QueryMetrics? counters = null;
        var query = Bind(definitions, ["k"], Options(true), m => counters = m);
        using (var enumerator = query.Read(default).GetEnumerator())
        {
            Assert.True(enumerator.MoveNext());
            enumerator.Current.Dispose();
        }
        AssertClean(counters!);
        AssertNoSpillFiles();
        using var cancellation = new CancellationTokenSource();
        using (var enumerator = query.Read(cancellation.Token).GetEnumerator())
        {
            Assert.True(enumerator.MoveNext());
            enumerator.Current.Dispose();
            cancellation.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => enumerator.MoveNext());
        }
        AssertClean(counters!);
        AssertNoSpillFiles();
    }

    [Fact]
    public void IndependentDistinctColumnsAndUnsupportedArgumentFormsRejectClearly()
    {
        Write([new("v", Int32Type.Default, false), new("w", Int32Type.Default, false)], [[1], [2]]);
        Assert.Contains("one distinct input column", Assert.Throws<ArgumentException>(() =>
            Bind([Metric("count_distinct", "v", "v"), Metric("count_distinct", "w", "w")], [], Options(false))).Message);
        Assert.Contains("input column", Assert.Throws<ArgumentException>(() =>
            Bind([Metric("count_distinct", null, "n")], [], Options(false))).Message);
        var expression = Metric("count_distinct", null, "n");
        expression["expr"] = new Dictionary<string, string> { ["col"] = "v" };
        Assert.Contains("named input column", Assert.Throws<ArgumentException>(() => Bind([expression], [], Options(false))).Message);
        Assert.Contains("does not accept", Assert.Throws<ArgumentException>(() =>
            Bind([Metric("count_distinct", "v", "n", "w")], [], Options(false))).Message);
    }

    private EngineOptions Options(bool spill) => new(BatchSize: 7, MaxStateRows: spill ? 13 : 4096,
        MaxMemoryBytes: 256 * 1024, SpillDirectory: spill ? SpillPath : null, MaxSpillBytes: 32 * 1024 * 1024);

    private Relation Bind(Dictionary<string, object>[] metrics, string[] keys, EngineOptions options,
        Action<QueryMetrics>? completed = null) => QueryEngine.Bind(JsonSerializer.SerializeToElement(new
        { op = "aggregate", keys, metrics, input = new { op = "scan", name = "t" } }),
        new Dictionary<string, string> { ["t"] = InputPath }, options, completed);

    private static Dictionary<string, object> Metric(string function, string? column, string name, string? order = null)
    {
        var result = new Dictionary<string, object> { ["fn"] = function, ["name"] = name };
        if (column is not null) result["column"] = column;
        if (order is not null) result["orderBy"] = order;
        return result;
    }

    private void Write(Field[] fields, object?[][] values, int frameSize = 37)
    {
        var schema = new Schema(fields, null);
        using var stream = File.Create(InputPath);
        using var writer = new ArrowStreamWriter(stream, schema);
        writer.WriteStart();
        int length = values[0].Length;
        for (int start = 0; start < length; start += frameSize)
        {
            int count = Math.Min(frameSize, length - start);
            using var batch = new RecordBatch(schema, values.Select((column, index) =>
                ArrowValues.Build(fields[index].DataType, column.Skip(start).Take(count))), count);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    private static string[] Read(Relation query)
    {
        var result = new List<string>();
        foreach (var batch in query.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    result.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount)
                        .Select(column => Text(ArrowValues.Get(batch.Column(column), row)))));
        return result.Order(StringComparer.Ordinal).ToArray();
    }

    private static string Text(object? value) => value is double number
        ? BitConverter.DoubleToInt64Bits(number).ToString() : value?.ToString() ?? "null";

    private static void AssertClean(QueryMetrics metrics)
    {
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    private void AssertNoSpillFiles() => Assert.True(!Directory.Exists(SpillPath) || !Directory.EnumerateFileSystemEntries(SpillPath).Any());
    public void Dispose() => root.Delete(true);
}
