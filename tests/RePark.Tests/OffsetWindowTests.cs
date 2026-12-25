using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class OffsetWindowTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-offset-window-");
    private string Spill => Path.Combine(root.FullName, "spill");
    private EngineOptions Options => new(BatchSize: 3, MaxStateRows: 17, MaxMemoryBytes: 128 * 1024,
        SpillDirectory: Spill, MaxSpillBytes: 8 * 1024 * 1024);
    private sealed record Row(int Id, int? Partition, int? Order, string? Value);
    private static readonly Schema Schema = new([
        new Field("id", Int32Type.Default, false), new Field("p", Int32Type.Default, true),
        new Field("o", Int32Type.Default, true), new Field("value", StringType.Default, true)
    ], null);

    [Theory]
    [InlineData(1, false)]
    [InlineData(3, false)]
    [InlineData(7, true)]
    public void SharedRankLagAndLeadSortMatchesReferenceAcrossPartitionsAndPages(int batchSize, bool descending)
    {
        var rows = Enumerable.Range(0, 137).Select(i => new Row(i, i % 19 == 0 ? null : i % 3,
            i % 7 == 0 ? null : i % 5, i % 11 == 0 ? null : $"text-{i}")).Reverse().ToArray();
        var options = Options with { BatchSize = batchSize };
        object[] specs = [Spec("row_number", descending: descending), Spec("rank", descending: descending),
            Spec("dense_rank", descending: descending), Spec("lag", "value", 1, descending: descending),
            Spec("lead", "value", 2, "fallback", descending), Spec("lag", "id", -1, -7, descending),
            Spec("lead", "id", 0, descending: descending)];
        QueryMetrics? metrics = null;
        var query = Bind(Input(rows), specs, options, result => metrics = result);
        var actual = Read(query);
        var expected = new List<string>();
        foreach (var partition in rows.GroupBy(row => row.Partition).OrderBy(group => group.Key))
        {
            var ordered = descending ? partition.OrderBy(row => row.Order is null ? 1 : 0)
                .ThenByDescending(row => row.Order).ToArray() : partition.OrderBy(row => row.Order is null ? 1 : 0)
                .ThenBy(row => row.Order).ToArray();
            int rank = 0, dense = 0;
            for (int i = 0; i < ordered.Length; i++)
            {
                if (i == 0 || ordered[i].Order != ordered[i - 1].Order) { rank = i + 1; dense++; }
                expected.Add(Join([ordered[i].Id, ordered[i].Partition, ordered[i].Order, ordered[i].Value,
                    i + 1, rank, dense, i == 0 ? null : ordered[i - 1].Value,
                    i + 2 < ordered.Length ? ordered[i + 2].Value : "fallback",
                    i + 1 < ordered.Length ? ordered[i + 1].Id : -7, ordered[i].Id]));
            }
        }
        Assert.Equal(expected, actual);
        Assert.True(metrics!.SpillRuns > 1);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData("lag", 2147483647)]
    [InlineData("lead", 2147483647)]
    [InlineData("lag", -2147483647)]
    [InlineData("lead", -2147483647)]
    public void HugeSignedOffsetsAllocateOnlyObservedRowsAndResetDefaultsAtPartitions(string function, int offset)
    {
        var rows = Enumerable.Range(0, 9).Select(i => new Row(i, i / 3, i, i.ToString())).ToArray();
        QueryMetrics? metrics = null;
        var actual = Read(Bind(Input(rows), [Spec(function, "id", offset, -91)], Options, result => metrics = result));
        Assert.Equal(rows.Select(row => Join([row.Id, row.Partition, row.Order, row.Value, -91])), actual);
        AssertClean(metrics!, Options);
    }

    [Fact]
    public void LiteralDefaultsUseSourceTypeAndOffsetZeroPreservesNullability()
    {
        var decimalType = new Decimal128Type(38, 3);
        var timestampType = new TimestampType(TimeUnit.Nanosecond, "UTC");
        var schema = new Schema([new Field("id", Int32Type.Default, false), new Field("money", decimalType, false),
            new Field("stamp", timestampType, false), new Field("day", Date32Type.Default, false)], null);
        var input = new Relation(schema, Rows);
        object[] specs = [Spec("lag", "money", 1, 1, partition: [], orderColumn: "id"),
            Spec("lead", "stamp", 1, new { type = "timestamp", value = -17L, unit = "ns", timezone = "UTC" }, partition: [], orderColumn: "id"),
            Spec("lag", "day", 1, new { type = "date32", days = -1 }, partition: [], orderColumn: "id"),
            Spec("lead", "id", 0, partition: [], orderColumn: "id")];
        QueryMetrics? metrics = null;
        var query = Bind(input, specs, Options, result => metrics = result);
        Assert.False(query.Schema[4].IsNullable);
        Assert.False(query.Schema[5].IsNullable);
        Assert.False(query.Schema[7].IsNullable);
        var result = Read(query);
        Assert.Equal(["0|1000|1000000001|3|1000|1000000002|-1|0", "1|2000|1000000002|4|1000|-17|3|1"], result);
        AssertClean(metrics!, Options);

        IEnumerable<RecordBatch> Rows(CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            yield return new RecordBatch(schema, [ArrowValues.Build(Int32Type.Default, [0, 1]),
                ArrowValues.Build(decimalType, [(Int128)1000, (Int128)2000]),
                ArrowValues.Build(timestampType, [1_000_000_001L, 1_000_000_002L]),
                ArrowValues.Build(Date32Type.Default, [3, 4])], 2);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CancellationAndEarlyDisposalReleaseBufferedRowsAndKeepRetainedOutput(bool cancel)
    {
        var rows = Enumerable.Range(0, 111).Select(i => new Row(i, 0, i, new string('a', 111))).Reverse().ToArray();
        QueryMetrics? metrics = null;
        var options = Options with { BatchSize = 1 };
        using var cancellation = new CancellationTokenSource();
        using var iterator = Bind(Input(rows), [Spec("lag", "value", 2), Spec("lead", "value", 3)], options,
            result => metrics = result).Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var batch = iterator.Current;
        string retained = Join(Enumerable.Range(0, batch.ColumnCount).Select(column => ArrowValues.Get(batch.Column(column), 0)));
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        iterator.Dispose();
        Assert.Equal(retained, Join(Enumerable.Range(0, batch.ColumnCount).Select(column => ArrowValues.Get(batch.Column(column), 0))));
        AssertClean(metrics!, options);
    }

    [Fact]
    public void ActualBufferStateMemoryAndSpillLimitsFailCleanly()
    {
        var rows = Enumerable.Range(0, 91).Select(i => new Row(i, 0, i, i.ToString())).ToArray();
        foreach (var options in new[] { Options, Options with { MaxMemoryBytes = 1024 }, Options with { MaxSpillBytes = 1 } })
        {
            QueryMetrics? metrics = null;
            Assert.Throws<StateLimitException>(() => Read(Bind(Input(rows), [Spec("lead", "id", int.MaxValue)], options,
                result => metrics = result)));
            AssertClean(metrics!, options);
        }
        Assert.Throws<ArgumentOutOfRangeException>(() => Bind(Input(rows), [Spec("lag", "id", int.MinValue)], Options, _ => { }));
        Assert.Throws<ArgumentException>(() => Bind(Input(rows), [new { fn = "lag", column = "id", partition = new[] { "p" },
            order = new[] { new { column = "o" } }, @default = new { col = "id" } }], Options, _ => { }));
    }

    private static object Spec(string function, string? column = null, int offset = 1, object? fallback = null,
        bool descending = false, string[]? partition = null, string orderColumn = "o") => new
    {
        fn = function, column, offset, @default = new { lit = fallback }, partition = partition ?? ["p"],
        order = new[] { new { column = orderColumn, descending, nullsFirst = false } }
    };

    private static Relation Input(Row[] rows) => new(Schema, ct => Read(ct, rows));
    private static IEnumerable<RecordBatch> Read(CancellationToken ct, Row[] rows)
    {
        foreach (var chunk in rows.Chunk(4))
        {
            ct.ThrowIfCancellationRequested();
            yield return new RecordBatch(Schema, [ArrowValues.Build(Int32Type.Default, chunk.Select(row => (object?)row.Id)),
                ArrowValues.Build(Int32Type.Default, chunk.Select(row => (object?)row.Partition)),
                ArrowValues.Build(Int32Type.Default, chunk.Select(row => (object?)row.Order)),
                ArrowValues.Build(StringType.Default, chunk.Select(row => (object?)row.Value))], chunk.Length);
        }
    }

    private static Relation Bind(Relation input, object[] specs, EngineOptions options, Action<QueryMetrics> done)
    {
        var planner = new RelationalOps.WindowPlanner(input.Schema, input.Schema.FieldsList.Select(field => field.Name).ToHashSet(StringComparer.Ordinal));
        foreach (var spec in specs) planner.Add(JsonSerializer.SerializeToElement(spec));
        var relation = planner.Apply(input, options);
        return new(relation.Schema, ct => QueryResources.Execute(relation, options, ct, done));
    }

    private static string[] Read(Relation relation)
    {
        var values = new List<string>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    values.Add(Join(Enumerable.Range(0, batch.ColumnCount).Select(column => ArrowValues.Get(batch.Column(column), row))));
        return values.ToArray();
    }

    private static string Join(IEnumerable<object?> values) => string.Join("|", values.Select(value => value?.ToString() ?? "NULL"));

    private void AssertClean(QueryMetrics metrics, EngineOptions options)
    {
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 0, options.MaxMemoryBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    public void Dispose() => root.Delete(true);
}
