using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class LeftJoinCountTests
{
    private static readonly EngineOptions Options = new(BatchSize: 2);
    private QueryMetrics? metrics;

    private static Relation Bind(EngineOptions options, long?[] left, (long? Key, int? Value)[] right,
        bool narrow = false, string? column = "v", bool extra = false)
    {
        IArrowType type = narrow ? Int32Type.Default : Int64Type.Default;
        var key = new Field("k", type, true);
        var payload = new Field("v", Int32Type.Default, true);
        var ls = new Schema([new Field("id", Int32Type.Default, false), key], null);
        var rs = new Schema(narrow ? [key, payload] : [payload, key], null);
        var lhs = new Relation(ls, _ => left.Chunk(2).Select(rows => new RecordBatch(ls,
            [ArrowValues.Build(Int32Type.Default, Enumerable.Repeat<object>(1, rows.Length)), Keys(rows)], rows.Length)));
        var rhs = new Relation(rs, _ => right.Chunk(2).Select(rows =>
        {
            var keys = Keys(rows.Select(row => row.Key));
            var values = ArrowValues.Build(Int32Type.Default, rows.Select(row => (object?)row.Value));
            return new RecordBatch(rs, narrow ? [keys, values] : [values, keys], rows.Length);
        }));
        var input = JsonSerializer.SerializeToElement(new
        {
            op = "join", how = "left", keys = new[] { "k" }, left = true, right = false
        });
        var join = RelationalOps.Join(input, node => node.GetBoolean() ? lhs : rhs, options);
        var definitions = new List<object>
        {
            column is null ? new { fn = "count", name = "n" } : new { fn = "count", column, name = "n" }
        };
        if (extra) definitions.Add(new { fn = "count", name = "all" });
        var plan = JsonSerializer.SerializeToElement(new
        {
            op = "aggregate", input, keys = new[] { "k" }, metrics = definitions
        });
        return RelationalOps.Aggregate(plan, join, options);

        IArrowArray Keys(IEnumerable<long?> rows) => ArrowValues.Build(type,
            rows.Select(value => narrow ? (object?)checked((int?)value) : value));
    }

    private List<(long? Key, long Count)> Read(Relation relation, EngineOptions options)
    {
        var result = new List<(long?, long)>();
        foreach (var batch in QueryResources.Execute(relation, options, default, m => metrics = m))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                {
                    long? key = batch.Column(0) is Int32Array narrow ? narrow.GetValue(i) :
                        ((Int64Array)batch.Column(0)).GetValue(i);
                    result.Add((key, ((Int64Array)batch.Column(1)).GetValue(i)!.Value));
                }
        AssertReleased();
        return result;
    }

    private void AssertReleased()
    {
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MatchesMaterializedJoinAcrossBatchesAndKeyWidths(bool narrow)
    {
        long min = narrow ? int.MinValue : long.MinValue;
        long max = narrow ? int.MaxValue : long.MaxValue;
        long?[] left = [max, null, min, 1, 0, -1, max, null];
        (long?, int?)[] right = [(max, 1), (null, 1), (min, 2), (1, null), (max, null), (max, 1), (0, 0)];
        var plan = Bind(Options, left, right, narrow);
        var reference = Options with { FuseMultiAggregate = false };
        var ordinary = Bind(reference, left, right, narrow);
        Assert.True(plan.IsLeftJoinCount);
        Assert.False(ordinary.IsLeftJoinCount);
        Assert.True(QueryEngine.SchemaMatches(ordinary.Schema, plan.Schema));
        var result = Read(plan, Options);
        Assert.Equal([(max, 4L), (null, 0L), (min, 1L), (1L, 0L), (0L, 1L), (-1L, 0L)], result);
        Assert.Equal(Read(ordinary, reference), result);
        Assert.Equal(result, Read(plan, Options));
    }

    [Fact]
    public void EmptySidesAndSkewPreserveMultiplicity()
    {
        Assert.Empty(Read(Bind(Options, [], [(1, 1)]), Options));
        Assert.Equal([(2L, 0L), (null, 0L)], Read(Bind(Options, [2, null, 2], []), Options));
        var right = Enumerable.Repeat<(long?, int?)>((2, 1), 1024).ToArray();
        Assert.Equal([(2L, 3072L)], Read(Bind(Options, [2, 2, 2], right), Options));
    }

    [Fact]
    public void OtherCountsAndSpillKeepTheGeneralJoin()
    {
        long?[] left = [1, 2];
        (long?, int?)[] right = [(1, 1), (1, null)];
        foreach (string? column in new[] { null, "id", "k" })
        {
            var plan = Bind(Options, left, right, column: column);
            Assert.False(plan.IsLeftJoinCount);
            Assert.Equal([(1L, 2L), (2L, 1L)], Read(plan, Options));
        }
        Assert.False(Bind(Options, left, right, extra: true).IsLeftJoinCount);
        Assert.False(Bind(Options with { SpillDirectory = Path.GetTempPath() }, left, right).IsLeftJoinCount);
    }

    [Fact]
    public void HonorsBuildAndGroupLimitsEvenForNoncontributingRows()
    {
        var options = Options with { MaxStateRows = 1 };
        Assert.Throws<StateLimitException>(() => Read(Bind(options, [], [(null, 1), (1, null)]), options));
        AssertReleased();
        Assert.Throws<StateLimitException>(() => Read(Bind(options, [1, null], []), options));
        AssertReleased();
        options = Options with { MaxMemoryBytes = 64 };
        Assert.Throws<StateLimitException>(() => Read(Bind(options, [1], [(1, 1)]), options));
        AssertReleased();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AbandonedOutputReleasesStateAndCanBeRerun(bool cancel)
    {
        var plan = Bind(Options, [1, 2, 3], [(1, 1)]);
        using var stop = new CancellationTokenSource();
        using (var reader = QueryResources.Execute(plan, Options, stop.Token, m => metrics = m).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            reader.Current.Dispose();
            if (cancel)
            {
                stop.Cancel();
                Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
            }
        }
        AssertReleased();
        Assert.Equal(3, Read(plan, Options).Count);
    }
}
