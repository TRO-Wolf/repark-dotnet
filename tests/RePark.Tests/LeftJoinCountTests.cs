using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class LeftJoinCountTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-left-count-");
    public void Dispose() => root.Delete(true);

    private static readonly EngineOptions Options = new(BatchSize: 2);
    private QueryMetrics? metrics;

    private static Relation Bind(EngineOptions options, long?[] left, (long? Key, int? Value)[] right,
        bool narrow = false, string? column = "v", bool extra = false, long? footerRows = null, Action? onLeft = null)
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
        if (footerRows is long bound)
        {
            var projected = new Schema([key], null);
            lhs = new Relation(projected, _ =>
            {
                onLeft?.Invoke();
                return left.Chunk(options.BatchSize).Select(rows =>
                    new RecordBatch(projected, [Keys(rows)], rows.Length));
            }) { Estimate = _ => new RelationEstimate(bound, bound * 8, true, "parquet-footer") };
            rhs = rhs with { Estimate = _ => new RelationEstimate(right.Length, right.Length * 12, false, "parquet-footer") };
        }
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
    [InlineData(true)]
    [InlineData(false)]
    public void BoundedProbeCountsLargeRightStreamIntoSmallNullableLeftSide(bool narrow)
    {
        var options = new EngineOptions(BatchSize: 32, MaxStateRows: 128, MaxMemoryBytes: 8 << 20,
            SpillDirectory: root.FullName);
        long min = narrow ? int.MinValue : long.MinValue;
        long?[] left = [min, null, 2, 0, min, null, 1];
        var right = Enumerable.Repeat<(long?, int?)>((min, 1), 512)
            .Concat([(null, 7), (min, null), (1, null), (0, 0), (3, 1)]).ToArray();
        var plan = Bind(options, left, right, narrow, footerRows: left.Length);
        Assert.True(plan.IsLeftJoinCount);
        var result = Read(plan, options);
        Assert.Equal([(min, 1024L), (null, 0L), (2L, 0L), (0L, 1L), (1L, 0L)], result);
        Assert.Equal(0, metrics!.SpillBytesWritten);
        Assert.Equal(result, Read(plan, options));
        var reference = options with { FuseMultiAggregate = false };
        var ordinary = Bind(reference, left, right, narrow, footerRows: left.Length);
        Assert.Equal(Read(ordinary, reference).Order(), result.Order());
        Assert.Empty(root.EnumerateFileSystemInfos());
        Assert.Empty(Read(Bind(options, [], right, narrow, footerRows: 0), options));
        Assert.All(Read(Bind(options, left, [], narrow, footerRows: left.Length), options),
            row => Assert.Equal(0, row.Count));
    }

    [Theory]
    [InlineData(4)]
    [InlineData(400)]
    public void BoundedRefusalReplaysPrefixPendingBatchAndTailExactlyOnce(long estimate)
    {
        var options = new EngineOptions(BatchSize: 19, MaxStateRows: 128, MaxMemoryBytes: 8 << 20,
            SpillDirectory: root.FullName);
        var left = Enumerable.Range(0, 300).Select(i => (long?)i).ToArray();
        (long?, int?)[] right = [(0, 1), (125, 4), (125, 4), (299, 2)];
        int reads = 0;
        var plan = Bind(options, left, right, footerRows: estimate, onLeft: () => reads++);
        var result = Read(plan, options);
        Assert.Equal(1, reads);
        Assert.True(metrics!.SpillRuns > 0);
        Assert.Equal(left.Select(key => (key, key switch { 0 or 299 => 1L, 125 => 2L, _ => 0L })), result.Order());
        Assert.Empty(root.EnumerateFileSystemInfos());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ConsecutiveKeysSpillOnlyMatchingOffsetsAcrossFourRanges(bool narrow)
    {
        var options = new EngineOptions(BatchSize: 37, MaxStateRows: 128, MaxMemoryBytes: 8 << 20,
            SpillDirectory: root.FullName);
        long first = narrow ? int.MinValue : long.MaxValue - 401;
        var left = Enumerable.Range(0, 402).Select(i => (long?)(first + i)).ToArray();
        var right = Enumerable.Repeat<(long? Key, int? Value)>((first + 129, 7), 1025)
            .Concat([(null, 1), (first, 1), (first + 127, null), (first + 128, 2), (first + 256, 0),
                (first + 401, 7), (first + 401, 1), (narrow ? int.MaxValue : long.MinValue, 1)]).ToArray();
        var plan = Bind(options, left, right, narrow, footerRows: 400);
        var expected = left.Select((key, i) => (key, i switch
        {
            0 or 128 or 256 => 1L, 129 => 1025L, 401 => 2L, _ => 0L
        })).ToList();
        Assert.Equal(expected, Read(plan, options));
        Assert.Equal(3, metrics!.SpillRuns);
        Assert.Empty(root.EnumerateFileSystemInfos());
        using var stop = new CancellationTokenSource();
        using (var reader = QueryResources.Execute(plan, options, stop.Token, m => metrics = m).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            reader.Current.Dispose();
            stop.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        }
        AssertReleased();
        Assert.Empty(root.EnumerateFileSystemInfos());
        var tiny = options with { MaxSpillBytes = 1 };
        Assert.Throws<StateLimitException>(() => Read(Bind(tiny, left, right, narrow, footerRows: 402), tiny));
        AssertReleased();
        Assert.Empty(root.EnumerateFileSystemInfos());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void RangeRefusalReconstructsOnlyTheVerifiedPrefix(int refusal)
    {
        var options = new EngineOptions(BatchSize: 19, MaxStateRows: 128, MaxMemoryBytes: 8 << 20,
            SpillDirectory: root.FullName);
        var left = Enumerable.Range(0, refusal == 3 ? 600 : 300).Select(i => (long?)(i - 40)).ToArray();
        if (refusal != 3) left[201] = refusal switch { 0 => null, 1 => 160L, _ => 999L };
        (long? Key, int? Value)[] right = [(-40, 1), (160, 2), (160, 3), (null, 1), (999, 0), (259, 1), (559, 2)];
        int reads = 0;
        var plan = Bind(options, left, right, footerRows: 300, onLeft: () => reads++);
        var expected = left.GroupBy(k => k).Select(g => (g.Key, g.LongCount() *
            right.LongCount(r => r.Key.HasValue && r.Key == g.Key))).Order();
        Assert.Equal(expected, Read(plan, options).Order());
        Assert.Equal(1, reads);
        Assert.Empty(root.EnumerateFileSystemInfos());
    }

    [Fact]
    public void BoundedCountCanBeCancelledAndReused()
    {
        var options = Options with { SpillDirectory = root.FullName };
        var plan = Bind(options, [0, 1, 2, 3], [(3, 1)], footerRows: 4);
        using var stop = new CancellationTokenSource();
        using (var reader = QueryResources.Execute(plan, options, stop.Token, m => metrics = m).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            reader.Current.Dispose();
            stop.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        }
        AssertReleased();
        Assert.Equal(4, Read(plan, options).Count);
        Assert.Empty(root.EnumerateFileSystemInfos());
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
