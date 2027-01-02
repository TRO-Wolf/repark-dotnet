using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class DecimalGroupRunTests
{
    [Theory]
    [InlineData(false, 511, 0)]
    [InlineData(false, 512, 4096)]
    [InlineData(true, 511, 0)]
    [InlineData(true, 512, 4096)]
    public void SlicedKeysSelectReductionByAdjacentMatches(bool wide, int repeats, int parallelRows)
    {
        const int length = 4096;
        var keys = Enumerable.Range(0, length).Select(i => Math.Min(i, length - repeats - 1)).ToArray();
        // A prefix outside the slice would push the below-threshold case over the boundary.
        int[] padded = [.. Enumerable.Repeat(-1, 1024), .. keys];
        using IArrowArray k = wide
            ? new Int64Array.Builder().AppendRange(padded.Select(i => long.MaxValue - (i + 1L))).Build()
            : new Int32Array.Builder().AppendRange(padded).Build();
        var type = new Decimal128Type(38, 0);
        var values = new Decimal128Array.Builder(type);
        for (int i = 0; i < length + 3; i++) DecimalMath.Append(values, i < 3 ? 0 : 1);
        using var v = values.Build();
        var schema = new Schema([new Field("k", k.Data.DataType, false), new Field("v", type, false)], null);
        var source = new Relation(schema, _ => [new RecordBatch(schema,
            [ArrowArrayFactory.SliceShared(k, 1024, length), ArrowArrayFactory.SliceShared(v, 3, length)], length)]);
        var options = new EngineOptions(BatchSize: length) { ExecutionParallelism = 4 };
        var query = Bind(source, options);
        QueryMetrics? metrics = null;
        using var result = Assert.Single(QueryResources.Execute(query, options, default, m => metrics = m));
        Assert.Equal(length - repeats, result.Length);
        var totals = (Decimal128Array)result.Column(1);
        Assert.Equal((Int128)1, DecimalMath.Read(totals, 0));
        Assert.Equal((Int128)(repeats + 1), DecimalMath.Read(totals, result.Length - 1));
        Assert.Equal(parallelRows, metrics!.ParallelAggregateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ScatteredGroupsReleaseStateOnRefusalOrCancellation(bool cancel)
    {
        const int length = 8192;
        var type = new Decimal128Type(18, 2);
        var schema = new Schema([new Field("k", Int32Type.Default, false), new Field("v", type, false)], null);
        using var stop = new CancellationTokenSource();
        var source = new Relation(schema, Read);
        var options = new EngineOptions(BatchSize: length) { ExecutionParallelism = 4, MaxStateRows = cancel ? 128 : 127 };
        QueryMetrics? metrics = null;
        using var reader = QueryResources.Execute(Bind(source, options), options, stop.Token, m => metrics = m)
            .GetEnumerator();
        if (cancel) Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        else Assert.Throws<StateLimitException>(() => reader.MoveNext());
        Assert.True(metrics!.PeakMemoryBytes > 0);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(0, metrics.ParallelAggregateRows);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            var keys = new Int32Array.Builder();
            var values = new Decimal128Array.Builder(type);
            for (int i = 0; i < length; i++)
            {
                keys.Append(i % 128);
                DecimalMath.Append(values, i);
            }
            yield return new RecordBatch(schema, [keys.Build(), values.Build()], length);
            if (cancel) stop.Cancel();
            token.ThrowIfCancellationRequested();
        }
    }

    [Fact]
    public async Task DecimalPagesCanBeReusedAfterEarlyDisposalAndConcurrentQueries()
    {
        var type = new Decimal128Type(18, 0);
        var schema = new Schema([new Field("k", Int32Type.Default, false), new Field("v", type, false)], null);
        var options = new EngineOptions(BatchSize: 512, MaxStateRows: 50_000, MaxMemoryBytes: 32 << 20);
        Run(107, stopEarly: true);
        await Task.WhenAll(Enumerable.Range(1, 4).Select(id => Task.Run(() => Run(-id, stopEarly: false))));
        Run(0, stopEarly: false);

        void Run(int value, bool stopEarly)
        {
            const int length = 41_005;
            var source = new Relation(schema, _ =>
            {
                var k = new Int32Array.Builder().AppendRange(Enumerable.Range(0, length));
                var v = new Decimal128Array.Builder(type);
                for (int i = 0; i < length; i++) DecimalMath.Append(v, value);
                return [new RecordBatch(schema, [k.Build(), v.Build()], length)];
            });
            QueryMetrics? metrics = null;
            int seen = 0;
            foreach (var batch in QueryResources.Execute(Bind(source, options), options, default, m => metrics = m))
            {
                using (batch)
                {
                    var sums = (Decimal128Array)batch.Column(1);
                    Assert.Equal((Int128)value, DecimalMath.Read(sums, 0));
                    Assert.Equal((Int128)value, DecimalMath.Read(sums, batch.Length - 1));
                    seen += batch.Length;
                }
                if (stopEarly) break;
            }
            Assert.Equal(stopEarly ? options.BatchSize : length, seen);
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
        }
    }

    private static Relation Bind(Relation source, EngineOptions options)
    {
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse("SELECT k, SUM(v) AS s FROM t GROUP BY k"));
        while (plan.GetProperty("op").GetString() != "aggregate") plan = plan.GetProperty("input");
        return RelationalOps.Aggregate(plan, source, options);
    }
}
