using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class FilterDimensionBuildTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-dimension-filter-");
    private EngineOptions Options => new(BatchSize: 512, MaxStateRows: 1024, MaxMemoryBytes: 64 << 20,
        SpillDirectory: root.FullName) { JoinStrategy = JoinStrategy.Auto };

    [Theory]
    [InlineData(true, false)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public void CompleteProbeNarrowsOnlyTheBuildAndKeepsEveryMatch(bool wide, bool payload)
    {
        long first = wide ? long.MinValue : int.MinValue;
        long last = wide ? long.MaxValue : int.MaxValue;
        // Keep a large enough selection for the Arrow owners to pass
        // the resident hash admission check as well as the filter.
        long?[] keys = [first, null, -7, last, -7, 99999, .. Enumerable.Range(10, 80).Select(i => (long?)(2 * i))];
        var reference = Run(Options with { RuntimeJoinFilters = false }, keys, wide, payload, out _);
        var filtered = Run(Options, keys, wide, payload, out var report);
        Assert.Equal(86, filtered.Count);
        Assert.Equal(reference, filtered);
        Assert.True(report.JoinFilterRejectedRows >= 1100);
        Assert.InRange(report.BufferedInnerJoinRows, 84, 94);
        Assert.Equal(0, report.SpillRuns);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void PendingPageAndUnreadTailSurvivePrefixRefusal(bool payload)
    {
        var keys = Enumerable.Repeat<long?>(-7, 1024).Concat([43L, null, 95L, 222L, 33L]).ToArray();
        var actual = Run(Options, keys, true, payload, out var report);
        Assert.Equal(Run(Options with { RuntimeJoinFilters = false }, keys, true, payload, out _), actual);
        Assert.Equal(2052, actual.Count);
        Assert.True(report.SpillRuns > 0);
    }

    [Fact]
    public void SparsePayloadOfferKeepsTheNormalBuildOrder()
    {
        long?[] keys = [-7, -7, null, 125];
        var actual = Run(Options, keys, true, false, out var report, offerPayload: true);
        Assert.Equal(Run(Options with { RuntimeJoinFilters = false }, keys, true, false, out _), actual);
        Assert.True(report.SpillRuns > 0);
    }

    [Fact]
    public void QuotaFailureAndCancellationReleaseRetainedPages()
    {
        long?[] keys = [-7, -7, null, 125];
        Assert.Throws<StateLimitException>(() => Run(Options with { MaxSpillBytes = 1 },
            keys, true, true, out _, dense: true));
        using var stop = new CancellationTokenSource();
        Assert.ThrowsAny<OperationCanceledException>(() => Run(Options, keys, true, true, out _, stop: stop));
        Assert.Equal(5, Run(Options, keys, true, true, out _).Count);
    }

    private List<(int Probe, int Build, string? Label)> Run(EngineOptions options, long?[] keys, bool wide,
        bool payload, out QueryMetrics report, bool dense = false, CancellationTokenSource? stop = null,
        bool offerPayload = false)
    {
        var key = new Field("key", wide ? Int64Type.Default : Int32Type.Default, true);
        var probe = new Schema([key, new Field("pid", Int32Type.Default, false)], null);
        var build = payload ? new Schema([key, new Field("label", StringType.Default, true),
            new Field("bid", Int32Type.Default, false), new Field("id", Int32Type.Default, false)], null)
            : new Schema([key], null);
        int probes = 0, builds = 0;
        var left = new Relation(probe, Probe) { Estimate = _ => new(10000, 200000, false, "inner-join") };
        using var chain = new JoinChainFilter(0, 0, options.BatchSize);
        if (offerPayload)
        {
            chain.OfferPayload(10, only: true);
            left = left with { ChainFilter = chain };
        }
        var right = new Relation(build, Build) { Estimate = _ => new(1200, 50000, payload, "parquet-footer") };
        var node = JsonSerializer.SerializeToElement(new { left = 0, right = 1, keys = new[] { "key" }, how = "inner" });
        var bound = RelationalOps.Join(node, input => input.GetInt32() == 0 ? left : right, options);
        var rows = new List<(int, int, string?)>();
        QueryMetrics? metrics = null;
        try
        {
            foreach (var batch in QueryResources.Execute(bound, options, stop?.Token ?? default, m => metrics = m))
                using (batch)
                    for (int row = 0; row < batch.Length; row++)
                        rows.Add((((Int32Array)batch.Column(1)).Values[row],
                            payload ? ((Int32Array)batch.Column(3)).Values[row] : -1,
                            payload ? ((StringArray)batch.Column(2)).GetString(row) : null));
            Assert.Equal(1, probes);
            Assert.Equal(1, builds);
            rows.Sort();
            report = metrics!;
            return rows;
        }
        finally
        {
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
            Assert.Empty(root.EnumerateFileSystemInfos());
        }

        IArrowArray Numbers(IEnumerable<long?> source) =>
            ArrowValues.Build(key.DataType, source.Select(n => wide ? (object?)n : checked((int?)n)));

        IEnumerable<RecordBatch> Probe(CancellationToken token)
        {
            Assert.Equal(1, ++probes);
            if (offerPayload) Assert.Equal(1, builds);
            int offset = 0;
            foreach (var part in keys.Chunk(257))
            {
                token.ThrowIfCancellationRequested();
                yield return new RecordBatch(probe, [Numbers(part),
                    new Int32Array.Builder().AppendRange(Enumerable.Range(offset, part.Length)).Build()], part.Length);
                offset += part.Length;
            }
        }

        IEnumerable<RecordBatch> Build(CancellationToken token)
        {
            Assert.Equal(1, ++builds);
            for (int part = 0; part < 4; part++)
            {
                if (part == 1) stop?.Cancel();
                token.ThrowIfCancellationRequested();
                var ids = Enumerable.Range(part * 300, 300).ToArray();
                var numbers = Numbers(ids.Select<int, long?>(i => dense ? -7 : i switch
                {
                    0 => wide ? long.MinValue : int.MinValue, 1 => wide ? long.MaxValue : int.MaxValue,
                    2 or 1199 => -7, 3 => null, _ => i
                }));
                var columns = new List<IArrowArray> { numbers };
                if (payload)
                {
                    columns.Add(ArrowValues.Build(StringType.Default, ids.Select(i => i == 2 ? null : $"row-{i}")));
                    columns.Add(new Int32Array.Builder().AppendRange(ids).Build());
                    columns.Add(new Int32Array.Builder().AppendRange(ids).Build());
                }
                yield return new RecordBatch(build, columns, ids.Length);
            }
        }
    }

    public void Dispose() => root.Delete(recursive: true);
}
