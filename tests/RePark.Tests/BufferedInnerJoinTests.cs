using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class BufferedInnerJoinTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-inner-prefix-");
    private readonly CancellationTokenSource stop = new();
    private int opens, closes, probes;
    private QueryMetrics? metrics;

    private EngineOptions Options => new(BatchSize: 16, MaxStateRows: 256,
        MaxMemoryBytes: 8 << 20, SpillDirectory: root.FullName);

    private IEnumerable<RecordBatch> Run(EngineOptions options, bool cancelBuild = false, bool wide = false,
        bool keyOnly = false, int pageRows = 32, bool exactBuild = false,
        bool unknownProbe = false, int? estimatedRows = null, bool slicedDays = false, int probeRows = 40,
        int? hotKeyStart = null, int? nullPage = null, int? probeBatchSize = null,
        Func<int, string?>? probeText = null)
    {
        var key = new Field("k", Int64Type.Default, false);
        var build = keyOnly ? new Schema([key], null)
            : new Schema([key, new Field("day", Date32Type.Default, slicedDays)], null);
        var probe = new Schema([key, new Field("text", StringType.Default, probeText is not null)], null);
        var left = new Relation(probe, Probe);
        var right = new Relation(build, Build);
        if (exactBuild)
        {
            if (!unknownProbe)
                left = left with { Estimate = _ => new RelationEstimate(100_000, 1_600_000, false, "test upper bound") };
            right = right with { Estimate = _ => new RelationEstimate(estimatedRows ?? 4L * pageRows,
                64L * pageRows, true, "test footer") };
        }
        var node = JsonSerializer.SerializeToElement(new { left = 0, right = 1, keys = new[] { "k" }, how = "inner" });
        var relation = RelationalOps.Join(node, input => input.GetInt32() == 0 ? left : right, options);
        return QueryResources.Execute(relation, options, stop.Token, m => metrics = m);

        IEnumerable<RecordBatch> Build(CancellationToken token)
        {
            Assert.Equal(1, ++opens);
            try
            {
                for (int part = 0; part < 4; part++)
                {
                    var keys = new Int64Array.Builder();
                    var days = new Date32Array.Builder();
                    if (slicedDays) days.Append(DateTime.UnixEpoch.AddDays(-1));
                    for (int i = 0; i < pageRows; i++)
                    {
                        keys.Append(hotKeyStart is int start && i >= start && i < start + 12_000 ? 0 : i);
                        if (part == nullPage || (slicedDays && part == 1 && i == 2)) days.AppendNull();
                        else days.Append(DateTime.UnixEpoch.AddDays(pageRows * part + i));
                    }
                    if (cancelBuild && part == 1) stop.Cancel();
                    if (slicedDays)
                    {
                        using var array = days.Build();
                        yield return new RecordBatch(build,
                            [keys.Build(), ArrowArrayFactory.SliceShared(array, 1, pageRows)], pageRows);
                    }
                    else yield return keyOnly
                        ? new RecordBatch(build, [keys.Build()], pageRows)
                        : new RecordBatch(build, [keys.Build(), days.Build()], pageRows);
                    token.ThrowIfCancellationRequested();
                }
            }
            finally { closes++; }
        }

        IEnumerable<RecordBatch> Probe(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            Assert.Equal(1, closes);
            Assert.Equal(1, ++probes);
            var keys = new Int64Array.Builder().AppendRange(Enumerable.Range(0, probeRows).Select(i => (long)i)).Build();
            var text = new StringArray.Builder().AppendRange(Enumerable.Range(0, probeRows)
                .Select(i => probeText is not null ? probeText(i) :
                    wide && i == 0 ? new string('界', 200_000) : i.ToString())).Build();
            if (probeBatchSize is not int size)
            {
                yield return new RecordBatch(probe, [keys, text], probeRows);
                yield break;
            }
            using var source = new BatchOwner(new RecordBatch(probe, [keys, text], probeRows));
            for (int offset = 0; offset < probeRows; offset += size)
                yield return source.Slice(offset, Math.Min(size, probeRows - offset));
        }
    }

    [Theory]
    [InlineData(128, false)]
    [InlineData(65, true)]
    public void PlannerReportsExactlyOneBuildAndNeverReopensTheSource(int cap, bool spill)
    {
        var options = Options with { MaxStateRows = cap };
        var days = new List<int>();
        foreach (var batch in Run(options))
        {
            using (batch)
            {
                var k = (Int64Array)batch.Column(0);
                var d = (Date32Array)batch.Column(2);
                for (int i = 0; i < batch.Length; i++)
                {
                    Assert.Equal(k.Values[i], d.Values[i] % 32);
                    days.Add(d.Values[i]);
                }
            }
        }
        Assert.Equal(Enumerable.Range(0, 128), days.Order());
        Assert.Equal(1, probes);
        Assert.Equal(spill ? 0 : 128, metrics!.BufferedInnerJoinRows);
        Assert.Equal(0, metrics.BufferedLeftJoinRows);
        Assert.Empty(metrics.JoinDecisions);
        var decision = Assert.Single(metrics.SpillJoinDecisions);
        Assert.Equal("right", decision.BuildSide);
        Assert.Equal(128, decision.BuildRows);
        Assert.Equal(spill, decision.BuildSpilled);
        Clean(options);
    }

    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public void CancellationReleasesBufferedBuildAndOutput(bool duringBuild, bool keyOnly)
    {
        var options = Options;
        using var input = Run(options, cancelBuild: duringBuild, keyOnly: keyOnly).GetEnumerator();
        if (!duringBuild)
        {
            Assert.True(input.MoveNext());
            input.Current.Dispose();
            stop.Cancel();
        }
        Assert.ThrowsAny<OperationCanceledException>(() => input.MoveNext());
        Clean(options);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void OversizedOutputOrRefusedSpillReleasesBothSides(bool wide)
    {
        var options = Options with { MaxMemoryBytes = wide ? 256 << 10 : 1 << 20, MaxStateRows = wide ? 256 : 65, MaxSpillBytes = 1 };
        using var input = Run(options, wide: wide).GetEnumerator();
        var error = Assert.Throws<StateLimitException>(() => input.MoveNext());
        Assert.Contains(wide ? "maxMemoryBytes" : "maxSpillBytes", error.Message);
        Assert.Equal(wide ? 128 : 0, metrics!.BufferedInnerJoinRows);
        Clean(options);
    }

    [Theory]
    [InlineData(256)]
    [InlineData(65)]
    public void RepeatedKeysWithoutPayloadRetainEveryMatch(int cap)
    {
        var options = Options with { MaxStateRows = cap };
        var rows = new List<long>();
        foreach (var batch in Run(options, keyOnly: true))
        {
            using (batch)
            {
                Assert.Equal(2, batch.ColumnCount);
                rows.AddRange(((Int64Array)batch.Column(0)).Values.ToArray());
            }
        }
        Assert.Equal(Enumerable.Range(0, 32).SelectMany(i => Enumerable.Repeat((long)i, 4)), rows.Order());
        Assert.Equal(1, probes);
        Assert.Equal(cap == 256 ? 128 : 0, metrics!.BufferedInnerJoinRows);
        Assert.Equal(0, metrics.CompactKeyBuildRows);
        var decision = Assert.Single(metrics.SpillJoinDecisions);
        Assert.Equal(128, decision.BuildRows);
        Assert.Equal(cap < 128, decision.BuildSpilled);
        Clean(options);
    }

    [Theory]
    [InlineData("success")]
    [InlineData("cancel")]
    [InlineData("quota")]
    public void DirectArrowBuildReleasesTheLiveSourceAndPartitions(string outcome)
    {
        var options = Options with { BatchSize = 512, MaxStateRows = 511,
            MaxSpillBytes = outcome == "quota" ? 1 : Options.MaxSpillBytes };
        using var input = Run(options, cancelBuild: outcome == "cancel", pageRows: 512).GetEnumerator();
        if (outcome == "quota")
        {
            var error = Assert.Throws<StateLimitException>(() => input.MoveNext());
            Assert.Contains("maxSpillBytes", error.Message);
        }
        else if (outcome == "cancel")
        {
            Assert.ThrowsAny<OperationCanceledException>(() => input.MoveNext());
            Assert.True(metrics!.IntegerJoinPartitionRows >= 512);
        }
        else
        {
            int count = 0;
            while (input.MoveNext())
            {
                using var batch = input.Current;
                count += batch.Length;
            }
            Assert.Equal(4 * 40, count);
            var decision = Assert.Single(metrics!.SpillJoinDecisions);
            Assert.True(decision.BuildSpilled);
            Assert.Equal(4 * 512, decision.BuildRows);
            Assert.True(metrics.IntegerJoinPartitionRows >= decision.BuildRows);
        }
        Clean(options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ResidentPayloadIndexOwnsTheBuildUntilProbeFinishes(bool cancel)
    {
        var options = Options with
        {
            BatchSize = 64, MaxMemoryBytes = 64 << 20, MaxStateRows = 90_000, MaxSpillBytes = 1
        };
        using var input = Run(options, pageRows: 20_480).GetEnumerator();
        Assert.True(input.MoveNext());
        using var first = input.Current;
        if (cancel)
        {
            stop.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => input.MoveNext());
        }
        else
        {
            int count = first.Length;
            while (input.MoveNext())
            {
                using var batch = input.Current;
                count += batch.Length;
            }
            Assert.Equal(160, count);
        }
        Assert.Equal(0, ((Date32Array)first.Column(2)).Values[0]);
        Assert.Equal(81_920, metrics!.BufferedInnerJoinRows);
        Assert.False(Assert.Single(metrics.SpillJoinDecisions).BuildSpilled);
        Assert.Equal(0, metrics.SpillRuns);
        Clean(options);
    }

    [Fact]
    public void BufferedHandlesKeepSlicedDatesAndLateNullsAcrossDuplicateFlushes()
    {
        const int rows = 256;
        var options = Options with { BatchSize = 31, MaxStateRows = 4 * rows };
        var actual = new List<int?>();
        foreach (var batch in Run(options, pageRows: rows, slicedDays: true, probeBatchSize: 3,
            probeRows: 8, hotKeyStart: 8, nullPage: 2))
        {
            using (batch)
            {
                var days = (Date32Array)batch.Column(2);
                Assert.InRange(batch.Length, 1, options.BatchSize);
                for (int i = 0; i < days.Length; i++)
                    actual.Add(days.IsNull(i) ? null : days.Values[i]);
            }
        }
        var expected = from key in Enumerable.Range(0, 8)
                       from part in Enumerable.Range(0, 4)
                       from i in Enumerable.Range(0, rows)
                       where (i >= 8 ? 0 : i) == key
                       select part == 2 || part == 1 && i == 2 ? (int?)null : part * rows + i;
        Assert.Equal(expected, actual);
        Assert.Equal(4 * rows, metrics!.BufferedInnerJoinRows);
        Assert.Equal(0, metrics.SpillRuns);
        Clean(options);
    }

    [Fact]
    public void IndexedBuildCopiesSlicedPayloadsAcrossUnalignedNullablePages()
    {
        const int rows = 8193;
        var options = Options with { BatchSize = 64, MaxMemoryBytes = 64 << 20, MaxStateRows = 40_000 };
        var actual = new List<int?>();
        foreach (var batch in Run(options, pageRows: rows, slicedDays: true))
        {
            using (batch)
            {
                var days = (Date32Array)batch.Column(2);
                for (int i = 0; i < days.Length; i++)
                    actual.Add(days.IsNull(i) ? null : days.Values[i]);
            }
        }
        var expected = Enumerable.Range(0, 40).SelectMany(key =>
            Enumerable.Range(0, 4).Select(part => key == 2 && part == 1 ? (int?)null : part * rows + key));
        Assert.Equal(expected, actual);
        Assert.Equal(4 * rows, metrics!.BufferedInnerJoinRows);
        Assert.Equal(0, metrics.SpillRuns);
        Clean(options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ResidentPayloadProbeSharesContiguousRowsOnlyWithinTheFrameBudget(bool largeParent)
    {
        const int outputRows = 128, buildRows = 32_769;
        var key = new Field("k", Int64Type.Default, true);
        var probe = new Schema([key, new Field("id", Int32Type.Default, false)], null);
        var build = new Schema([key, new Field("day", Date32Type.Default, true)], null);
        var hidden = new Field("other", StringType.Default, true);
        var parent = new Schema([.. probe.FieldsList, hidden], null);
        var options = Options with { BatchSize = 256, MaxMemoryBytes = 64 << 20, MaxStateRows = buildRows };
        var relation = RelationalOps.InnerJoin(new Relation(probe, Probe), new Relation(build, Build), ["k"], options);

        var iterator = QueryResources.Execute(relation, options, stop.Token, m => metrics = m).GetEnumerator();
        using (iterator)
        {
            Assert.True(iterator.MoveNext());
            using var contiguous = iterator.Current;
            Assert.True(iterator.MoveNext());
            using var gather = iterator.Current;
            Assert.False(iterator.MoveNext());

            Assert.Equal(largeParent ? 0 : 2, contiguous.Column(0).Offset);
            Assert.Equal(Enumerable.Range(2, outputRows), ((Int32Array)contiguous.Column(1)).Values.ToArray());
            Assert.Equal(Enumerable.Range(0, outputRows), ((Date32Array)contiguous.Column(2)).Values.ToArray());
            Assert.Equal(0, gather.Column(0).Offset);
            Assert.Equal(new long[] { 200, 200, 201 }, ((Int64Array)gather.Column(0)).Values.ToArray());
            Assert.Equal(new int[] { 0, 0, 2 }, ((Int32Array)gather.Column(1)).Values.ToArray());
            var dates = (Date32Array)gather.Column(2);
            Assert.Equal(200, dates.Values[0]);
            Assert.True(dates.IsNull(1));
            Assert.Equal(201, dates.Values[2]);
        }
        Assert.Equal(buildRows, metrics!.BufferedInnerJoinRows);
        Assert.Equal(0, metrics.SpillRuns);
        Clean(options);

        IEnumerable<RecordBatch> Probe(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            Assert.Equal(1, closes);
            Assert.Equal(1, ++probes);
            var keys = new Int64Array.Builder().Append(-1).AppendNull()
                .AppendRange(Enumerable.Range(0, outputRows).Select(i => (long)i)).Build();
            var ids = new Int32Array.Builder().AppendRange(Enumerable.Range(0, keys.Length)).Build();
            var other = new StringArray.Builder();
            other.Append(largeParent ? new string('x', 200_000) : string.Empty);
            for (int row = 1; row < keys.Length; row++) other.AppendNull();
            using (var owner = new BatchOwner(new RecordBatch(parent, [keys, ids, other.Build()], keys.Length)))
                yield return BatchViews.Build(probe, keys.Length - 1,
                    i => ArrowArrayFactory.SliceShared(owner.Batch.Column(i), 1, keys.Length - 1), owner);

            yield return new RecordBatch(probe,
                [new Int64Array.Builder().AppendRange(new long[] { 200, -1, 201 }).Build(),
                 new Int32Array.Builder().AppendRange(new int[] { 0, 1, 2 }).Build()], 3);
        }

        IEnumerable<RecordBatch> Build(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            Assert.Equal(1, ++opens);
            try
            {
                var keys = new Int64Array.Builder().AppendRange(Enumerable.Range(0, buildRows - 1).Select(i => (long)i));
                var dates = new Date32Array.Builder();
                for (int row = 0; row < buildRows - 1; row++) dates.Append(DateTime.UnixEpoch.AddDays(row));
                yield return new RecordBatch(build, [keys.Append(200).Build(), dates.AppendNull().Build()], buildRows);
            }
            finally { closes++; }
        }
    }

    [Fact]
    public void ResidentPayloadIndexReleasesStateWhenTheConsumerStopsEarly()
    {
        var options = Options with
        {
            BatchSize = 64, MaxMemoryBytes = 64 << 20, MaxStateRows = 90_000, MaxSpillBytes = 1
        };
        using var input = Run(options, pageRows: 20_480).GetEnumerator();
        Assert.True(input.MoveNext());
        using var first = input.Current;
        input.Dispose();
        Assert.Equal(81_920, metrics!.BufferedInnerJoinRows);
        Assert.Equal(0, metrics.SpillRuns);
        Clean(options);
        // The caller still owns its gathered payload after the index is gone.
        Assert.Equal(61_440, ((Date32Array)first.Column(2)).Values[3]);
    }

    [Fact]
    public void LateRowLimitHandsTheWholePrefixBackBeforeOpeningTheProbe()
    {
        var options = Options with
        {
            BatchSize = 512, MaxMemoryBytes = 64 << 20, MaxStateRows = 90_000, MaxSpillBytes = 1
        };
        using var input = Run(options, pageRows: 24_576).GetEnumerator();
        var error = Assert.Throws<StateLimitException>(() => input.MoveNext());
        Assert.Contains("maxSpillBytes", error.Message);
        Assert.Equal(0, probes);
        Assert.Equal(0, metrics!.BufferedInnerJoinRows);
        Clean(options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ExactOversizedBuildStillVerifiesBatchesBeforeDirectSpill(bool keyOnly)
    {
        var options = Options with { MaxStateRows = 2048, BatchSize = 1024, RuntimeJoinFilters = false };
        var rows = new List<long>();
        foreach (var batch in Run(options, keyOnly: keyOnly, pageRows: 2048, exactBuild: true))
        {
            using (batch) rows.AddRange(((Int64Array)batch.Column(0)).Values.ToArray());
        }
        var decision = Assert.Single(metrics!.SpillJoinDecisions);
        Assert.Equal("right", decision.BuildSide);
        Assert.True(decision.Right!.ExactRows);
        Assert.True(decision.BuildSpilled);
        Assert.Equal(8192, decision.BuildRows);
        Assert.Equal(8192 + 40, metrics.IntegerJoinPartitionRows);
        Assert.Equal(keyOnly ? 8192 : 0, metrics.CountedReplayBuildRows);
        Assert.Equal(keyOnly ? 0 : 8192, metrics.IndexedJoinBuildRows);
        Assert.Equal(Enumerable.Range(0, 40).SelectMany(k => Enumerable.Repeat((long)k, 4)), rows.Order());
        Clean(options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CountedReplayPreservesDuplicatesAndReleasesLaterPartitions(bool cancel)
    {
        var options = Options with { MaxStateRows = 2048, BatchSize = 8, ExecutionParallelism = 4 };
        using var input = Run(options, keyOnly: true, pageRows: 2048).GetEnumerator();
        var rows = new List<long>();
        while (input.MoveNext())
        {
            using var batch = input.Current;
            rows.AddRange(((Int64Array)batch.Column(0)).Values.ToArray());
            if (cancel && rows.Count > 80)
            {
                stop.Cancel();
                Assert.ThrowsAny<OperationCanceledException>(() => input.MoveNext());
                break;
            }
        }
        if (cancel) Assert.InRange(rows.Count, 81, 159);
        else Assert.Equal(Enumerable.Range(0, 40).SelectMany(k => Enumerable.Repeat((long)k, 4)), rows.Order());
        Assert.True(metrics!.CountedReplayBuildRows > 1024);
        Assert.Equal(0, metrics.ReusedJoinIndexRows);
        Clean(options);
    }

    [Fact]
    public void CountedPartitionsCanStraddleASkewedBlockReplay()
    {
        // The zero bucket exceeds the row limit, while the other seven
        // partitions can count keys. Every surviving key occurs four times.
        var options = Options with { MaxStateRows = 2048, BatchSize = 128, ExecutionParallelism = 4 };
        var counts = new int[1600];
        foreach (var batch in Run(options, keyOnly: true, pageRows: 3072, hotKeyStart: 1536,
            probeRows: counts.Length, probeBatchSize: 173))
        {
            using (batch)
                foreach (long k in ((Int64Array)batch.Column(0)).Values) counts[k]++;
        }
        Assert.Equal(4 * (1536 + 1), counts[0]);
        Assert.All(counts[1..1536], n => Assert.Equal(4, n));
        Assert.All(counts[1536..], n => Assert.Equal(0, n));
        Assert.InRange(metrics!.CountedReplayBuildRows, 1024, 6144);
        Assert.Equal(0, metrics.ReusedJoinIndexRows);
        Clean(options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CountedReplayReleasesStateBeforeReturnedOutputIsDisposed(bool cancel)
    {
        var options = Options with { MaxStateRows = 2048, BatchSize = 8 };
        using var input = Run(options, keyOnly: true, pageRows: 2048).GetEnumerator();
        Assert.True(input.MoveNext());
        using var retained = input.Current;
        if (cancel)
        {
            stop.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => input.MoveNext());
        }
        else input.Dispose();
        Assert.True(metrics!.CountedReplayBuildRows > 0);
        Clean(options);
        Assert.Equal(8, retained.Length);
        Assert.Equal(((Int64Array)retained.Column(0)).Values[0].ToString(),
            ((StringArray)retained.Column(1)).GetString(0));
    }

    [Theory]
    [InlineData(2048, 8, true)]     // Eight partitions suffice at the boundary.
    [InlineData(3072, 16, true)]
    [InlineData(4096, 16, true)]    // Actual counts can still overflow some partitions.
    [InlineData(4097, 8, true)]     // Even sixteen cannot hold the build.
    [InlineData(3072, 8, false)]    // No build estimate.
    public void PartitionSizingKeepsTheProbeUnknownAndChecksActualRows(int pageRows, int partitions, bool exact)
    {
        var options = Options with { BatchSize = 1024, MaxStateRows = 1024 };
        var days = new List<int>();
        foreach (var batch in Run(options, pageRows: pageRows, exactBuild: exact, unknownProbe: true))
        {
            using (batch) days.AddRange(((Date32Array)batch.Column(2)).Values.ToArray());
        }
        var decision = Assert.Single(metrics!.SpillJoinDecisions);
        Assert.Null(decision.Left);
        Assert.Equal("unknown-input", decision.Reason);
        Assert.Equal(partitions, decision.SpillPartitions);
        Assert.Equal(pageRows * 4, decision.BuildRows);
        if (exact && pageRows == 3072) Assert.Equal(pageRows * 4, metrics.IndexedJoinBuildRows);
        Assert.Equal(Enumerable.Range(0, 4).SelectMany(part => Enumerable.Range(pageRows * part, 40)), days.Order());
        Clean(options);
    }

    [Theory]
    [InlineData(16_384, 8)]  // Even 32 partitions cannot hold this build.
    [InlineData(22_528, 32)]
    [InlineData(32_768, 24)]
    public void LargeDateLookupChecksRowLimitAndReleasesRunsOnCancellation(int limit, int partitions)
    {
        var options = Options with { BatchSize = 8192, MaxStateRows = limit, MaxMemoryBytes = 64 << 20 };
        using var input = Run(options, pageRows: 140_000, exactBuild: true, unknownProbe: true).GetEnumerator();
        Assert.True(input.MoveNext());
        using var output = input.Current;
        stop.Cancel();
        Assert.ThrowsAny<OperationCanceledException>(() => input.MoveNext());
        Assert.Equal(partitions, Assert.Single(metrics!.SpillJoinDecisions).SpillPartitions);
        Clean(options);
    }

    [Theory]
    [InlineData(32_768, 8, -1, 0)]
    [InlineData(32_768, 8, 2500, 4)]
    [InlineData(16_384, 16, -1, 0)]
    [InlineData(16_384, 16, 2500, 3)]
    [InlineData(22_528, 32, 0, 4)]
    [InlineData(32_768, 24, 0, 6)]
    [InlineData(22_528, 32, -1, 0)]
    [InlineData(32_768, 24, 2500, 4)]
    public void DateLookupPacksSlicedProbeWithinRowLimit(int limit, int partitions, int longRow, int saved)
    {
        // Use UTF-8 byte lengths at both sides of the 32-byte cutoff.
        // An oversized value redirects its entire batch and every later one.
        string? Text(int i) => i == longRow ? new string('界', 11) : (i % 7) switch
        {
            0 => null,
            1 => "",
            2 => new string('é', 16),
            3 => "𝄞𝄞𝄞𝄞𝄞𝄞𝄞𝄞",
            4 => $"a\0{i}",
            _ => $"行{i}"
        };
        int pageRows = partitions <= 16 ? 40_000 : 140_000;
        // Cross a page boundary in every partition when staging stays active.
        int probeRows = longRow < 0 ? 30_000 : 7500;
        var options = Options with
        {
            BatchSize = 8192, MaxStateRows = limit, MaxMemoryBytes = 64 << 20,
            ExecutionParallelism = 4, ParquetParallelism = 4
        };
        var seen = new bool[4, probeRows];
        int matches = 0;
        foreach (var batch in Run(options, pageRows: pageRows, exactBuild: true, unknownProbe: true,
            probeRows: probeRows, probeBatchSize: 1000, probeText: Text))
        {
            using (batch)
            {
                var keys = (Int64Array)batch.Column(0);
                var texts = (StringArray)batch.Column(1);
                var days = (Date32Array)batch.Column(2);
                for (int i = 0; i < batch.Length; i++)
                {
                    int key = checked((int)keys.Values[i]);
                    Assert.Equal(Text(key), texts.GetString(i));
                    int part = Math.DivRem(days.Values[i], pageRows, out int offset);
                    Assert.Equal(key, offset);
                    Assert.False(seen[part, key]);
                    seen[part, key] = true;
                    matches++;
                }
            }
        }
        Assert.Equal(4 * probeRows, matches);
        Assert.Equal(partitions, Assert.Single(metrics!.SpillJoinDecisions).SpillPartitions);
        Assert.Equal(saved, metrics.JoinProbeBatchesSaved);
        Assert.Equal(partitions >= 24 || longRow < 0, metrics.ReusedJoinIndexRows > 0);
        Clean(options);
    }

    [Fact]
    public void LargeDateLookupReleasesPartialPartitionsOnSpillQuotaFailure()
    {
        var options = Options with
        {
            BatchSize = 8192, MaxStateRows = 32_768, MaxMemoryBytes = 64 << 20, MaxSpillBytes = 1 << 20
        };
        using var input = Run(options, pageRows: 140_000, exactBuild: true, unknownProbe: true).GetEnumerator();
        var error = Assert.Throws<StateLimitException>(() => input.MoveNext());
        Assert.Contains("maxSpillBytes", error.Message);
        Assert.Equal(0, probes);
        Assert.InRange(metrics!.PeakSpillBytes, 1, options.MaxSpillBytes);
        Clean(options);
    }

    [Fact]
    public void SlicedPartitionInputsSwitchBetweenFullMixedAndAllNullColumns()
    {
        const int rows = 3072, probesPerPage = 96;
        var options = Options with { BatchSize = 512, MaxStateRows = 1024 };
        var days = new List<int?>();
        foreach (var batch in Run(options, pageRows: rows, exactBuild: true, unknownProbe: true,
            slicedDays: true, probeRows: probesPerPage, nullPage: 2))
        {
            using (batch)
            {
                var values = (Date32Array)batch.Column(2);
                for (int i = 0; i < batch.Length; i++)
                    days.Add(values.IsValid(i) ? values.Values[i] : null);
            }
        }
        var expected = Enumerable.Range(0, 4).SelectMany(part => Enumerable.Range(part * rows, probesPerPage))
            .Select(day => day == rows + 2 || day / rows == 2 ? (int?)null : day);
        Assert.Equal(expected.Order(), days.Order());
        Assert.Equal(4 * rows, metrics!.IndexedJoinBuildRows);
        Clean(options);
    }

    [Theory]
    [InlineData(0, 8)]          // Concentration in the sample rejects both larger layouts.
    [InlineData(128_000, 24)]   // The hot partition exceeds the row cap after sampling.
    public void LargeDateLookupHandlesSkewWithoutDroppingRepeatedMatches(int hotKeyStart, int partitions)
    {
        const int rows = 140_000, probesPerPage = 96;
        var options = Options with
        {
            BatchSize = 8192, MaxStateRows = 32_768, MaxMemoryBytes = 64 << 20, ExecutionParallelism = 4
        };
        var days = new List<int>();
        foreach (var batch in Run(options, pageRows: rows, exactBuild: true, unknownProbe: true,
            probeRows: probesPerPage, hotKeyStart: hotKeyStart))
        {
            using (batch) days.AddRange(((Date32Array)batch.Column(2)).Values.ToArray());
        }
        Assert.Equal(partitions, Assert.Single(metrics!.SpillJoinDecisions).SpillPartitions);
        Assert.InRange(metrics.IndexedJoinBuildRows, 0, 4 * rows - 48_000);
        if (partitions == 24) Assert.True(metrics.ReusedJoinIndexRows > 0);
        var expected = Enumerable.Range(0, 4 * rows).Where(day => day % rows < probesPerPage ||
            (day % rows >= hotKeyStart && day % rows < hotKeyStart + 12_000));
        Assert.Equal(expected, days.Order());
        Clean(options);
    }

    [Theory]
    [InlineData(150_000, 24)]
    [InlineData(190_464, 24)] // Exactly 31/32 of the 24-way row budget.
    [InlineData(190_465, 32)]
    public void LargeDateLookupIndexesAllPartitionsAndPreservesDuplicateNullPayloads(int rows, int partitions)
    {
        const int probesPerPage = 96;
        var options = Options with
        {
            BatchSize = 8192, MaxStateRows = 32_768, MaxMemoryBytes = 64 << 20, ExecutionParallelism = 4
        };
        var days = new List<int?>();
        foreach (var batch in Run(options, pageRows: rows, exactBuild: true, unknownProbe: true,
            slicedDays: true, probeRows: probesPerPage))
        {
            using (batch)
            {
                var values = (Date32Array)batch.Column(2);
                for (int i = 0; i < batch.Length; i++)
                    days.Add(values.IsValid(i) ? values.Values[i] : null);
            }
        }

        Assert.Equal(partitions, Assert.Single(metrics!.SpillJoinDecisions).SpillPartitions);
        Assert.Equal(4 * rows, metrics.IndexedJoinBuildRows);
        Assert.InRange(metrics.ReusedJoinIndexRows, 4 * rows - options.MaxStateRows, 4 * rows - 1);
        var expected = Enumerable.Range(0, 4).SelectMany(part => Enumerable.Range(part * rows, probesPerPage))
            .Select(day => day == rows + 2 ? (int?)null : day);
        Assert.Equal(expected.Order(), days.Order());
        Clean(options);
    }

    [Theory]
    [InlineData(6, 8)]   // Even sixteen partitions exceed the replay estimate.
    [InlineData(8, 16)]  // Only the expanded layout fits the memory budget.
    [InlineData(12, 8)]  // Eight can hold the build.
    public void SpillSizingChecksReplayMemoryWhenRowsFit(int memoryMiB, int partitions)
    {
        const int pageRows = 16_384;
        var options = Options with { BatchSize = 1024, MaxStateRows = 1_000_000, MaxMemoryBytes = memoryMiB << 20 };
        var days = new List<int>();
        foreach (var batch in Run(options, pageRows: pageRows, exactBuild: true, unknownProbe: true))
        {
            using (batch) days.AddRange(((Date32Array)batch.Column(2)).Values.ToArray());
        }

        var decision = Assert.Single(metrics!.SpillJoinDecisions);
        Assert.Equal(partitions, decision.SpillPartitions);
        Assert.Equal(4 * pageRows, decision.BuildRows);
        if (partitions == 16) Assert.Equal(4 * pageRows, metrics.IndexedJoinBuildRows);
        Assert.Equal(Enumerable.Range(0, 4).SelectMany(part => Enumerable.Range(pageRows * part, 40)), days.Order());
        Clean(options);
    }

    [Theory]
    [InlineData(128, 0)]
    [InlineData(5120, 16)]
    public void StaleEstimateCannotForceSpillOrAdmitAnOversizedPartition(int pageRows, int partitions)
    {
        var options = Options with { BatchSize = 1024, MaxStateRows = 1024 };
        var days = new List<int>();
        foreach (var batch in Run(options, pageRows: pageRows, exactBuild: true, estimatedRows: 12_288))
        {
            using (batch) days.AddRange(((Date32Array)batch.Column(2)).Values.ToArray());
        }
        var decision = Assert.Single(metrics!.SpillJoinDecisions);
        Assert.Equal(12_288, decision.Right!.Rows);
        Assert.Equal(pageRows * 4, decision.BuildRows);
        Assert.Equal(partitions, decision.SpillPartitions);
        Assert.Equal(0, metrics.IndexedJoinBuildRows);
        Assert.Equal(Enumerable.Range(0, 4).SelectMany(part => Enumerable.Range(pageRows * part, 40)), days.Order());
        Clean(options);
    }

    [Theory]
    [InlineData("memory")]
    [InlineData("disabled")]
    [InlineData("fixed")]
    [InlineData("keys")]
    public void IneligibleSpillsRetainEightPartitions(string reason)
    {
        var options = Options with
        {
            BatchSize = 1024, MaxStateRows = 1024,
            MaxMemoryBytes = reason == "memory" ? 2 << 20 : Options.MaxMemoryBytes,
            BatchJoinProbe = reason != "disabled",
            JoinStrategy = reason == "fixed" ? JoinStrategy.BuildRight : JoinStrategy.Auto
        };
        int rows = 0;
        foreach (var batch in Run(options, pageRows: 3072, exactBuild: true, keyOnly: reason == "keys"))
            using (batch) rows += batch.Length;
        Assert.Equal(160, rows);
        Assert.Equal(8, Assert.Single(metrics!.SpillJoinDecisions).SpillPartitions);
        Clean(options);
    }

    [Theory]
    [InlineData("dispose", 3072)]
    [InlineData("cancel", 3072)]
    [InlineData("build-cancel", 3072)]
    [InlineData("quota", 3072)]
    [InlineData("dispose", 16_384)]
    [InlineData("cancel", 16_384)]
    [InlineData("build-cancel", 16_384)]
    [InlineData("quota", 16_384)]
    public void ExpandedSpillReleasesReservationsAndRunsOnExit(string exit, int pageRows)
    {
        var options = Options with
        {
            BatchSize = 1024, MaxStateRows = pageRows == 3072 ? 1024 : 1_000_000,
            MaxSpillBytes = exit == "quota" ? 1 : Options.MaxSpillBytes
        };
        using var input = Run(options, cancelBuild: exit == "build-cancel", pageRows: pageRows, exactBuild: true)
            .GetEnumerator();
        if (exit == "build-cancel")
        {
            Assert.ThrowsAny<OperationCanceledException>(() => input.MoveNext());
            Assert.Equal(0, probes);
        }
        else if (exit == "quota")
        {
            var error = Assert.Throws<StateLimitException>(() => input.MoveNext());
            Assert.Contains("maxSpillBytes", error.Message);
            Assert.Equal(0, probes);
        }
        else
        {
            Assert.True(input.MoveNext());
            using var output = input.Current;
            if (exit == "cancel")
            {
                stop.Cancel();
                Assert.ThrowsAny<OperationCanceledException>(() => input.MoveNext());
            }
            input.Dispose();
            Assert.Equal(16, Assert.Single(metrics!.SpillJoinDecisions).SpillPartitions);
            Assert.Equal(((Int64Array)output.Column(0)).Values[0],
                ((Date32Array)output.Column(2)).Values[0] % pageRows);
        }
        Clean(options);
    }

    [Fact]
    public void KeyOnlyBuildStillReservesWideRepeatedProbeRows()
    {
        var options = Options with { MaxMemoryBytes = 256 << 10 };
        using var input = Run(options, keyOnly: true, wide: true).GetEnumerator();
        var error = Assert.Throws<StateLimitException>(() => input.MoveNext());
        Assert.Contains("maxMemoryBytes", error.Message);
        Assert.Equal(128, metrics!.BufferedInnerJoinRows);
        Clean(options);
    }

    private void Clean(EngineOptions options)
    {
        Assert.Equal(1, opens);
        Assert.Equal(1, closes);
        Assert.InRange(metrics!.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(root.EnumerateFileSystemInfos());
    }

    public void Dispose()
    {
        stop.Dispose();
        root.Delete(recursive: true);
    }
}
