using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed partial class ArrowJoinSpillTests
{
    // The low three hash bits select the partition. The 1,025-row partition
    // exceeds the row cap and partition five has no build run.
    private static readonly int[] LeftBuildSizes = [700, 640, 511, 512, 1025, 0, 540, 512];
    private EngineOptions LeftReplayOptions => ReplayOptions with { MaxStateRows = 1024, BatchSize = 127 };

    private void WriteLeftReplay(bool wideKey, bool wideValue)
    {
        long keyBase = wideKey ? 1L << 40 : 0;
        long valueBase = wideValue ? 1L << 42 : 0;
        var key = new Field("k", wideKey ? Int64Type.Default : Int32Type.Default, true);
        var value = new Field("v", wideValue ? Int64Type.Default : Int32Type.Default, true);
        List<long?> keys = [null], values = [123];
        for (int part = 0; part < LeftBuildSizes.Length; part++)
        {
            for (int i = 0; i < LeftBuildSizes[part]; i++)
            {
                keys.Add(keyBase + part);
                // Adjacent partitions alternate between valid, mixed and all-null payloads.
                values.Add(part == 6 || (part == 1 && i % 3 == 0) ? null : valueBase + part * 10000 + i);
            }
        }
        Write("right", new Schema([value, key], null), Integers(values, wideValue), Integers(keys, wideKey));

        int?[] probe = [null, 8, 0, 1, 1, 9, 2, 3, 4, 5, 6, 7];
        Write("left", new Schema([new Field("id", Int32Type.Default, false), key], null),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, probe.Length)).Build(),
            Integers(probe.Select(x => keyBase + x), wideKey));

        static IArrowArray Integers(IEnumerable<long?> items, bool wide)
        {
            var ints = new Int32Array.Builder();
            var longs = new Int64Array.Builder();
            foreach (long? item in items)
            {
                if (wide)
                {
                    if (item.HasValue) longs.Append(item.Value); else longs.AppendNull();
                }
                else if (item.HasValue) ints.Append(checked((int)item.Value));
                else ints.AppendNull();
            }
            return wide ? longs.Build() : ints.Build();
        }
    }

    [Theory]
    [InlineData(false, false, 1, 1)]
    [InlineData(false, true, 1, 4)]
    [InlineData(true, false, 4, 1)]
    [InlineData(true, true, 1, 1)]
    [InlineData(true, true, 4, 4)]
    public void LeftReplayKeepsMissesAndDuplicateOrder(bool wideKey, bool wideValue, int workers, int readers)
    {
        WriteLeftReplay(wideKey, wideValue);
        var options = LeftReplayOptions with { ExecutionParallelism = workers, ParquetParallelism = readers };
        QueryMetrics? scalar = null, ordinary = null, arrow = null;
        var expected = Snapshot(Bind("left", options with { ArrowJoinSpill = false }, m => scalar = m));
        var fallback = Snapshot(Bind("left", options with { BatchJoinProbe = false }, m => ordinary = m));
        var query = Bind("left", options, m => arrow = m);
        var actual = Snapshot(query);

        Assert.True(query.Schema[2].IsNullable);
        Assert.Equal(LeftBuildSizes.Sum() + LeftBuildSizes[1] + 4, actual.Count);
        Assert.Contains("0|null|null", actual);
        Assert.Contains($"1|{(wideKey ? 1L << 40 : 0) + 8}|null", actual);
        Assert.Equal(expected, fallback);
        Assert.Equal(expected, actual);
        Assert.True(arrow!.SpillRuns > 0);
        Assert.True(arrow.ArrowJoinProbeRows > 0);
        Assert.Equal(LeftBuildSizes.Where(n => n is >= 512 and <= 1024).Sum(), arrow.IndexedJoinBuildRows);
        Assert.Equal(0, ordinary!.IndexedJoinBuildRows);
        Assert.Equal(ordinary.SpillBytesWritten, arrow.SpillBytesWritten);
        Assert.Equal(0, scalar!.ArrowJoinProbeRows);
        AssertClean(arrow, options);
        AssertClean(ordinary, options);
        AssertClean(scalar, options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void LeftReplayReleasesSpillWithLiveOutput(bool cancel)
    {
        WriteLeftReplay(wideKey: false, wideValue: true);
        QueryMetrics? metrics = null;
        using var stop = new CancellationTokenSource();
        using var reader = Bind("left", LeftReplayOptions, m => metrics = m).Read(stop.Token).GetEnumerator();
        // Read through partition zero and hold the first batch of mixed nulls.
        int seen = 0;
        while (seen < LeftBuildSizes[0] + 2)
        {
            Assert.True(reader.MoveNext());
            using var batch = reader.Current;
            seen += batch.Length;
        }
        Assert.True(reader.MoveNext());
        using var held = reader.Current;
        var column = Assert.IsType<Int64Array>(held.Column(2));
        Assert.True(column.IsNull(0));
        Assert.Equal((1L << 42) + 10001, column.GetValue(1));
        if (cancel)
        {
            stop.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        reader.Dispose();
        Assert.True(metrics!.SpillRuns > 0);
        Assert.True(metrics.IndexedJoinBuildRows > 0);
        AssertClean(metrics, LeftReplayOptions);
        Assert.True(column.IsNull(0));
        Assert.Equal((1L << 42) + 10001, column.GetValue(1));
    }

    [Fact]
    public void LeftReplayFallsBackWhenIndexExceedsItsAllowance()
    {
        var key = new Field("k", Int32Type.Default, false);
        var schema = new Schema([key, new Field("v", Int32Type.Default, false)], null);
        using (var file = File.Create(Path.Combine(root.FullName, "right.arrows")))
        using (var writer = new ArrowStreamWriter(file, schema))
        {
            writer.WriteStart();
            // Spill before a matching partition arrives as 512 individual frames.
            var prefix = Enumerable.Repeat(0, 1025);
            using (var batch = new RecordBatch(schema, [new Int32Array.Builder().AppendRange(prefix).Build(),
                new Int32Array.Builder().AppendRange(prefix).Build()], 1025))
                writer.WriteRecordBatch(batch);
            for (int value = 0; value < 512; value++)
            {
                using var batch = new RecordBatch(schema,
                    [new Int32Array.Builder().Append(1).Build(), new Int32Array.Builder().Append(value).Build()], 1);
                writer.WriteRecordBatch(batch);
            }
            writer.WriteEnd();
        }
        Write("left", new Schema([key], null), new Int32Array.Builder().Append(1).Append(2).Build());
        // Under a tight 220 KiB budget the partition falls back to bounded block replay.
        var tight = LeftReplayOptions with { MaxMemoryBytes = 220 << 10 };
        QueryMetrics? indexed = null, fallback = null;
        var expected = Snapshot(Bind("left", LeftReplayOptions, m => indexed = m));
        var actual = Snapshot(Bind("left", tight, m => fallback = m));
        Assert.Equal(513, actual.Count);
        Assert.Equal(expected, actual);
        Assert.Equal(512, indexed!.IndexedJoinBuildRows);
        Assert.Equal(0, fallback!.IndexedJoinBuildRows);
        Assert.True(fallback.ArrowJoinProbeRows > 0);
        AssertClean(indexed, LeftReplayOptions);
        AssertClean(fallback, tight);
    }

    [Theory]
    [InlineData(65_537, 65_537, 256, true)]
    [InlineData(65_537, 65_536, 256, false)]
    [InlineData(262_144, 262_144, 256, false)]
    [InlineData(262_144, 262_144, 512, true)]
    [InlineData(262_145, 262_145, 512, false)]
    public void LargeLeftPartitionsRespectReplayLimits(int count, int rowLimit, int memoryMiB, bool indexed)
    {
        // All but the last row have identical low hash bits. Repeated matches
        // cross spill frames, and the last row forces the build out of memory.
        var key = new Field("k", Int32Type.Default, true);
        var keys = new Int32Array.Builder();
        var values = new Int64Array.Builder();
        for (int row = 0; row < count; row++)
        {
            keys.Append(row % 8192 * 8);
            if (row % 13 == 0) values.AppendNull();
            else values.Append((1L << 42) + row);
        }
        Write("right", new Schema([key, new Field("v", Int64Type.Default, true)], null),
            keys.Append(1).Build(), values.Append(-1).Build());
        Write("left", new Schema([key], null),
            new Int32Array.Builder().Append(0).Append(8).Append(0).AppendNull().Append(-8).Build());

        var options = ReplayOptions with
        {
            BatchSize = 4096, MaxStateRows = rowLimit, MaxMemoryBytes = memoryMiB << 20
        };
        QueryMetrics? reference = null, candidate = null;
        var expected = Snapshot(Bind("left", options with { BatchJoinProbe = false }, m => reference = m));
        var actual = Snapshot(Bind("left", options, m => candidate = m));
        Assert.Equal(expected, actual);
        Assert.Contains("null|null", actual);
        Assert.Contains("-8|null", actual);
        Assert.Contains("0|null", actual);
        Assert.Equal(indexed ? count : 0, candidate!.IndexedJoinBuildRows);
        Assert.True(candidate.SpillRuns > 0);
        Assert.Equal(reference!.SpillBytesWritten, candidate.SpillBytesWritten);
        AssertClean(reference, options);
        AssertClean(candidate, options);
    }

    [Fact]
    public void LeftReplayHonorsSpillQuota()
    {
        WriteLeftReplay(wideKey: true, wideValue: false);
        QueryMetrics? failure = null;
        var options = LeftReplayOptions with { MaxSpillBytes = 1 };
        Assert.Throws<StateLimitException>(() => Snapshot(Bind("left", options, m => failure = m)));
        AssertClean(failure, options);
    }
}
