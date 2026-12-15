using Apache.Arrow;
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
        QueryMetrics? scalar = null, arrow = null;
        var expected = Snapshot(Bind("left", options with { ArrowJoinSpill = false }, m => scalar = m));
        var query = Bind("left", options, m => arrow = m);
        var actual = Snapshot(query);

        Assert.True(query.Schema[2].IsNullable);
        Assert.Equal(LeftBuildSizes.Sum() + LeftBuildSizes[1] + 4, actual.Count);
        Assert.Contains("0|null|null", actual);
        Assert.Contains($"1|{(wideKey ? 1L << 40 : 0) + 8}|null", actual);
        Assert.Equal(expected, actual);
        Assert.True(arrow!.SpillRuns > 0);
        Assert.True(arrow.ArrowJoinProbeRows > 0);
        Assert.Equal(0, scalar!.ArrowJoinProbeRows);
        AssertClean(arrow, options);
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
        AssertClean(metrics, LeftReplayOptions);
        Assert.True(column.IsNull(0));
        Assert.Equal((1L << 42) + 10001, column.GetValue(1));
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
