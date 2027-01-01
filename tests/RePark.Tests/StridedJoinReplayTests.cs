using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed partial class ArrowJoinSpillTests
{
    [Theory]
    [InlineData(long.MinValue)]
    [InlineData(long.MaxValue - 32 * 1023 - 7)]
    public void StridedReplayChecksSignedBoundsAndHolesAcrossPages(long origin)
    {
        const int rows = 8192;
        var key = new Field("k", Int64Type.Default, false);
        long Key(int i) => origin + 32 * (i / 8) + i % 8;
        var build = new Int64Array.Builder();
        var probe = new Int64Array.Builder().AppendNull();
        for (int i = 0; i < rows; i++)
        {
            build.Append(Key(i));
            probe.Append(Key(rows - 1 - i));
            if (i < rows - 8) probe.Append(Key(i) + 8);
        }
        probe.Append(unchecked(origin - 32)).Append(unchecked(Key(rows - 1) + 32)).Append(origin);
        Write("right", new Schema([key, new Field("v", Int32Type.Default, false)], null),
            build.Build(), new Int32Array.Builder().AppendRange(Enumerable.Range(0, rows)).Build());
        Write("left", new Schema([new Field("k", Int64Type.Default, true)], null), probe.Build());
        var options = ReplayOptions with { BatchSize = 256, ExecutionParallelism = 1, ParquetParallelism = 1 };
        QueryMetrics? indexed = null, scalar = null;
        var expected = Snapshot(Bind("inner", options with { BatchJoinProbe = false }, m => scalar = m));
        var actual = Snapshot(Bind("inner", options, m => indexed = m));
        Assert.Equal(rows + 1, actual.Count);
        Assert.Equal(expected, actual);
        Assert.Equal(rows, indexed!.StridedJoinBuildRows);
        Assert.Equal(0, scalar!.StridedJoinBuildRows);
        AssertClean(indexed, options);
        AssertClean(scalar, options);
    }

    [Fact]
    public void StridedReplayRestoresPrefixBeforeLateDuplicateAndDisorder()
    {
        const int rows = 8192;
        var key = new Field("k", Int32Type.Default, false);
        var build = new Int32Array.Builder();
        var probe = new Int32Array.Builder();
        for (int i = 0; i < rows; i++)
        {
            int part = i % 8, ordinal = i / 8;
            int value = (ordinal - 512) * 32 + part;
            // A duplicate of the first page, a gap, a descending sequence
            // and a non-power-of-two step alternate with valid partitions.
            build.Append(part switch
            {
                0 when ordinal == 1023 => -512 * 32,
                2 when ordinal == 1022 => value + 8,
                4 => (512 - ordinal) * 32 + part,
                6 => (ordinal - 512) * 24 + part,
                _ => value
            });
            probe.Append(value);
        }
        Write("right", new Schema([key, new Field("v", Int32Type.Default, false)], null),
            build.Build(), new Int32Array.Builder().AppendRange(Enumerable.Range(0, rows)).Build());
        Write("left", new Schema([key], null), probe.Build());
        var options = ReplayOptions with { BatchSize = 256, ExecutionParallelism = 1, ParquetParallelism = 1 };
        QueryMetrics? indexed = null, scalar = null;
        var expected = Snapshot(Bind("inner", options with { BatchJoinProbe = false }, m => scalar = m));
        var actual = Snapshot(Bind("inner", options, m => indexed = m));
        Assert.Equal(expected, actual);
        Assert.Equal(rows / 2, indexed!.StridedJoinBuildRows);
        AssertClean(indexed, options);
        AssertClean(scalar, options);
    }
}
