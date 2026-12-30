using Apache.Arrow;
using Apache.Arrow.Ipc;
using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CompactPagesHaveIndependentColumnsAndZeroNullPayloads(bool withCount)
    {
        const int size = 515;
        var rows = new (long? A, long? B, Int128? Value)[2 * size + 71];
        for (int i = 0; i < rows.Length; i++)
        {
            int k = i % size;
            rows[i] = (k == 0 ? null : k - 200, k % 13 == 0 ? null : 700 - k,
                k % 11 == 0 ? null : 9000 - i);
        }
        Write(true, true, rows);
        var options = SpillOptions with { BatchSize = 127, MaxStateRows = size };
        Relation Plan(EngineOptions settings, Action<QueryMetrics> completed) => withCount
            ? SumCount(settings, completed, countFirst: true) : Bind(settings, completed);
        var expected = Read(Plan(options with { BatchDecimalExpressions = false }, _ => { }));

        QueryMetrics? metrics = null;
        using (var reader = Plan(options, x => metrics = x).Read(default).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            using var first = reader.Current;
            // The first result keeps the run workspace open for inspection.
            // Each stream includes a short final frame after any full pages.
            int total = 0, nulls = 0;
            foreach (var file in Directory.EnumerateFiles(options.SpillDirectory!, "*.arrows", SearchOption.AllDirectories))
            {
                using var ipc = new ArrowStreamReader(File.OpenRead(file));
                while (ipc.ReadNextRecordBatch() is { } batch)
                {
                    using (batch)
                    {
                        total += batch.Length;
                        Assert.Equal(3, batch.ColumnCount);
                        for (int column = 0; column < batch.ColumnCount; column++)
                        {
                            if (withCount && column == 1)
                            {
                                var counts = Assert.IsType<UInt8Array>(batch.Column(column));
                                Assert.Equal(0, counts.NullCount);
                                // This fixture has one row per key in each run.
                                for (int i = 0; i < batch.Length; i++)
                                    Assert.Equal(batch.Column(2).IsNull(i) ? 0 : 1, counts.Values[i]);
                                continue;
                            }
                            var ints = Assert.IsType<Int32Array>(batch.Column(column));
                            for (int i = 0; i < batch.Length; i++)
                                if (ints.IsNull(i))
                                {
                                    nulls++;
                                    Assert.Equal(0, ints.Values[i]);
                                }
                        }
                    }
                }
            }
            Assert.Equal(rows.Length, total);
            Assert.True(nulls > 0);
            while (reader.MoveNext()) reader.Current.Dispose();
            Assert.Equal(-199, ((Int64Array)first.Column(0)).GetValue(1));
            if (withCount) Assert.Equal(3L, Assert.IsType<Int64Array>(first.Column(1)).GetValue(1));
        }
        Assert.Equal(3, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
        var limited = options with { MaxSpillBytes = metrics.PeakSpillBytes - 1 };
        Assert.Throws<StateLimitException>(() => Read(Plan(limited, x => metrics = x)));
        AssertCleanSpill(metrics!);
        Assert.Equal(expected, Read(Plan(options, x => metrics = x)));
        AssertCleanSpill(metrics!);
    }
}
