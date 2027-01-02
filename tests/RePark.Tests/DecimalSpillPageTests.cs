using Apache.Arrow;
using Apache.Arrow.Ipc;
using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests
{
    [Theory]
    [InlineData(-2147483648L, 1024)]
    [InlineData(2147481600L, 1027)]
    public void DenseMergeExpandsInPlaceWithGapsNullSumsAndWideTotals(long first, int pageRows)
    {
        const int size = 1536;
        var rows = new (long? A, long? B, Int128? Value)[8 * size + 1111];
        for (int i = 0; i < rows.Length; i++)
        {
            int key = i % size;
            // A full window reaches the final accumulator. The next window
            // has holes and a partial page that carries into the next merge.
            long value = key % 2 == 0 ? -900_000_000 : 900_000_000;
            rows[i] = (first + key + Math.Max(0, key - 1024) / 2, null, key % 13 == 0 ? null : value);
        }
        Write(true, false, rows);
        var options = SpillOptions with { BatchSize = pageRows, MaxStateRows = size, MaxMemoryBytes = 16 << 20 };
        var expected = Read(SumCount(options with { BatchDecimalExpressions = false }, _ => { }));
        QueryMetrics? metrics = null;
        var actual = Read(SumCount(options, m => metrics = m));
        Assert.Equal(expected, actual);
        Assert.Equal(size, actual.Count);
        Assert.Equal(10, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void InitialPagesOnlyExpandForPackedCounts(bool packed)
    {
        const int size = 8192;
        var rows = new (long? A, long? B, Int128? Value)[2 * size + 73];
        for (int i = 0; i < rows.Length; i++)
        {
            int k = i % size;
            long value = packed ? -k : (long)int.MaxValue + k;
            rows[i] = (k == 0 ? null : k, null, k % 23 == 0 ? null : value);
        }
        Write(true, false, rows);
        var options = SpillOptions with { BatchSize = size, MaxStateRows = size, MaxMemoryBytes = 32 << 20 };
        QueryMetrics? metrics = null;
        using (var reader = SumCount(options, m => metrics = m).Read(default).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            using var result = reader.Current;
            Assert.Equal(size, result.Length);
            Assert.True(result.Column(0).IsNull(0));
            int largest = 0;
            foreach (var file in Directory.EnumerateFiles(options.SpillDirectory!, "*.arrows", SearchOption.AllDirectories))
            {
                using var ipc = new ArrowStreamReader(File.OpenRead(file));
                while (ipc.ReadNextRecordBatch() is { } batch)
                    using (batch) largest = Math.Max(largest, batch.Length);
            }
            Assert.Equal(packed ? 4096 : 2048, largest);
            var sums = (Decimal128Array)result.Column(1);
            var counts = (Int64Array)result.Column(2);
            for (int k = 0; k < size; k++)
            {
                int n = k % 23 == 0 ? 0 : k < 73 ? 3 : 2;
                Int128 value = packed ? -k : (long)int.MaxValue + k;
                Assert.Equal(n, counts.GetValue(k));
                Assert.Equal(n == 0 ? null : (Int128?)(value * n), DecimalMath.Read(sums, k));
            }
            Assert.False(reader.MoveNext());
        }
        Assert.Equal(3, metrics!.SpillRuns);
        AssertCleanSpill(metrics);
        var tight = options with { MaxSpillBytes = metrics.PeakSpillBytes - 1 };
        Assert.Throws<StateLimitException>(() => Read(SumCount(tight, x => metrics = x)));
        AssertCleanSpill(metrics);
    }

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
