using System.Reflection;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class IntegerReductionTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-integer-reduction-");
    private string InputPath => Path.Combine(root.FullName, "input.arrows");

    // Exercise the actual kernel with arbitrary incoming totals (including an
    // Int32 SUM already near Int64 overflow) without requiring billions of rows.
    private static Func<TArray, int, int, TSum, CancellationToken, TSum> Kernel<TArray, TSum>()
    {
        var reduction = typeof(QueryEngine).Assembly.GetType("QEngine.IntegerReduction", throwOnError: true)!;
        return reduction.GetMethod("Sum", BindingFlags.Static | BindingFlags.NonPublic,
            [typeof(TArray), typeof(int), typeof(int), typeof(TSum), typeof(CancellationToken)])!
            .CreateDelegate<Func<TArray, int, int, TSum, CancellationToken, TSum>>();
    }

    private static readonly Func<Int32Array, int, int, long, CancellationToken, long> Sum32 = Kernel<Int32Array, long>();
    private static readonly Func<Int64Array, int, int, long, CancellationToken, long> Sum64 = Kernel<Int64Array, long>();
    private static readonly Func<Int32Array, int, int, double, CancellationToken, double> Avg32 = Kernel<Int32Array, double>();
    private static readonly Func<Int64Array, int, int, double, CancellationToken, double> Avg64 = Kernel<Int64Array, double>();

    [Theory]
    [InlineData(0, 0)]
    [InlineData(1, 1)]
    [InlineData(3, 1)]
    [InlineData(7, 1)]
    [InlineData(8, 1)]
    [InlineData(15, 1)]
    [InlineData(17, 2)]
    public void SlicedRangesMatchScalarIncludingArbitraryNullPayloads(int offset, int nullPattern)
    {
        const int length = 8277;
        var validity = new ArrowBuffer.BitmapBuilder();
        var ints = new ArrowBuffer.Builder<int>();
        var longs = new ArrowBuffer.Builder<long>();
        var random = new Random(3421);
        var present = new bool[length];
        var values32 = new int[length];
        var values64 = new long[length];
        for (int i = 0; i < length; i++)
        {
            present[i] = nullPattern == 0 || nullPattern == 1 && i % 7 != 2 && random.Next(5) != 0;
            values32[i] = present[i] ? random.Next(-1_000_000_000, 1_000_000_000) : int.MaxValue;
            values64[i] = present[i] ? random.Next(-1_000_000_000, 1_000_000_000) * 100L : long.MinValue;
            ints.Append(values32[i]);
            longs.Append(values64[i]);
            validity.Append(present[i]);
        }

        using var input32 = new Int32Array(ints.Build(), validity.Build(), length, present.Count(v => !v), 0);
        using var input64 = new Int64Array(longs.Build(), validity.Build(), length, present.Count(v => !v), 0);
        using var sliced32 = (Int32Array)input32.Slice(offset, length - offset);
        using var sliced64 = (Int64Array)input64.Slice(offset, length - offset);
        foreach (int end in new[] { 3, 4, 7, 8, 15, 16, 31, 32, 33, 34, 35, 63, 64, 65, 4095, 4096, 4097, 8197, length - offset })
        {
            const int start = 3;
            long expected32 = -123, expected64 = 789;
            double expectedAvg32 = -123, expectedAvg64 = 789;
            for (int i = offset + start; i < offset + end; i++)
            {
                if (!present[i]) continue;
                expected32 = checked(expected32 + values32[i]);
                expected64 = checked(expected64 + values64[i]);
                expectedAvg32 += values32[i];
                expectedAvg64 += values64[i];
            }
            Assert.Equal(expected32, Sum32(sliced32, start, end, -123, default));
            Assert.Equal(expected64, Sum64(sliced64, start, end, 789, default));
            Assert.Equal(BitConverter.DoubleToInt64Bits(expectedAvg32),
                BitConverter.DoubleToInt64Bits(Avg32(sliced32, start, end, -123, default)));
            Assert.Equal(BitConverter.DoubleToInt64Bits(expectedAvg64),
                BitConverter.DoubleToInt64Bits(Avg64(sliced64, start, end, 789, default)));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CheckedPrefixOverflowCannotBeHiddenByLaterRows(bool negative)
    {
        foreach (int badIndex in new[] { 0, 1, 7, 65, 4095, 4096, 4101 })
        {
            var narrow = new Int32Array.Builder();
            var wide = new Int64Array.Builder();
            for (int i = 0; i < 4227; i++)
            {
                int value = i == badIndex ? (negative ? -7 : 7) : i == badIndex + 1 ? (negative ? 7 : -7) : 0;
                narrow.Append(value);
                wide.Append(value);
            }
            using var i32 = narrow.Build();
            using var i64 = wide.Build();
            long basis = negative ? long.MinValue + 3 : long.MaxValue - 3;
            Assert.Throws<OverflowException>(() => Sum32(i32, 0, i32.Length, basis, default));
            Assert.Throws<OverflowException>(() => Sum64(i64, 0, i64.Length, basis, default));
        }
    }

    [Theory]
    [InlineData(33)]
    [InlineData(4095)]
    [InlineData(4096)]
    [InlineData(8195)]
    public void LateOutlierReplaysTheCheckedRowOrder(int badIndex)
    {
        long[] values = new long[8197];
        values[0] = 1;
        values[badIndex] = long.MaxValue;
        values[badIndex + 1] = -long.MaxValue;
        using var input = new Int64Array.Builder().AppendRange(values).Build();
        Assert.Throws<OverflowException>(() => Sum64(input, 0, input.Length, 0, default));
        double expected = 0;
        foreach (long value in values) expected += value;
        Assert.Equal(BitConverter.DoubleToInt64Bits(expected),
            BitConverter.DoubleToInt64Bits(Avg64(input, 0, input.Length, 0, default)));
    }

    [Fact]
    public void WideInt64AndInexactAverageUseOriginalRowOrder()
    {
        // Reordering by SIMD lane would overflow despite the valid row-order
        // SUM; the AVG may lose low bits when terms exceed 2^53.
        long[] pattern = [long.MaxValue, -long.MaxValue, long.MinValue, long.MaxValue, 1,
            1L << 53, 1, -(1L << 53), -1];
        long[] values = Enumerable.Range(0, 8193).Select(i => pattern[i % pattern.Length]).ToArray();
        using var input = new Int64Array.Builder().AppendRange(values).Build();
        long expected = 0;
        double avgExpected = 0;
        foreach (long value in values)
        {
            expected = checked(expected + value);
            avgExpected += value;
        }
        Assert.Equal(expected, Sum64(input, 0, input.Length, 0, default));
        Assert.Equal(BitConverter.DoubleToInt64Bits(avgExpected),
            BitConverter.DoubleToInt64Bits(Avg64(input, 0, input.Length, 0, default)));

        using var small = new Int32Array.Builder().AppendRange([1, -1, .. Enumerable.Repeat(0, 4097)]).Build();
        double nearLimit = 1L << 53;
        double expected32 = nearLimit;
        expected32 += 1;
        expected32 -= 1;
        Assert.Equal(BitConverter.DoubleToInt64Bits(expected32),
            BitConverter.DoubleToInt64Bits(Avg32(small, 0, small.Length, nearLimit, default)));
    }

    [Fact]
    public void KernelObservesCancellation()
    {
        using var input = new Int64Array.Builder().AppendRange(Enumerable.Repeat(2L, 8193)).Build();
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        Assert.Throws<OperationCanceledException>(() => Sum64(input, 0, input.Length, 0, cancellation.Token));
        Assert.Throws<OperationCanceledException>(() => Avg64(input, 0, input.Length, 0, cancellation.Token));
    }

    [Theory]
    [InlineData(false, 4099)]
    [InlineData(false, 127)]
    [InlineData(true, 4099)]
    [InlineData(true, 127)]
    public void QueryReducesGlobalAndGroupedRunsAcrossBatchSlices(bool ordered, int batchSize)
    {
        // Includes revisited keys, runs smaller than the SIMD threshold, long
        // runs spanning batches, an all-null group, and nullable integer input.
        var groups = new[] { (Key: (int?)10, Length: 6001), (Key: (int?)30, Length: 13),
            (Key: (int?)null, Length: 109), (Key: (int?)40, Length: 83),
            (Key: (int?)10, Length: 511), (Key: (int?)null, Length: 57), (Key: (int?)30, Length: 401) };
        var rows = groups.SelectMany(g => Enumerable.Range(0, g.Length).Select(i =>
            (g.Key, Narrow: g.Key == 40 || i % 7 == 0 ? (int?)null : i % 31 - 15,
                Wide: g.Key == 40 || i % 11 == 0 ? (long?)null : (i % 77 - 38) * 10_000_000L))).ToArray();
        var schema = new Schema([new Field("k", Int32Type.Default, true),
            new Field("i", Int32Type.Default, true), new Field("l", Int64Type.Default, true)], null);
        using (var stream = File.Create(InputPath))
        using (var writer = new ArrowStreamWriter(stream, schema))
        {
            writer.WriteStart();
            foreach (var chunk in rows.Chunk(2073))
            {
                var keys = new Int32Array.Builder();
                var narrow = new Int32Array.Builder();
                var wide = new Int64Array.Builder();
                foreach (var row in chunk)
                {
                    if (row.Key is int key) keys.Append(key); else keys.AppendNull();
                    if (row.Narrow is int i) narrow.Append(i); else narrow.AppendNull();
                    if (row.Wide is long l) wide.Append(l); else wide.AppendNull();
                }
                using var batch = new RecordBatch(schema, [keys.Build(), narrow.Build(), wide.Build()], chunk.Length);
                writer.WriteRecordBatch(batch);
            }
            writer.WriteEnd();
        }

        const string metrics = "count(*) AS n,count(i) AS ni,count(l) AS nl,sum(i) AS si,sum(l) AS sl,avg(i) AS ai,avg(l) AS al";
        QueryMetrics? counters = null;
        var options = new EngineOptions(BatchSize: batchSize,
            SpillDirectory: ordered ? Path.Combine(root.FullName, "spill") : null);
        Relation Bind(string sql) => QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = InputPath }, options, m => counters = m);

        var grouped = rows.GroupBy(row => row.Key ?? -1).ToDictionary(g => g.Key, g => Expected(g));
        var actual = new Dictionary<int, object?[]>();
        foreach (var batch in Bind($"SELECT k,{metrics} FROM t GROUP BY k").Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    actual.Add(((Int32Array)batch.Column(0)).GetValue(row) ?? -1, ReadMetrics(batch, row, 1));
        Assert.Equal(grouped.Count, actual.Count);
        foreach (var (key, result) in grouped)
            Assert.Equal(result, actual[key]);
        Assert.Equal(0, counters!.CurrentMemoryBytes);
        Assert.Equal(0, counters.CurrentSpillBytes);

        using var global = Assert.Single(Bind($"SELECT {metrics} FROM t").Read(default));
        Assert.Equal(Expected(rows), ReadMetrics(global, 0, 0));
        Assert.Equal(0, counters!.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void QueryPreservesCheckedPrefixAcrossInputBatches(bool grouped, bool ordered)
    {
        const int rows = 137;
        var schema = new Schema([new Field("k", Int32Type.Default, false), new Field("l", Int64Type.Default, true)], null);
        using (var stream = File.Create(InputPath))
        using (var writer = new ArrowStreamWriter(stream, schema))
        {
            writer.WriteStart();
            using (var first = new RecordBatch(schema, [
                new Int32Array.Builder().AppendRange(Enumerable.Repeat(1, rows)).Build(),
                new Int64Array.Builder().Append(long.MaxValue).AppendRange(Enumerable.Repeat(0L, rows - 1)).Build()], rows))
                writer.WriteRecordBatch(first);
            var wide = new Int64Array.Builder().AppendNull().Append(1).Append(-1).AppendRange(Enumerable.Repeat(0L, rows - 3));
            using (var second = new RecordBatch(schema, [
                new Int32Array.Builder().AppendRange(Enumerable.Repeat(1, rows)).Build(), wide.Build()], rows))
                writer.WriteRecordBatch(second);
            writer.WriteEnd();
        }

        QueryMetrics? counters = null;
        string sql = grouped ? "SELECT k,sum(l) AS sl FROM t GROUP BY k" : "SELECT sum(l) AS sl FROM t";
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = InputPath },
            new EngineOptions(BatchSize: 67, SpillDirectory: ordered ? Path.Combine(root.FullName, "spill") : null),
            m => counters = m);
        Assert.Throws<OverflowException>(() => relation.Read(default).ToList());
        Assert.Equal(0, counters!.CurrentMemoryBytes);
        Assert.Equal(0, counters.CurrentSpillBytes);
    }

    private static object?[] ReadMetrics(RecordBatch batch, int row, int start) =>
        Enumerable.Range(start, 7).Select(c => batch.Column(c) switch
        {
            Int64Array a => (object?)a.GetValue(row),
            DoubleArray a => a.GetValue(row) is double v ? BitConverter.DoubleToInt64Bits(v) : null,
            _ => throw new InvalidOperationException()
        }).ToArray();

    private static object?[] Expected(IEnumerable<(int? Key, int? Narrow, long? Wide)> source)
    {
        var rows = source.ToArray();
        var narrow = rows.Where(r => r.Narrow.HasValue).Select(r => (long)r.Narrow!.Value).ToArray();
        var wide = rows.Where(r => r.Wide.HasValue).Select(r => r.Wide!.Value).ToArray();
        return [(long)rows.Length, (long)narrow.Length, (long)wide.Length,
            narrow.Length == 0 ? (long?)null : narrow.Sum(), wide.Length == 0 ? (long?)null : wide.Sum(),
            narrow.Length == 0 ? null : BitConverter.DoubleToInt64Bits(narrow.Aggregate(0d, (s, v) => s + v) / narrow.Length),
            wide.Length == 0 ? null : BitConverter.DoubleToInt64Bits(wide.Aggregate(0d, (s, v) => s + v) / wide.Length)];
    }

    public void Dispose() => root.Delete(recursive: true);
}
