using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class ParallelIntegerGroupTests
{
    private const int Rows = 65536;

    [Theory]
    [InlineData(false, false, 2)]
    [InlineData(true, false, 4)]
    [InlineData(false, true, 8)]
    [InlineData(true, true, 4)]
    public void DenseSlicesPreserveFirstOccurrenceOrderAndIncomingTotals(bool wideKeys, bool narrowValues, int workers)
    {
        using var first = Input(wideKeys, narrowValues, i => i < 128 ? 63 - i : i * 37 % 128 - 64,
            i => i % 37 - 18, offset: 7);
        using var second = Input(wideKeys, narrowValues, i => i * 53 % 128 - 64, i => i % 41 - 20, offset: 3);
        var options = new EngineOptions(BatchSize: 4096) { ExecutionParallelism = workers };
        var expected = Run([first, second], options with { ExecutionParallelism = 1 }, out _);
        var actual = Run([first, second], options, out var metrics);
        Assert.Equal(expected, actual);
        Assert.StartsWith("63|", actual[0]);
        Assert.StartsWith("62|", actual[1]);
        Assert.Equal(Rows * 2, metrics.ParallelAggregateRows);
        Assert.Equal(workers, metrics.MaxAggregateWorkers);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 1, 1 << 20);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SelectedRowsAndCountOnlyUseStableDenseReduction(bool countOnly)
    {
        using var input = Input(true, false, i => i * 37 % 128 - 64, i => i % 7 - 2);
        var options = new EngineOptions(BatchSize: Rows) { ExecutionParallelism = 4 };
        var expected = Run([input], options with { ExecutionParallelism = 1 }, out _, filtered: true, countOnly: countOnly);
        Assert.Equal(expected, Run([input], options, out var metrics, filtered: true, countOnly: countOnly));
        long selected = Enumerable.Range(0, Rows).LongCount(i => i % 7 >= 2);
        Assert.Equal(selected, metrics.ParallelAggregateRows);
        Assert.Equal(selected, metrics.FusedAggregateSelectedRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(true, false, 4, 0)]
    [InlineData(true, true, 4, Rows)]
    [InlineData(true, false, 2, Rows)]
    [InlineData(false, false, 4, Rows)]
    public void NativeParquetDecodeKeepsItsWorkerAllowanceWhileCachedPagesAndHeadroomRemainEligible(
        bool groupedRead, bool cached, int readers, int parallelRows)
    {
        using var input = Input(true, false, i => i % 128, i => i % 17);
        var options = new EngineOptions() { ExecutionParallelism = 4, ParquetParallelism = readers };
        var expected = Run([input], options with { ExecutionParallelism = 1 }, out _, filtered: true,
            groupedRead: groupedRead, cached: cached);
        Assert.Equal(expected, Run([input], options, out var metrics, filtered: true,
            groupedRead: groupedRead, cached: cached));
        Assert.Equal(parallelRows, metrics.ParallelAggregateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData("late-sparse")]
    [InlineData("null-key")]
    [InlineData("null-value")]
    [InlineData("low-memory")]
    [InlineData("small-batch")]
    public void IneligibleBatchesReplayWithoutPartialStateOrChangedOrder(string mode)
    {
        using var first = Input(false, false, i => i % 128, i => i % 17);
        using var second = Input(false, false,
            i => mode == "late-sparse" && i == 4096 ? 5_000_000 : mode == "null-key" && i == 4096 ? null : i % 128,
            i => mode == "null-value" && i == 4096 ? null : i % 19,
            length: mode == "small-batch" ? 8192 : Rows);
        var options = new EngineOptions(MaxMemoryBytes: mode == "low-memory" ? 160000 : 1 << 24)
            { ExecutionParallelism = 4 };
        var expected = Run([first, second], options with { ExecutionParallelism = 1 }, out _);
        Assert.Equal(expected, Run([first, second], options, out var metrics));
        Assert.Equal(mode == "low-memory" ? 0 : Rows, metrics.ParallelAggregateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CrossWorkerCheckedPrefixCannotBeHiddenByACancellingSum(bool negative)
    {
        using var input = Input(true, false, i => i % 128, i => i switch
        {
            0 => negative ? long.MinValue + 3 : long.MaxValue - 3,
            16384 => negative ? -7 : 7,
            16512 => negative ? 7 : -7,
            _ => 0
        });
        QueryMetrics? metrics = null;
        Assert.Throws<OverflowException>(() => Run([input],
            new EngineOptions() { ExecutionParallelism = 4 }, out metrics));
        Assert.Equal(0, metrics!.ParallelAggregateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void LocalOverflowReplaysWithTheValidIncomingBasis()
    {
        using var first = Input(false, false, i => i % 128, i => i == 0 ? -long.MaxValue : 0, length: 8192);
        using var second = Input(false, false, i => i % 128,
            i => i is 0 or 128 ? long.MaxValue : i == 256 ? -long.MaxValue : 0);
        var options = new EngineOptions() { ExecutionParallelism = 4 };
        var expected = Run([first, second], options with { ExecutionParallelism = 1 }, out _);
        Assert.Equal(expected, Run([first, second], options, out var metrics));
        Assert.Equal(0, metrics.ParallelAggregateRows);
        Assert.Equal("0|576|0", expected[0]);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void IncomingTotalCannotOverflowAndThenCancelInsideAWorker(bool negative)
    {
        using var first = Input(false, false, i => i % 128,
            i => i == 0 ? negative ? long.MinValue + 3 : long.MaxValue - 3 : 0, length: 8192);
        using var second = Input(false, false, i => i % 128,
            i => i == 128 ? negative ? -7 : 7 : i == 256 ? negative ? 7 : -7 : 0);
        QueryMetrics? metrics = null;
        Assert.Throws<OverflowException>(() => Run([first, second],
            new EngineOptions() { ExecutionParallelism = 4 }, out metrics));
        Assert.Equal(0, metrics!.ParallelAggregateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void StateLimitAndCancellationReleaseScratchAndRetainOriginalExceptions()
    {
        using var input = Input(false, false, i => i % 128, _ => 1);
        QueryMetrics? metrics = null;
        Assert.Throws<StateLimitException>(() => Run([input],
            new EngineOptions(MaxStateRows: 64) { ExecutionParallelism = 4 }, out metrics));
        Assert.Equal(0, metrics!.ParallelAggregateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);

        using var cancellation = new CancellationTokenSource();
        Assert.Throws<OperationCanceledException>(() => Run([input],
            new EngineOptions() { ExecutionParallelism = 4 }, out metrics, afterInput: cancellation.Cancel,
            token: cancellation.Token));
        Assert.Equal(Rows, metrics!.ParallelAggregateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SignedKeyEdgesAndDenseGrowthReleaseScratchBeforeTheNextPull(bool high)
    {
        long origin = high ? long.MaxValue - 255 : long.MinValue;
        using var first = Input(true, false, i => origin + i % 128, _ => 1);
        using var second = Input(true, false, i => origin + i % 256, _ => -1);
        var options = new EngineOptions() { ExecutionParallelism = 4 };
        var expected = Run([first, second], options with { ExecutionParallelism = 1 }, out _);
        Assert.Equal(expected, Run([first, second], options, out var metrics,
            afterInput: () => Assert.InRange(options.MaxMemoryBytes - QueryResources.Current.AvailableMemoryBytes, 1, 100000)));
        Assert.Equal(Rows * 2, metrics.ParallelAggregateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void IntegerOutputPreservesKeyWidthNullSumsAndCountsAcrossBatches(bool wideKeys, bool countValues)
    {
        long edge = wideKeys ? long.MinValue : int.MinValue;
        long?[] keys = [edge, null, 9, 3, 8, 9, null, 8];
        long?[] values = [null, int.MaxValue, 5, null, int.MaxValue, -5, null, 1];
        using var input = Input(wideKeys, true, i => keys[i], i => values[i], offset: 3, length: keys.Length);
        var options = new EngineOptions(BatchSize: 2);
        string[] expected = countValues
            ? [$"{edge}|1|null|0", "null|2|2147483647|1", "9|2|0|2", "3|1|null|0", "8|2|2147483648|2"]
            : [$"{edge}|1|null", "null|2|2147483647", "9|2|0", "3|1|null", "8|2|2147483648"];
        Assert.Equal(expected, Run([input], options, out var metrics, countValues: countValues));
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void ConsecutiveGroupsKeepTheirSlotsAcrossPagesGapsAndNulls(bool wideKeys, bool countValues)
    {
        const int groups = 4099;
        long start = wideKeys ? long.MaxValue - groups + 1 : -2051;
        using var first = Input(wideKeys, false, i => start + i / 2, i => i % 2 == 0 ? null : i,
            offset: 5, length: groups * 2);
        long?[] tail = [start + 2048, null, start - 2, start + 2047, start - 1, start, null, start - 2];
        using var second = Input(wideKeys, false, i => tail[i], i => i == 1 ? null : -i, length: tail.Length);
        using var third = Input(wideKeys, false, i => start + groups - 1 - i, _ => 1, length: groups);
        var options = new EngineOptions(BatchSize: 1031);
        var expected = Run([first, second, third], options with { FuseMultiAggregate = false }, out _,
            countValues: countValues);
        Assert.Equal(groups + 3, expected.Length);
        Assert.Equal(expected, Run([first, second, third], options, out var metrics, countValues: countValues));
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(19)]
    public void NullSlotCannotBecomePartOfAConsecutiveRun(int beforeNull)
    {
        using var first = Input(false, false, i => i == beforeNull ? null : i < beforeNull ? i : i - 1,
            _ => 1, length: 65);
        using var second = Input(false, false, i => i % 64, i => i, length: 256);
        var options = new EngineOptions(BatchSize: 7);
        var expected = Run([first, second], options with { FuseMultiAggregate = false }, out _);
        Assert.Equal("null|1|1", expected[beforeNull]);
        Assert.Equal(expected, Run([first, second], options, out var metrics));
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void ParallelPreflightSeesBothConsecutiveAndScatteredSlots()
    {
        using var first = Input(true, false, i => i < 64 ? i : i + 1, i => i + 7, length: 128);
        using var second = Input(true, false, i => i * 17 % 129, i => i % 7);
        var options = new EngineOptions(MaxStateRows: 129) { ExecutionParallelism = 4 };
        var expected = Run([first, second], options with { FuseMultiAggregate = false }, out _);
        Assert.Equal(expected, Run([first, second], options, out var metrics));
        Assert.StartsWith("64|", expected[^1]);
        Assert.Equal(Rows, metrics.ParallelAggregateRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void ConsecutiveKeysAtSignedWrapRemainDistinctAndRespectAdmission()
    {
        const int groups = 2050;
        using var input = Input(true, false, i => unchecked(long.MaxValue - 1023 + i % groups), _ => 1,
            length: groups * 2);
        var options = new EngineOptions(MaxStateRows: groups);
        var expected = Run([input], options with { FuseMultiAggregate = false }, out _);
        Assert.Equal(expected, Run([input], options, out var measured));
        Assert.Equal($"{long.MaxValue}|2|2", expected[1023]);
        Assert.Equal($"{long.MinValue}|2|2", expected[1024]);
        Assert.Equal(0, measured.CurrentMemoryBytes);
        var limits = new[]
        {
            options with { MaxStateRows = groups - 1 },
            options with { MaxMemoryBytes = measured.PeakMemoryBytes - 1 }
        };
        foreach (var limited in limits)
        {
            QueryMetrics? metrics = null;
            Assert.Throws<StateLimitException>(() => Run([input], limited, out metrics));
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
        }
    }

    private static RecordBatch Input(bool wideKeys, bool narrowValues, Func<int, long?> key, Func<int, long?> value,
        int offset = 0, int length = Rows)
    {
        var schema = new Schema([new Field("k", wideKeys ? Int64Type.Default : Int32Type.Default, true),
            new Field("v", narrowValues ? Int32Type.Default : Int64Type.Default, true)], null);
        var keys = Enumerable.Range(-offset, length + offset).Select(i => i < 0 ? 0L : key(i)).ToArray();
        var values = Enumerable.Range(-offset, length + offset).Select(i => i < 0 ? 0L : value(i)).ToArray();
        using var k = Integers(!wideKeys, keys);
        using var v = Integers(narrowValues, values);
        return new RecordBatch(schema, [Slice(k, offset, length), Slice(v, offset, length)], length);
    }

    private static IArrowArray Integers(bool narrow, IEnumerable<long?> values)
    {
        if (narrow)
        {
            var builder = new Int32Array.Builder();
            foreach (var value in values)
                if (value.HasValue) builder.Append((int)value.Value); else builder.AppendNull();
            return builder.Build();
        }
        else
        {
            var builder = new Int64Array.Builder();
            foreach (var value in values)
                if (value.HasValue) builder.Append(value.Value); else builder.AppendNull();
            return builder.Build();
        }
    }

    private static IArrowArray Slice(IArrowArray input, int offset, int length) =>
        ArrowArrayFactory.SliceShared(input, offset, length);

    private static string[] Run(RecordBatch[] inputs, EngineOptions options, out QueryMetrics metrics,
        bool filtered = false, bool countOnly = false, Action? afterInput = null, CancellationToken token = default,
        bool groupedRead = false, bool cached = false, bool countValues = false)
    {
        string sql = $"SELECT k,count(*) AS n{(countOnly ? "" : ",sum(v) AS s")}" +
            (countValues ? ",count(v) AS present" : "") + " FROM t" +
            (filtered ? " WHERE v >= 0" : "") + " GROUP BY k";
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql));
        while (plan.GetProperty("op").GetString() != "aggregate") plan = plan.GetProperty("input");
        var source = new Relation(inputs[0].Schema, Read) { ReadGrouped = groupedRead ? Read : null };
        var query = filtered ? RelationalOps.TryFilteredAggregate(plan, source,
            plan.GetProperty("input").GetProperty("predicate"), options)! : RelationalOps.Aggregate(plan, source, options);
        var output = new List<string>();
        QueryMetrics? counters = null;
        try
        {
            foreach (var batch in QueryResources.Execute(query, options, token, m => counters = m))
                using (batch)
                {
                    Assert.Equal(inputs[0].Column(0).GetType(), batch.Column(0).GetType());
                    for (int column = 1; column < batch.ColumnCount; column++)
                        Assert.IsType<Int64Array>(batch.Column(column));
                    for (int row = 0; row < batch.Length; row++)
                        output.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount).Select(column =>
                            batch.Column(column) is Int32Array narrow ? narrow.GetValue(row)?.ToString() ?? "null"
                                : ((Int64Array)batch.Column(column)).GetValue(row)?.ToString() ?? "null")));
                }
            return output.ToArray();
        }
        finally { metrics = counters!; }

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            foreach (var batch in inputs)
            {
                var arrays = batch.Arrays.Select(a => Slice(a, 0, batch.Length)).ToList();
                yield return cached ? new IntegerPageBatch(batch.Schema, arrays, batch.Length,
                    batch.Arrays.Select(a => a is Int32Array narrow ? IntegerRange.Of<int>(narrow.Values, ct)
                        : IntegerRange.Of<long>(((Int64Array)a).Values, ct)).ToArray())
                    : new RecordBatch(batch.Schema, arrays, batch.Length);
            }
            afterInput?.Invoke();
            ct.ThrowIfCancellationRequested();
        }
    }
}
