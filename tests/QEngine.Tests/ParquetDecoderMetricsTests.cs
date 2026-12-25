using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetDecoderMetricsTests : IDisposable
{
    private readonly string path = Path.GetTempFileName();
    private static readonly Schema Schema = new([
        new Field("id", Int32Type.Default, false),
        new Field("value", Int64Type.Default, true),
        new Field("extra", Int64Type.Default, true)], null);

    [Theory]
    [InlineData(1, true)]
    [InlineData(3, true)]
    [InlineData(1, false)]
    [InlineData(3, false)]
    public void FullScanCountsPhysicalBatchesAndOneEofPerGroupOnlyWhenProfiled(int readers, bool profile)
    {
        Write(35, 13);
        var options = new EngineOptions(BatchSize: 5) { ParquetParallelism = readers, ProfileOperators = profile };
        var plan = ParquetScan.Bind(path, null, null, 5, parallelism: readers);
        QueryMetrics? metrics = null;
        var actual = Drain(QueryResources.Execute(plan, options, default, m => metrics = m));

        Assert.Equal(Expected(35), actual.Rows);
        Assert.Equal(new[] { 5, 5, 3, 5, 5, 3, 5, 4 }, actual.Batches);
        Assert.Equal(3, metrics!.ParquetRowGroupsRead);
        Assert.Equal(readers, metrics.MaxParquetReadersPerScan);
        // Three row-group streams: 3 + 3 + 2 batches, each followed by EOF.
        AssertMetrics(metrics, profile ? 11 : 0, profile ? 8 : 0, profile ? 35 : 0, profile ? 5 : 0);
        Assert.Equal(profile && readers > 1 ? 8 : 0, metrics.ParquetQueuedBatches);
        if (profile && readers > 1)
        {
            Assert.InRange(metrics.PeakParquetQueuedBatches, 1, readers);
            Assert.True(metrics.PeakParquetQueuedBytes > 0);
            Assert.True(metrics.ParquetQueuedBytes >= metrics.PeakParquetQueuedBytes);
        }
        else
        {
            Assert.Equal(0, metrics.ParquetQueuedBytes);
            Assert.Equal(0, metrics.PeakParquetQueuedBatches);
            Assert.Equal(0, metrics.PeakParquetQueuedBytes);
        }
        if (!profile || readers == 1) Assert.Equal(0d, metrics.ParquetReaderWaitMilliseconds);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void GroupedDecoderCountsStayPhysicalWhenLogicalBatchesAreSliced(bool native)
    {
        const int groupRows = 8193, rows = 2 * groupRows + 7;
        Write(rows, groupRows);
        var options = new EngineOptions(BatchSize: 4096) { ParquetParallelism = 2, ProfileOperators = true };
        var plan = ParquetScan.Bind(path, null, null, options.BatchSize, parallelism: 2, grouped: true);
        Assert.NotNull(plan.ReadGrouped);
        if (native) plan = plan with { Read = plan.ReadGrouped! };
        QueryMetrics? metrics = null;
        var actual = Drain(QueryResources.Execute(plan, options, default, m => metrics = m));

        Assert.Equal(Expected(rows), actual.Rows);
        Assert.Equal(native ? new[] { groupRows, groupRows, 7 } : new[] { 4096, 4096, 1, 4096, 4096, 1, 7 },
            actual.Batches);
        Assert.Equal(3, metrics!.ParquetRowGroupsRead);
        Assert.Equal(2, metrics.MaxParquetReadersPerScan);
        AssertMetrics(metrics, 6, 3, rows, groupRows);
    }

    [Fact]
    public void SerialLimitCountsDecodedRowsRatherThanOnlyTheVisibleResult()
    {
        Write(35, 13);
        var options = new EngineOptions(BatchSize: 5) { ProfileOperators = true };
        var node = JsonSerializer.SerializeToElement(new { op = "limit", count = 1, input = new { op = "parquet", name = "t" } });
        QueryMetrics? metrics = null;
        var actual = Drain(QueryEngine.Bind(node, Sources(), options, m => metrics = m).Read(default));

        Assert.Equal(Expected(1), actual.Rows);
        Assert.Equal(new[] { 1 }, actual.Batches);
        // The first physical batch contains five rows; early disposal never pulls EOF.
        AssertMetrics(metrics!, 1, 1, 5, 5);
        Assert.Equal(0d, metrics!.ParquetReaderWaitMilliseconds);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void FooterOnlyProjectionDoesNotReportDecoderOrReaderWaitWork(int readers)
    {
        Write(35, 13);
        var options = new EngineOptions(BatchSize: 5) { ParquetParallelism = readers, ProfileOperators = true };
        var plan = ParquetScan.Bind(path, new HashSet<string>(StringComparer.Ordinal), null, 5, parallelism: readers);
        QueryMetrics? metrics = null;
        int rows = 0;
        foreach (var batch in QueryResources.Execute(plan, options, default, m => metrics = m))
            using (batch)
            {
                Assert.Equal(0, batch.ColumnCount);
                rows += batch.Length;
            }

        Assert.Equal(35, rows);
        Assert.Equal(0, metrics!.ParquetColumnChunksRead);
        AssertMetrics(metrics, 0, 0, 0, 0);
        Assert.Equal(0d, metrics.ParquetDecoderMilliseconds);
        Assert.Equal(0d, metrics.ParquetReaderWaitMilliseconds);
    }

    [Theory]
    [InlineData(true, 1, true, 35)]
    [InlineData(true, 3, true, 35)]
    [InlineData(false, 3, true, 70)]
    [InlineData(true, 3, false, 70)]
    public void ProjectionReplayCountsOnlyNativePullsIncludingMissingColumnReads(
        bool wideFirst, int readers, bool reuse, int physicalRows)
    {
        Write(35, 13);
        object Side(bool wide) => new { op = "project", input = new { op = "parquet", name = "t" }, columns = new[]
        {
            new { name = "id", expr = new { col = "id" } },
            new { name = "value", expr = new { col = wide ? "extra" : "value" } },
            new { name = "extra", expr = new { col = "value" } }
        } };
        var node = JsonSerializer.SerializeToElement(new { op = "union", left = Side(wideFirst), right = Side(!wideFirst) });
        var options = new EngineOptions(BatchSize: 5, MaxStateRows: 1000)
            { ParquetParallelism = readers, ProfileOperators = true, ReuseParquetPages = reuse };
        QueryMetrics? metrics = null;
        var actual = Drain(QueryEngine.Bind(node, Sources(), options, m => metrics = m).Read(default));
        IEnumerable<(int, long?, long?)> SideRows(bool wide) => Enumerable.Range(0, 35)
            .Select(i => (i, wide ? Extra(i) : Value(i), Value(i)));

        Assert.Equal(SideRows(wideFirst).Concat(SideRows(!wideFirst)), actual.Rows);
        Assert.Equal(reuse ? 35 : 0, metrics!.ParquetPageReuseRows);
        Assert.Equal(reuse && wideFirst ? 3 : 0, metrics.ParquetPageReuseGroups);
        Assert.Equal(reuse ? 9 : 15, metrics.ParquetColumnChunksRead);
        // Cached columns require no native pull. A narrow-first replay still
        // decodes the missing column for all rows, though it avoids shared chunks.
        int passes = physicalRows / 35;
        AssertMetrics(metrics, 11 * passes, 8 * passes, physicalRows, 5);
    }

    private Dictionary<string, string> Sources() => new() { ["t"] = path };

    private static void AssertMetrics(QueryMetrics metrics, long calls, long batches, long rows, int maxRows)
    {
        Assert.Equal(calls, metrics.ParquetDecoderCalls);
        Assert.Equal(batches, metrics.ParquetDecoderBatches);
        Assert.Equal(rows, metrics.ParquetDecoderRows);
        Assert.Equal(maxRows, metrics.MaxParquetDecoderBatchRows);
        Assert.True(double.IsFinite(metrics.ParquetDecoderMilliseconds));
        Assert.True(double.IsFinite(metrics.ParquetReaderWaitMilliseconds));
        Assert.InRange(metrics.ParquetDecoderMilliseconds, 0d, double.MaxValue);
        Assert.InRange(metrics.ParquetReaderWaitMilliseconds, 0d, double.MaxValue);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(0, metrics.CurrentParquetQueuedBatches);
        Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
        if (calls == 0) Assert.Equal(0d, metrics.ParquetDecoderMilliseconds);
    }

    private static (List<(int, long?, long?)> Rows, List<int> Batches) Drain(IEnumerable<RecordBatch> stream)
    {
        var rows = new List<(int, long?, long?)>();
        var sizes = new List<int>();
        foreach (var batch in stream)
            using (batch)
            {
                sizes.Add(batch.Length);
                var ids = Assert.IsType<Int32Array>(batch.Column(0));
                var values = Assert.IsType<Int64Array>(batch.Column(1));
                var extras = Assert.IsType<Int64Array>(batch.Column(2));
                for (int i = 0; i < batch.Length; i++)
                    rows.Add((ids.GetValue(i)!.Value, values.GetValue(i), extras.GetValue(i)));
            }
        return (rows, sizes);
    }

    private static long? Value(int row) => row % 7 == 0 ? null : row * 10L;
    private static long? Extra(int row) => 1000L + row;
    private static IEnumerable<(int, long?, long?)> Expected(int rows) =>
        Enumerable.Range(0, rows).Select(i => (i, Value(i), Extra(i)));

    private void Write(int rows, int groupRows)
    {
        var values = new Int64Array.Builder();
        var extras = new Int64Array.Builder();
        for (int i = 0; i < rows; i++)
        {
            if (Value(i) is { } value) values.Append(value);
            else values.AppendNull();
            extras.Append(Extra(i)!.Value);
        }
        using var writer = new FileWriter(path, Schema);
        using var batch = new RecordBatch(Schema, [
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, rows)).Build(), values.Build(), extras.Build()], rows);
        writer.WriteRecordBatch(batch, groupRows);
    }

    public void Dispose() => File.Delete(path);
}
