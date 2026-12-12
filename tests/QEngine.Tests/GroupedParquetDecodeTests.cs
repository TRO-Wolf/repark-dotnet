using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class GroupedParquetDecodeTests
{
    private static readonly Schema Schema = new([
        new Field("k", Int32Type.Default, false), new Field("v", Int64Type.Default, true)], null);

    [Fact]
    public void LargerNativeReadsRequireNarrowFixedWidthInputAndHeadroom()
    {
        const int batch = 8192;
        const long budget = 256L << 20;
        const long required = (5 + 9) * 65536L * (4 + 1) * 32;
        Assert.Equal(65536, ParquetParallelScan.GroupDecodeSize(Schema, batch, 4, required));
        Assert.Equal(batch, ParquetParallelScan.GroupDecodeSize(Schema, batch, 4, required - 1));
        Assert.Equal(batch, ParquetParallelScan.GroupDecodeSize(Schema, batch, 1, budget));
        Assert.Equal(4095, ParquetParallelScan.GroupDecodeSize(Schema, 4095, 4, budget));
        Assert.Equal(32768, ParquetParallelScan.GroupDecodeSize(Schema, 4096, 4, budget));
        Assert.Equal(int.MaxValue, ParquetParallelScan.GroupDecodeSize(Schema, int.MaxValue, 4, budget));
        var text = new Schema([new Field("s", StringType.Default, false)], null);
        Assert.Equal(batch, ParquetParallelScan.GroupDecodeSize(text, batch, 4, budget));
    }

    [Theory]
    [InlineData(true, false, 256, 8192)]
    [InlineData(false, false, 256, 8192)]
    [InlineData(true, true, 256, 65536)]
    [InlineData(false, true, 256, 65536)]
    [InlineData(false, true, 4, 8192)]
    public void RetainedBatchesSurviveReaderCancellationAndEarlyDisposal(bool cancel, bool native, int mib, int size)
    {
        string path = Path.GetTempFileName();
        try
        {
            const int n = 196609;
            var rows = Enumerable.Range(0, n);
            using (var writer = new FileWriter(path, Schema))
            using (var batch = new RecordBatch(Schema, [
                new Int32Array.Builder().AppendRange(rows).Build(),
                new Int64Array.Builder().AppendRange(rows.Select(i => (long)i)).Build()], n))
                writer.WriteRecordBatch(batch, 65536);
            var plan = ParquetScan.Bind(path, null, null, 8192, parallelism: 2, grouped: true);
            Assert.Null(ParquetScan.Bind(path, null, null, 8192, parallelism: 2).ReadGrouped);
            Assert.Null(ParquetScan.Bind(path, null, null, 8192, grouped: true).ReadGrouped);
            Assert.NotNull(plan.ReadGrouped);
            if (native) plan = plan with { Read = plan.ReadGrouped };
            using var stop = new CancellationTokenSource();
            QueryMetrics? metrics = null;
            var stream = QueryResources.Execute(plan, new EngineOptions(MaxMemoryBytes: (long)mib << 20),
                stop.Token, m => metrics = m);
            using var reader = stream.GetEnumerator();
            Assert.True(reader.MoveNext());
            using var first = reader.Current;
            Assert.True(reader.MoveNext());
            using var next = reader.Current;
            Assert.Equal(size, first.Length);
            Assert.Equal(size, next.Length);
            Assert.Equal(native ? 0 : size, next.Column(0).Offset);
            if (cancel)
            {
                stop.Cancel();
                Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
            }
            reader.Dispose();
            Assert.Equal(2, metrics!.MaxParquetReadersPerScan);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
            Assert.Equal(size - 1, ((Int32Array)first.Column(0)).GetValue(size - 1));
            Assert.Equal(size, ((Int64Array)next.Column(1)).GetValue(0));
        }
        finally { File.Delete(path); }
    }

    [Theory]
    [InlineData("ge", 5, 4)]
    [InlineData("gt", 4, 4)]
    [InlineData("le", 5, 6)]
    [InlineData("lt", 6, 6)]
    [InlineData("eq", 5, 6)]
    [InlineData("ne", 6, 6)]
    public void WholeBatchProofChecksSlicedValuesTailsAndNulls(string op, int literal, int miss)
    {
        var ks = new Int32Array.Builder();
        var vs = new Int64Array.Builder();
        ks.Append(miss);
        vs.AppendNull();
        for (int i = 0; i < 8193; i++) { ks.Append(5); vs.Append(5); }
        ks.Append(miss);
        vs.AppendNull();
        using var owner = new BatchOwner(new RecordBatch(Schema, [ks.Build(), vs.Build()], 8195));
        using var all = owner.Slice(1, 8193);
        using var tail = owner.Slice(1, 8194);
        using var stop = new CancellationTokenSource();
        stop.Cancel();
        foreach (var col in new[] { "k", "v" })
        {
            var node = JsonSerializer.SerializeToElement(new { op, left = new { col }, right = new { lit = literal } });
            var proof = FilterKernel.BindAllMatch(node, Schema)!;
            Assert.True(proof(all, default));
            Assert.False(proof(tail, default));
            Assert.Throws<OperationCanceledException>(() => proof(all, stop.Token));
        }
    }

    [Fact]
    public void StrictBoundsAtIntegerLimitsNeverWrap()
    {
        foreach (var (col, min, max) in new[] { ("k", (long)int.MinValue, (long)int.MaxValue), ("v", long.MinValue, long.MaxValue) })
        {
            Assert.Null(FilterKernel.BindAllMatch(JsonSerializer.SerializeToElement(
                new { op = "lt", left = new { col }, right = new { lit = min } }), Schema));
            Assert.Null(FilterKernel.BindAllMatch(JsonSerializer.SerializeToElement(
                new { op = "lt", left = new { lit = max }, right = new { col } }), Schema));
        }
    }
}
