using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class FilteredParquetQueueTests
{
    private const int BatchSize = 4096;
    private static readonly Schema Schema = new([
        new Field("id", Int32Type.Default, false), new Field("label", StringType.Default, true)], null);

    [Fact]
    public void ExtraSlotsAreBoundedAcrossReaders()
    {
        const long minimum = 128L << 20;
        Assert.Equal(0, ParquetParallelScan.FilterSlotBytes(Schema, BatchSize, 4, minimum - 1));
        Assert.Equal((1 << 20) / 3, ParquetParallelScan.FilterSlotBytes(Schema, BatchSize, 4, minimum));
        Assert.Equal((2 << 20) / 3, ParquetParallelScan.FilterSlotBytes(Schema, 16384, 4, long.MaxValue));
        Assert.Equal(0, ParquetParallelScan.FilterSlotBytes(Schema, BatchSize, 8, minimum));
        Assert.Equal(0, ParquetParallelScan.FilterSlotBytes(Schema, BatchSize, 1, minimum));
        Assert.Equal(0, ParquetParallelScan.FilterSlotBytes(Schema, BatchSize - 1, 4, minimum));
        Assert.Equal(0, ParquetParallelScan.FilterSlotBytes(Schema, 16385, 4, minimum));
        var nested = new Schema([new Field("items", new ListType(Int32Type.Default), true)], null);
        Assert.Equal(0, ParquetParallelScan.FilterSlotBytes(nested, BatchSize, 4, minimum));
    }

    [Fact]
    public void SlotCountsValidityOffsetsAndUtf8Bytes()
    {
        using var batch = new RecordBatch(Schema, [
            new Int32Array.Builder().AppendRange([1, 2, 3]).Build(),
            new StringArray.Builder().Append("a").AppendNull().Append("東京").Build()], 3);
        int size = batch.Arrays.Sum(a => a.Data.Buffers.Sum(b => b.Length));
        Assert.True(ParquetParallelScan.FitsSlot(batch, size));
        Assert.False(ParquetParallelScan.FitsSlot(batch, size - 1));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void AbandoningQueuedGroupsReleasesReadersAndPreservesBorrowedOutput(bool wide, bool cancel)
    {
        string path = Path.GetTempFileName();
        try
        {
            const int rows = BatchSize * 5;
            string label = new('x', wide ? 200 : 4);
            using (var writer = new FileWriter(path, Schema))
            {
                for (int group = 0; group < 5; group++)
                {
                    using var batch = new RecordBatch(Schema, [
                        new Int32Array.Builder().AppendRange(Enumerable.Range(group * rows, rows)).Build(),
                        new StringArray.Builder().AppendRange(Enumerable.Repeat(label, rows)).Build()], rows);
                    writer.WriteRecordBatch(batch, rows);
                }
            }
            var filter = JsonSerializer.SerializeToElement(new { op = "ge", left = new { col = "id" }, right = new { lit = rows } });
            var source = ParquetScan.Bind(path, null, filter, BatchSize, parallelism: 4);
            var options = new EngineOptions(BatchSize) { ParquetParallelism = 4, ProfileOperators = true };
            QueryMetrics? metrics = null;
            using var stop = new CancellationTokenSource();
            using var reader = QueryResources.Execute(source, options, stop.Token, m => metrics = m).GetEnumerator();
            Assert.True(reader.MoveNext());
            using var first = reader.Current;
            if (cancel)
            {
                stop.Cancel();
                Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
            }
            reader.Dispose();
            Assert.Equal(label, ((StringArray)first.Column(1)).GetString(0));
            Assert.Equal(rows, ((Int32Array)first.Column(0)).GetValue(0));
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
            Assert.True(metrics.ParquetQueuedBatches > 0);
            Assert.True(metrics.PeakParquetQueuedBytes > 0);
            Assert.InRange(metrics.PeakParquetQueuedBatches, 1, 16);
            Assert.Equal(0, metrics.CurrentParquetQueuedBatches);
            Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
            Assert.Equal(0, metrics.ParquetSlicedParents);

            int expected = rows;
            foreach (var batch in QueryResources.Execute(source, options, default, m => metrics = m))
                using (batch)
                {
                    Assert.Equal(BatchSize, batch.Length);
                    Assert.Equal(expected, ((Int32Array)batch.Column(0)).GetValue(0));
                    expected += batch.Length;
                }
            Assert.Equal(rows * 5, expected);
            Assert.Equal(4, metrics.ParquetRowGroupsRead);
            Assert.Equal(1, metrics.ParquetRowGroupsSkipped);
            Assert.Equal(8, metrics.ParquetColumnChunksRead);
            Assert.Equal(4, metrics.MaxParquetReadersPerScan);
            Assert.Equal(metrics.ParquetDecoderBatches, metrics.ParquetQueuedBatches);
            Assert.Equal(0, metrics.CurrentParquetQueuedBatches);
            Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
        }
        finally { File.Delete(path); }
    }
}
