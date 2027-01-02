using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed class FilteredParquetQueueTests
{
    private const int BatchSize = 4096;
    private static readonly Schema Schema = new([
        new Field("id", Int32Type.Default, false), new Field("label", StringType.Default, true)], null);

    private static readonly Schema Wide = new([
        new Field("id", Int32Type.Default, false),
        new Field("a", Int64Type.Default, true),
        new Field("b", Int64Type.Default, false),
        new Field("c", Int64Type.Default, false)], null);

    [Fact]
    public void SingleReaderEstimateBoundsBothBatchAndTotalWidth()
    {
        const int batch = 8192, rows = (64 << 20) / 32;
        Assert.True(ParquetScan.PreferSingleReader(Wide, batch, rows));
        Assert.False(ParquetScan.PreferSingleReader(Wide, batch, rows + 1));
        Assert.False(ParquetScan.PreferSingleReader(Wide, batch, long.MaxValue));
        Assert.False(ParquetScan.PreferSingleReader(Wide, batch - 1, rows));
        Assert.False(ParquetScan.PreferSingleReader(Wide, batch, 0));
        Assert.False(ParquetScan.PreferSingleReader(Schema, batch, 32));
        Assert.False(ParquetScan.PreferSingleReader(new Schema([], null), batch, 32));
    }

    [Theory]
    [InlineData(true, false, 3)]
    [InlineData(true, true, 3)]
    [InlineData(false, false, 3)]
    [InlineData(true, false, 8)]
    [InlineData(true, true, 8)]
    [InlineData(false, false, 8)]
    [InlineData(true, false, 8, 26, 3)]
    [InlineData(true, true, 8, 17, 2)]
    [InlineData(true, false, 8, 15, 1)]
    public void WideScansPreservePruningOrderAndOwnership(bool filtered, bool cancel, int groups,
        int memoryMiB = 64, int readers = 4)
    {
        const int size = 8192, rows = size + 3;
        string path = Path.GetTempFileName();
        try
        {
            using (var writer = new FileWriter(path, Wide))
            {
                for (int group = 0; group < groups; group++)
                {
                    var ids = Enumerable.Range(group * rows, rows);
                    Int64Array Values() => new Int64Array.Builder().AppendRange(ids.Select(i => (long)i)).Build();
                    using var batch = new RecordBatch(Wide, [
                        new Int32Array.Builder().AppendRange(ids).Build(),
                        new Int64Array.Builder().AppendNull().AppendRange(ids.Skip(1).Select(i => (long)i)).Build(),
                        Values(), Values()], rows);
                    writer.WriteRecordBatch(batch, rows);
                }
            }
            var filter = JsonSerializer.SerializeToElement(new { op = "ge", left = new { col = "id" }, right = new { lit = rows } });
            var source = ParquetScan.Bind(path, null, filtered ? filter : null, size, parallelism: 4);
            var options = new EngineOptions(size, MaxMemoryBytes: memoryMiB << 20)
                { ParquetParallelism = 4, ProfileOperators = true };
            QueryMetrics? metrics = null;
            using var stop = new CancellationTokenSource();
            using var reader = QueryResources.Execute(source, options, stop.Token, m => metrics = m).GetEnumerator();
            Assert.True(reader.MoveNext());
            using var first = reader.Current;
            int start = filtered ? rows : 0;
            if (cancel)
            {
                stop.Cancel();
                Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
            }
            else
            {
                int next = start + first.Length;
                while (reader.MoveNext())
                {
                    using var batch = reader.Current;
                    Assert.InRange(batch.Length, 1, size);
                    Assert.Equal(Enumerable.Range(next, batch.Length), ((Int32Array)batch.Column(0)).Values.ToArray());
                    next += batch.Length;
                }
                Assert.Equal(groups * rows, next);
            }
            reader.Dispose();
            Assert.Equal(Enumerable.Range(start, first.Length), ((Int32Array)first.Column(0)).Values.ToArray());
            Assert.True(first.Column(1).IsNull(0));
            int expected = groups == 8 ? readers : filtered ? 1 : 3;
            Assert.Equal(expected, metrics!.MaxParquetReadersPerScan);
            Assert.Equal(filtered ? 1 : 0, metrics.ParquetRowGroupsSkipped);
            if (expected == 1) Assert.Equal(0, metrics.ParquetQueuedBatches);
            else Assert.InRange(metrics.PeakParquetQueuedBatches, 1, 2 * expected);
            Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public void WideReadAheadRequiresTwoGroupsPerReaderAndOneBatchOfHeadroom()
    {
        const int batch = 8192;
        const long budget = batch * 32L * 4 * 32;
        Assert.Equal((4, batch * 32), ParquetScan.WideReaders(Wide, batch, 4, 8, budget));
        Assert.Equal((3, (int)((budget - 1) / 32 / 3)), ParquetScan.WideReaders(Wide, batch, 4, 8, budget - 1));
        Assert.Equal((2, batch * 32), ParquetScan.WideReaders(Wide, batch, 4, 8, budget / 2));
        Assert.Equal((1, 0), ParquetScan.WideReaders(Wide, batch, 4, 8, budget / 2 - 1));
        Assert.Equal((1, 0), ParquetScan.WideReaders(Wide, batch, 4, 7, budget));
        Assert.Equal((1, 0), ParquetScan.WideReaders(Wide, batch, 1, 8, budget));
        Assert.Equal((1, 0), ParquetScan.WideReaders(Wide, batch - 1, 4, 8, budget));
        Assert.Equal((1, 0), ParquetScan.WideReaders(Schema, batch, 4, 8, budget));
        Assert.Equal((4, 1 << 20), ParquetScan.WideReaders(Wide, batch, 4, 8, long.MaxValue));
    }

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
