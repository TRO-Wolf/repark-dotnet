using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetInputBufferTests : IDisposable
{
    private const int BatchRows = 8192, DecodeRows = 32768, GroupRows = 32769, Rows = 4 * GroupRows + 11;
    private const int Readers = 4;
    private static readonly Decimal128Type QuantityType = new(38, 2);
    private static readonly Schema Schema = new([
        new Field("id", Int32Type.Default, false), new Field("quantity", QuantityType, true)], null);
    private readonly string path = Path.GetTempFileName();

    [Fact]
    public void OnlyEnlargedLocalParallelInputsEnableNativeReadAheadBuffering()
    {
        using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read);
        using var baseline = new ParquetParallelScan(handle, BatchRows, Readers, DecodeRows);
        using var enlarged = new ParquetParallelScan(handle, BatchRows, Readers, DecodeRows, bufferInput: true);
        using var ordinary = new ParquetParallelScan(handle, BatchRows, Readers, BatchRows, bufferInput: true);
        using var serial = new ParquetParallelScan(handle, BatchRows, 1, DecodeRows, bufferInput: true);
        using var factory = new ParquetParallelScan(() => File.OpenRead(path), BatchRows, Readers, DecodeRows);
        using var snapshot = new WorkerParquetPages.Scan(new WorkerParquetPages(), [], BatchRows);
        using var captured = new ParquetParallelScan(handle, BatchRows, Readers, DecodeRows, snapshot, bufferInput: true);

        Assert.Equal(ParquetParallelScan.InputBufferSize, enlarged.InputBufferBytes);
        Assert.Equal(0, baseline.InputBufferBytes);
        Assert.Equal(0, ordinary.InputBufferBytes);
        Assert.Equal(0, serial.InputBufferBytes);
        Assert.Equal(0, factory.InputBufferBytes);
        Assert.Equal(0, captured.InputBufferBytes);
    }

    [Fact]
    public void BufferedManagedInputReadsPagesInsteadOfWholeChunksAndKeepsPhysicalPulls()
    {
        Write();
        var control = Drain(buffered: false);
        var buffered = Drain(buffered: true);

        Assert.Equal(control.Values, buffered.Values);
        Assert.Equal(Expected(), buffered.Values);
        Assert.Equal(control.Lengths, buffered.Lengths);
        Assert.All(buffered.Lengths, rows => Assert.InRange(rows, 1, BatchRows));
        Assert.Equal(control.Metrics.ParquetDecoderCalls, buffered.Metrics.ParquetDecoderCalls);
        Assert.Equal(0, control.Metrics.MaxParquetInputBufferBytes);
        Assert.Equal(ParquetParallelScan.InputBufferSize, buffered.Metrics.MaxParquetInputBufferBytes);
        Assert.Equal(control.Metrics.ParquetDecoderBatches, buffered.Metrics.ParquetDecoderBatches);
        Assert.Equal(Rows, buffered.Metrics.ParquetDecoderRows);
        Assert.Equal(DecodeRows, buffered.Metrics.MaxParquetDecoderBatchRows);
        Assert.Contains(control.Streams, stream => stream.MaxRead > ParquetParallelScan.InputBufferSize);
        // This fixture deliberately uses small, uncompressed data pages. Larger
        // pages can exceed the native read-ahead buffer and are not a hard bound.
        Assert.All(buffered.Streams, stream =>
            Assert.InRange(stream.MaxRead, 1, ParquetParallelScan.InputBufferSize));
        Assert.All(control.Streams.Concat(buffered.Streams), stream => Assert.True(stream.Disposed));
        // Factory streams keep their own input policy and are outside local
        // input attribution, even when their physical batches are enlarged.
        Assert.Equal(0, control.Metrics.ParquetInputProfiledReaders);
        Assert.Equal(0, buffered.Metrics.ParquetInputReadCalls);
        Assert.Equal(0, buffered.Metrics.ParquetInputReadBytes);
        Assert.Equal(0, buffered.Metrics.MaxParquetInputReadRequestBytes);
        Assert.Equal(0, buffered.Metrics.MaxParquetInputReadBytes);
    }

    [Fact]
    public void ProfiledLocalInputsReportActualReadSizesWithBothBufferSettings()
    {
        Write();
        var control = Drain(buffered: false, local: true);
        var buffered = Drain(buffered: true, local: true);

        Assert.Equal(Expected(), buffered.Values);
        Assert.Equal(control.Values, buffered.Values);
        Assert.Equal(control.Lengths, buffered.Lengths);
        foreach (var metrics in new[] { control.Metrics, buffered.Metrics })
        {
            Assert.Equal(Readers, metrics.ParquetInputProfiledReaders);
            Assert.True(metrics.ParquetInputReadCalls >= Readers);
            Assert.True(metrics.ParquetInputReadBytes >= metrics.MaxParquetInputReadBytes);
            Assert.True(metrics.MaxParquetInputReadRequestBytes >= metrics.MaxParquetInputReadBytes);
        }
        Assert.True(control.Metrics.MaxParquetInputReadRequestBytes > ParquetParallelScan.InputBufferSize);
        Assert.True(control.Metrics.MaxParquetInputReadBytes > ParquetParallelScan.InputBufferSize);
        Assert.InRange(buffered.Metrics.MaxParquetInputReadRequestBytes, 1, ParquetParallelScan.InputBufferSize);
        Assert.InRange(buffered.Metrics.MaxParquetInputReadBytes, 1, ParquetParallelScan.InputBufferSize);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void BufferedInputDisposalAndCancellationKeepBorrowedSlicesValid(bool cancelRead)
    {
        Write();
        var streams = new List<RecordingStream>();
        var options = Options();
        QueryMetrics? metrics = null;
        using var cancel = new CancellationTokenSource();
        using var reader = QueryResources.Execute(Bind(buffered: true, streams), options, cancel.Token,
            value => metrics = value).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var retained = reader.Current;
        Assert.Equal(BatchRows, retained.Length);
        Assert.Equal(DecodeRows, Assert.IsAssignableFrom<ISourceView>(retained).Source!.Length);
        if (cancelRead)
        {
            cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        reader.Dispose();

        Assert.Equal(Expected().Take(BatchRows), Values(retained));
        Assert.All(streams, stream => Assert.True(stream.Disposed));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Fact]
    public void ReaderConstructionFailureClosesTheManagedInput()
    {
        File.WriteAllBytes(path, [1, 2, 3, 4]);
        var streams = new List<RecordingStream>();
        using var reader = QueryResources.Execute(Bind(buffered: true, streams), Options(), default, null).GetEnumerator();

        Assert.ThrowsAny<Exception>(() => reader.MoveNext());
        Assert.NotEmpty(streams);
        Assert.All(streams, stream => Assert.True(stream.Disposed));
    }

    [Fact]
    public void DecoderFailureDrainsQueuedBatchesAndKeepsTheReturnedSliceValid()
    {
        Write();
        var streams = new List<RecordingStream>();
        QueryMetrics? metrics = null;
        using var reader = QueryResources.Execute(Bind(buffered: true, streams, invalidGroup: true), Options(),
            default, value => metrics = value).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var retained = reader.Current;
        Assert.Throws<InvalidDataException>(() =>
        {
            while (reader.MoveNext()) reader.Current.Dispose();
        });
        reader.Dispose();

        Assert.Equal(Expected().Take(BatchRows), Values(retained));
        Assert.All(streams, stream => Assert.True(stream.Disposed));
        Assert.True(metrics!.ParquetQueuedBatches > 0);
        Assert.True(metrics.PeakParquetQueuedBytes > 0);
        Assert.Equal(0, metrics.CurrentParquetQueuedBatches);
        Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
        Assert.True(metrics.CurrentParquetSlicedParentBytes > 0);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    private Relation Bind(bool buffered, List<RecordingStream> streams, bool local = false, bool invalidGroup = false)
    {
        return new(Schema, ReadScan);

        IEnumerable<RecordBatch> ReadScan(CancellationToken token)
        {
            using var handle = local ? File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read) : null;
            using var readers = local
                ? new ParquetParallelScan(handle!, BatchRows, Readers, DecodeRows, bufferInput: buffered)
                : new ParquetParallelScan(() =>
                {
                    var stream = new RecordingStream(File.OpenRead(path));
                    streams.Add(stream);
                    return stream;
                }, BatchRows, Readers, DecodeRows, bufferInput: buffered);
            using var groups = Enumerable.Range(0, 5)
                .Select(index => new ParquetGroup(index, invalidGroup && index == 1 ? 1 : index == 4 ? 11 : GroupRows))
                .GetEnumerator();
            foreach (var batch in readers.Read(groups, [0, 1], 5, coalesce: false, QueryResources.Current, token))
                yield return batch;
        }
    }

    private (List<(int, Int128?)> Values, List<int> Lengths, QueryMetrics Metrics, List<RecordingStream> Streams)
        Drain(bool buffered, bool local = false)
    {
        var streams = new List<RecordingStream>();
        var values = new List<(int, Int128?)>();
        var lengths = new List<int>();
        QueryMetrics? metrics = null;
        foreach (var batch in QueryResources.Execute(Bind(buffered, streams, local), Options(), default,
            value => metrics = value))
            using (batch)
            {
                lengths.Add(batch.Length);
                values.AddRange(Values(batch));
            }
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        return (values, lengths, metrics, streams);
    }

    private static EngineOptions Options() => new(BatchSize: BatchRows)
    {
        ParquetParallelism = Readers, ProfileOperators = true
    };

    private static IEnumerable<(int, Int128?)> Values(RecordBatch batch)
    {
        for (int row = 0; row < batch.Length; row++)
            yield return (((Int32Array)batch.Column(0)).GetValue(row)!.Value,
                DecimalMath.Read((Decimal128Array)batch.Column(1), row));
    }

    private static IEnumerable<(int, Int128?)> Expected() =>
        Enumerable.Range(0, Rows).Select(row => (row, Quantity(row)));

    private static Int128? Quantity(int row) => row % 7 == 0 ? null : ((Int128)1 << 80) + row;

    private void Write()
    {
        using var builder = new WriterPropertiesBuilder();
        using var properties = builder.DisableDictionary().Compression(Compression.Uncompressed).DataPagesize(4096).Build();
        using var writer = new FileWriter(path, Schema, properties);
        var quantities = new Decimal128Array.Builder(QuantityType);
        for (int row = 0; row < Rows; row++)
        {
            if (Quantity(row) is { } quantity) DecimalMath.Append(quantities, quantity);
            else quantities.AppendNull();
        }
        using var batch = new RecordBatch(Schema, [
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, Rows)).Build(), quantities.Build()], Rows);
        writer.WriteRecordBatch(batch, GroupRows);
    }

    private sealed class RecordingStream(Stream source) : Stream
    {
        internal int MaxRead { get; private set; }
        internal bool Disposed { get; private set; }
        public override bool CanRead => source.CanRead;
        public override bool CanSeek => source.CanSeek;
        public override bool CanWrite => false;
        public override long Length => source.Length;
        public override long Position { get => source.Position; set => source.Position = value; }
        public override int Read(byte[] buffer, int offset, int count)
        {
            MaxRead = Math.Max(MaxRead, count);
            return source.Read(buffer, offset, count);
        }
        public override int Read(Span<byte> buffer)
        {
            MaxRead = Math.Max(MaxRead, buffer.Length);
            return source.Read(buffer);
        }
        public override long Seek(long offset, SeekOrigin origin) => source.Seek(offset, origin);
        public override void Flush() { }
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        protected override void Dispose(bool disposing)
        {
            if (disposing && !Disposed) { Disposed = true; source.Dispose(); }
            base.Dispose(disposing);
        }
    }

    public void Dispose() => File.Delete(path);
}
