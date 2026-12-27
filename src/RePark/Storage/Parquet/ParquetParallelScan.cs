using System.Threading.Channels;
using Apache.Arrow;
using Apache.Arrow.Types;
using Microsoft.Win32.SafeHandles;
using ParquetSharp;
using ParquetSharp.Arrow;

namespace RePark;

// Each reader has its own seek position but reads from the same opened file.
// A rename/replacement of the path during a query cannot mix two file versions.
internal sealed class ParquetInput(SafeFileHandle handle) : Stream
{
    private long position;

    public override bool CanRead => true;
    public override bool CanSeek => true;
    public override bool CanWrite => false;
    public override long Length => RandomAccess.GetLength(handle);
    public override long Position
    {
        get => position;
        set => position = value >= 0 ? value : throw new ArgumentOutOfRangeException(nameof(value));
    }

    public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

    public override int Read(Span<byte> buffer)
    {
        int count = RandomAccess.Read(handle, buffer, position);
        position = checked(position + count);
        return count;
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        Position = checked(offset + (origin switch
        {
            SeekOrigin.Begin => 0,
            SeekOrigin.Current => position,
            SeekOrigin.End => Length,
            _ => throw new ArgumentOutOfRangeException(nameof(origin))
        }));
        return Position;
    }

    public override void Flush() { }
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
}

// A scan can cover several consecutive, separately reduced key ranges. Reuse
// independent reader positions on the same pinned handle across those ranges.
// Each Read joins its workers before the next range can acquire the readers.
internal sealed class ParquetParallelScan : IDisposable
{
    private readonly SafeFileHandle? handle;
    private readonly Func<Stream>? streamFactory;
    private readonly int batchSize, parallelism;
    private readonly List<FileReader> readers;
    private readonly WorkerParquetPages.Scan? snapshot;
    private readonly ArrowReaderProperties options;
    private readonly ReaderProperties? inputOptions;
    private List<ParquetInputProfile>? inputProfiles;

    // Bound compressed input read-ahead independently of the projected Arrow
    // payload. Native pages, dictionaries and output buffers remain separate;
    // a page larger than this buffer can still require a larger native read.
    internal const int InputBufferSize = 64 << 10;
    internal long InputBufferBytes => inputOptions is null ? 0 : InputBufferSize;

    internal ParquetParallelScan(SafeFileHandle handle, int batchSize, int parallelism, int? decodeSize = null,
        WorkerParquetPages.Scan? snapshot = null, bool bufferInput = false)
    {
        this.handle = handle;
        this.snapshot = snapshot;
        this.batchSize = batchSize;
        this.parallelism = parallelism;
        readers = new(parallelism);
        options = ArrowReaderProperties.GetDefault();
        options.BatchSize = decodeSize ?? batchSize;
        options.PreBuffer = false;
        options.UseThreads = false;
        try { inputOptions = InputProperties(batchSize, parallelism, decodeSize, bufferInput && snapshot is null); }
        catch { options.Dispose(); throw; }
    }

    internal ParquetParallelScan(Func<Stream> streamFactory, int batchSize, int parallelism, int? decodeSize = null,
        bool bufferInput = false)
    {
        this.streamFactory = streamFactory;
        this.batchSize = batchSize;
        this.parallelism = parallelism;
        readers = new(parallelism);
        options = ArrowReaderProperties.GetDefault();
        options.BatchSize = decodeSize ?? batchSize;
        options.PreBuffer = false;
        options.UseThreads = false;
        try { inputOptions = InputProperties(batchSize, parallelism, decodeSize, bufferInput); }
        catch { options.Dispose(); throw; }
    }

    private static ReaderProperties? InputProperties(int batchSize, int parallelism, int? decodeSize, bool enabled)
    {
        // Ordinary/serial pulls and an already captured worker image keep the
        // existing path. Remote stream factories also keep their own buffering.
        if (!enabled || parallelism < 2 || decodeSize is null || decodeSize <= batchSize) return null;
        return BufferedProperties(ReaderProperties.GetDefaultReaderProperties());
    }

    internal static ReaderProperties BufferedProperties(ReaderProperties properties)
    {
        try
        {
            properties.BufferSize = InputBufferSize;
            properties.EnableBufferedStream();
            return properties;
        }
        catch
        {
            properties.Dispose();
            throw;
        }
    }

    // Scan buffers are separate from retained operator state. Allow at most
    // eight logical batches per native read and 2 MiB of projected payload.
    // Size the queued readers and the active batch against available headroom.
    internal static int GroupDecodeSize(Schema schema, int batchSize, int parallelism, long available)
    {
        if (parallelism < 2 || batchSize is < 4096 or >= 65536 || schema.FieldsList.Count is 0 or > 3)
            return batchSize;
        int width = 0;
        foreach (var field in schema.FieldsList)
        {
            // Include one byte per value as a conservative validity allowance.
            if (field.DataType is Int64Type) width += 9;
            else if (field.DataType is Int32Type) width += 5;
            else return batchSize;
        }
        int rows = Math.Min(65536, batchSize * 8);
        long bytes = (long)rows * width;
        return bytes <= (2L << 20) && bytes * (parallelism + 1) <= available / 32 ? rows : batchSize;
    }

    // Pinned exhaustive scans can amortize native pulls over several logical
    // batches. Include Arrow's full decimal width, not the Parquet physical
    // encoding width. The driver and one queued batch per reader must together
    // fit within 1/32 of current headroom; variable-width inputs stay ordinary.
    internal static int PinnedDecodeSize(Schema schema, int batchSize, int parallelism, long available)
    {
        if (parallelism < 2 || batchSize is < 4096 or > 16384 || schema.FieldsList.Count is 0 or > 3)
            return batchSize;
        int width = 0;
        foreach (var field in schema.FieldsList)
        {
            // One byte per value conservatively covers validity and padding.
            width += field.DataType switch
            {
                Int32Type or Date32Type => 5,
                Int64Type => 9,
                Decimal128Type => 17,
                _ => 0
            };
            if (field.DataType is not (Int32Type or Int64Type or Date32Type or Decimal128Type))
                return batchSize;
        }
        int result = batchSize;
        int maximum = Math.Min(65536, batchSize * 8);
        for (int rows = batchSize * 2; rows <= maximum; rows *= 2)
        {
            long bytes = (long)rows * width;
            if (bytes > (2L << 20) || bytes * (parallelism + 1L) > available / 32) break;
            result = rows;
        }
        return result;
    }

    public void Dispose()
    {
        try { foreach (var reader in readers) reader.Dispose(); }
        finally
        {
            try { inputOptions?.Dispose(); }
            finally { options.Dispose(); }
        }
    }

    // Filtered scans cannot combine groups. Let a reader get ahead within
    // its group, using at most 1/32 of scan headroom across all extra slots.
    // As in GroupDecodeSize, this bounds scan payload, not operator state.
    private const int ExtraSlots = 3;

    internal static int FilterSlotBytes(Schema schema, int batchSize, int parallelism, long available)
    {
        if (parallelism < 2 || batchSize is < 4096 or > 16384 || schema.FieldsList.Count is 0 or > 8)
            return 0;
        long bytes = Math.Min(2L << 20, available / 32 / parallelism);
        if (bytes < (1 << 20)) return 0;
        foreach (var field in schema.FieldsList)
            if (field.DataType is not (Int32Type or Int64Type or Date32Type or Decimal128Type or StringType))
                return 0;
        return (int)(bytes / ExtraSlots);
    }

    internal readonly record struct ReadAhead(int Slots, int SlotBytes);

    // Wide fixed-width projections can spend most of a scan waiting for
    // decimal decoding. Admit only complete batches that fit the same budget
    // as filtered scans. A native batch is checked again before publication.
    internal static ReadAhead PlanReadAhead(Schema schema, int batchSize, int parallelism, long available, bool filtered)
    {
        if (filtered && FilterSlotBytes(schema, batchSize, parallelism, available) is > 0 and var bytes)
            return new(ExtraSlots, bytes);
        if (parallelism < 2 || batchSize is < 4096 or > 16384 || schema.FieldsList.Count is < 4 or > 8)
            return default;
        int width = 0;
        bool decimalColumn = false;
        foreach (var field in schema.FieldsList)
        {
            switch (field.DataType)
            {
                case Int32Type or Date32Type: width += 5; break;
                case Int64Type: width += 9; break;
                case Decimal128Type: width += 17; decimalColumn = true; break;
                default: return default;
            }
        }
        if (!decimalColumn) return default;
        int slot = width * batchSize;
        long budget = Math.Min(2L << 20, available / 32 / parallelism);
        return budget < slot ? default : new((int)Math.Min(ExtraSlots, budget / slot), slot);
    }

    internal static bool FitsSlot(RecordBatch batch, int remaining)
    {
        for (int i = 0; i < batch.ColumnCount; i++)
            foreach (var buffer in batch.Column(i).Data.Buffers)
            {
                if (buffer.Length > remaining) return false;
                remaining -= buffer.Length;
            }
        return true;
    }

    // The driver consumes each job completely before yielding from the next.
    // Workers never access thread-local resources.
    internal IEnumerable<RecordBatch> Read(IEnumerator<ParquetGroup> groups, int[] columns,
        int groupCount, bool coalesce, QueryResources resources, CancellationToken token, ReadAhead ahead = default)
    {
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        var pending = new Queue<Job>(parallelism);
        // Coalescing is authorized only for exhaustive consumers. Keep enough
        // runs for the requested reader width, and cap both group and row counts
        // so small groups share native setup without forming unbounded jobs.
        int maxGroups = coalesce ? Math.Min(8, Math.Max(1, groupCount / parallelism)) : 1;
        using var runs = ParquetGroupRun.Plan(groups, maxGroups, Math.Max(65536L, batchSize), token).GetEnumerator();
        bool exhausted = false;
        try
        {
            for (int i = 0; i < parallelism; i++)
            {
                if (!Next()) break;
                if (i == readers.Count)
                {
                    Stream source = streamFactory is not null ? streamFactory() : snapshot?.Open() ?? new ParquetInput(handle!);
                    FileReader opened;
                    try
                    {
                        var properties = inputOptions;
                        if (resources.ParquetDecoder is not null && streamFactory is null && snapshot is null &&
                            parallelism > 1 && options.BatchSize > batchSize)
                        {
                            properties = resources.ProfiledReaderPool.Properties(inputOptions is not null);
                            var input = new ParquetInputProfile(source);
                            (inputProfiles ??= []).Add(input);
                            source = input;
                        }
                        opened = new FileReader(source, properties, options);
                    }
                    catch { source.Dispose(); throw; }
                    try { readers.Add(opened); }
                    catch { opened.Dispose(); throw; }
                    resources.RecordParquetReaders(readers.Count, InputBufferBytes);
                }
                Start(readers[i]);
            }
            while (pending.TryPeek(out var job))
            {
                while (job.WaitToRead(resources.ParquetDecoder, token))
                {
                    token.ThrowIfCancellationRequested();
                    if (!job.TryRead(out var item)) continue;
                    item.Consumed?.TrySetResult();
                    var batch = item.Batch;
                    if (batch.Length <= batchSize) yield return batch;
                    else
                    {
                        // Keep the parent alive for every independently owned slice.
                        using var owner = resources.ParquetParents?.Own(batch) ?? new BatchOwner(batch);
                        for (int row = 0; row < batch.Length; row += batchSize)
                        {
                            token.ThrowIfCancellationRequested();
                            yield return owner.Slice(row, Math.Min(batchSize, batch.Length - row));
                        }
                    }
                }
                job.Finish(resources, columns.Length);
                pending.Dequeue();
                if (Next()) Start(job.Reader);
            }
        }
        finally
        {
            cancel.Cancel();
            // Cancellation also wakes producers waiting for a queue slot. Join
            // every producer before releasing its reader or the shared handle.
            foreach (var job in pending) job.Finish(resources, columns.Length);
            if (resources.ParquetDecoder is { } profile && inputProfiles is not null)
                foreach (var input in inputProfiles) input.Publish(profile);
        }

        bool Next()
        {
            token.ThrowIfCancellationRequested();
            if (exhausted) return false;
            exhausted = !runs.MoveNext();
            return !exhausted;
        }

        void Start(FileReader reader)
        {
            var job = new Job(reader, runs.Current, columns, ahead, resources.ParquetDecoder is not null,
                resources.ParquetQueue, cancel.Token);
            pending.Enqueue(job);
        }
    }

    private sealed class Job
    {
        internal FileReader Reader { get; }
        internal Channel<(RecordBatch Batch, TaskCompletionSource? Consumed)> Batches { get; }
        private readonly Task completion;
        private readonly ParquetGroupRun run;
        private readonly ParquetDecoderProfile? profile;
        private readonly ParquetQueueProfile? queueProfile;

        internal Job(FileReader reader, ParquetGroupRun run, int[] columns, ReadAhead ahead, bool profiling,
            ParquetQueueProfile? queueProfile, CancellationToken token)
        {
            profile = profiling ? new() : null;
            this.queueProfile = queueProfile;
            int capacity = 1 + ahead.Slots;
            Batches = Channel.CreateBounded<(RecordBatch, TaskCompletionSource?)>(
                new BoundedChannelOptions(capacity) { SingleReader = true, SingleWriter = true });
            Reader = reader;
            this.run = run;
            completion = Task.Run(async () =>
            {
                try
                {
                    token.ThrowIfCancellationRequested();
                    using (var source = run.Read(Reader, columns, profile, token).GetEnumerator())
                    {
                        // Wait for a slot before decoding to bound queued memory.
                        while (await Batches.Writer.WaitToWriteAsync(token).ConfigureAwait(false))
                        {
                            token.ThrowIfCancellationRequested();
                            if (!source.MoveNext()) break;
                            var batch = source.Current;
                            // A wide batch may only occupy the original single
                            // slot. Stop decoding until the driver takes it. All
                            // earlier queued batches must fit the extra slots.
                            TaskCompletionSource? consumed = null;
                            try
                            {
                                if (ahead.Slots > 0 && !FitsSlot(batch, ahead.SlotBytes))
                                    consumed = new(TaskCreationOptions.RunContinuationsAsynchronously);
                                bool written = queueProfile is null
                                    ? Batches.Writer.TryWrite((batch, consumed))
                                    : queueProfile.TryWrite(Batches.Writer, batch, consumed);
                                if (!written)
                                    throw new InvalidOperationException("Parquet scan worker could not publish a batch.");
                            }
                            catch
                            {
                                batch.Dispose();
                                throw;
                            }
                            if (consumed is not null) await consumed.Task.WaitAsync(token).ConfigureAwait(false);
                        }
                    }
                    Batches.Writer.TryComplete();
                }
                catch (Exception error) { Batches.Writer.TryComplete(error); }
            });
        }

        internal bool WaitToRead(ParquetDecoderProfile? driver, CancellationToken token)
        {
            var ready = Batches.Reader.WaitToReadAsync(token);
            return driver is null ? ready.AsTask().GetAwaiter().GetResult() : driver.WaitForReader(ready);
        }

        internal bool TryRead(out (RecordBatch Batch, TaskCompletionSource? Consumed) item) => queueProfile is null
            ? Batches.Reader.TryRead(out item) : queueProfile.TryRead(Batches.Reader, out item);

        internal void Finish(QueryResources resources, int columns)
        {
            completion.GetAwaiter().GetResult();
            run.RecordMetrics(resources, columns);
            if (profile is not null) resources.ParquetDecoder!.MergeReads(profile);
            while (TryRead(out var item)) item.Batch.Dispose();
        }
    }
}
