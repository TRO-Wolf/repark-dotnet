using System.Diagnostics;
using Apache.Arrow;
using Apache.Arrow.Ipc;

namespace RePark;

// One writer per instance. Parallel jobs own a local profile until the
// driver joins them, including jobs drained during early disposal.
internal sealed class ParquetDecoderProfile
{
    private long readTicks;
    private long waitTicks;
    internal long Calls { get; private set; }
    internal long Batches { get; private set; }
    internal long Rows { get; private set; }
    internal int MaxBatchRows { get; private set; }
    internal double ReadMilliseconds => readTicks * 1000.0 / Stopwatch.Frequency;
    internal double WaitMilliseconds => waitTicks * 1000.0 / Stopwatch.Frequency;
    internal long InputProfiledReaders { get; private set; }
    internal long InputReadCalls { get; private set; }
    internal long InputReadBytes { get; private set; }
    internal int MaxInputReadRequestBytes { get; private set; }
    internal int MaxInputReadBytes { get; private set; }

    internal void RecordInputReads(int readers, long calls, long bytes, int maxRequestBytes, int maxReadBytes)
    {
        InputProfiledReaders += readers;
        InputReadCalls += calls;
        InputReadBytes += bytes;
        MaxInputReadRequestBytes = Math.Max(MaxInputReadRequestBytes, maxRequestBytes);
        MaxInputReadBytes = Math.Max(MaxInputReadBytes, maxReadBytes);
    }

    internal static RecordBatch? ReadNext(IArrowArrayStream source, ParquetDecoderProfile? profile,
        CancellationToken token)
    {
        if (profile is null) return source.ReadNextRecordBatchAsync(token).GetAwaiter().GetResult();

        long start = Stopwatch.GetTimestamp();
        var batch = source.ReadNextRecordBatchAsync(token).GetAwaiter().GetResult();
        profile.readTicks += Stopwatch.GetTimestamp() - start;
        profile.Calls++;
        if (batch is not null)
        {
            profile.Batches++;
            profile.Rows += batch.Length;
            profile.MaxBatchRows = Math.Max(profile.MaxBatchRows, batch.Length);
        }
        return batch;
    }

    internal long DecimalRows { get; private set; }
    internal long PairRows { get; private set; }

    internal void RecordFixedWidthBatch(long start, int rows, bool decimals, int columns)
    {
        readTicks += Stopwatch.GetTimestamp() - start;
        Calls++;
        if (rows == 0) return;
        if (decimals) DecimalRows += rows;
        else if (columns > 1) PairRows += rows;
        Batches++;
        Rows += rows;
        MaxBatchRows = Math.Max(MaxBatchRows, rows);
    }

    internal bool WaitForReader(ValueTask<bool> ready)
    {
        if (ready.IsCompletedSuccessfully) return ready.Result;
        long start = Stopwatch.GetTimestamp();
        bool available = ready.AsTask().GetAwaiter().GetResult();
        waitTicks += Stopwatch.GetTimestamp() - start;
        return available;
    }

    internal void MergeReads(ParquetDecoderProfile job)
    {
        Calls += job.Calls;
        DecimalRows += job.DecimalRows;
        PairRows += job.PairRows;
        Batches += job.Batches;
        Rows += job.Rows;
        MaxBatchRows = Math.Max(MaxBatchRows, job.MaxBatchRows);
        readTicks += job.readTicks;
    }
}
