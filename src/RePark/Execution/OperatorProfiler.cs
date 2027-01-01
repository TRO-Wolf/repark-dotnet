using System.Diagnostics;
using Apache.Arrow;

namespace RePark;

/// <summary>Wall time and managed allocations on the driving thread. Self excludes nested pulls.</summary>
public sealed record OperatorMetrics(int Id, string Name, int Depth, long Reads, long Batches, long Rows,
    double InclusiveMilliseconds, double SelfMilliseconds, long InclusiveAllocatedBytes, long SelfAllocatedBytes);

/// <summary>One profiler per execution. All iterator calls are synchronous, even with parallel kernels.</summary>
internal sealed class OperatorProfiler
{
    private sealed class Counter(int id, string name, int depth)
    {
        public long Reads, Batches, Rows, Ticks, OwnTicks, Bytes, OwnBytes;
        public OperatorMetrics Snapshot() => new(id, name, depth, Reads, Batches, Rows,
            Ticks * 1000d / Stopwatch.Frequency, OwnTicks * 1000d / Stopwatch.Frequency, Bytes, OwnBytes);
    }

    private readonly WorkerJitSample initialJit = WorkerJitSample.Capture();
    internal WorkerJitMetrics WorkerJit() => WorkerJitSample.Capture().Since(initialJit);

    private readonly WorkerGcSample start = WorkerGcSample.Capture();
    internal WorkerGcMetrics WorkerGc() => WorkerGcSample.Capture().Since(start);

    private readonly Dictionary<int, Counter> counters = [];
    private long totalTicks, totalBytes;
    private int depth;

    // Each descendant has already contributed its own self cost by the time its parent returns.
    // Snapshot cumulative self costs at entry so no frame remains active across a yield.
    private readonly struct Pull(OperatorProfiler owner, Counter counter) : IDisposable
    {
        private readonly long nestedTicks = owner.totalTicks, nestedBytes = owner.totalBytes;
        private readonly long bytes = GC.GetAllocatedBytesForCurrentThread(), start = Stopwatch.GetTimestamp();

        public void Dispose()
        {
            long elapsed = Stopwatch.GetTimestamp() - start;
            long allocated = GC.GetAllocatedBytesForCurrentThread() - bytes;
            counter.Ticks += elapsed;
            counter.Bytes += allocated;
            counter.OwnTicks += elapsed - (owner.totalTicks - nestedTicks);
            counter.OwnBytes += allocated - (owner.totalBytes - nestedBytes);
            owner.totalTicks = nestedTicks + elapsed;
            owner.totalBytes = nestedBytes + allocated;
            owner.depth--;
        }
    }

    private Pull Begin(Counter counter)
    {
        depth++;
        return new(this, counter);
    }

    internal OperatorMetrics[] Snapshot() => counters.OrderBy(kv => kv.Key).Select(kv => kv.Value.Snapshot()).ToArray();

    internal static Relation Wrap(Relation input, int id, string name)
    {
        // Consumers can pull unsliced batches or individual proven key ranges
        // instead of Read. Attribute those pulls to the same physical operator.
        return input with
        {
            Read = token => QueryResources.Current.Profiler!.Read(input.Read, id, name, token),
            ReadPayload = input.ReadPayload is { } readPayload
                ? (probe, token) => QueryResources.Current.Profiler!.Read(ct => readPayload(probe, ct), id, name, token) : null,
            ReadProbe = input.ReadProbe is { } readProbe
                ? (probe, token) => QueryResources.Current.Profiler!.Read(ct => readProbe(probe, ct), id, name, token) : null,
            ReadGrouped = input.ReadGrouped is { } grouped
                ? token => QueryResources.Current.Profiler!.Read(grouped, id, name, token) : null,
            KeyRanges = input.KeyRanges is { } ranges
                ? (key, token) => ranges(key, token).Select(range => Wrap(range, id, name)) : null
        };
    }

    private IEnumerable<RecordBatch> Read(Func<CancellationToken, IEnumerable<RecordBatch>> read,
        int id, string name, CancellationToken token)
    {
        if (!counters.TryGetValue(id, out var counter)) counters.Add(id, counter = new(id, name, depth));
        counter.Reads++;
        IEnumerator<RecordBatch>? source = null;
        try
        {
            while (true)
            {
                RecordBatch batch;
                using (Begin(counter))
                {
                    source ??= read(token).GetEnumerator();
                    if (!source.MoveNext()) yield break;
                    batch = source.Current;
                    counter.Batches++;
                    counter.Rows += batch.Length;
                }
                yield return batch;
            }
        }
        finally
        {
            if (source is not null)
                using (Begin(counter)) source.Dispose();
        }
    }
}
