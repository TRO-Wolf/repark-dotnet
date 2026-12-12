using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    private sealed partial class IntegerPairSort
    {
        private const int ParallelMergeChunkRows = 4096;

        private IEnumerable<SortPage> MergeWindows(List<SortCursor> readers, int pageRows, int capacity,
            int maxWorkers, ResourceAccount memory)
        {
            Pair[] values = [], scratch = [];
            var boundaries = new int[readers.Count + 1];
            var ends = new int[readers.Count];
            using var workers = new PairWorkers(maxWorkers, token);
            while (true)
            {
                token.ThrowIfCancellationRequested();
                Pair? frontier = null;
                foreach (var reader in readers)
                {
                    if (reader.Batch is not { } batch) continue;
                    var last = ReadPair(batch, batch.Length - 1);
                    if (frontier is null || Order.Compare(last, frontier.Value) < 0) frontier = last;
                }
                if (frontier is null) yield break;

                int count = 0, nonempty = 0, onlyRun = 0;
                for (int run = 0; run < readers.Count; run++)
                {
                    var reader = readers[run];
                    int end = reader.Index;
                    if (reader.Batch is { } batch)
                    {
                        int high = batch.Length;
                        // Every unseen page starts at or after its current page's
                        // last tuple. Thus all <= frontier prefixes are safe to
                        // emit, including ties spanning pages and nullable tuples.
                        while (end < high)
                        {
                            int middle = end + (high - end) / 2;
                            if (Order.Compare(ReadPair(batch, middle), frontier.Value) <= 0) end = middle + 1;
                            else high = middle;
                        }
                    }
                    ends[run] = end;
                    int length = end - reader.Index;
                    if (length > 0) { nonempty++; onlyRun = run; }
                    count += length;
                    boundaries[run + 1] = count;
                }

                // At least the page that supplied the frontier is fully consumed,
                // so even disjoint run ranges always make progress. Short or
                // single-run windows avoid task dispatch entirely.
                if (nonempty == 1)
                {
                    // Clustered input often produces disjoint run ranges. Its
                    // safe prefix needs no pair conversion or merge-tree pass.
                    // Copy the buffers so callers may retain the output after
                    // the cursor advances or this iterator is disposed.
                    var reader = readers[onlyRun];
                    long bytes = 1024L + count * (long)RowBytes;
                    memory.Reserve(bytes);
                    try
                    {
                        var batch = BatchViews.Build(input.Schema, count,
                            column => CopyIntegerColumn(reader.Batch!.Column(column), reader.Index, count,
                                input.Schema[column].DataType is Int64Type, token));
                        yield return new SortPage(batch, bytes);
                    }
                    finally { memory.Release(bytes); }
                }
                else
                {
                    if (values.Length == 0) { values = new Pair[capacity]; scratch = new Pair[capacity]; }
                    int activeWorkers = Math.Max(1, Math.Min(maxWorkers, count / ParallelMergeChunkRows));
                    if (activeWorkers > 1) QueryResources.Current.RecordParallelMerge(count, activeWorkers);
                    workers.Run(activeWorkers, (worker, ct) =>
                    {
                        int low = Boundary(worker), high = Boundary(worker + 1);
                        for (int run = 0; run < readers.Count; run++)
                        {
                            int from = Math.Max(low, boundaries[run]), to = Math.Min(high, boundaries[run + 1]);
                            var reader = readers[run];
                            for (int output = from; output < to; output++)
                            {
                                if ((output & 1023) == 0) ct.ThrowIfCancellationRequested();
                                values[output] = ReadPair(reader.Batch!, reader.Index + output - boundaries[run]);
                            }
                        }
                    });

                    Pair[] source = values, target = scratch;
                    for (int width = 1; width < readers.Count; width *= 2)
                    {
                        int mergeWidth = width;
                        workers.Run(activeWorkers, (worker, ct) =>
                        {
                            int low = Boundary(worker), high = Boundary(worker + 1);
                            for (int run = 0; run < readers.Count; run += 2 * mergeWidth)
                            {
                                int start = boundaries[run], middle = boundaries[Math.Min(run + mergeWidth, readers.Count)];
                                int end = boundaries[Math.Min(run + 2 * mergeWidth, readers.Count)];
                                int from = Math.Max(low, start), to = Math.Min(high, end);
                                if (from < to) MergeSpan(source, target, start, middle, end, from, to, ct);
                            }
                        });
                        (source, target) = (target, source);
                    }
                    foreach (var page in Pages(source, count, pageRows, memory)) yield return page;

                    int Boundary(int worker) => (int)((long)count * worker / activeWorkers);
                }
                for (int run = 0; run < readers.Count; run++)
                {
                    var reader = readers[run];
                    reader.Index = ends[run];
                    if (reader.Batch is { } batch && reader.Index == batch.Length) reader.Load(token);
                }
            }
        }

        private static IArrowArray CopyIntegerColumn(IArrowArray source, int start, int count, bool wide,
            CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            int width = wide ? sizeof(long) : sizeof(int);
            byte[] data;
            if (wide && source is Int32Array narrow)
            {
                data = new byte[count * width];
                var values = narrow.Values.Slice(start, count);
                var widened = MemoryMarshal.Cast<byte, long>(data);
                for (int i = 0; i < count; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    widened[i] = values[i];
                }
            }
            else data = source.Data.Buffers[1].Span.Slice((source.Offset + start) * width, count * width).ToArray();
            byte[] mask = [];
            int nulls = 0;
            if (source.NullCount != 0)
            {
                mask = new byte[(count + 7) / 8];
                for (int i = 0; i < count; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    if (source.IsNull(start + i)) nulls++;
                    else mask[i >> 3] |= (byte)(1 << (i & 7));
                }
            }
            var validity = nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(mask);
            return wide ? new Int64Array(new ArrowBuffer(data), validity, count, nulls, 0)
                : new Int32Array(new ArrowBuffer(data), validity, count, nulls, 0);
        }

        // The driver joins all dispatched work before yielding, advancing an
        // Arrow reader, or releasing its charged arrays. Workers only inspect
        // immutable pages and write disjoint pair-array stripes.
        private sealed class PairWorkers(int capacity, CancellationToken token) : IDisposable
        {
            private readonly CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(token);
            private readonly Task[] tasks = new Task[capacity - 1];

            internal void Run(int count, Action<int, CancellationToken> action)
            {
                token.ThrowIfCancellationRequested();
                if (count == 1)
                {
                    action(0, token);
                    return;
                }
                ExceptionDispatchInfo? failure = null;
                int started = 0;
                try
                {
                    for (int worker = 0; worker < count - 1; worker++)
                    {
                        int index = worker;
                        tasks[worker] = Task.Run(() =>
                        {
                            try { action(index, stop.Token); }
                            catch { stop.Cancel(); throw; }
                        });
                        started++;
                    }
                    action(count - 1, stop.Token);
                }
                catch (Exception error) { Remember(error); stop.Cancel(); }
                finally
                {
                    for (int worker = 0; worker < started; worker++)
                    {
                        try { tasks[worker].GetAwaiter().GetResult(); }
                        catch (Exception error) { Remember(error); stop.Cancel(); }
                    }
                }
                token.ThrowIfCancellationRequested();
                failure?.Throw();

                void Remember(Exception error)
                {
                    if (failure is null || failure.SourceException is OperationCanceledException && error is not OperationCanceledException)
                        failure = ExceptionDispatchInfo.Capture(error);
                }
            }

            public void Dispose() => stop.Dispose();
        }
    }
}
