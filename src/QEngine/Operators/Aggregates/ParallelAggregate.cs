using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    private readonly record struct IntegerGroup(long? Value)
    {
        // Mix the high bits as well, so regularly spaced keys can use every shard.
        internal int Shard(int workers)
        {
            ulong bits = unchecked((ulong)Value.GetValueOrDefault());
            return (int)((unchecked((bits ^ (bits >> 32)) * 0x9E3779B97F4A7C15UL) >> 32) * (uint)workers >> 32);
        }

        internal static IntegerGroup Read(IArrowArray column, int row) =>
            new(column is Int32Array a ? a.GetValue(row) : ((Int64Array)column).GetValue(row));

        internal object? Box(bool narrow) => Value is not long value ? null : narrow ? (object)(int)value : value;
    }

    private sealed class AggregateShard(int capacity, long wideBytes) : IDisposable
    {
        // The driver reserves this shard's worst case up front. Only the owning
        // worker touches the sub-budget, including when a decimal narrows again.
        private readonly ResourceAccount memory = new(new ResourceBudget(wideBytes, "decimal state"), "Aggregate shard");
        internal Dictionary<IntegerGroup, Accumulator[]> Groups { get; } = new();

        internal void Reduce(RecordBatch batch, IArrowArray column, int start, int head, int[] next,
            Metric[] metrics, CancellationToken token)
        {
            int visited = 0;
            for (int index = head; index >= 0;)
            {
                if ((visited++ & 1023) == 0) token.ThrowIfCancellationRequested();
                int row = start + index;
                int following = next[index];
                if (!TryAdd(batch, IntegerGroup.Read(column, row), row, metrics)) next[index] = OverflowLink;
                index = following;
            }
        }

        internal bool TryAdd(RecordBatch batch, IntegerGroup key, int row, Metric[] metrics)
        {
            if (!Groups.TryGetValue(key, out var state))
            {
                if (Groups.Count >= capacity) return false;
                state = new Accumulator[metrics.Length];
                Groups.Add(key, state);
            }
            for (int i = 0; i < metrics.Length; i++)
                state[i].Add(metrics[i], batch, row, memory);
            return true;
        }

        public void Dispose() => memory.Dispose();
    }

    private const int OverflowLink = -2;
    private const int MinParallelWindow = 512;

    private static IEnumerable<RecordBatch> ParallelAggregate(Relation input, int key, Metric[] metrics,
        Schema output, EngineOptions options, int capacity, int window, long wideBytes,
        Func<Relation, EngineOptions, CancellationToken, IEnumerable<RecordBatch>> ordered, CancellationToken ct)
    {
        var resources = QueryResources.Current;
        int workers = options.ExecutionParallelism;
        var shards = Enumerable.Range(0, workers).Select(_ => new AggregateShard(capacity, capacity * wideBytes)).ToArray();
        try
        {
            var next = new int[window];
            var heads = new int[workers];
            var limits = options with { MaxStateRows = options.MaxStateRows - capacity * workers };
            foreach (var batch in ordered(new Relation(input.Schema, SelectOverflow), limits, ct))
                yield return batch;

            bool narrow = input.Schema[key].DataType is Int32Type;
            foreach (var chunk in shards.SelectMany(s => s.Groups).Chunk(options.BatchSize))
            {
                ct.ThrowIfCancellationRequested();
                yield return BuildBatch(output, chunk.Length, (column, row) => column == 0
                    ? chunk[row].Key.Box(narrow)
                    : chunk[row].Value[column - 1].Finish(metrics[column - 1]));
            }

            IEnumerable<RecordBatch> SelectOverflow(CancellationToken token)
            {
                var parallel = new ParallelOptions { MaxDegreeOfParallelism = workers, CancellationToken = token };
                long resident = 0, overflow = 0;
                foreach (var batch in input.Read(token))
                {
                    using var owner = new BatchOwner(batch);
                    var column = batch.Column(key);
                    for (int start = 0; start < batch.Length;)
                    {
                        token.ThrowIfCancellationRequested();
                        int length = Math.Min(window, batch.Length - start);
                        int count = 0;
                        if (workers == 1 || length < MinParallelWindow)
                        {
                            // Small filtered batches can update the same shards in
                            // input order without building links or scheduling tasks.
                            for (int i = start; i < start + length; i++)
                            {
                                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                                var group = IntegerGroup.Read(column, i);
                                int shard = workers == 1 ? 0 : group.Shard(workers);
                                if (!shards[shard].TryAdd(batch, group, i, metrics)) next[count++] = i;
                            }
                        }
                        else count = ReduceShards(batch, column, start, length);
                        resident += length - count;
                        overflow += count;
                        if (count > 0)
                            yield return next[count - 1] - next[0] == count - 1
                                ? owner.Slice(next[0], count)
                                : BatchViews.Build(input.Schema, count,
                                    i => ArrowValues.Gather(batch.Column(i), next.AsSpan(0, count), token));
                        start += length;
                    }
                }
                resources.RecordAggregation(shards.Sum(s => s.Groups.Count), resident, overflow);

                int ReduceShards(RecordBatch batch, IArrowArray column, int start, int length)
                {
                    System.Array.Fill(heads, -1);
                    // Link backwards to visit every key in original input order.
                    int active = 0;
                    for (int i = length - 1; i >= 0; i--)
                    {
                        int shard = IntegerGroup.Read(column, start + i).Shard(workers);
                        if (heads[shard] < 0) active++;
                        next[i] = heads[shard];
                        heads[shard] = i;
                    }

                    void Reduce(int i) => shards[i].Reduce(batch, column, start, heads[i], next, metrics, token);
                    if (active > 1)
                    {
                        Parallel.For(0, workers, parallel, Reduce);
                        resources.RecordParallelAggregate(length, active);
                    }
                    else
                        for (int i = 0; i < workers; i++) Reduce(i);

                    // The join above ends every worker's borrow of the batch.
                    // Compact miss positions in place, preserving source order.
                    int count = 0;
                    for (int i = 0; i < length; i++)
                        if (next[i] == OverflowLink) next[count++] = start + i;
                    return count;
                }
            }
        }
        finally
        {
            foreach (var shard in shards) shard.Dispose();
        }
    }
}
