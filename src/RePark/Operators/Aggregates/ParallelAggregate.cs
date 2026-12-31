using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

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

        private Accumulator[]? Find(IntegerGroup key, int width)
        {
            if (!Groups.TryGetValue(key, out var state))
            {
                if (Groups.Count >= capacity) return null;
                state = new Accumulator[width];
                Groups.Add(key, state);
            }
            return state;
        }

        internal bool TryAdd(RecordBatch batch, IntegerGroup key, int row, Metric[] metrics)
        {
            if (Find(key, metrics.Length) is not { } state) return false;
            for (int i = 0; i < metrics.Length; i++)
                state[i].Add(metrics[i], batch, row, memory);
            return true;
        }

        // Once every shard is full the key set is immutable, even across
        // nullable batches. Collisions can only cause extra dictionary probes.
        internal static int[]? BuildResidentFilter(AggregateShard[] shards, int capacity,
            ResourceAccount memory, CancellationToken token)
        {
            foreach (var shard in shards)
                if (shard.Groups.Count != capacity) return null;
            // Up to one word per group and 16 KiB in total. Preserve the
            // reducer's headroom when the query is close to its memory limit.
            int words = (int)BitOperations.RoundUpToPowerOf2((uint)Math.Min(4096, capacity * shards.Length));
            long bytes = 32L + words * sizeof(int);
            if (bytes > memory.AvailableBytes / 256 || !memory.TryReserve(bytes)) return null;
            var bits = new int[words];
            int visited = 0;
            foreach (var shard in shards)
                foreach (var key in shard.Groups.Keys)
                {
                    if ((visited++ & 1023) == 0) token.ThrowIfCancellationRequested();
                    if (key.Value is not long value) continue;
                    int hash = value.GetHashCode();
                    bits[(hash >>> 5) & (words - 1)] |= 1 << (hash & 31);
                }
            return bits;
        }

        // SUM(x) and COUNT(x) have the same validity. Bind the buffers once for
        // non-null windows and leave misses in input order for the spill reducer.
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal static int AddSumCount<T>(AggregateShard[] shards, PrimitiveArray<T> keys,
            Decimal128Array values, int start, int length, int sum, int[] overflow, int[]? filter,
            CancellationToken token)
            where T : struct, IBinaryInteger<T>
        {
            var input = keys.Values;
            var coefficients = values.Data.Buffers[1].Span.Slice(values.Offset * 16, values.Length * 16);
            int count = 0;
            for (int row = start; row < start + length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                long value = long.CreateChecked(input[row]);
                if (filter is not null)
                {
                    int hash = value.GetHashCode();
                    if ((filter[(hash >>> 5) & (filter.Length - 1)] & (1 << (hash & 31))) == 0)
                    {
                        overflow[count++] = row;
                        continue;
                    }
                }
                var key = new IntegerGroup(value);
                var shard = shards[shards.Length == 1 ? 0 : key.Shard(shards.Length)];
                var state = shard.Find(key, 2);
                if (state is null) overflow[count++] = row;
                else
                {
                    state[sum].AddPresent(coefficients, row, shard.memory);
                    state[1 - sum].AddPresentCount();
                }
            }
            return count;
        }

        public void Dispose() => memory.Dispose();
    }

    private const int OverflowLink = -2;
    private const int MinParallelWindow = 512;

    private static IEnumerable<RecordBatch> ParallelAggregate(Relation input, int key, Metric[] metrics,
        Schema output, EngineOptions options, int capacity, int window, long wideBytes, bool expanded,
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
                int sum = metrics[0].Kind == AggregateKind.Sum ? 0 : 1;
                // The same shards can be updated in input order. Skip building
                // parallel routing lists after a window of mostly misses.
                bool overflowHeavy = false;
                using var filterMemory = resources.MemoryAccount("Aggregate resident filter");
                int[]? filter = null;
                bool sumCount = options.BatchDecimalExpressions && options.FuseMultiAggregate &&
                    metrics.Length == 2 && metrics[sum] is { Kind: AggregateKind.Sum, DecimalInput: not null } &&
                    metrics[1 - sum].Kind == AggregateKind.Count && metrics[0].Input == metrics[1].Input;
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
                        if (sumCount && (expanded || overflowHeavy) && column.NullCount == 0 &&
                            batch.Column(metrics[sum].Input) is Decimal128Array { NullCount: 0 } values)
                        {
                            if (overflowHeavy && filter is null && length >= MinParallelWindow)
                                filter = AggregateShard.BuildResidentFilter(shards, capacity, filterMemory, token);
                            count = column is Int64Array wide
                                ? AggregateShard.AddSumCount(shards, wide, values, start, length, sum, next, filter, token)
                                : AggregateShard.AddSumCount(shards, (Int32Array)column, values, start, length,
                                    sum, next, filter, token);
                        }
                        else if (workers == 1 || length < MinParallelWindow)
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
                        overflowHeavy = count * 4 >= length * 3;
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
