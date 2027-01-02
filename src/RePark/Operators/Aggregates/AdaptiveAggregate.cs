using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // A key stays on one path for the entire input. Freeze admission on the
    // first miss that does not fit, so a later occurrence cannot be counted
    // twice. Neither path replays the source or reorders rows within a group.
    private static IEnumerable<RecordBatch> AdaptiveAggregate(Relation input, int[] keys, Metric[] metrics,
        Schema output, EngineOptions options,
        Func<Relation, EngineOptions, CancellationToken, IEnumerable<RecordBatch>> ordered, CancellationToken ct)
    {
        var resources = QueryResources.Current;
        using var memory = resources.MemoryAccount("Adaptive aggregate");
        // A shard can fill partway through a run, leaving an unrepresentative
        // first overflow page. Inspect the original input once, before routing.
        // Run-rich streams benefit more from the serial run reducer than from
        // sharding every row and potentially sorting all the uncombined misses.
        int workers = options.ExecutionParallelism;
        bool fixedGroups = keys.Length == 1 && input.Schema[keys[0]].DataType is Int32Type or Int64Type &&
            metrics.All(m => m.Kind == AggregateKind.Count ||
                (m.DecimalInput is not null && m.Kind is AggregateKind.Sum or AggregateKind.Avg));
        bool checkReuse = fixedGroups && options.BatchSize >= 1024 && options.MaxStateRows >= 1024;
        bool checkRuns = (workers > 1 || checkReuse) &&
            PartialAggregateCapacity(input, keys, metrics, options, memory.AvailableBytes) > 0;
        bool adjacent = CanGroupAdjacent(input.Schema, keys, metrics, options);
        bool checkComposite = adjacent && options.BatchSize >= 1024 && options.MaxStateRows is >= 4096 and < 1_048_576 &&
            memory.AvailableBytes >= 32L << 20;
        using var sample = checkRuns || checkReuse || checkComposite ? new AggregateInputSample(input, ct) : null;
        if (sample is not null) input = sample.Input;
        var first = sample?.First;
        if (first is not null && checkRuns && HasPartialAggregateRuns(first, keys[0], metrics, ct))
        {
            workers = 1;
            checkReuse = false;
        }
        // Repeated wide keys would otherwise copy entire runs into
        // ordered overflow. Keep at least two thirds of the row cap
        // and three quarters of the byte budget for other operators.
        bool repeated = checkComposite && first is not null &&
            memory.AvailableBytes >= 32L << 20 && HasRepeatedCompositeKeys(first, keys, ct);
        int divisor = !repeated ? 16 : keys.Length >= 5 ? 3 : 4;
        int capacity = Math.Min(adjacent ? 65536 : 4096, options.MaxStateRows / divisor);
        long allowance = repeated || adjacent && memory.AvailableBytes >= 64L << 20
            ? Math.Min(48L << 20, memory.AvailableBytes / 4)
            : Math.Min(8L << 20, memory.AvailableBytes / 16);
        // Leave headroom for every resident decimal sum to widen. The
        // accumulator charges the actual scalar bytes only when it widens.
        long groupBytes = GroupStateBytes(metrics.Length);
        long worstCase = groupBytes + (long)Accumulator.DecimalRetainedBytes *
            metrics.Count(m => m.DecimalInput is not null && m.Kind != AggregateKind.Count);
        long budget = Math.Min(32L << 20, memory.AvailableBytes / 8);
        if (checkReuse && first is not null &&
            DecimalGroupRange.TryReserve(first.Column(keys[0]), metrics, options, memory, budget, ct) is { } range)
        {
            foreach (var batch in DenseDecimalGroups(input, keys[0], range, metrics, output, options, ordered, ct))
                yield return batch;
            yield break;
        }
        int standard = workers > 1 ? Math.Min(65536, options.MaxStateRows / 8) : capacity;
        int target = checkReuse && first is not null
            ? SampleGroupCapacity(first.Column(keys[0]), options.MaxStateRows, standard, ct)
            : standard;
        if (fixedGroups && (workers > 1 || target > standard))
        {
            // A larger serial table uses the same unboxed integer key and
            // precharged state as one parallel shard. No tasks are scheduled.
            // Reserve bounded storage for routing, scheduling and all resident
            // states. Keep most of the budget available to the ordered reducer.
            int block = Math.Min(options.BatchSize, 16384);
            long overhead = 4096L * workers + sizeof(int) * block;
            int perShard = (int)(Math.Min(target, Math.Max(0, budget - overhead) / worstCase) / workers);
            if (block >= 1024 && perShard >= 128 && (workers > 1 || perShard > standard) &&
                memory.TryReserve(overhead + perShard * workers * worstCase))
            {
                foreach (var batch in ParallelAggregate(input, keys[0], metrics, output, options,
                    perShard, block, worstCase - groupBytes, perShard * workers > standard, ordered, ct))
                    yield return batch;
                yield break;
            }
        }
        if (capacity == 0 || allowance < Math.Max(4096, worstCase * 2))
        {
            foreach (var batch in ordered(input, options, ct)) yield return batch;
            yield break;
        }

        int window = (int)Math.Min(Math.Min(options.BatchSize, 4096), allowance / 16);
        long scratch = 24L + sizeof(int) * window;
        memory.Reserve(scratch);
        allowance -= scratch;
        const int words = 1024;
        ulong[]? leading = null;
        var compact = options.CompactStringGroups
            ? CompactStringGroupCache.TryCreate(input.Schema, keys, memory, ref allowance)
            : null;
        var labels = options.CompactStringGroups && keys.Length == 2 &&
            input.Schema[keys[0]].DataType is StringType && input.Schema[keys[1]].DataType is Int32Type or Int64Type
            ? new TextIntegerGroups() : null;
        var groups = new Dictionary<GroupKey, Accumulator[]>(labels);
        var lookup = labels is null ? default : groups.GetAlternateLookup<TextIntegerGroups.Probe>();
        var pairGroups = options.BatchDecimalExpressions && keys.Length == 2 &&
            metrics is [{ Kind: AggregateKind.Sum, DecimalInput: not null }] &&
            input.Schema[keys[0]].DataType is Int32Type or Int64Type &&
            input.Schema[keys[1]].DataType is Int32Type or Int64Type
            ? new Dictionary<DecimalPairKey, Accumulator[]>() : null;
        // Repeated integer and date keys can share a lookup without changing
        // the admission budget or the window boundaries for spilled rows.
        bool dateRuns = options.BatchDecimalExpressions && keys.Length > 1 &&
            metrics is [{ Kind: AggregateKind.Sum, DecimalInput: not null }] &&
            SupportsDateRuns(input.Schema, keys);
        bool compositeRuns = adjacent || dateRuns;
        bool frozen = false;
        long minimum = long.MaxValue, maximum = long.MinValue;
        long rows = 0, overflow = 0, boundRows = 0;

        var remainder = new Relation(input.Schema, SelectOverflow);
        var limits = options with { MaxStateRows = options.MaxStateRows - capacity };
        // The pair sorter already reads both keys and the coefficient.
        // Route resident hits there so misses need no separate Arrow gather.
        if (pairGroups is not null && keys is [0, 1] && metrics[0].Input == 2 &&
            limits.MaxStateRows >= 64 && memory.AvailableBytes - allowance >= 1 << 20)
        {
            var runs = new DecimalGroupRuns(input, output, limits, ct);
            foreach (var batch in runs.Read(AddResident)) yield return batch;
            resources.RecordAggregation(pairGroups.Count, rows, overflow, 0);
        }
        else
            foreach (var batch in ordered(remainder, limits, ct)) yield return batch;

        var resident = pairGroups is null
            ? EmitGroups(groups, keys.Length, metrics, output, options.BatchSize, ct)
            : EmitDecimalPairStates(pairGroups, metrics[0], output, options.BatchSize, ct);
        foreach (var batch in resident)
            yield return batch;

        Accumulator[]? FindPair(DecimalPairKey key)
        {
            if (pairGroups!.TryGetValue(key, out var state) || frozen) return state;
            state = Admit(pairGroups.Count, key.PayloadBytes);
            if (state is not null) pairGroups.Add(key, state);
            return state;
        }

        bool AddResident(DecimalPairKey key, RecordBatch batch, int row)
        {
            if (FindPair(key) is not { } state)
            {
                overflow++;
                return false;
            }
            AddGroupRun(state, metrics, batch, row, row + 1, ct, memory, options.FuseMultiAggregate);
            rows++;
            return true;
        }

        IEnumerable<RecordBatch> SelectOverflow(CancellationToken token)
        {
            var indices = new int[window];
            foreach (var batch in input.Read(token))
            {
                using var owner = new BatchOwner(batch);
                token.ThrowIfCancellationRequested();
                int pending = 0;
                var singleKey = keys.Length == 1 ? batch.Column(keys[0]) : null;
                // Once admission freezes, a batch entirely outside the admitted
                // integer range cannot revisit any resident state. Keep the same
                // overflow windows and run boundaries without boxing each key.
                bool outside = frozen && minimum <= maximum && singleKey is { NullCount: 0 } &&
                    singleKey switch
                    {
                        Int32Array a => OutsideRange(a.Values, (int)minimum, (int)maximum, token),
                        Int64Array a => OutsideRange(a.Values, minimum, maximum, token),
                        _ => false
                    };
                if (outside && checkRuns && metrics is [{ Kind: AggregateKind.Sum, DecimalInput: not null }])
                {
                    // No row can revisit the frozen table. Forward contiguous
                    // windows and let the partial reducer find the runs once.
                    for (int start = 0; start < batch.Length;)
                    {
                        token.ThrowIfCancellationRequested();
                        int size = Math.Min(window, batch.Length - start);
                        overflow += size;
                        yield return owner.Slice(start, size);
                        start += size;
                    }
                    continue;
                }
                var firstString = compact is null && labels is null ? null : (StringArray)batch.Column(keys[0]);
                var numbers = labels is null ? null : batch.Column(keys[1]);
                var secondString = compact is not null && keys.Length == 2 ? (StringArray)batch.Column(keys[1]) : null;
                var firstInteger = pairGroups is null && !repeated ? null : batch.Column(keys[0]);
                var secondInteger = pairGroups is null ? null : batch.Column(keys[1]);
                int prefix = compact is not null && !frozen && groups.Count != 0 &&
                    metrics.Length >= 2 && options.FuseMultiAggregate && options.BatchDecimalExpressions
                    ? compact.AddResidentPrefix(batch, firstString!, secondString, metrics, memory, token) : 0;
                rows += prefix;
                boundRows += prefix;
                for (int row = prefix; row < batch.Length;)
                {
                    if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                    int end = compositeRuns ? CompositeRunEnd(batch, keys, row, dateRuns)
                        : GroupRunEnd(singleKey, row, token);
                    var compactKey = default(CompactStringGroupCache.Key);
                    bool cacheable = compact is not null &&
                        CompactStringGroupCache.TryRead(firstString!, secondString, row, out compactKey);
                    Accumulator[]? state = null;
                    if (pairGroups is not null)
                    {
                        var key = new DecimalPairKey(IntegerKey(firstInteger!, row), IntegerKey(secondInteger!, row));
                        state = FindPair(key);
                    }
                    else if (!outside && !(frozen && leading is not null && Missing(firstInteger!, row, leading)) &&
                        (!cacheable || !compact!.TryGet(compactKey, out state)) &&
                        (labels is null || !labels.TryResolve(lookup, firstString!, numbers!, row, frozen, out state)))
                    {
                        var key = GroupKey.Read(batch, row, keys);
                        if (!groups.TryGetValue(key, out state) && !frozen)
                        {
                            state = Admit(groups.Count, key.PayloadBytes);
                            if (state is not null)
                            {
                                groups.Add(key, state);
                                if (singleKey is Int32Array or Int64Array && !key.HasNull)
                                {
                                    long value = key[0] is int narrow ? narrow : (long)key[0]!;
                                    minimum = Math.Min(minimum, value);
                                    maximum = Math.Max(maximum, value);
                                }
                            }
                        }
                        // Once admission freezes, an absent state stays on the
                        // overflow path. Cache that decision as well as residents.
                        if (cacheable) compact!.Set(compactKey, state);
                    }
                    if (state is not null)
                    {
                        AddGroupRun(state, metrics, batch, row, end, token, memory, options.FuseMultiAggregate);
                        rows += end - row;
                    }
                    else
                    {
                        overflow += end - row;
                        // Keep the original overflow windows for composite keys.
                        if (end - row >= window && !compositeRuns)
                        {
                            if (pending > 0) yield return Flush();
                            yield return owner.Slice(row, end - row);
                        }
                        else
                        {
                            for (int i = row; i < end; i++)
                            {
                                indices[pending++] = i;
                                if (pending == window) yield return Flush();
                            }
                        }
                    }
                    row = end;
                }
                if (pending > 0) yield return Flush();

                RecordBatch Flush()
                {
                    int count = pending;
                    pending = 0;
                    return indices[count - 1] - indices[0] == count - 1
                        ? owner.Slice(indices[0], count)
                        : BatchViews.Build(input.Schema, count,
                            i => ArrowValues.Gather(batch.Column(i), indices.AsSpan(0, count), token));
                }
            }
            resources.RecordAggregation(pairGroups?.Count ?? groups.Count, rows, overflow, boundRows);
            if (compact is not null) resources.RecordCompactStringGroups(compact.Hits, compact.Misses);
            if (labels is not null) resources.RecordTextIntegerGroups(labels.Hits, labels.Misses);
        }

        static int Word(long id) => (int)((id >> 6) & (words - 1));

        static bool Missing(IArrowArray column, int row, ulong[] filter)
        {
            if (column.IsNull(row)) return false;
            long id = column is Int32Array ints ? ints.Values[row] : ((Int64Array)column).Values[row];
            return (filter[Word(id)] & (1UL << (int)(id & 63))) == 0;
        }

        Accumulator[]? Admit(int count, long payload)
        {
            if (count == capacity || worstCase + payload > allowance || worstCase + payload > memory.AvailableBytes)
            {
                frozen = true;
                // Only a frozen table can prove a miss. Build the filter once
                // from its final keys so all-resident queries pay no bitmap
                // cost and variable-length keys get their full allowance.
                const long filterBytes = 24L + words * sizeof(ulong);
                if (repeated && count > 0 && allowance >= filterBytes &&
                    filterBytes <= memory.AvailableBytes / 16 && memory.TryReserve(filterBytes))
                {
                    leading = new ulong[words];
                    int scanned = 0;
                    foreach (var key in groups.Keys)
                    {
                        if ((scanned++ & 1023) == 0) ct.ThrowIfCancellationRequested();
                        if (key[0] is not { } id) continue;
                        long bits = id is int i ? i : (long)id;
                        leading[Word(bits)] |= 1UL << (int)(bits & 63);
                    }
                }
                return null;
            }
            memory.Reserve(groupBytes + payload);
            allowance -= worstCase + payload;
            return new Accumulator[metrics.Length];
        }
    }

    private static bool HasRepeatedCompositeKeys(RecordBatch batch, int[] keys, CancellationToken ct)
    {
        int rows = Math.Min(batch.Length, 1024);
        if (rows < 64) return false;
        ct.ThrowIfCancellationRequested();
        int runs = 0;
        for (int i = 0; i < rows; i = CompositeRunEnd(batch, keys, i)) runs++;
        return 3 * runs <= 2 * rows;
    }

    private static bool OutsideRange<T>(ReadOnlySpan<T> values, T minimum, T maximum, CancellationToken token)
        where T : struct, IComparable<T>
    {
        while (!values.IsEmpty)
        {
            token.ThrowIfCancellationRequested();
            int length = Math.Min(values.Length, 4096);
            if (values[..length].ContainsAnyInRange(minimum, maximum)) return false;
            values = values[length..];
        }
        return true;
    }
}
