using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private readonly ref struct DirectDecimalSpans
    {
        private readonly ReadOnlySpan<Int128> c0, c1, c2, c3, c4, c5, c6, c7;

        internal DirectDecimalSpans(RecordBatch batch, int[] columns)
        {
            if (columns.Length > 0) c0 = ReadSpan(batch, columns[0]);
            if (columns.Length > 1) c1 = ReadSpan(batch, columns[1]);
            if (columns.Length > 2) c2 = ReadSpan(batch, columns[2]);
            if (columns.Length > 3) c3 = ReadSpan(batch, columns[3]);
            if (columns.Length > 4) c4 = ReadSpan(batch, columns[4]);
            if (columns.Length > 5) c5 = ReadSpan(batch, columns[5]);
            if (columns.Length > 6) c6 = ReadSpan(batch, columns[6]);
            if (columns.Length > 7) c7 = ReadSpan(batch, columns[7]);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static ReadOnlySpan<Int128> ReadSpan(RecordBatch batch, int column)
        {
            var array = (Decimal128Array)batch.Column(column);
            return MemoryMarshal.Cast<byte, Int128>(
                array.Data.Buffers[1].Span.Slice(array.Offset * 16, array.Length * 16));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal Int128 Read(int slot, int row) => slot switch
        {
            0 => c0[row],
            1 => c1[row],
            2 => c2[row],
            3 => c3[row],
            4 => c4[row],
            5 => c5[row],
            6 => c6[row],
            _ => c7[row]
        };
    }

    // Feed the string group reducer source positions instead of copying a
    // nearly complete batch, including all decimal inputs, through a filter.
    // When spilling is enabled, keep resident groups bounded like AdaptiveAggregate
    // and forward only overflow rows to OrderedAggregate.
    internal static Relation? TryFilteredStringGroups(JsonElement node, Relation source, SelectIndices select,
        SelectionOutput? output, EngineOptions options)
    {
        bool spilling = options.SpillDirectory is not null;
        if (!options.FuseFilteredAggregate || !options.FuseMultiAggregate || !options.BatchDecimalExpressions ||
            !options.CompactStringGroups || (spilling && !options.AdaptiveAggregation) ||
            node.GetProperty("keys").GetArrayLength() is not (1 or 2)) return null;
        var input = output?.Schema ?? source.Schema;
        var keys = KeyColumns(input, node.GetProperty("keys"));
        if (keys.Any(i => input[i].DataType is not StringType)) return null;
        var definitions = node.GetProperty("metrics").EnumerateArray().ToArray();
        if (!definitions.Any(m => m.TryGetProperty("expr", out _)) || definitions.Any(m =>
            RequiredText(m.GetProperty("fn")) is not ("count" or "avg" or "sum") ||
            m.TryGetProperty("orderExpr", out _) || m.TryGetProperty("orderBy", out _))) return null;

        int inputColumns = input.FieldsList.Count;
        var fields = input.FieldsList.ToList();
        var names = fields.Select(field => field.Name).ToHashSet(StringComparer.Ordinal);
        var projections = new List<ProjectSelectedDecimal>();
        var adjustedProducts = new List<ScalarExpression.AdjustedProduct>();
        bool allAdjusted = true;
        var computed = new Dictionary<string, int>(StringComparer.Ordinal);
        var columns = new int[definitions.Length];
        for (int i = 0; i < definitions.Length; i++)
        {
            var metric = definitions[i];
            bool named = metric.TryGetProperty("column", out var column);
            if (!metric.TryGetProperty("expr", out var expression))
            {
                columns[i] = named ? Resolve(input, RequiredText(column)) : -1;
                continue;
            }
            if (named) return null;
            var argument = ScalarExpression.Bind(expression, input);
            var adjusted = argument.TryBindAdjustedProduct(expression, input, computed);
            ProjectSelectedDecimal? project = adjusted is not null
                ? adjusted.Evaluate
                : argument.TryCompileSelectedProjection(expression, input, computed);
            if (project is null) return null;
            if (adjusted is not null) adjustedProducts.Add(adjusted);
            else allAdjusted = false;
            computed.TryAdd(expression.GetRawText(), projections.Count);
            projections.Add(project);
            columns[i] = fields.Count;
            string name = $"__arg_{fields.Count}";
            while (!names.Add(name)) name += "_";
            fields.Add(new Field(name, argument.Type, argument.Nullable));
        }
        var arguments = new Schema(fields, null);
        var metrics = definitions.Select((m, i) => BindMetric(m, arguments, columns[i], -1, grouped: true)).ToArray();
        if (metrics.Any(m => m.Kind != AggregateKind.Count && m.DecimalInput is null)) return null;
        var schema = OutputSchema(keys.Select(i => input[i]).Concat(metrics.Select(m => m.Output)));

        // SUM and AVG over one decimal column need the same exact total
        // and non-null count. Apply the output type and rounding only at emit.
        var states = new List<Metric>();
        var ordinals = new Dictionary<(int Input, bool Count), int>();
        var indexes = new int[metrics.Length];
        for (int i = 0; i < metrics.Length; i++)
        {
            var key = (metrics[i].Input, metrics[i].Kind == AggregateKind.Count);
            if (ordinals.TryAdd(key, states.Count)) states.Add(metrics[i]);
            indexes[i] = ordinals[key];
        }
        var reductions = states.ToArray();

        // Bind direct decimal column slots once for zero-allocation inline reduction.
        ScalarExpression.AdjustedProduct[]? inlineProducts = null;
        int[] directColumns = [];
        int[] prodSourceSlots = [];
        int[] prodRateSlots = [];
        int[] reductionSlots = [];
        if (BitConverter.IsLittleEndian && allAdjusted && adjustedProducts.Count is > 0 and <= 8)
        {
            var direct = new List<int>();
            int DirectSlot(int col)
            {
                int slot = direct.IndexOf(col);
                if (slot < 0) { slot = direct.Count; direct.Add(col); }
                return slot;
            }
            prodSourceSlots = new int[adjustedProducts.Count];
            prodRateSlots = new int[adjustedProducts.Count];
            for (int p = 0; p < adjustedProducts.Count; p++)
            {
                var prod = adjustedProducts[p];
                prodSourceSlots[p] = prod.Prior < 0 ? DirectSlot(prod.Source) : -1;
                prodRateSlots[p] = DirectSlot(prod.Rate);
            }
            reductionSlots = new int[reductions.Length];
            for (int m = 0; m < reductions.Length; m++)
            {
                var metric = reductions[m];
                if (metric.Kind == AggregateKind.Count)
                    reductionSlots[m] = -1;
                else if (metric.Input >= inputColumns)
                    reductionSlots[m] = -(metric.Input - inputColumns + 2);
                else
                    reductionSlots[m] = DirectSlot(metric.Input);
            }
            if (direct.Count <= 8)
            {
                inlineProducts = adjustedProducts.ToArray();
                directColumns = direct.ToArray();
            }
        }

        return new Relation(schema, Read) { UniqueKey = keys.Length == 1 ? 0 : null };

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount(spilling ? "Adaptive aggregate" : "Hash aggregate");
            using var cacheScratch = resources.MemoryAccount("String group hints");
            long fixedBytes = GroupStateBytes(reductions.Length);
            long headroom = (long)Accumulator.DecimalRetainedBytes * reductions.Length;
            long worstCase = fixedBytes + (long)Accumulator.DecimalRetainedBytes *
                reductions.Count(m => m.DecimalInput is not null && m.Kind != AggregateKind.Count);
            int capacity = spilling ? Math.Min(4096, options.MaxStateRows / 16) : options.MaxStateRows;
            long allowance = spilling ? Math.Min(8L << 20, memory.AvailableBytes / 16) : memory.AvailableBytes;

            if (spilling && (capacity == 0 || allowance < Math.Max(4096, worstCase * 2)))
            {
                var fallback = new Relation(arguments, ProjectAll);
                foreach (var batch in OrderedAggregate(fallback, keys, metrics, schema,
                    options with { AdaptiveAggregation = false }).Read(ct))
                    yield return batch;
                yield break;
            }

            long cacheAllowance = spilling ? allowance : cacheScratch.AvailableBytes;
            var cache = CompactStringGroupCache.TryCreate(input, keys, cacheScratch, ref cacheAllowance);
            if (spilling) allowance = cacheAllowance;
            var groups = new Dictionary<GroupKey, Accumulator[]>();
            bool frozen = false;
            long residentRows = 0, overflowRowsTotal = 0;

            try
            {
                if (spilling)
                {
                    var remainder = new Relation(arguments, SelectOverflow);
                    var limits = options with
                    {
                        MaxStateRows = options.MaxStateRows - capacity,
                        AdaptiveAggregation = false
                    };
                    foreach (var batch in OrderedAggregate(remainder, keys, metrics, schema, limits).Read(ct))
                        yield return batch;
                    resources.RecordAggregation(groups.Count, residentRows, overflowRowsTotal, 0);
                }
                else
                {
                    foreach (var _ in SelectOverflow(ct)) { }
                }
            }
            finally
            {
                ReleaseCache();
            }

            foreach (var batch in EmitGroups(groups, keys.Length, metrics, schema, options.BatchSize, ct, indexes))
                yield return batch;

            void ReleaseCache()
            {
                if (cache is null) return;
                resources.RecordCompactStringGroups(cache.Hits, cache.Misses);
                cache = null;
                cacheScratch.Release(cacheScratch.HeldBytes);
            }

            IEnumerable<RecordBatch> ProjectAll(CancellationToken token)
            {
                foreach (var batch in source.Read(token))
                {
                    using var owner = new BatchOwner(batch);
                    token.ThrowIfCancellationRequested();
                    int[] rows = ArrayPool<int>.Shared.Rent(batch.Length);
                    try
                    {
                        int count = select(batch, rows, token);
                        resources.RecordFusedAggregate(batch.Length, count);
                        if (count == 0) continue;
                        var materialized = QueryEngine.MaterializeSelection(owner, rows, count, token, output);
                        using var materializedOwner = new BatchOwner(materialized);
                        if (output is not null)
                            resources.RecordFilterNarrowing(batch.ColumnCount - materialized.ColumnCount,
                                materialized is ISourceView ? 0 : count);
                        yield return QueryEngine.ProjectDecimalArguments(
                            arguments, materialized, projections, token, owner: materializedOwner);
                    }
                    finally { ArrayPool<int>.Shared.Return(rows); }
                }
            }

            IEnumerable<RecordBatch> SelectOverflow(CancellationToken token)
            {
                foreach (var batch in source.Read(token))
                {
                    using var owner = new BatchOwner(batch);
                    token.ThrowIfCancellationRequested();
                    int[]? rows = ArrayPool<int>.Shared.Rent(batch.Length);
                    int[]? overflow = null;
                    long denseBytes = 0;
                    RecordBatch? overflowBatch = null;
                    try
                    {
                        int count = select(batch, rows, token);
                        resources.RecordFusedAggregate(batch.Length, count);
                        if (count == 0) continue;
                        long bytes = rows.LongLength * sizeof(int);
                        bool dense = count > batch.Length / 2 && rows[count - 1] - rows[0] + 1 != count &&
                            CanKeepPositions(batch, count, bytes) && memory.TryReserve(bytes);
                        if (dense) denseBytes = bytes;
                        var values = dense
                            ? output?.Slice(owner, 0, batch.Length) ?? owner.Slice(0, batch.Length)
                            : QueryEngine.MaterializeSelection(owner, rows, count, token, output);
                        using var valuesOwner = new BatchOwner(values);
                        if (output is not null)
                            resources.RecordFilterNarrowing(batch.ColumnCount - values.ColumnCount,
                                values is ISourceView ? 0 : count);
                        if (dense) resources.RecordDenseSelection(count);
                        else
                        {
                            ArrayPool<int>.Shared.Return(rows);
                            rows = null;
                        }
                        var positions = rows.AsMemory(0, dense ? count : 0);

                        int overflowCount = 0;
                        if (inlineProducts is not null && AllDirectNonNull(values, directColumns))
                        {
                            overflowCount = ReduceInline(values, positions.Span, count, token, ref overflow);
                            int handled = count - overflowCount;
                            if (handled > 0)
                                for (int p = 0; p < inlineProducts.Length; p++)
                                    resources.RecordAdjustedProduct(handled, inlineProducts[p].Prior >= 0);
                            if (overflowCount > 0)
                            {
                                var overflowValues = QueryEngine.MaterializeSelection(
                                    valuesOwner, overflow!, overflowCount, token, output: null);
                                using var overflowOwner = new BatchOwner(overflowValues);
                                overflowBatch = QueryEngine.ProjectDecimalArguments(
                                    arguments, overflowValues, projections, token, owner: overflowOwner);
                            }
                        }
                        else
                        {
                            var projected = QueryEngine.ProjectDecimalArguments(
                                arguments, values, projections, token, positions);
                            using var projectedOwner = new BatchOwner(projected);
                            overflowCount = ReduceProjected(projected, positions.Span, count, token, ref overflow);
                            if (overflowCount > 0)
                                overflowBatch = QueryEngine.MaterializeSelection(
                                    projectedOwner, overflow!, overflowCount, token, output: null);
                        }

                        if (denseBytes != 0)
                        {
                            memory.Release(denseBytes);
                            denseBytes = 0;
                        }

                        if (overflowBatch is not null)
                        {
                            var ready = overflowBatch;
                            overflowBatch = null;
                            overflowRowsTotal += overflowCount;
                            yield return ready;
                        }
                    }
                    finally
                    {
                        overflowBatch?.Dispose();
                        if (denseBytes != 0) memory.Release(denseBytes);
                        if (overflow is not null) ArrayPool<int>.Shared.Return(overflow);
                        if (rows is not null) ArrayPool<int>.Shared.Return(rows);
                    }
                }
            }

            // Avoid switching a running worker to an instrumented loop
            // inside the per-row product and reduction passes.
            [MethodImpl(MethodImplOptions.AggressiveOptimization)]
            int ReduceInline(RecordBatch values, ReadOnlySpan<int> positions, int count,
                CancellationToken token, ref int[]? overflow)
            {
                var spans = new DirectDecimalSpans(values, directColumns);
                var first = new StringKeyReader((StringArray)values.Column(keys[0]));
                var second = keys.Length == 2 ? new StringKeyReader((StringArray)values.Column(keys[1])) : default;
                Span<Int128> prodValues = stackalloc Int128[inlineProducts!.Length];
                bool usePositions = !positions.IsEmpty;
                int overflowCount = 0;

                for (int r = 0; r < count; r++)
                {
                    if ((r & 1023) == 0) token.ThrowIfCancellationRequested();
                    int row = usePositions ? positions[r] : r;
                    for (int p = 0; p < inlineProducts.Length; p++)
                    {
                        var prod = inlineProducts[p];
                        Int128 amount = prod.Prior < 0
                            ? spans.Read(prodSourceSlots[p], row)
                            : prodValues[prod.Prior];
                        prodValues[p] = prod.Compute(amount, spans.Read(prodRateSlots[p], row));
                    }

                    var state = ResolveGroup(values, first, second, row);
                    if (state is null)
                    {
                        overflow ??= ArrayPool<int>.Shared.Rent(count);
                        overflow[overflowCount++] = row;
                        continue;
                    }
                    residentRows++;
                    if (headroom > memory.AvailableBytes) ReleaseCache();
                    for (int m = 0; m < reductionSlots.Length; m++)
                    {
                        int slot = reductionSlots[m];
                        if (slot < -1) state[m].AddPresentValue(prodValues[-slot - 2], memory);
                        else if (slot == -1) state[m].AddPresentCount();
                        else state[m].AddPresentValue(spans.Read(slot, row), memory);
                    }
                }
                return overflowCount;
            }

            int ReduceProjected(RecordBatch projected, ReadOnlySpan<int> positions, int count,
                CancellationToken token, ref int[]? overflow)
            {
                var first = new StringKeyReader((StringArray)projected.Column(keys[0]));
                var second = keys.Length == 2 ? new StringKeyReader((StringArray)projected.Column(keys[1])) : default;
                using var bindScratch = resources.MemoryAccount("Adaptive decimal inputs");
                var coefficients = cache is not null
                    ? TryBindDecimalGroupInputs(projected, reductions, bindScratch)
                    : null;
                bool usePositions = !positions.IsEmpty;
                int overflowCount = 0;

                for (int r = 0; r < count; r++)
                {
                    if ((r & 1023) == 0) token.ThrowIfCancellationRequested();
                    int row = usePositions ? positions[r] : r;
                    var state = ResolveGroup(projected, first, second, row);
                    if (state is null)
                    {
                        overflow ??= ArrayPool<int>.Shared.Rent(count);
                        overflow[overflowCount++] = row;
                        continue;
                    }
                    residentRows++;
                    if (headroom > memory.AvailableBytes) ReleaseCache();
                    if (coefficients is not null)
                    {
                        for (int m = 0; m < coefficients.Length; m++)
                            state[m].AddPresent(coefficients[m].Span, row, memory);
                    }
                    else
                    {
                        for (int m = 0; m < reductions.Length; m++)
                            state[m].Add(reductions[m], projected, row, memory);
                    }
                }
                return overflowCount;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            Accumulator[]? ResolveGroup(RecordBatch batch, in StringKeyReader first, in StringKeyReader second, int row)
            {
                var compact = default(CompactStringGroupCache.Key);
                bool eligible = cache is not null && first.TryRead(second, row, out compact);
                if (eligible && cache!.TryGet(compact, out var cached))
                    return cached;
                return ResolveGroupSlow(batch, row, eligible, compact);
            }

            [MethodImpl(MethodImplOptions.NoInlining)]
            Accumulator[]? ResolveGroupSlow(RecordBatch batch, int row, bool eligible, CompactStringGroupCache.Key compact)
            {
                var key = GroupKey.Read(batch, row, keys);
                if (!groups.TryGetValue(key, out var state))
                {
                    long payload = key.PayloadBytes;
                    if (spilling)
                    {
                        if (frozen || groups.Count == capacity || worstCase + payload > allowance ||
                            worstCase + payload > memory.AvailableBytes)
                            frozen = true;
                        else
                        {
                            memory.Reserve(fixedBytes + payload);
                            allowance -= worstCase + payload;
                            state = new Accumulator[reductions.Length];
                            groups.Add(key, state);
                        }
                    }
                    else
                    {
                        GuardState("Hash aggregate", groups.Count + 1L, options);
                        long bytes = fixedBytes + payload;
                        if (bytes > memory.AvailableBytes) ReleaseCache();
                        memory.Reserve(bytes);
                        state = new Accumulator[reductions.Length];
                        groups.Add(key, state);
                    }
                }
                if (eligible) cache?.Set(compact, state);
                return state;
            }

            bool CanKeepPositions(RecordBatch batch, int count, long bytes)
            {
                // Allow for a new group and decimal widening on every row, both
                // string headers, alignment and the second key's reference array.
                // Each UTF-8 byte can produce at most one UTF-16 code unit.
                int maxNew = spilling ? Math.Min(count, Math.Max(1, capacity - groups.Count)) : count;
                long worst = maxNew * (fixedBytes + 128 + headroom);
                if (!spilling)
                    foreach (int key in keys)
                        worst += 2L * ((StringArray)batch.Column(output?.SourceOrdinal(key) ?? key)).ValueBuffer.Length;
                else
                    worst += Math.Min(allowance, keys.Sum(key =>
                        2L * (long)((StringArray)batch.Column(output?.SourceOrdinal(key) ?? key)).ValueBuffer.Length));
                return worst <= memory.AvailableBytes - bytes;
            }
        }
    }

    private static bool AllDirectNonNull(RecordBatch batch, int[] directColumns)
    {
        foreach (int col in directColumns)
            if (batch.Column(col).NullCount != 0) return false;
        return true;
    }
}
