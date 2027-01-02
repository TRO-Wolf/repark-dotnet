using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

/// <summary>Right inputs are numbered from one in the original left-deep chain.</summary>
public sealed record JoinOrderStep(int Input, IReadOnlyList<string> Keys, JoinCost? Cost, long? OutputRowsUpperBound)
{
    /// <summary>Earlier right input that can reuse this join's resident key index.</summary>
    public int? CanFilterInput { get; init; }

    /// <summary>A small, filtered key input stayed ahead of a cheaper unfiltered build.</summary>
    public bool PreservedFilteredKeys { get; init; }

    /// <summary>A subset probe kept a bounded left build ahead of payload joins.</summary>
    public bool PreservedSubsetProbe { get; init; }

    /// <summary>Exact result count after complete enumeration. Null for skipped or truncated steps.</summary>
    public long? OutputRows { get; internal set; }
}
public sealed record JoinOrder(string Reason, IReadOnlyList<JoinOrderStep> Steps);
public sealed record JoinExplanation(IReadOnlyList<JoinDecision> Decisions, IReadOnlyList<JoinOrder> Orders);

internal static class JoinSequence
{
    private sealed record Input(Relation Source, string[] Keys, bool Grouped);
    private sealed record PhysicalPlan(Relation Root, JoinOrder Order, List<Func<CancellationToken, JoinDecision>> Choices);

    // Only cross consecutive inner USING joins. Keep the original left input
    // and the producer of every key, including keys introduced by earlier joins.
    internal static Relation? TryBind(JsonElement node, Func<JsonElement, Relation> bind, EngineOptions options,
        List<Func<CancellationToken, JoinExplanation>> explain)
    {
        static bool Inner(JsonElement value) => value.GetProperty("op").GetString() == "join" &&
            value.GetProperty("how").GetString() == "inner";
        if (!Inner(node) || !Inner(node.GetProperty("left"))) return null;

        var chain = new Stack<JsonElement>();
        while (Inner(node))
        {
            chain.Push(node);
            node = node.GetProperty("left");
        }
        var first = bind(node);
        var inputs = new List<Input>(chain.Count);
        var logical = first;
        foreach (var join in chain)
        {
            var keys = join.GetProperty("keys").EnumerateArray().Select(k =>
                k.GetString() ?? throw new ArgumentException("Expected a join key name.")).ToArray();
            var rightNode = join.GetProperty("right");
            var right = bind(rightNode);
            // Validate the submitted order before optimizing. A later producer
            // must never make a missing key or duplicate output column valid.
            logical = RelationalOps.InnerJoin(logical, right, keys, options);
            if (rightNode.GetProperty("op").GetString() == "project") rightNode = rightNode.GetProperty("input");
            inputs.Add(new(right, keys, rightNode.GetProperty("op").GetString() == "aggregate"));
        }

        var schema = logical.Schema;
        explain.Add(token =>
        {
            var plan = Plan(token);
            return new(plan.Choices.Select(choose => choose(token)).ToArray(), [plan.Order]);
        });
        return new Relation(schema, Read) { UniqueKey = logical.UniqueKey };

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            var plan = Plan(token);
            QueryResources.Current.RecordJoinOrder(plan.Order);
            foreach (var batch in plan.Root.Read(token)) yield return batch;
        }

        PhysicalPlan Plan(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            // Take one metadata snapshot per input and action. In particular,
            // don't reopen Parquet footers for every prefix of the chain.
            var estimate = first.Estimate?.Invoke(token);
            var stats = inputs.Select(input => input.Source.Estimate?.Invoke(token)).ToArray();
            var costs = stats.Select(JoinPlanner.Cost).ToArray();
            string? barrier = !options.ReorderJoins ? "preserve-order" :
                inputs.Count > 32 ? "chain-limit" :
                estimate is null || stats.Any(s => s is null) ? "unknown-input" :
                options.SpillDirectory is null && stats.Any(s => s!.Rows > options.MaxStateRows)
                    ? "build-row-limit" : null;

            // Cost-based permutations stop at the first unknown input. The
            // shared index case below has its own eligibility checks.
            int prefix = barrier is null ? inputs.Count :
                barrier == "unknown-input" && estimate is not null
                    ? System.Array.FindIndex(stats, s => s is null) : 0;
            if (options.SpillDirectory is null && stats.Take(prefix).Any(s => s!.Rows > options.MaxStateRows))
                prefix = 0;
            var links = new Dictionary<string, JoinChainFilter>(StringComparer.Ordinal);
            var filteredFirst = first;
            if (options.RuntimeJoinFilters && inputs.Count <= 32)
            {
                // Borrow at most one downstream index per base key. The last
                // selective/unknown input can filter before all earlier joins.
                // Exact unfiltered inputs offer no evidence of selectivity.
                foreach (var input in inputs.Where((_, i) => stats[i]?.ExactRows != true)
                    .Where(input => input.Keys.Length == 1).GroupBy(input => input.Keys[0]))
                {
                    int column = first.Schema.GetFieldIndex(input.Key, StringComparer.Ordinal);
                    if (column < 0 || first.Schema[column].DataType is not (Int32Type or Int64Type)) continue;
                    var filter = new JoinChainFilter(column, 0, options.BatchSize);
                    links.Add(input.Key, filter);
                    filteredFirst = filter.Apply(filteredFirst);
                }
            }
            bool shareBuild = inputs[1].Grouped
                ? inputs.Count == 2 && prefix == 1 && barrier == "unknown-input"
                : barrier is null;
            string? sharedKey = shareBuild && estimate is not null &&
                costs[0] is { } dimension
                ? SharedBuildKey(inputs, estimate, dimension, costs[1], links, options) : null;
            var current = Snapshot(filteredFirst, estimate);
            long? rows = estimate?.Rows;
            var remaining = Enumerable.Range(0, inputs.Count).ToList();
            var steps = new List<JoinOrderStep>(inputs.Count);
            var choices = new List<Func<CancellationToken, JoinDecision>>();
            bool changed = false;
            while (remaining.Count > 0)
            {
                token.ThrowIfCancellationRequested();
                int next = remaining[0];
                bool preservedFilteredKeys = false;
                bool preservedSubsetProbe = false;
                if (next < prefix)
                {
                    // Only pay for a permutation on a material cost difference.
                    // Ties preserve the original order.
                    var ready = current.Schema.FieldsList.Select(f => f.Name).ToHashSet(StringComparer.Ordinal);
                    int cheapest = remaining.Where(i => i < prefix && inputs[i].Keys.All(ready.Contains))
                        .MinBy(i => costs[i]!.BuildBytes);
                    long original = costs[next]!.BuildBytes;
                    long best = costs[cheapest]!.BuildBytes;
                    if (best < original && best <= original - original / 4)
                    {
                        // Build bytes ignore the cost of probing the remaining chain. A filtered
                        // key projection can discard fact rows before payload joins widen them.
                        // Keep the submitted first step only when its *unfiltered* upper bound
                        // is small. Do not assume uniqueness or lower any cardinality estimate.
                        preservedFilteredKeys = steps.Count == 0 &&
                            inputs[next].Keys.Length == 1 && inputs[next].Source.Schema.FieldsList.Count == 1 &&
                            stats[next] is { Source: "parquet-footer", ExactRows: false } filtered &&
                            stats[cheapest] is { ExactRows: true, Rows: > 0 } &&
                            estimate is { ExactRows: true } fact && filtered.Rows <= fact.Rows / 8 &&
                            original <= options.MaxMemoryBytes / 8 &&
                            (options.SpillDirectory is null || filtered.Rows <= options.MaxStateRows);
                        // A semi join can leave very few rows within a safe
                        // upper bound. Preserve a proven affordable left build
                        // before a payload join discards that useful bound.
                        preservedSubsetProbe = steps.Count == 0 && options.SpillDirectory is null &&
                            estimate is { Source: "left-semi" } &&
                            JoinPlanner.Cost(estimate) is { BuildBytes: var subsetBytes } &&
                            subsetBytes <= options.MaxMemoryBytes / 4 &&
                            JoinPlanner.Choose(current, Snapshot(inputs[next].Source, stats[next]), options,
                                token).BuildLeft;
                        if (!preservedFilteredKeys && !preservedSubsetProbe) next = cheapest;
                    }
                }
                // Build the filtered index before pulling the larger input.
                // All keys for input 2 already exist because input 1 adds none.
                if (sharedKey is not null && next == 0 && remaining.Contains(1))
                {
                    next = 1;
                    preservedFilteredKeys = false;
                }
                remaining.Remove(next);
                changed |= next != steps.Count;
                var input = inputs[next];
                var buildStats = stats[next];
                if (sharedKey is not null && next == 1 && buildStats is not null)
                    buildStats = buildStats with { ExactRows = false };
                var right = Snapshot(input.Source, buildStats);
                if (options.RuntimeJoinFilters && inputs.Count <= 32)
                {
                    // Apply after evaluation, including every aggregate overflow
                    // check. The downstream join still emits all duplicates.
                    if (sharedKey is not null && next == 1)
                        right = links[sharedKey].ApplyToBuild(right, sharedKey);
                    if (input.Keys.Length == 1 && links.TryGetValue(input.Keys[0], out var link))
                    {
                        bool baseFilter = link.ProducerInput == 0;
                        // A base filter on this key is most useful when the
                        // last selective join builds: it then reduces every
                        // earlier probe. Do not double-probe the first step.
                        bool last = !remaining.Any(i => inputs[i].Keys is [var key] && key == input.Keys[0] &&
                            stats[i]?.ExactRows != true);
                        // For a filtered dimension, require a complete bitset
                        // with at most one distinct key per 64 footer rows.
                        // The first step can lend the bitset without a second
                        // base filter. The ordinary join checks all survivors.
                        bool canReadPayload = baseFilter && last && first.ReadPayload is not null &&
                            options.LateParquetMaterialization && options.BatchJoinProbe && options.SparseJoinProbe &&
                            sharedKey is null && buildStats is { Source: "parquet-footer", ExactRows: false };
                        if (canReadPayload) link.OfferPayload(buildStats!.Rows / 64, only: steps.Count == 0);
                        if (!baseFilter || (steps.Count > 0 && last) || canReadPayload)
                        {
                            links.Remove(input.Keys[0]);
                            current = current with { ChainFilter = link };
                        }
                    }
                    // Only payloads introduced by this right input can be filtered
                    // here. A USING key retains the earlier logical left value.
                    foreach (int later in remaining)
                    {
                        if (inputs[later].Keys is not [var key] || input.Keys.Contains(key)) continue;
                        int column = right.Schema.GetFieldIndex(key, StringComparer.Ordinal);
                        if (column < 0 || right.Schema[column].DataType is not (Int32Type or Int64Type)) continue;
                        // A predicate on this build or a later lookup can
                        // narrow its index. For a filtered footer require a
                        // larger reduction since it only gives an upper bound.
                        if (steps.Count == 0 && current.ReadProbe is not null &&
                            options.JoinStrategy == JoinStrategy.Auto &&
                            (options.SpillDirectory is null || options.ArrowJoinSpill) &&
                            options.BatchJoinProbe && options.SparseJoinProbe &&
                            input.Keys is [var probeKey] && stats[next] is
                                { Source: "parquet-footer" } originalBuild &&
                            (!originalBuild.ExactRows || stats[later] is { Source: "parquet-footer", ExactRows: false }))
                        {
                            int ordinal = first.Schema.GetFieldIndex(probeKey, StringComparer.Ordinal);
                            if (first.Schema[ordinal].DataType is Int32Type or Int64Type)
                                current = new JoinChainFilter(ordinal, 0, options.BatchSize)
                                    .ApplyToSelection(current, originalBuild.Rows / (originalBuild.ExactRows ? 2 : 8));
                        }
                        var filter = new JoinChainFilter(column, next + 1, options.BatchSize);
                        links.Add(key, filter);
                        right = filter.Apply(right);
                        break;
                    }
                }
                var joined = RelationalOps.InnerJoin(current, right, input.Keys, options);
                if (joined.PredictJoin is { } predict) choices.Add(predict);
                bool uniqueLeft = options.UniqueJoinBounds && UniqueOnKeys(current, input.Keys);
                bool uniqueRight = options.UniqueJoinBounds && UniqueOnKeys(right, input.Keys);
                rows = BoundRows(rows, stats[next]?.Rows, uniqueLeft, uniqueRight);
                estimate = Bound(estimate, buildStats, rows, uniqueLeft, uniqueRight);
                var step = new JoinOrderStep(next + 1, input.Keys, costs[next], rows)
                {
                    PreservedFilteredKeys = preservedFilteredKeys,
                    PreservedSubsetProbe = preservedSubsetProbe,
                    CanFilterInput = current.ChainFilter?.ProducerInput
                };
                steps.Add(step);
                current = Snapshot(joined, estimate) with { Read = ct => Measure(joined, step, ct) };
            }
            string reason = sharedKey is not null ? (inputs[1].Grouped ? "filtered-group-keys" : "filtered-pair-keys")
                : changed ? (barrier is null ? "lower-build-cost" : "costed-prefix")
                : barrier ?? "original-order";
            var order = new JoinOrder(reason, steps);
            // Moving only the key projection cannot change output ordinals.
            if (changed && (sharedKey is null || inputs.Count > 2)) current = RestoreColumns(current, schema);
            return new(current, order, choices);
        }
    }

    // The first right input projects only a filtered integer key. Its exact
    // resident index can reject misses on both sides of the next join.
    private static string? SharedBuildKey(List<Input> inputs, RelationEstimate fact, JoinCost dimension,
        JoinCost? build, Dictionary<string, JoinChainFilter> links, EngineOptions options)
    {
        // Without spill, keep the original order unless the filtered
        // dimension has a small upper bound and the second build is
        // grouped on an integer pair. Filter only completed group rows.
        if (options.SpillDirectory is null && (!inputs[1].Grouped || inputs[1].Keys.Length != 2 ||
            dimension.Rows > options.MaxStateRows || dimension.BuildBytes > options.MaxMemoryBytes / 8))
            return null;
        if (options.JoinStrategy != JoinStrategy.Auto || !options.BatchJoinProbe ||
            options.SpillDirectory is not null && (!options.ArrowJoinSpill || !options.CompactKeyJoin) ||
            !fact.ExactRows || dimension is not { Source: "parquet-footer", ExactRows: false } ||
            dimension.Rows > fact.Rows / 2 || dimension.BuildBytes > options.MaxMemoryBytes ||
            dimension.Rows > 4L * options.MaxStateRows ||
            inputs[0] is not { Keys: [var key], Source: { UniqueKey: null, Schema.FieldsList.Count: 1 } } ||
            !links.ContainsKey(key) || inputs.Skip(2).Any(i => i.Keys is [var later] && later == key))
            return null;

        var second = inputs[1];
        var fields = second.Source.Schema.FieldsList;
        if (fields.Count != 3 || !second.Keys.Contains(key)) return null;
        if (second.Keys.Length == 1)
        {
            // A completed decimal total and its count are unique on the key.
            return second.Grouped && UniqueOnKeys(second.Source, second.Keys) &&
                fields.Any(f => f.DataType is Decimal128Type) &&
                fields.Any(f => f.Name != key && f.DataType is Int64Type) ? key : null;
        }
        // Keep the original order for small unfiltered pair builds. A large
        // Parquet lookup can avoid partitioning by filtering before staging.
        if (!second.Grouped && (build is not { Source: "parquet-footer", ExactRows: true } ||
            build.Rows <= options.MaxStateRows || dimension.Rows > build.Rows / 2)) return null;
        return second.Keys.Length == 2 && fields.All(field => second.Keys.Contains(field.Name)
            ? field.DataType is Int32Type or Int64Type : field.DataType is Decimal128Type) ? key : null;
    }

    private static IEnumerable<RecordBatch> Measure(Relation input, JoinOrderStep step, CancellationToken token)
    {
        long count = 0;
        foreach (var batch in input.Read(token))
        {
            count += batch.Length;
            yield return batch;
        }
        step.OutputRows = count;
    }

    private static Relation Snapshot(Relation source, RelationEstimate? stats) =>
        source with { Estimate = stats is null ? null : _ => stats };

    private static bool UniqueOnKeys(Relation input, string[] keys) =>
        input.UniqueKey is int column && keys.Contains(input.Schema[column].Name, StringComparer.Ordinal);

    // Row bounds are independent of byte estimates: a grouped unique input can
    // restrict multiplicity even when its width and cardinality are unknown.
    // Saturating a count would cease to be an upper bound, so an unrepresentable
    // product stays unknown unless uniqueness supplies a tighter bound.
    private static long? BoundRows(long? a, long? b, bool uniqueLeft, bool uniqueRight)
    {
        if (a == 0 || b == 0) return 0;
        long? rows = a is >= 0 && b is > 0 && a <= long.MaxValue / b ? a * b : null;
        if (uniqueRight && a is >= 0) rows = rows.HasValue ? Math.Min(rows.Value, a.Value) : a;
        if (uniqueLeft && b is >= 0) rows = rows.HasValue ? Math.Min(rows.Value, b.Value) : b;
        return rows;
    }

    private static RelationEstimate? Bound(RelationEstimate? a, RelationEstimate? b, long? rows,
        bool uniqueLeft, bool uniqueRight)
    {
        if (rows == 0) return new(0, 0, true, "inner-join");
        // A row-only proof must not invent an input width or a build cost.
        if (a is null || b is null || rows is null) return null;
        Int128 bytes = (Int128)a.Bytes * b.Rows + (Int128)b.Bytes * a.Rows;
        if (uniqueRight) bytes = Int128.Min(bytes, a.Bytes + (Int128)b.Bytes * a.Rows);
        if (uniqueLeft) bytes = Int128.Min(bytes, (Int128)a.Bytes * b.Rows + b.Bytes);
        if (uniqueLeft && uniqueRight) bytes = Int128.Min(bytes, (Int128)a.Bytes + b.Bytes);
        // Model a lookup as one match per row of the larger input. This is
        // advisory only, and cannot exceed a proven output bound.
        long leftRows = a.PredictedRows ?? a.Rows;
        long rightRows = b.PredictedRows ?? b.Rows;
        var estimate = new RelationEstimate(rows.Value, (long)Int128.Min(bytes, long.MaxValue), false, "inner-join");
        // A zero prediction is compatible with a nonzero upper bound. It has
        // no usable per-row width and must never become a divisor.
        if (leftRows <= 0 || rightRows <= 0) return estimate;
        long expected = Math.Min(rows.Value, Math.Max(leftRows, rightRows));
        Int128 projected = (Int128)(a.PredictedBytes ?? a.Bytes) * expected / leftRows
            + (Int128)(b.PredictedBytes ?? b.Bytes) * expected / rightRows;
        return estimate with
        {
            PredictedRows = expected,
            PredictedBytes = (long)Int128.Min(projected, long.MaxValue)
        };
    }

    private static Relation RestoreColumns(Relation input, Schema logical)
    {
        var columns = logical.FieldsList.Select(field =>
            input.Schema.GetFieldIndex(field.Name, StringComparer.Ordinal)).ToArray();
        return new(logical, Read)
        {
            UniqueKey = input.UniqueKey is int key ? System.Array.IndexOf(columns, key) : null,
            Estimate = input.Estimate
        };

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            foreach (var batch in input.Read(token))
            {
                using var owner = new BatchOwner(batch);
                token.ThrowIfCancellationRequested();
                yield return BatchViews.Build(logical, batch.Length, i =>
                    ArrowArrayFactory.SliceShared(batch.Column(columns[i]), 0, batch.Length), owner);
            }
        }
    }
}
