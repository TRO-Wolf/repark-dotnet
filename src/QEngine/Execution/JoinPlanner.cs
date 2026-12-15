namespace QEngine;

/// <summary>Choose the build side of eligible inner equijoins.</summary>
public enum JoinStrategy { Auto, BuildRight }

// Bytes describes the decoded or staged input before hash table state.
// Estimates guide physical choices only. Operators always read and account actual rows.
internal sealed record RelationEstimate(long Rows, long Bytes, bool ExactRows, string Source)
{
    // Advisory model for spill planning only. Rows and Bytes retain their original bounds.
    internal long? PredictedRows { get; init; }
    internal long? PredictedBytes { get; init; }
}

public sealed record JoinCost(long Rows, long InputBytes, long BuildBytes, bool ExactRows, string Source)
{
    public bool IsPrediction { get; init; }
}

/// <summary>One physical hash join choice. Unknown inputs have no cost.</summary>
public sealed record JoinDecision(string BuildSide, string Reason, JoinCost? Left, JoinCost? Right)
{
    public IReadOnlyList<string> Keys { get; init; } = [];
    public long? BuildRows { get; init; }
    public long? DistinctKeys { get; init; }
    public bool? BuildSpilled { get; init; }
    public int? SpillPartitions { get; init; }
    public long? BuildStateBytes { get; init; }
    internal bool BuildLeft => BuildSide == "left";
}

internal static class JoinPlanner
{
    // Match HashJoin's provision for a distinct key with one retained row.
    // Duplicates can be cheaper, and retained owners or variable keys can cost more.
    internal const int KeyBytes = 256;
    internal const int RowBytes = 32;

    internal static JoinDecision Choose(Relation left, Relation right, EngineOptions options, CancellationToken token,
        long? availableBytes = null)
    {
        token.ThrowIfCancellationRequested();
        if (options.JoinStrategy == JoinStrategy.BuildRight)
            return new("right", "fixed-right", null, null);
        if (left.Estimate is null || right.Estimate is null)
            return new("right", "unknown-input", null, null);

        var a = Cost(left.Estimate(token));
        var b = Cost(right.Estimate(token));
        if (a is null || b is null) return new("right", "unknown-input", a, b);
        // A residual predicate can reduce a seemingly large right side to zero.
        // A left-side upper bound is useful only against a known right row count.
        if (!b.ExactRows) return new("right", "uncertain-right", a, b);
        if (a.Rows > options.MaxStateRows) return new("right", "left-row-limit", a, b);
        if (b.Rows > options.MaxStateRows) return new("left", "right-row-limit", a, b);
        long memory = availableBytes ?? options.MaxMemoryBytes;
        if (a.BuildBytes > memory) return new("right", "left-memory-estimate", a, b);
        if (b.BuildBytes > memory) return new("left", "right-memory-estimate", a, b);
        // Avoid changing the existing probe order on a tie or small estimated savings.
        bool cheaper = a.BuildBytes < b.BuildBytes && a.BuildBytes <= b.BuildBytes - b.BuildBytes / 4;
        return cheaper ? new("left", "lower-build-cost", a, b) : new("right", "prefer-right", a, b);
    }

    internal static JoinDecision ChooseSpill(Relation left, Relation right, EngineOptions options, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (options.JoinStrategy == JoinStrategy.BuildRight)
            return new("right", "fixed-right", null, null);
        if (right.Estimate is null) return new("right", "unknown-input", null, null);

        // A join chain can lose its probe bound while retaining an exact
        // build estimate. Keep that cost for spill partition sizing.
        var estimate = left.Estimate?.Invoke(token);
        var a = Cost(estimate);
        var b = Cost(right.Estimate(token));
        if (a is null || b is null) return new("right", "unknown-input", a, b);
        if (!b.ExactRows) return new("right", "uncertain-right", a, b);

        // Both orientations can exceed the resident budget. Require a wider margin
        // for a lookup prediction because duplicate keys can amplify the prefix.
        if (estimate is { PredictedRows: long rows, PredictedBytes: long bytes })
        {
            a = Cost(new(rows, bytes, false, estimate.Source))! with { IsPrediction = true };
            bool range = estimate.Source == "parquet-footer";
            long threshold = range ? b.BuildBytes - b.BuildBytes / 4 : b.BuildBytes / 2;
            return a.BuildBytes < b.BuildBytes && a.BuildBytes <= threshold
                ? new("left", range ? "selective-range" : "smaller-lookup-prefix", a, b)
                : new("right", "prefer-right", a, b);
        }
        return a.BuildBytes < b.BuildBytes && a.BuildBytes <= b.BuildBytes - b.BuildBytes / 4
            ? new("left", "lower-build-cost", a, b) : new("right", "prefer-right", a, b);
    }

    internal static JoinCost? Cost(RelationEstimate? estimate)
    {
        if (estimate is not { Rows: >= 0, Bytes: >= 0 }) return null;
        const int perRow = KeyBytes + RowBytes;
        long total = estimate.Rows > (long.MaxValue - estimate.Bytes) / perRow
            ? long.MaxValue : estimate.Bytes + perRow * estimate.Rows;
        return new(estimate.Rows, estimate.Bytes, total, estimate.ExactRows, estimate.Source);
    }
}
