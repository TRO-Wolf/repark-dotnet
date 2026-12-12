using System.Text.Json;

namespace QEngine;

public static partial class QueryEngine
{
    // A semi/anti join exposes only probe columns. A parent projection or aggregate can
    // therefore narrow a file scan without resolving ambiguous two-sided output names.
    // Preserve both sets of residual filters at their original positions.
    private static Relation? BindExistencePipeline(JsonElement root, Func<JsonElement, Relation> bind,
        IReadOnlyDictionary<string, string> sources, EngineOptions options, IcebergDeletePlan icebergDeletes)
    {
        var join = root.GetProperty("input");
        var residuals = new Stack<JsonElement>();
        while (join.GetProperty("op").GetString() == "filter")
        {
            residuals.Push(join.GetProperty("predicate"));
            join = join.GetProperty("input");
        }
        if (join.GetProperty("op").GetString() != "join" ||
            join.GetProperty("how").GetString() is not ("left_semi" or "left_anti")) return null;

        var probe = join.GetProperty("left");
        if (probe.GetProperty("op").GetString() is not ("parquet" or "snapshot" or "filter")) return null;
        string? operation = root.GetProperty("op").GetString();
        var required = RequiredColumns(root, operation);
        if (required is null) return null; // SELECT * must keep the complete schema.
        foreach (var filter in residuals) CollectColumnNames(filter, required);
        var scanColumns = new HashSet<string>(required, StringComparer.Ordinal);
        foreach (var key in join.GetProperty("keys").EnumerateArray())
            scanColumns.Add(key.GetString() ?? throw new ArgumentException("Expected a join key name."));

        // Only a blocking consumer permits reading across row-group boundaries.
        bool fullScan = operation == "aggregate" && residuals.Count == 0 && options.SpillDirectory is null;
        var left = BindScanPipeline(probe, sources, options, icebergDeletes, fullScan, scanColumns);
        if (left is null) return null;
        var relation = RelationalOps.Join(join, bind, options, left, required);
        foreach (var predicate in residuals) relation = Filter(relation, predicate, options);
        return operation == "aggregate"
            ? RelationalOps.Aggregate(root, relation, options)
            : Project(relation, root.GetProperty("columns"), options);
    }
}
