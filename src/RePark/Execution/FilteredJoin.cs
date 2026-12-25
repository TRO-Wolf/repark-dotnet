using System.Text.Json;

namespace QEngine;

public static partial class QueryEngine
{
    private static Relation? BindFilteredParquetAggregate(JsonElement aggregate,
        IReadOnlyDictionary<string, string> sources, EngineOptions options,
        List<Func<CancellationToken, JoinExplanation>> joins)
    {
        var filter = aggregate.GetProperty("input");
        if (filter.GetProperty("op").GetString() != "filter") return null;
        var join = filter.GetProperty("input");
        if (join.GetProperty("op").GetString() != "join" || join.GetProperty("how").GetString() != "inner" ||
            !DirectFile(join.GetProperty("left")) || !DirectFile(join.GetProperty("right"))) return null;

        // Resolve the full join first. Projection must never hide a duplicate
        // name, mismatched key type or invalid predicate on the original inputs.
        var needed = RequiredColumns(aggregate, "aggregate")!;
        var predicate = filter.GetProperty("predicate");
        var referenced = new HashSet<string>(StringComparer.Ordinal);
        CollectColumnNames(predicate, referenced);
        needed.UnionWith(referenced);
        foreach (var key in join.GetProperty("keys").EnumerateArray())
            needed.Add(key.GetString() ?? throw new ArgumentException("Expected a join key name."));
        var input = BindFilteredJoin(filter, Bind, options, joins, Narrow);
        return input is null ? null : RelationalOps.Aggregate(aggregate, input, options);

        static bool DirectFile(JsonElement node) => node.GetProperty("op").GetString() == "parquet" &&
            !node.TryGetProperty("iceberg", out _);

        string PathFor(JsonElement node)
        {
            string? name = node.GetProperty("name").GetString();
            return name is not null && sources.TryGetValue(name, out var path) ? path :
                throw new ArgumentException($"Unknown Parquet table '{name}'.");
        }

        Relation Bind(JsonElement node) => ParquetScan.Bind(PathFor(node), null, null, options.BatchSize,
            parallelism: options.ParquetParallelism);

        Relation Narrow(JsonElement node, Relation original)
        {
            var columns = original.Schema.FieldsList.Select(f => f.Name).Where(needed.Contains)
                .ToHashSet(StringComparer.Ordinal);
            // Only a complete single-side predicate can be passed to the
            // footer. Mixed expressions still have the normal residual masks.
            return ParquetScan.ProjectJoinSide(PathFor(node), original, columns,
                referenced.IsSubsetOf(columns) ? predicate : null, options);
        }
    }

    private static Relation? BindFilteredJoin(JsonElement filter, Func<JsonElement, Relation> bind,
        EngineOptions options, List<Func<CancellationToken, JoinExplanation>> joins,
        Func<JsonElement, Relation, Relation>? narrow = null)
    {
        var node = filter.GetProperty("input");
        if (node.GetProperty("op").GetString() != "join" || node.GetProperty("how").GetString() != "inner" ||
            !SimpleInput(node.GetProperty("left")) || !SimpleInput(node.GetProperty("right"))) return null;

        var left = bind(node.GetProperty("left"));
        var right = bind(node.GetProperty("right"));
        var keys = node.GetProperty("keys").EnumerateArray().Select(k =>
            k.GetString() ?? throw new ArgumentException("Expected a join key name.")).ToArray();
        var joined = RelationalOps.InnerJoin(left, right, keys, options);
        var predicate = filter.GetProperty("predicate");
        // Validate the original expression before deriving anything. A checked
        // cast or arithmetic error must not disappear when a row is pruned.
        var residual = FilterKernel.BindChecked(predicate, joined.Schema, options.BatchPredicates, out bool total);
        if (total)
        {
            if (narrow is not null)
            {
                left = narrow(node.GetProperty("left"), left);
                right = narrow(node.GetProperty("right"), right);
                joined = RelationalOps.InnerJoin(left, right, keys, options);
                residual = FilterKernel.BindChecked(predicate, joined.Schema, options.BatchPredicates, out _);
            }
            var l = FilterKernel.NecessaryFilter(predicate, left.Schema, options.BatchPredicates);
            var r = FilterKernel.NecessaryFilter(predicate, right.Schema, options.BatchPredicates);
            if (l is not null || r is not null)
                joined = RelationalOps.InnerJoin(l is null ? left : FilterRows(left, l, beforeJoin: true),
                    r is null ? right : FilterRows(right, r, beforeJoin: true), keys, options);
        }
        if (joined.PredictJoin is { } predict) joins.Add(ct => new([predict(ct)], []));
        return FilterRows(joined, residual);
    }

    // Do not cross a join chain, a cardinality-changing operator, or a computed
    // projection. Any pre-existing filter still runs first on its own input.
    private static bool SimpleInput(JsonElement node)
    {
        while (true)
        {
            switch (node.GetProperty("op").GetString())
            {
                case "scan" or "parquet" or "snapshot": return true;
                case "project":
                    if (node.GetProperty("columns").EnumerateArray().Any(c =>
                        !c.TryGetProperty("expr", out var expr) || !expr.TryGetProperty("col", out _))) return false;
                    break;
                case "filter":
                    if (!SimpleCondition(node.GetProperty("predicate"))) return false;
                    break;
                default: return false;
            }
            node = node.GetProperty("input");
        }

        static bool SimpleCondition(JsonElement expression)
        {
            if (!expression.TryGetProperty("op", out var op)) return false;
            return op.GetString() switch
            {
                "and" or "or" => SimpleCondition(expression.GetProperty("left")) && SimpleCondition(expression.GetProperty("right")),
                "eq" or "ne" or "lt" or "le" or "gt" or "ge" =>
                    Value(expression.GetProperty("left")) && Value(expression.GetProperty("right")),
                _ => false
            };
        }

        static bool Value(JsonElement expression) =>
            expression.TryGetProperty("col", out _) || expression.TryGetProperty("lit", out _);
    }
}
