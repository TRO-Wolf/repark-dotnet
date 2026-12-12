using System.Text.Json;
using Apache.Arrow;

namespace QEngine;

internal static partial class FilterKernel
{
    // Called only for a fully validated mask tree. Treat an unavailable
    // condition as TRUE. AND can keep either side, OR requires both. Never
    // weaken a condition under NOT. The original predicate runs after joining.
    internal static SelectIndices? NecessaryFilter(JsonElement predicate, Schema schema, bool batchPredicates)
    {
        var mask = Derive(predicate, out bool extended);
        return mask is null ? null : SelectMask(mask, extended);

        EvaluateMask? Derive(JsonElement node, out bool typed)
        {
            typed = false;
            string? op = node.GetProperty("op").GetString();
            if (op is "and" or "or")
            {
                if (batchPredicates && op == "or" && StringMask(node, schema) is { } membership)
                {
                    typed = true;
                    return membership;
                }
                var left = Derive(node.GetProperty("left"), out bool leftTyped);
                if (left is null && op == "or") return null;
                var right = Derive(node.GetProperty("right"), out bool rightTyped);
                if (right is null && op == "or") return null;
                typed = leftTyped || rightTyped;
                return left is null || right is null ? left ?? right : Combine(op, left, right);
            }
            if (!Available(node)) return null;
            return TryMask(node, schema, batchPredicates, ref typed);
        }

        bool Available(JsonElement node)
        {
            if (node.TryGetProperty("col", out var name))
                return schema.GetFieldIndex(name.GetString(), StringComparer.Ordinal) >= 0;
            if (node.TryGetProperty("lit", out _)) return true;
            if (node.GetProperty("op").GetString() == "not") return Available(node.GetProperty("arg"));
            return Available(node.GetProperty("left")) && Available(node.GetProperty("right"));
        }
    }
}
