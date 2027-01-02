using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // A capability carried only by plain aliases and fully supported count
    // filters. The ordinary relation remains intact until a key-only consumer
    // proves that no count values need to be materialized.
    internal sealed class DistinctCountPlan
    {
        private readonly Relation input;
        private readonly int[] groupKeys, columns;
        private readonly Schema schema;
        private readonly EngineOptions options;
        private readonly CountCondition? condition;
        private readonly bool clusteredEligible;

        internal DistinctCountPlan(Relation input, int[] groupKeys, Schema output, EngineOptions options)
            : this(input, groupKeys, output, options, Enumerable.Range(0, output.FieldsList.Count).ToArray(), null,
                output.FieldsList.Count == 2) { }

        private DistinctCountPlan(Relation input, int[] groupKeys, Schema schema, EngineOptions options,
            int[] columns, CountCondition? condition, bool clusteredEligible)
        {
            this.input = input;
            this.groupKeys = groupKeys;
            this.schema = schema;
            this.options = options;
            this.columns = columns;
            this.condition = condition;
            this.clusteredEligible = clusteredEligible;
        }

        internal bool CanReduce => condition is not null && columns.Length > 0 &&
            columns.All(column => column < groupKeys.Length);

        internal DistinctCountPlan Project(Schema output, int[] ordinals) =>
            new(input, groupKeys, output, options, ordinals.Select(column => columns[column]).ToArray(), condition,
                clusteredEligible);

        internal DistinctCountPlan? Filter(JsonElement predicate)
        {
            var next = CountCondition.TryBind(predicate, schema, columns, groupKeys.Length);
            if (next is null) return null;
            if (condition is not null) next = condition.And(next);
            return next is null ? null : new(input, groupKeys, schema, options, columns, next, clusteredEligible);
        }

        internal Relation Reduce()
        {
            var outputKeys = columns.Select(column => groupKeys[column]).ToArray();
            // A key can be projected repeatedly, including through different
            // aliases of the same source. Build each physical column once so
            // the projection cannot increase the reducer's memory requirement.
            if (outputKeys.Length > 2 || outputKeys.Length == 2 && outputKeys[0] == outputKeys[1])
            {
                var keys = outputKeys.Distinct().ToArray();
                var first = keys.Select(key => System.Array.IndexOf(outputKeys, key)).ToArray();
                var unique = new Schema(first.Select(index => schema[index]), null);
                var reduced = Project(unique, first).Reduce();
                var aliases = outputKeys.Select(key => System.Array.IndexOf(keys, key)).ToArray();
                return QueryEngine.ProjectColumns(reduced, schema.FieldsList.ToList(), aliases) with
                    { IsFilteredDistinctCount = true };
            }
            Relation result;
            if (options.SpillDirectory is null)
                result = HashIntegerDistinctCount(input, groupKeys, schema, options, condition, outputKeys,
                    clusteredEligible);
            else
            {
                var ordering = groupKeys.Distinct().Concat(new[] { 0, 1 }.Except(groupKeys))
                    .Select(column => new SortKey(column, false)).ToArray();
                result = new Relation(schema, token => Read(token, null))
                {
                    ReadProbe = groupKeys.Length == 1 && outputKeys.Length == 1
                        ? (probe, token) => Read(token, probe.Ordinal == 0 ? probe.ContainsInteger : null) : null
                };

                IEnumerable<RecordBatch> Read(CancellationToken token, Func<long, bool>? contains) =>
                    ReadIntegerDistinctCount(input, groupKeys, schema, ordering, options, token, condition,
                        outputKeys, contains);
            }
            int key = groupKeys.Length == 1 ? System.Array.IndexOf(columns, 0) : -1;
            return result with { UniqueKey = key >= 0 ? key : null, IsFilteredDistinctCount = true };
        }
    }

    // Counts are non-null Int64 values. Bound the accepted expression tree and
    // require complete predicates, so arithmetic, casts, nulls and key filters
    // retain their normal evaluation and error order.
    internal sealed class CountCondition
    {
        private const int MaxNodes = 64;
        private const byte OpDelegate = 0, OpEq = 1, OpNe = 2, OpLt = 3, OpLe = 4, OpGt = 5, OpGe = 6;
        private readonly Func<long, bool>? test;
        private readonly byte simpleOp;
        private readonly long simpleTarget;
        private readonly int nodes;

        private CountCondition(Func<long, bool> test, int nodes) => (this.test, this.nodes) = (test, nodes);
        private CountCondition(byte simpleOp, long simpleTarget, int nodes) =>
            (this.simpleOp, this.simpleTarget, this.nodes) = (simpleOp, simpleTarget, nodes);

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
        internal bool Matches(long count) => simpleOp switch
        {
            OpEq => count == simpleTarget,
            OpNe => count != simpleTarget,
            OpLt => count < simpleTarget,
            OpLe => count <= simpleTarget,
            OpGt => count > simpleTarget,
            OpGe => count >= simpleTarget,
            _ => test!(count)
        };

        internal CountCondition? And(CountCondition other) => nodes + other.nodes + 1 > MaxNodes
            ? null : new(count => Matches(count) && other.Matches(count), nodes + other.nodes + 1);

        internal static CountCondition? TryBind(JsonElement predicate, Schema schema, int[] columns, int keys)
        {
            int nodes = 0;
            byte topOp = OpDelegate;
            long topTarget = 0;
            var body = Parse(predicate, isRoot: true);
            if (body is null && topOp == OpDelegate) return null;
            return topOp != OpDelegate ? new(topOp, topTarget, nodes) : new(body!, nodes);

            Func<long, bool>? Parse(JsonElement node, bool isRoot = false)
            {
                if (++nodes > MaxNodes || node.ValueKind != JsonValueKind.Object ||
                    !node.TryGetProperty("op", out var operation) || operation.ValueKind != JsonValueKind.String)
                    return null;
                string? op = operation.GetString();
                if (op == "not")
                {
                    if (!node.TryGetProperty("arg", out var argument)) return null;
                    return Parse(argument) is { } inner ? count => !inner(count) : null;
                }
                if (!node.TryGetProperty("left", out var left) || !node.TryGetProperty("right", out var right))
                    return null;
                if (op is "and" or "or")
                {
                    var lhs = Parse(left);
                    var rhs = Parse(right);
                    return lhs is null || rhs is null ? null : op == "and"
                        ? count => lhs(count) && rhs(count) : count => lhs(count) || rhs(count);
                }
                if (op is not ("eq" or "ne" or "lt" or "le" or "gt" or "ge")) return null;
                bool forward = IsCount(left) && IntegerLiteral(right, out _);
                if (!forward && !(IntegerLiteral(left, out _) && IsCount(right))) return null;
                IntegerLiteral(forward ? right : left, out long value);
                byte kind = (op, forward) switch
                {
                    ("eq", _) => OpEq,
                    ("ne", _) => OpNe,
                    ("lt", true) or ("gt", false) => OpLt,
                    ("le", true) or ("ge", false) => OpLe,
                    ("gt", true) or ("lt", false) => OpGt,
                    _ => OpGe
                };
                if (isRoot)
                {
                    topOp = kind;
                    topTarget = value;
                    return null;
                }
                return kind switch
                {
                    OpEq => count => count == value,
                    OpNe => count => count != value,
                    OpLt => count => count < value,
                    OpLe => count => count <= value,
                    OpGt => count => count > value,
                    _ => count => count >= value
                };
            }

            bool IsCount(JsonElement node)
            {
                if (node.ValueKind != JsonValueKind.Object || !node.TryGetProperty("col", out var name) ||
                    name.ValueKind != JsonValueKind.String || node.TryGetProperty("op", out _) ||
                    node.TryGetProperty("lit", out _)) return false;
                int column = schema.GetFieldIndex(name.GetString()!, StringComparer.Ordinal);
                return column >= 0 && columns[column] >= keys && schema[column].DataType is Int64Type &&
                    !schema[column].IsNullable;
            }

            static bool IntegerLiteral(JsonElement node, out long value)
            {
                value = 0;
                return node.ValueKind == JsonValueKind.Object && !node.TryGetProperty("op", out _) &&
                    !node.TryGetProperty("col", out _) && node.TryGetProperty("lit", out var literal) &&
                    literal.ValueKind == JsonValueKind.Number && literal.TryGetInt64(out value);
            }
        }
    }
}
