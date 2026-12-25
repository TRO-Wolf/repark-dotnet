using System.Linq.Expressions;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergRowMutation
{
    internal static BoundSqlMerge BindSqlMerge(JsonElement clause, Schema target, Schema source, int maxValueBytes,
        IcebergSchema? targetIcebergSchema = null)
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxValueBytes);
        ValidateSqlMergeTree(clause);
        return new BoundSqlMerge(clause, target, source, maxValueBytes, targetIcebergSchema);
    }

    internal sealed class BoundSqlMerge
    {
        internal int[] TargetKeys { get; }
        internal int[] SourceKeys { get; }
        internal Schema JoinedSchema { get; }
        internal bool HasMatched { get; }
        internal bool HasInsert { get; }
        internal bool HasNotMatchedBySource { get; }
        internal Func<RecordBatch, int, bool?>? TargetOnFilter { get; }
        internal Func<RecordBatch, int, bool?>? SourceOnFilter { get; }
        internal JsonElement? TargetOnFilterPredicate { get; }
        private readonly MergeAction[] actions;
        private readonly UpdateExpressionBudget state;
        private readonly int targetColumns;
        private CancellationToken token;

        internal BoundSqlMerge(JsonElement clause, Schema target, Schema source, int maxValueBytes,
            IcebergSchema? targetIcebergSchema = null)
        {
            if (!clause.TryGetProperty("version", out var versionNode) || versionNode.ValueKind != JsonValueKind.Number ||
                !versionNode.TryGetInt32(out int version) || version is not (1 or 2 or 3))
                throw new ArgumentException("Unsupported SQL MERGE clause version.");
            bool hasOnFilter = version == 3 && clause.TryGetProperty("onFilter", out var onFilterNode) && onFilterNode.ValueKind != JsonValueKind.Null;
            if (version == 1)
                RequireMergeProperties(clause, "version", "targetAlias", "sourceAlias", "targetKey", "sourceKey", "clauses");
            else if (version == 2)
                RequireMergeProperties(clause, "version", "targetAlias", "sourceAlias", "targetKeys", "sourceKeys", "clauses");
            else
                RequireMergeProperties(clause, hasOnFilter
                    ? ["version", "targetAlias", "sourceAlias", "targetKeys", "sourceKeys", "clauses", "onFilter"]
                    : ["version", "targetAlias", "sourceAlias", "targetKeys", "sourceKeys", "clauses"]);
            string targetAlias = MergeString(clause, "targetAlias"), sourceAlias = MergeString(clause, "sourceAlias");
            if (targetAlias.Length > 1024 || sourceAlias.Length > 1024 || targetAlias.Any(char.IsControl) ||
                sourceAlias.Any(char.IsControl) || targetAlias.Equals(sourceAlias, StringComparison.OrdinalIgnoreCase))
                throw new ArgumentException("SQL MERGE requires distinct valid target/source aliases.");
            RequireMergeSchema(target);
            RequireMergeSchema(source);
            TargetKeys = version == 1 ? [MergeColumn(target, MergeString(clause, "targetKey"))] :
                MergeKeyColumns(clause.GetProperty("targetKeys"), target, minKeys: version == 2 ? 2 : 1);
            SourceKeys = version == 1 ? [MergeColumn(source, MergeString(clause, "sourceKey"))] :
                MergeKeyColumns(clause.GetProperty("sourceKeys"), source, minKeys: version == 2 ? 2 : 1);
            if (TargetKeys.Length != SourceKeys.Length)
                throw new ArgumentException("SQL MERGE target/source key counts differ.");
            for (int pair = 0; pair < TargetKeys.Length; pair++)
            {
                var type = target.GetFieldByIndex(TargetKeys[pair]).DataType;
                if (!IsSupportedMergeKeyType(type) ||
                    !ArrowValues.SameType(type, source.GetFieldByIndex(SourceKeys[pair]).DataType))
                    throw new ArgumentException("SQL MERGE key pairs require identical supported key types.");
            }
            targetColumns = target.FieldsList.Count;
            JoinedSchema = new Schema(target.FieldsList.Concat(source.FieldsList).Select((field, index) =>
                new Field($"__qengine_merge_{index}", field.DataType, true)), null);
            state = new UpdateExpressionBudget(maxValueBytes);
            if (hasOnFilter)
            {
                BindOnFilters(clause.GetProperty("onFilter"), target, source, targetAlias, sourceAlias, state,
                    out var targetOnFilter, out var sourceOnFilter, out var targetOnPred);
                TargetOnFilter = targetOnFilter;
                SourceOnFilter = sourceOnFilter;
                TargetOnFilterPredicate = targetOnPred;
            }
            var icebergFieldsByName = targetIcebergSchema?.Fields.ToDictionary(f => f.Name, StringComparer.Ordinal);
            var clauses = clause.GetProperty("clauses");
            if (clauses.ValueKind != JsonValueKind.Array || clauses.GetArrayLength() is < 1 or > 32)
                throw new ArgumentException("SQL MERGE requires 1 to 32 WHEN clauses.");
            var bound = new List<MergeAction>();
            bool matchedClosed = false, unmatchedClosed = false, bySourceClosed = false;
            foreach (var item in clauses.EnumerateArray())
            {
                string action = MergeString(item, "action");
                if (item.GetProperty("matched").ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                    throw new ArgumentException("SQL MERGE matched flag must be boolean.");
                bool matched = item.GetProperty("matched").GetBoolean();
                bool bySource = false;
                if (item.TryGetProperty("notMatchedBySource", out var bySourceNode))
                {
                    if (version < 3 || bySourceNode.ValueKind != JsonValueKind.True || matched)
                        throw new ArgumentException("Invalid notMatchedBySource flag on SQL MERGE clause.");
                    bySource = true;
                }
                if (matched ? matchedClosed : bySource ? bySourceClosed : unmatchedClosed)
                    throw new ArgumentException("SQL MERGE clause is unreachable after an unconditional clause of the same kind.");
                if ((matched || bySource) ? action is not ("update" or "delete") : action != "insert")
                    throw new ArgumentException("SQL MERGE action does not match its WHEN kind.");
                bool star = item.TryGetProperty("star", out var starNode);
                var expectedProps = new List<string> { "matched", "condition", "action" };
                if (bySource) expectedProps.Add("notMatchedBySource");
                if (action != "delete") expectedProps.Add(star ? "star" : "assignments");
                RequireMergeProperties(item, expectedProps.ToArray());
                if (star && (starNode.ValueKind != JsonValueKind.True || bySource))
                    throw new ArgumentException("SQL MERGE star must be true and is unsupported for NOT MATCHED BY SOURCE.");
                var condition = item.GetProperty("condition");
                Func<RecordBatch, int, bool?>? test = null;
                if (condition.ValueKind != JsonValueKind.Null)
                {
                    var expression = ResolveMergeExpression(condition, target, source, JoinedSchema,
                        targetAlias, sourceAlias, allowTarget: matched || bySource, allowSource: !bySource);
                    var predicate = ScalarExpression.Bind(expression, JoinedSchema);
                    if (predicate.Type is not BooleanType)
                        throw new ArgumentException("SQL MERGE WHEN condition must be boolean.");
                    test = (predicate with { Body = new UpdateExpressionGuard(state).Visit(predicate.Body)! }).CompilePredicate();
                }
                bool unconditional = condition.ValueKind == JsonValueKind.Null ||
                    condition.ValueKind == JsonValueKind.Object && condition.GetPropertyCount() == 1 &&
                    condition.TryGetProperty("lit", out var literal) && literal.ValueKind == JsonValueKind.True;
                if (matched) { matchedClosed |= unconditional; HasMatched = true; }
                else if (bySource) { bySourceClosed |= unconditional; HasNotMatchedBySource = true; }
                else { unmatchedClosed |= unconditional; HasInsert = true; }
                var assignments = new List<MergeAssignment>();
                var names = new HashSet<string>(StringComparer.Ordinal);
                if (star)
                {
                    if (targetColumns > 128) throw new ArgumentException("SQL MERGE exceeds 128 assignments.");
                    for (int column = 0; column < targetColumns; column++)
                    {
                        var field = target.GetFieldByIndex(column);
                        int sourceColumn = MergeColumn(source, field.Name);
                        var expression = JsonSerializer.SerializeToElement(new { col = JoinedSchema.GetFieldByIndex(targetColumns + sourceColumn).Name });
                        assignments.Add(BindMergeAssignment(column, expression, field, JoinedSchema, state));
                    }
                }
                else if (action != "delete")
                {
                    var items = item.GetProperty("assignments");
                    if (items.ValueKind != JsonValueKind.Array || items.GetArrayLength() is < 1 or > 128)
                        throw new ArgumentException("SQL MERGE requires 1 to 128 assignments.");
                    foreach (var assignment in items.EnumerateArray())
                    {
                        RequireMergeProperties(assignment, "name", "expr");
                        string name = MergeString(assignment, "name");
                        if (!names.Add(name)) throw new ArgumentException($"Duplicate SQL MERGE assignment '{name}'.");
                        int column = MergeColumn(target, name);
                        var expression = ResolveMergeExpression(assignment.GetProperty("expr"), target, source,
                            JoinedSchema, targetAlias, sourceAlias, allowTarget: matched || bySource, allowSource: !bySource);
                        assignments.Add(BindMergeAssignment(column, expression, target.GetFieldByIndex(column), JoinedSchema, state));
                    }
                    if (action == "insert" && names.Count != targetColumns)
                    {
                        for (int column = 0; column < targetColumns; column++)
                        {
                            var field = target.GetFieldByIndex(column);
                            if (names.Contains(field.Name)) continue;
                            object? defaultVal = null;
                            if (icebergFieldsByName is not null &&
                                icebergFieldsByName.TryGetValue(field.Name, out var iceField) &&
                                iceField.WriteDefault is { } wd)
                            {
                                var decoded = IcebergDefaultValues.Decode(iceField.Type, wd);
                                defaultVal = decoded is Guid g && field.DataType is FixedSizeBinaryType
                                    ? g.ToByteArray(bigEndian: true) : decoded;
                            }
                            if (defaultVal is null && !field.IsNullable)
                                throw new ArgumentException($"SQL MERGE INSERT omits required column '{field.Name}'.");
                            object? captured = defaultVal;
                            assignments.Add(new MergeAssignment(column, field.Name, !field.IsNullable, (_, _) => captured));
                        }
                    }
                }
                var kind = matched ? MergeClauseKind.Matched : bySource ? MergeClauseKind.NotMatchedBySource : MergeClauseKind.NotMatched;
                bound.Add(new MergeAction(kind, action, test, assignments.ToArray()));
            }
            actions = bound.ToArray();
        }

        internal void Begin(ResourceAccount memory, CancellationToken cancellation)
        {
            ArgumentNullException.ThrowIfNull(memory);
            token = cancellation;
            state.Begin(memory, cancellation);
        }

        internal string Apply(RecordBatch joined, int row, bool matched, object?[] output) =>
            ApplyKind(joined, row, matched ? MergeClauseKind.Matched : MergeClauseKind.NotMatched, output);

        internal string ApplyNotMatchedBySource(RecordBatch joined, int row, object?[] output) =>
            ApplyKind(joined, row, MergeClauseKind.NotMatchedBySource, output);

        private string ApplyKind(RecordBatch joined, int row, MergeClauseKind kind, object?[] output)
        {
            token.ThrowIfCancellationRequested();
            if (output.Length != targetColumns && output.Length != targetColumns + 2)
                throw new ArgumentException("SQL MERGE output width differs from the target schema.");
            foreach (var action in actions)
            {
                if (action.Kind != kind || action.Test is not null && action.Test(joined, row) != true) continue;
                foreach (var assignment in action.Assignments)
                {
                    token.ThrowIfCancellationRequested();
                    object? value = assignment.Value(joined, row);
                    if (value is null && assignment.Required)
                        throw new ArgumentException($"SQL MERGE produced NULL for required column '{assignment.Name}'.");
                    output[assignment.Column] = value;
                }
                return action.Action;
            }
            return "keep";
        }
    }

    private enum MergeClauseKind { Matched, NotMatched, NotMatchedBySource }

    private static bool IsSupportedMergeKeyType(IArrowType type) =>
        type is Int8Type or Int16Type or Int32Type or Int64Type or StringType or
        Date32Type or TimestampType or Decimal128Type or BinaryType or FixedSizeBinaryType;

    private static void BindOnFilters(JsonElement onFilter, Schema target, Schema source,
        string targetAlias, string sourceAlias, UpdateExpressionBudget state,
        out Func<RecordBatch, int, bool?>? targetFilter,
        out Func<RecordBatch, int, bool?>? sourceFilter,
        out JsonElement? targetPredicate)
    {
        var targetParts = new List<JsonNode>();
        var sourceParts = new List<JsonNode>();
        SplitConjuncts(JsonNode.Parse(onFilter.GetRawText())!);

        targetFilter = null;
        sourceFilter = null;
        targetPredicate = null;

        if (targetParts.Count > 0)
        {
            JsonNode combined = CombineAnd(targetParts);
            StripQualifier(combined, targetAlias);
            var elem = JsonSerializer.SerializeToElement(combined);
            ValidatePredicate(elem);
            var bound = ScalarExpression.Bind(elem, target);
            if (bound.Type is not BooleanType)
                throw new ArgumentException("SQL MERGE ON target filter must be boolean.");
            targetFilter = (bound with { Body = new UpdateExpressionGuard(state).Visit(bound.Body)! }).CompilePredicate();
            targetPredicate = elem;
        }
        if (sourceParts.Count > 0)
        {
            JsonNode combined = CombineAnd(sourceParts);
            StripQualifier(combined, sourceAlias);
            var elem = JsonSerializer.SerializeToElement(combined);
            ValidatePredicate(elem);
            var bound = ScalarExpression.Bind(elem, source);
            if (bound.Type is not BooleanType)
                throw new ArgumentException("SQL MERGE ON source filter must be boolean.");
            sourceFilter = (bound with { Body = new UpdateExpressionGuard(state).Visit(bound.Body)! }).CompilePredicate();
        }

        void SplitConjuncts(JsonNode node)
        {
            if (node is JsonObject obj && obj["op"]?.GetValue<string>() == "and")
            {
                SplitConjuncts(obj["left"]!);
                SplitConjuncts(obj["right"]!);
                return;
            }
            var qualifiers = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            CollectQuals(node, qualifiers);
            if (qualifiers.Count == 1 && qualifiers.Contains(targetAlias))
                targetParts.Add(node);
            else if (qualifiers.Count == 1 && qualifiers.Contains(sourceAlias))
                sourceParts.Add(node);
            else
                throw new ArgumentException("SQL MERGE ON extra filters must reference either target or source alias exclusively.");
        }

        static void CollectQuals(JsonNode? cur, HashSet<string> quals)
        {
            if (cur is JsonObject obj)
            {
                if (obj.ContainsKey("col") && obj["qualifier"] is JsonValue q) { quals.Add(q.GetValue<string>()); return; }
                foreach (var kv in obj) CollectQuals(kv.Value, quals);
            }
            else if (cur is JsonArray arr)
            {
                foreach (var c in arr) CollectQuals(c, quals);
            }
        }

        static void StripQualifier(JsonNode? cur, string expectedAlias)
        {
            if (cur is JsonObject obj)
            {
                if (obj.ContainsKey("col") && obj["qualifier"] is JsonValue q)
                {
                    if (!q.GetValue<string>().Equals(expectedAlias, StringComparison.OrdinalIgnoreCase))
                        throw new ArgumentException($"Unexpected SQL MERGE ON filter alias '{q.GetValue<string>()}'.");
                    obj.Remove("qualifier");
                    return;
                }
                foreach (var kv in obj.ToArray()) StripQualifier(kv.Value, expectedAlias);
            }
            else if (cur is JsonArray arr)
            {
                foreach (var c in arr) StripQualifier(c, expectedAlias);
            }
        }

        static JsonNode CombineAnd(List<JsonNode> nodes)
        {
            JsonNode acc = nodes[0].DeepClone();
            for (int i = 1; i < nodes.Count; i++)
                acc = new JsonObject { ["op"] = "and", ["left"] = acc, ["right"] = nodes[i].DeepClone() };
            return acc;
        }
    }

    private sealed record MergeAssignment(int Column, string Name, bool Required, Func<RecordBatch, int, object?> Value);
    private sealed record MergeAction(MergeClauseKind Kind, string Action, Func<RecordBatch, int, bool?>? Test, MergeAssignment[] Assignments);

    private static MergeAssignment BindMergeAssignment(int column, JsonElement node, Field field, Schema joined,
        UpdateExpressionBudget state)
    {
        var value = ScalarExpression.BindCore(node, joined,
            allowStruct: node.TryGetProperty("col", out _) || ArrowValues.IsNested(field.DataType));
        if ((value.Type is NullType || value.Body is ConstantExpression { Value: null }) && !field.IsNullable)
            throw new ArgumentException($"SQL MERGE cannot assign NULL to required column '{field.Name}'.");
        if (!LosslessUpdateType(value.Type, field.DataType))
            throw new ArgumentException($"SQL MERGE expression must match column '{field.Name}' without a lossy conversion.");
        if (ArrowValues.IsNested(field.DataType))
        {
            if (value.Type is not NullType && value.Column < 0)
                throw new NotSupportedException("SQL MERGE nested payloads require a direct column reference or NULL.");
            int sourceCol = value.Column;
            return new(column, field.Name, !field.IsNullable, (batch, row) =>
                sourceCol < 0 ? null : StructColumns.ReadPayload(batch.Column(sourceCol), row));
        }
        var target = ScalarExpression.Reference(joined, column);
        Expression body = value.Type is NullType ? Expression.Block(value.Body, Expression.Constant(null, target.Body.Type)) :
            ArrowValues.SameType(value.Type, field.DataType) ? value.Body :
            ScalarExpression.Cast(value, field.DataType, tolerant: false).Body;
        body = new UpdateExpressionGuard(state).Visit(body)!;
        if (field.DataType is StringType)
            body = Expression.Call(Expression.Constant(state), nameof(UpdateExpressionBudget.Output), null, body);
        if (field.DataType is BinaryType || (field.DataType is FixedSizeBinaryType and not Decimal128Type))
            body = Expression.Call(Expression.Constant(state), nameof(UpdateExpressionBudget.OutputBinary), null, body);
        return new(column, field.Name, !field.IsNullable,
            new ScalarExpression(field.DataType, body, value.Nullable).CompileBoxedValue());
    }

    private static JsonElement ResolveMergeExpression(JsonElement expression, Schema target, Schema source, Schema joined,
        string targetAlias, string sourceAlias, bool allowTarget, bool allowSource = true)
    {
        var node = JsonNode.Parse(expression.GetRawText()) ?? throw new ArgumentException("SQL MERGE requires an expression object.");
        Resolve(node);
        var resolved = JsonSerializer.SerializeToElement(node);
        ValidatePredicate(resolved);
        return resolved;

        void Resolve(JsonNode current)
        {
            if (current is JsonArray array)
            {
                foreach (var child in array) if (child is not null) Resolve(child);
                return;
            }
            if (current is not JsonObject obj) return;
            if (obj.ContainsKey("col"))
            {
                if (obj.Any(property => property.Key is not ("col" or "qualifier")) ||
                    obj["col"] is not JsonValue nameNode || !nameNode.TryGetValue<string>(out string? name) || string.IsNullOrEmpty(name))
                    throw new ArgumentException("SQL MERGE column references require a name and optional alias.");
                int targetColumn = target.GetFieldIndex(name, StringComparer.Ordinal);
                int sourceColumn = source.GetFieldIndex(name, StringComparer.Ordinal);
                bool fromTarget;
                if (obj.ContainsKey("qualifier"))
                {
                    if (obj["qualifier"] is not JsonValue qualifier || !qualifier.TryGetValue<string>(out string? alias))
                        throw new ArgumentException("SQL MERGE column alias must be a string.");
                    fromTarget = string.Equals(alias, targetAlias, StringComparison.OrdinalIgnoreCase);
                    if (!fromTarget && !string.Equals(alias, sourceAlias, StringComparison.OrdinalIgnoreCase))
                        throw new ArgumentException($"Unknown SQL MERGE alias '{alias}'.");
                }
                else
                {
                    if (allowTarget && allowSource && targetColumn >= 0 && sourceColumn >= 0)
                        throw new ArgumentException($"Ambiguous SQL MERGE column '{name}'; qualify its target/source alias.");
                    fromTarget = allowTarget && targetColumn >= 0 && (!allowSource || sourceColumn < 0);
                }
                if (fromTarget && !allowTarget)
                    throw new ArgumentException("SQL MERGE INSERT conditions and values cannot reference target columns.");
                if (!fromTarget && !allowSource)
                    throw new ArgumentException("SQL MERGE NOT MATCHED BY SOURCE conditions and values cannot reference source columns.");
                int column = fromTarget ? targetColumn : sourceColumn;
                if (column < 0) throw new ArgumentException($"Unknown SQL MERGE column '{name}'.");
                obj["col"] = joined.GetFieldByIndex(fromTarget ? column : target.FieldsList.Count + column).Name;
                obj.Remove("qualifier");
            }
            foreach (var property in obj.ToArray()) if (property.Value is JsonObject or JsonArray) Resolve(property.Value);
        }
    }

    private static void RequireMergeSchema(Schema schema)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var field in schema.FieldsList)
        {
            if (string.IsNullOrEmpty(field.Name) || !names.Add(field.Name))
                throw new ArgumentException("SQL MERGE schemas require distinct nonempty field names.");
            if (!ArrowValues.IsPayloadSupported(field.DataType))
                throw new NotSupportedException("SQL MERGE does not support this column type.");
        }
    }

    private static int MergeColumn(Schema schema, string name)
    {
        int column = schema.GetFieldIndex(name, StringComparer.Ordinal);
        return column >= 0 ? column : throw new ArgumentException($"Unknown SQL MERGE column '{name}'.");
    }

    private static int[] MergeKeyColumns(JsonElement node, Schema schema, int minKeys = 2)
    {
        if (node.ValueKind != JsonValueKind.Array || node.GetArrayLength() < minKeys || node.GetArrayLength() > 8)
            throw new ArgumentException($"SQL MERGE requires {minKeys} to 8 key pairs.");
        var columns = new List<int>();
        var used = new HashSet<int>();
        foreach (var key in node.EnumerateArray())
        {
            if (key.ValueKind != JsonValueKind.String || string.IsNullOrWhiteSpace(key.GetString()))
                throw new ArgumentException("SQL MERGE key names must be nonempty strings.");
            int column = MergeColumn(schema, key.GetString()!);
            if (!used.Add(column)) throw new ArgumentException("SQL MERGE cannot reuse a target or source key column.");
            columns.Add(column);
        }
        return columns.ToArray();
    }

    private static string MergeString(JsonElement node, string property) =>
        node.ValueKind == JsonValueKind.Object && node.TryGetProperty(property, out var value) &&
        value.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(value.GetString())
            ? value.GetString()! : throw new ArgumentException($"SQL MERGE requires a nonempty '{property}' string.");

    private static void RequireMergeProperties(JsonElement node, params string[] properties)
    {
        if (node.ValueKind != JsonValueKind.Object || node.GetPropertyCount() != properties.Length ||
            node.EnumerateObject().Any(property => !properties.Contains(property.Name, StringComparer.Ordinal)) ||
            properties.Any(property => !node.TryGetProperty(property, out _)))
            throw new ArgumentException("SQL MERGE clause contains missing, unknown, or duplicate properties.");
    }

    private static void ValidateSqlMergeTree(JsonElement clause)
    {
        if (clause.ValueKind != JsonValueKind.Object || Encoding.UTF8.GetByteCount(clause.GetRawText()) > 262_144)
            throw new ArgumentException("SQL MERGE clause must be an object of at most 256 KiB.");
        int nodes = 0;
        Visit(clause, 0);
        void Visit(JsonElement node, int depth)
        {
            if (++nodes > 8192 || depth > 64) throw new ArgumentException("SQL MERGE clause exceeds its expression limit.");
            if (node.ValueKind == JsonValueKind.Array)
                foreach (var child in node.EnumerateArray()) Visit(child, depth + 1);
            if (node.ValueKind != JsonValueKind.Object) return;
            var names = new HashSet<string>(StringComparer.Ordinal);
            foreach (var property in node.EnumerateObject())
            {
                if (!names.Add(property.Name)) throw new ArgumentException("SQL MERGE clause contains duplicate properties.");
                Visit(property.Value, depth + 1);
            }
        }
    }
}
