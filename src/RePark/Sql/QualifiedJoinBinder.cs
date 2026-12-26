using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static class QualifiedJoinBinder
{
    private sealed record ScopedColumn(int SourceIndex, string? Alias, string VisibleName, string InternalName, bool Hidden, bool Virtual = false);
    private sealed record OutputColumn(string OutputName, JsonObject Expression, string? DirectInternal);

    internal static Relation Bind(JsonElement node, Func<JsonElement, Relation> bind, EngineOptions options)
    {
        int nextSource = 0;
        int nextKey = 0;
        var (current, scope) = BindJoinTree(node.GetProperty("input"), bind, options, ref nextSource, ref nextKey);

        if (node.TryGetProperty("where", out var whereEl))
        {
            var whereJson = RewriteExpression(JsonNode.Parse(whereEl.GetRawText())!.AsObject(), scope);
            current = QueryEngine.FilterNode(current, JsonSerializer.SerializeToElement(whereJson), options);
        }

        var groupRefs = new List<JsonObject>();
        if (node.TryGetProperty("groups", out var groupsEl))
            foreach (var g in groupsEl.EnumerateArray())
                groupRefs.Add(JsonNode.Parse(g.GetRawText())!.AsObject());

        var rawItems = new List<JsonObject>();
        foreach (var itemEl in node.GetProperty("items").EnumerateArray())
            rawItems.Add(JsonNode.Parse(itemEl.GetRawText())!.AsObject());

        JsonObject? rawHaving = node.TryGetProperty("having", out var havingEl)
            ? JsonNode.Parse(havingEl.GetRawText())!.AsObject()
            : null;

        bool hasAggregates = groupRefs.Count > 0 ||
            rawItems.Any(i => !i.ContainsKey("star") && ContainsAggregate(i["expr"])) ||
            rawHaving is not null && ContainsAggregate(rawHaving);

        bool distinct = node.TryGetProperty("distinct", out var distinctEl) && distinctEl.GetBoolean();
        var orderBy = new List<JsonObject>();
        if (node.TryGetProperty("orderBy", out var orderEl))
            foreach (var o in orderEl.EnumerateArray())
                orderBy.Add(JsonNode.Parse(o.GetRawText())!.AsObject());

        var outputs = new List<OutputColumn>();
        if (hasAggregates)
        {
            var groupInternals = new List<string>(groupRefs.Count);
            var groupSet = new HashSet<string>(StringComparer.Ordinal);
            foreach (var g in groupRefs)
            {
                string internalName = ResolveColumn(g, scope).InternalName;
                groupInternals.Add(internalName);
                groupSet.Add(internalName);
            }

            var metrics = new JsonArray();
            var metricNames = new Dictionary<string, string>(StringComparer.Ordinal);
            var aliases = new Dictionary<string, JsonObject?>(StringComparer.Ordinal);
            int metricSeq = 0;

            foreach (var item in rawItems)
            {
                if (item.ContainsKey("star"))
                    throw new FormatException("Select the grouping columns explicitly.");
                string name = item["name"]!.GetValue<string>();
                var rewritten = RewriteGrouped(item["expr"]!.AsObject(), scope, groupSet, metrics, metricNames,
                    aliases, ref metricSeq, useAliases: false);
                if (!aliases.TryAdd(name, rewritten)) aliases[name] = null;
                string? directInternal = rewritten.Count == 1 && rewritten["col"] is JsonValue colVal
                    ? colVal.GetValue<string>() : null;
                outputs.Add(new(name, rewritten, directInternal));
            }

            JsonObject? havingPred = rawHaving is null ? null
                : RewriteGrouped(rawHaving, scope, groupSet, metrics, metricNames, aliases, ref metricSeq, useAliases: true);

            var aggNode = new JsonObject
            {
                ["op"] = "aggregate",
                ["keys"] = new JsonArray(groupInternals.Select(k => (JsonNode?)JsonValue.Create(k)).ToArray()),
                ["metrics"] = metrics
            };
            current = RelationalOps.Aggregate(JsonSerializer.SerializeToElement(aggNode), current, options);
            if (havingPred is not null)
                current = QueryEngine.FilterNode(current, JsonSerializer.SerializeToElement(havingPred), options);

            scope = scope.Where(c => groupSet.Contains(c.InternalName)).ToList();
        }
        else
        {
            foreach (var item in rawItems)
            {
                if (item.ContainsKey("star"))
                {
                    string? qualifier = item["qualifier"]?.GetValue<string>();
                    var matched = qualifier is null
                        ? scope.Where(c => !c.Hidden && !c.Virtual).ToList()
                        : scope.Where(c => !c.Hidden && !c.Virtual && string.Equals(c.Alias, qualifier, StringComparison.OrdinalIgnoreCase)).ToList();
                    if (qualifier is not null && matched.Count == 0)
                        throw new ArgumentException($"Unknown table alias '{qualifier}'.");
                    foreach (var col in matched)
                        outputs.Add(new(col.VisibleName, new JsonObject { ["col"] = col.InternalName }, col.InternalName));
                }
                else
                {
                    string name = item["name"]!.GetValue<string>();
                    var rewritten = RewriteExpression(item["expr"]!.AsObject(), scope);
                    string? directInternal = rewritten.Count == 1 && rewritten["col"] is JsonValue colVal
                        ? colVal.GetValue<string>() : null;
                    outputs.Add(new(name, rewritten, directInternal));
                }
            }
        }

        if (orderBy.Count == 0)
        {
            current = ProjectOutputs(current, outputs, options);
            return distinct ? RelationalOps.Distinct(current, options) : current;
        }

        if (distinct)
        {
            current = ProjectOutputs(current, outputs, options);
            current = RelationalOps.Distinct(current, options);
            var distinctSortKeys = BuildOutputSortKeys(orderBy, outputs, scope);
            return RelationalOps.Sort(JsonSerializer.SerializeToElement(new JsonObject { ["keys"] = distinctSortKeys }), current, options);
        }

        var sortColumns = new List<OutputColumn>(outputs);
        var usedNames = outputs.Select(o => o.OutputName).ToHashSet(StringComparer.Ordinal);
        var sortKeys = new JsonArray();
        int extraOrder = 0;

        foreach (var key in orderBy)
        {
            string colName = key["column"]!.GetValue<string>();
            string? qualifier = key["qualifier"]?.GetValue<string>();
            bool descending = key["descending"]?.GetValue<bool>() == true;
            bool? nullsFirst = key["nullsFirst"]?.GetValue<bool>();
            int targetOrdinal = ResolveOrderOrdinal(colName, qualifier, outputs, sortColumns, scope, usedNames, ref extraOrder);
            var sortKey = new JsonObject { ["column"] = sortColumns[targetOrdinal].OutputName, ["descending"] = descending };
            if (nullsFirst is not null) sortKey["nullsFirst"] = nullsFirst.Value;
            sortKeys.Add(sortKey);
        }

        current = ProjectOutputs(current, sortColumns, options);
        current = RelationalOps.Sort(JsonSerializer.SerializeToElement(new JsonObject { ["keys"] = sortKeys }), current, options);
        if (sortColumns.Count > outputs.Count)
            current = QueryEngine.ProjectFirstColumns(current, outputs.Count);
        return current;
    }

    private static Relation ProjectOutputs(Relation input, List<OutputColumn> outputs, EngineOptions options)
    {
        var cols = new JsonArray();
        foreach (var o in outputs)
            cols.Add(new JsonObject { ["name"] = o.OutputName, ["expr"] = o.Expression.DeepClone() });
        return QueryEngine.ProjectNode(input, JsonSerializer.SerializeToElement(cols), options);
    }

    private static JsonArray BuildOutputSortKeys(List<JsonObject> orderBy, List<OutputColumn> outputs, List<ScopedColumn> scope)
    {
        var keys = new JsonArray();
        for (int i = 0; i < orderBy.Count; i++)
        {
            var key = orderBy[i];
            string colName = key["column"]!.GetValue<string>();
            string? qualifier = key["qualifier"]?.GetValue<string>();
            bool descending = key["descending"]?.GetValue<bool>() == true;
            bool? nullsFirst = key["nullsFirst"]?.GetValue<bool>();
            int ordinal = -1;
            if (qualifier is null)
            {
                var matches = outputs.Select((o, idx) => (o, idx)).Where(p => p.o.OutputName == colName).ToList();
                if (matches.Count == 1) ordinal = matches[0].idx;
                else if (matches.Count > 1) throw new ArgumentException($"Ambiguous ORDER BY column '{colName}'.");
            }
            if (ordinal < 0)
            {
                var scoped = ResolveColumn(colName, qualifier, scope);
                var matches = outputs.Select((o, idx) => (o, idx))
                    .Where(p => p.o.DirectInternal == scoped.InternalName).ToList();
                if (matches.Count == 1) ordinal = matches[0].idx;
                else throw new ArgumentException($"ORDER BY column '{(qualifier is null ? colName : $"{qualifier}.{colName}")}' must appear in SELECT DISTINCT.");
            }
            var sortKey = new JsonObject { ["column"] = outputs[ordinal].OutputName, ["descending"] = descending };
            if (nullsFirst is not null) sortKey["nullsFirst"] = nullsFirst.Value;
            keys.Add(sortKey);
        }
        return keys;
    }

    private static int ResolveOrderOrdinal(string colName, string? qualifier, List<OutputColumn> outputs,
        List<OutputColumn> sortColumns, List<ScopedColumn> scope, HashSet<string> usedNames, ref int extraOrder)
    {
        if (qualifier is null)
        {
            var matches = outputs.Select((o, idx) => (o, idx)).Where(p => p.o.OutputName == colName).ToList();
            if (matches.Count == 1) return matches[0].idx;
            if (matches.Count > 1) throw new ArgumentException($"Ambiguous ORDER BY column '{colName}'.");
        }
        var scoped = ResolveColumn(colName, qualifier, scope);
        for (int i = 0; i < sortColumns.Count; i++)
            if (sortColumns[i].DirectInternal == scoped.InternalName)
                return i;
        string hidden;
        do { hidden = $"__repark_ord_{extraOrder++}"; } while (!usedNames.Add(hidden));
        sortColumns.Add(new(hidden, new JsonObject { ["col"] = scoped.InternalName }, scoped.InternalName));
        return sortColumns.Count - 1;
    }

    private static (Relation Relation, List<ScopedColumn> Scope) BindJoinTree(JsonElement node,
        Func<JsonElement, Relation> bind, EngineOptions options, ref int nextSource, ref int nextKey)
    {
        string op = node.GetProperty("op").GetString() ?? throw new ArgumentException("Missing SQL join operator.");
        if (op == "sqlScope")
        {
            int srcId = nextSource++;
            var raw = bind(node.GetProperty("input"));
            string? alias = node.TryGetProperty("alias", out var aliasEl) && aliasEl.ValueKind == JsonValueKind.String
                ? aliasEl.GetString() : null;
            var scope = new List<ScopedColumn>(raw.Schema.FieldsList.Count);
            var fields = new List<Field>(raw.Schema.FieldsList.Count);
            for (int i = 0; i < raw.Schema.FieldsList.Count; i++)
            {
                var field = raw.Schema[i];
                string internalName = $"__s{srcId}_{i}";
                bool isVirtual = NativeIcebergScan.IsVirtualField(field);
                scope.Add(new(srcId, alias, field.Name, internalName, Hidden: false, Virtual: isVirtual));
                fields.Add(new Field(internalName, field.DataType, field.IsNullable,
                    NativeIcebergScan.StripVirtualMetadata(field.Metadata)));
            }
            return (RenameZeroCopy(raw, fields), scope);
        }
        if (op != "sqlJoin")
            throw new ArgumentException($"Unexpected SQL join node '{op}'.");

        var (leftRel, leftScope) = BindJoinTree(node.GetProperty("left"), bind, options, ref nextSource, ref nextKey);
        var (rightRel, rightScope) = BindJoinTree(node.GetProperty("right"), bind, options, ref nextSource, ref nextKey);
        string how = node.GetProperty("how").GetString() ?? throw new ArgumentException("Missing join mode.");
        bool existence = how is "left_semi" or "left_anti";

        if (how == "cross")
            return (RelationalOps.JoinPrepared(leftRel, rightRel, [], [], "cross", options), [.. leftScope, .. rightScope]);

        if (node.TryGetProperty("using", out var usingEl))
        {
            var keyNames = new List<string>();
            var leftPairs = new List<(ScopedColumn Left, ScopedColumn Right, string Synthetic)>();
            var leftExtra = new List<(string Name, JsonObject Expr)>();
            var rightExtra = new List<(string Name, JsonObject Expr)>();

            foreach (var k in usingEl.EnumerateArray())
            {
                string keyName = k.GetString() ?? throw new ArgumentException("Expected a USING key.");
                var lCol = ResolveColumn(keyName, null, leftScope);
                var rCol = ResolveColumn(keyName, null, rightScope);
                string synth = $"__jk_{nextKey++}";
                keyNames.Add(synth);
                leftPairs.Add((lCol, rCol, synth));
                var (lExpr, rExpr) = AlignKeyExpressions(
                    new JsonObject { ["col"] = lCol.InternalName }, leftRel.Schema,
                    new JsonObject { ["col"] = rCol.InternalName }, rightRel.Schema);
                leftExtra.Add((synth, lExpr));
                rightExtra.Add((synth, rExpr));
            }

            leftRel = AppendColumns(leftRel, leftExtra, options);
            rightRel = AppendColumns(rightRel, rightExtra, options);
            var leftKeyIdx = keyNames.Select(k => leftRel.Schema.GetFieldIndex(k, StringComparer.Ordinal)).ToArray();
            var rightKeyIdx = keyNames.Select(k => rightRel.Schema.GetFieldIndex(k, StringComparer.Ordinal)).ToArray();
            var joined = RelationalOps.JoinPrepared(leftRel, rightRel, leftKeyIdx, rightKeyIdx, how, options);
            if (existence) return (joined, leftScope);

            var coalescedLeft = leftPairs.ToDictionary(p => p.Left.InternalName, p => p.Synthetic, StringComparer.Ordinal);
            var hiddenRight = leftPairs.Select(p => p.Right.InternalName).ToHashSet(StringComparer.Ordinal);
            var merged = new List<ScopedColumn>(leftScope.Count + rightScope.Count);
            foreach (var col in leftScope)
                merged.Add(coalescedLeft.TryGetValue(col.InternalName, out var synth) ? col with { InternalName = synth } : col);
            foreach (var col in rightScope)
                merged.Add(hiddenRight.Contains(col.InternalName) ? col with { Hidden = true } : col);
            return (joined, merged);
        }

        var onExpr = JsonNode.Parse(node.GetProperty("on").GetRawText())!.AsObject();
        var equiPairs = new List<(JsonObject Left, JsonObject Right)>();
        var rightPreFilters = new List<JsonObject>();
        var leftPreFilters = new List<JsonObject>();
        var postFilters = new List<JsonObject>();

        foreach (var conjunct in SplitConjuncts(onExpr))
        {
            if (conjunct["op"]?.GetValue<string>() == "eq" &&
                conjunct["left"] is JsonObject lhs && conjunct["right"] is JsonObject rhs)
            {
                var (lUsesLeft, lUsesRight) = ClassifySides(lhs, leftScope, rightScope);
                var (rUsesLeft, rUsesRight) = ClassifySides(rhs, leftScope, rightScope);
                if (lUsesLeft && !lUsesRight && !rUsesLeft && rUsesRight)
                {
                    equiPairs.Add((lhs, rhs));
                    continue;
                }
                if (rUsesLeft && !rUsesRight && !lUsesLeft && lUsesRight)
                {
                    equiPairs.Add((rhs, lhs));
                    continue;
                }
            }
            var (usesLeft, usesRight) = ClassifySides(conjunct, leftScope, rightScope);
            if (!usesLeft && usesRight && how is "inner" or "left" or "left_semi" or "left_anti")
                rightPreFilters.Add(conjunct);
            else if (usesLeft && !usesRight && how is "inner" or "right")
                leftPreFilters.Add(conjunct);
            else if (how == "inner")
                postFilters.Add(conjunct);
            else
                throw new NotSupportedException("Outer, semi and anti join ON clauses require equi-join predicates (and single-side filters on the nullable side).");
        }

        foreach (var pred in leftPreFilters)
        {
            var rewritten = RewriteExpression((JsonObject)pred.DeepClone(), leftScope);
            leftRel = QueryEngine.FilterNode(leftRel, JsonSerializer.SerializeToElement(rewritten), options);
        }
        foreach (var pred in rightPreFilters)
        {
            var rewritten = RewriteExpression((JsonObject)pred.DeepClone(), rightScope);
            rightRel = QueryEngine.FilterNode(rightRel, JsonSerializer.SerializeToElement(rewritten), options);
        }

        Relation result;
        if (equiPairs.Count == 0)
        {
            if (how != "inner")
                throw new NotSupportedException("Outer, semi and anti joins require at least one equi-join key predicate.");
            result = RelationalOps.JoinPrepared(leftRel, rightRel, [], [], "cross", options);
        }
        else
        {
            var synthNames = new List<string>(equiPairs.Count);
            var leftExtra = new List<(string Name, JsonObject Expr)>(equiPairs.Count);
            var rightExtra = new List<(string Name, JsonObject Expr)>(equiPairs.Count);
            foreach (var (lhs, rhs) in equiPairs)
            {
                var lRewritten = RewriteExpression((JsonObject)lhs.DeepClone(), leftScope);
                var rRewritten = RewriteExpression((JsonObject)rhs.DeepClone(), rightScope);
                var (lAligned, rAligned) = AlignKeyExpressions(lRewritten, leftRel.Schema, rRewritten, rightRel.Schema);
                string synth = $"__jk_{nextKey++}";
                synthNames.Add(synth);
                leftExtra.Add((synth, lAligned));
                rightExtra.Add((synth, rAligned));
            }
            leftRel = AppendColumns(leftRel, leftExtra, options);
            rightRel = AppendColumns(rightRel, rightExtra, options);
            var leftKeyIdx = synthNames.Select(k => leftRel.Schema.GetFieldIndex(k, StringComparer.Ordinal)).ToArray();
            var rightKeyIdx = synthNames.Select(k => rightRel.Schema.GetFieldIndex(k, StringComparer.Ordinal)).ToArray();
            result = RelationalOps.JoinPrepared(leftRel, rightRel, leftKeyIdx, rightKeyIdx, how, options);
        }

        List<ScopedColumn> resultScope = existence ? leftScope : [.. leftScope, .. rightScope];
        foreach (var pred in postFilters)
        {
            var rewritten = RewriteExpression((JsonObject)pred.DeepClone(), resultScope);
            result = QueryEngine.FilterNode(result, JsonSerializer.SerializeToElement(rewritten), options);
        }
        return (result, resultScope);
    }

    private static (JsonObject Left, JsonObject Right) AlignKeyExpressions(JsonObject leftExpr, Schema leftSchema,
        JsonObject rightExpr, Schema rightSchema)
    {
        var lBound = ScalarExpression.BindCore(JsonSerializer.SerializeToElement(leftExpr), leftSchema, allowStruct: true);
        var rBound = ScalarExpression.BindCore(JsonSerializer.SerializeToElement(rightExpr), rightSchema, allowStruct: true);
        if (!ArrowValues.IsKeySupported(lBound.Type) || !ArrowValues.IsKeySupported(rBound.Type))
            throw new NotSupportedException("List/map key operations are not supported.");
        if (ArrowValues.SameKeyType(lBound.Type, rBound.Type)) return (leftExpr, rightExpr);
        string? common = CommonJoinKeyCast(lBound.Type, rBound.Type);
        if (common is null)
            throw new ArgumentException($"Join key expressions have incompatible types '{lBound.Type.Name}' and '{rBound.Type.Name}'.");
        return (CastTo(leftExpr, lBound.Type, common), CastTo(rightExpr, rBound.Type, common));
    }

    private static string? CommonJoinKeyCast(IArrowType a, IArrowType b) => (a, b) switch
    {
        (Int32Type, Int64Type) or (Int64Type, Int32Type) => "long",
        (Int32Type or Int64Type or Decimal128Type or FloatType, DoubleType)
            or (DoubleType, Int32Type or Int64Type or Decimal128Type or FloatType)
            or (Int32Type or Int64Type or Decimal128Type, FloatType)
            or (FloatType, Int32Type or Int64Type or Decimal128Type) => "double",
        _ => null
    };

    private static JsonObject CastTo(JsonObject expr, IArrowType current, string target)
    {
        if (target == "long" && current is Int64Type) return expr;
        if (target == "double" && current is DoubleType) return expr;
        return new() { ["op"] = "cast", ["arg"] = expr, ["type"] = target };
    }

    private static Relation AppendColumns(Relation input, List<(string Name, JsonObject Expr)> extras, EngineOptions options)
    {
        var cols = new JsonArray();
        foreach (var field in input.Schema.FieldsList)
            cols.Add(new JsonObject { ["name"] = field.Name, ["expr"] = new JsonObject { ["col"] = field.Name } });
        foreach (var (name, expr) in extras)
            cols.Add(new JsonObject { ["name"] = name, ["expr"] = expr });
        return QueryEngine.ProjectNode(input, JsonSerializer.SerializeToElement(cols), options);
    }

    private static Relation RenameZeroCopy(Relation input, List<Field> renamedFields)
    {
        var schema = new Schema(renamedFields, input.Schema.Metadata);
        return new Relation(schema, Read) { UniqueKey = input.UniqueKey, Estimate = input.Estimate };

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            foreach (var batch in input.Read(ct))
            {
                using var owner = new BatchOwner(batch);
                ct.ThrowIfCancellationRequested();
                yield return BatchViews.Build(schema, batch.Length,
                    i => ArrowArrayFactory.SliceShared(batch.Column(i), 0, batch.Length), owner);
            }
        }
    }

    private static IEnumerable<JsonObject> SplitConjuncts(JsonObject expr)
    {
        if (expr["op"]?.GetValue<string>() == "and")
        {
            foreach (var term in SplitConjuncts(expr["left"]!.AsObject())) yield return term;
            foreach (var term in SplitConjuncts(expr["right"]!.AsObject())) yield return term;
        }
        else yield return expr;
    }

    private static (bool UsesLeft, bool UsesRight) ClassifySides(JsonNode? node, List<ScopedColumn> leftScope,
        List<ScopedColumn> rightScope)
    {
        bool usesLeft = false, usesRight = false;
        Visit(node);
        return (usesLeft, usesRight);

        void Visit(JsonNode? current)
        {
            if (current is JsonObject obj)
            {
                if (obj["col"] is JsonValue colVal)
                {
                    string name = colVal.GetValue<string>();
                    string? qualifier = obj["qualifier"]?.GetValue<string>();
                    var leftMatches = MatchColumns(name, qualifier, leftScope);
                    var rightMatches = MatchColumns(name, qualifier, rightScope);
                    if (leftMatches.Count + rightMatches.Count == 0)
                        throw new ArgumentException($"Unknown column '{(qualifier is null ? name : $"{qualifier}.{name}")}'.");
                    if (leftMatches.Count + rightMatches.Count > 1)
                        throw new ArgumentException($"Ambiguous column '{(qualifier is null ? name : $"{qualifier}.{name}")}'.");
                    if (leftMatches.Count == 1) usesLeft = true;
                    else usesRight = true;
                    return;
                }
                foreach (var prop in obj)
                    if (prop.Value is JsonObject or JsonArray) Visit(prop.Value);
            }
            else if (current is JsonArray array)
                foreach (var item in array) Visit(item);
        }
    }

    private static List<ScopedColumn> MatchColumns(string name, string? qualifier, List<ScopedColumn> scope)
    {
        if (qualifier is not null)
            return scope.Where(c => c.VisibleName == name &&
                string.Equals(c.Alias, qualifier, StringComparison.OrdinalIgnoreCase)).ToList();
        return scope.Where(c => !c.Hidden && c.VisibleName == name).ToList();
    }

    private static ScopedColumn ResolveColumn(JsonObject colRef, List<ScopedColumn> scope) =>
        ResolveColumn(colRef["col"]!.GetValue<string>(), colRef["qualifier"]?.GetValue<string>(), scope);

    private static ScopedColumn ResolveColumn(string name, string? qualifier, List<ScopedColumn> scope)
    {
        var matches = MatchColumns(name, qualifier, scope);
        if (matches.Count == 0)
            throw new ArgumentException($"Unknown column '{(qualifier is null ? name : $"{qualifier}.{name}")}'.");
        if (matches.Count > 1)
            throw new ArgumentException($"Ambiguous column '{(qualifier is null ? name : $"{qualifier}.{name}")}'.");
        return matches[0];
    }

    private static JsonObject RewriteExpression(JsonObject expr, List<ScopedColumn> scope)
    {
        return (JsonObject)RewriteNode(expr, scope)!;
    }

    private static JsonNode? RewriteNode(JsonNode? node, List<ScopedColumn> scope)
    {
        if (node is JsonObject obj)
        {
            if (obj["col"] is JsonValue colVal)
            {
                var resolved = ResolveColumn(colVal.GetValue<string>(), obj["qualifier"]?.GetValue<string>(), scope);
                return new JsonObject { ["col"] = resolved.InternalName };
            }
            if (obj["window"] is JsonObject win)
                return new JsonObject { ["window"] = RewriteWindow(win, scope) };
            var copy = new JsonObject();
            foreach (var prop in obj)
                copy[prop.Key] = RewriteNode(prop.Value, scope);
            return copy;
        }
        if (node is JsonArray arr)
            return new JsonArray(arr.Select(item => RewriteNode(item, scope)).ToArray());
        return node?.DeepClone();
    }

    private static JsonObject RewriteWindow(JsonObject win, List<ScopedColumn> scope)
    {
        var copy = (JsonObject)win.DeepClone();
        if (copy["column"] is JsonValue colVal)
        {
            string? qual = copy["columnQualifier"]?.GetValue<string>();
            copy.Remove("columnQualifier");
            copy["column"] = ResolveColumn(colVal.GetValue<string>(), qual, scope).InternalName;
        }
        if (copy["columns"] is JsonArray colsArr)
        {
            var rewrittenCols = new JsonArray();
            foreach (var entry in colsArr)
            {
                if (entry is JsonObject colRef)
                    rewrittenCols.Add(ResolveColumn(colRef, scope).InternalName);
                else if (entry is JsonValue nameVal)
                    rewrittenCols.Add(ResolveColumn(nameVal.GetValue<string>(), null, scope).InternalName);
            }
            copy["columns"] = rewrittenCols;
        }
        if (copy["partition"] is JsonArray partArr)
        {
            var rewritten = new JsonArray();
            foreach (var entry in partArr)
            {
                if (entry is JsonObject partRef)
                    rewritten.Add(ResolveColumn(partRef, scope).InternalName);
                else if (entry is JsonValue nameVal)
                    rewritten.Add(ResolveColumn(nameVal.GetValue<string>(), null, scope).InternalName);
            }
            copy["partition"] = rewritten;
        }
        if (copy["order"] is JsonArray orderArr)
        {
            foreach (var entry in orderArr)
            {
                if (entry is JsonObject keyObj)
                {
                    string col = keyObj["column"]!.GetValue<string>();
                    string? qual = keyObj["qualifier"]?.GetValue<string>();
                    keyObj.Remove("qualifier");
                    keyObj["column"] = ResolveColumn(col, qual, scope).InternalName;
                }
            }
        }
        return copy;
    }

    private static bool ContainsAggregate(JsonNode? node)
    {
        if (node is JsonObject obj)
        {
            if (obj.ContainsKey("aggregate")) return true;
            foreach (var prop in obj)
                if (ContainsAggregate(prop.Value)) return true;
        }
        else if (node is JsonArray arr)
            foreach (var item in arr)
                if (ContainsAggregate(item)) return true;
        return false;
    }

    private static JsonObject RewriteGrouped(JsonObject expr, List<ScopedColumn> scope, HashSet<string> groupSet,
        JsonArray metrics, Dictionary<string, string> metricNames, Dictionary<string, JsonObject?> aliases,
        ref int metricSeq, bool useAliases)
    {
        if (expr["aggregate"] is JsonObject definition)
        {
            var boundDef = RewriteAggregateDef(definition, scope);
            string signature = boundDef.ToJsonString();
            string? name = null;
            if (!useAliases || !metricNames.TryGetValue(signature, out name))
            {
                name = $"__metric_{metricSeq++}";
                metricNames.TryAdd(signature, name);
                var metric = (JsonObject)boundDef.DeepClone();
                metric["name"] = name;
                metrics.Add(metric);
            }
            return new JsonObject { ["col"] = name };
        }
        if (expr["col"] is JsonValue colVal)
        {
            string colName = colVal.GetValue<string>();
            string? qualifier = expr["qualifier"]?.GetValue<string>();
            var matches = MatchColumns(colName, qualifier, scope);
            if (matches.Count == 1 && groupSet.Contains(matches[0].InternalName))
                return new JsonObject { ["col"] = matches[0].InternalName };
            if (qualifier is null && useAliases && aliases.TryGetValue(colName, out var aliasExpr))
                return aliasExpr is not null ? (JsonObject)aliasExpr.DeepClone()
                    : throw new ArgumentException($"Ambiguous HAVING alias '{colName}'.");
            throw new ArgumentException(useAliases
                ? $"HAVING references non-grouping column or unknown alias '{(qualifier is null ? colName : $"{qualifier}.{colName}")}'."
                : $"A non-aggregate SELECT expression references non-grouping column '{(qualifier is null ? colName : $"{qualifier}.{colName}")}'.");
        }
        if (expr.ContainsKey("window"))
            throw new FormatException("Window functions cannot be combined with grouping in this SELECT.");
        var result = new JsonObject();
        foreach (var prop in expr)
            result[prop.Key] = RewriteGroupedNode(prop.Value, scope, groupSet, metrics, metricNames, aliases, ref metricSeq, useAliases);
        return result;
    }

    private static JsonNode? RewriteGroupedNode(JsonNode? node, List<ScopedColumn> scope, HashSet<string> groupSet,
        JsonArray metrics, Dictionary<string, string> metricNames, Dictionary<string, JsonObject?> aliases,
        ref int metricSeq, bool useAliases)
    {
        if (node is JsonObject obj)
            return RewriteGrouped(obj, scope, groupSet, metrics, metricNames, aliases, ref metricSeq, useAliases);
        if (node is JsonArray arr)
        {
            var next = new JsonArray();
            foreach (var child in arr)
                next.Add(RewriteGroupedNode(child, scope, groupSet, metrics, metricNames, aliases, ref metricSeq, useAliases));
            return next;
        }
        return node?.DeepClone();
    }

    private static JsonObject RewriteAggregateDef(JsonObject def, List<ScopedColumn> scope)
    {
        var copy = new JsonObject { ["fn"] = def["fn"]!.DeepClone() };
        if (def["column"] is JsonValue colVal)
        {
            var resolved = ResolveColumn(colVal.GetValue<string>(), null, scope);
            copy["column"] = resolved.InternalName;
        }
        else if (def["expr"] is JsonObject exprObj)
        {
            var rewritten = RewriteExpression(exprObj, scope);
            if (rewritten.Count == 1 && rewritten["col"] is JsonValue single)
                copy["column"] = single.DeepClone();
            else
                copy["expr"] = rewritten;
        }
        if (def["orderBy"] is JsonValue orderCol)
            copy["orderBy"] = ResolveColumn(orderCol.GetValue<string>(), null, scope).InternalName;
        else if (def["orderExpr"] is JsonObject orderExpr)
        {
            var rewrittenOrder = RewriteExpression(orderExpr, scope);
            if (rewrittenOrder.Count == 1 && rewrittenOrder["col"] is JsonValue singleOrder)
                copy["orderBy"] = singleOrder.DeepClone();
            else
                copy["orderExpr"] = rewrittenOrder;
        }
        return copy;
    }
}
