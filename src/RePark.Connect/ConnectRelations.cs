using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Spark.Connect;

namespace RePark.Connect;

internal sealed partial class ConnectPlan
{
    private static Plan VisibleOnly(Plan input) => input.Columns.Any(column => column.Hidden)
        ? Project(input, input.Visible.Select(column => (column, Reference(column))))
        : input;

    private static Plan Distinct(Plan input)
    {
        input = VisibleOnly(input);
        return input with { Node = new() { ["op"] = "distinct", ["input"] = input.Node } };
    }

    private Plan Union(Plan left, Plan right, SetOperation union)
    {
        left = VisibleOnly(left);
        right = VisibleOnly(right);
        if (union.ByName)
        {
            if (left.Columns.Select(column => column.Name).Distinct(StringComparer.Ordinal).Count() != left.Columns.Length ||
                right.Columns.Select(column => column.Name).Distinct(StringComparer.Ordinal).Count() != right.Columns.Length)
                throw Invalid("Ambiguous union column name.");
            if (union.AllowMissingColumns)
            {
                var leftByName = left.Columns.ToDictionary(c => c.Name, StringComparer.Ordinal);
                var rightByName = right.Columns.ToDictionary(c => c.Name, StringComparer.Ordinal);
                var allNames = left.Columns.Select(c => c.Name)
                    .Concat(right.Columns.Select(c => c.Name).Where(n => !leftByName.ContainsKey(n)))
                    .ToArray();
                var reserved = left.Columns.Concat(right.Columns).Select(c => c.Native).ToHashSet(StringComparer.Ordinal);
                var leftSchema = BindNative(left.Node).Schema;
                var rightSchema = BindNative(right.Node).Schema;
                var leftInlineNulls = new List<(string Native, Field Field)>();
                var rightInlineNulls = new List<(string Native, Field Field)>();
                var leftItems = new List<(Column, JsonObject)>();
                var rightItems = new List<(Column, JsonObject)>();
                var outCols = new List<Column>();
                foreach (var name in allNames)
                {
                    string native = Fresh(reserved);
                    outCols.Add(new Column(name, native));
                    if (leftByName.TryGetValue(name, out var lc))
                        leftItems.Add((new Column(name, native), Reference(lc)));
                    else
                    {
                        var rf = rightSchema.GetFieldByName(rightByName[name].Native);
                        if (TryTypedNullForArrow(rf.DataType, out var leftNullExpr))
                            leftItems.Add((new Column(name, native), leftNullExpr));
                        else if (ArrowValues.IsPayloadSupported(rf.DataType))
                        {
                            string padNative = Fresh(reserved);
                            leftInlineNulls.Add((padNative, rf));
                            leftItems.Add((new Column(name, native), new JsonObject { ["col"] = padNative }));
                        }
                        else
                            throw Unsupported($"unionByName missing column of type '{rf.DataType.Name}'");
                    }
                    if (rightByName.TryGetValue(name, out var rc))
                        rightItems.Add((new Column(name, native), Reference(rc)));
                    else
                    {
                        var lf = leftSchema.GetFieldByName(leftByName[name].Native);
                        if (TryTypedNullForArrow(lf.DataType, out var rightNullExpr))
                            rightItems.Add((new Column(name, native), rightNullExpr));
                        else if (ArrowValues.IsPayloadSupported(lf.DataType))
                        {
                            string padNative = Fresh(reserved);
                            rightInlineNulls.Add((padNative, lf));
                            rightItems.Add((new Column(name, native), new JsonObject { ["col"] = padNative }));
                        }
                        else
                            throw Unsupported($"unionByName missing column of type '{lf.DataType.Name}'");
                    }
                }
                if (leftInlineNulls.Count > 0)
                    left = AttachInlineNulls(left, leftInlineNulls);
                if (rightInlineNulls.Count > 0)
                    right = AttachInlineNulls(right, rightInlineNulls);
                left = Project(left, leftItems);
                right = Project(right, rightItems);
                var missingPlan = new Plan(new() { ["op"] = "union", ["left"] = left.Node, ["right"] = right.Node }, outCols.ToArray());
                return union.IsAll ? missingPlan : Distinct(missingPlan);
            }
            if (left.Columns.Length != right.Columns.Length)
                throw Invalid("Union inputs have different widths.");
            var reordered = left.Columns.Select(column =>
                Unique(right.Columns.Where(other => other.Name == column.Name)));
            right = Project(right, reordered.Select(column => (column, Reference(column))));
        }
        else if (left.Columns.Length != right.Columns.Length)
            throw Invalid("Union inputs have different widths.");
        var plan = new Plan(new() { ["op"] = "union", ["left"] = left.Node, ["right"] = right.Node },
            left.Columns);
        return union.IsAll ? plan : Distinct(plan);
    }

    private static Plan AttachInlineNulls(Plan input, List<(string Native, Field Field)> nulls)
    {
        var fields = nulls.Select(item => new Field(item.Native, item.Field.DataType, true, item.Field.Metadata)).ToArray();
        var schema = new Apache.Arrow.Schema(fields, null);
        var arrays = nulls.Select(item => ArrowValues.Build(item.Field.DataType, [null])).ToArray();
        using var batch = new RecordBatch(schema, arrays, 1);
        using var ms = new MemoryStream();
        using (var writer = new ArrowStreamWriter(ms, schema, leaveOpen: true))
        {
            writer.WriteStart();
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        var inlineNode = new JsonObject { ["op"] = "inlineArrow", ["base64"] = Convert.ToBase64String(ms.ToArray()) };
        var joined = new JsonObject
        {
            ["op"] = "join",
            ["left"] = input.Node,
            ["right"] = inlineNode,
            ["keys"] = new JsonArray(),
            ["how"] = "cross"
        };
        return input with { Node = joined };
    }

    private static bool TryTypedNullForArrow(IArrowType type, out JsonObject expr)
    {
        var nullLit = new JsonObject { ["lit"] = null };
        if (type is NullType)
        {
            expr = nullLit;
            return true;
        }
        if (type is Decimal128Type d)
        {
            expr = new JsonObject { ["op"] = "cast", ["arg"] = nullLit, ["type"] = "decimal", ["precision"] = d.Precision, ["scale"] = d.Scale };
            return true;
        }
        if (type is TimestampType t)
        {
            if (t.Unit == TimeUnit.Microsecond)
            {
                expr = new JsonObject { ["op"] = "cast", ["arg"] = nullLit, ["type"] = t.IsTimeZoneAware ? "timestamp" : "timestamp_ntz" };
                return true;
            }
            string unit = t.Unit switch
            {
                TimeUnit.Second => "s",
                TimeUnit.Millisecond => "ms",
                TimeUnit.Nanosecond => "ns",
                _ => throw Unsupported($"timestamp unit '{t.Unit}'")
            };
            expr = new JsonObject
            {
                ["op"] = "if",
                ["arg"] = new JsonObject { ["lit"] = false },
                ["left"] = new JsonObject
                {
                    ["lit"] = new JsonObject
                    {
                        ["type"] = "timestamp",
                        ["unit"] = unit,
                        ["timezone"] = t.Timezone ?? "",
                        ["value"] = 0L
                    }
                },
                ["right"] = nullLit
            };
            return true;
        }
        string? cast = type switch
        {
            Int32Type => "int",
            Int64Type => "long",
            FloatType => "float",
            DoubleType => "double",
            StringType => "string",
            BooleanType => "boolean",
            BinaryType => "binary",
            Date32Type => "date",
            _ => null
        };
        if (cast is not null)
        {
            expr = new JsonObject { ["op"] = "cast", ["arg"] = nullLit, ["type"] = cast };
            return true;
        }
        expr = null!;
        return false;
    }

    private Plan SortBy(Plan input, IEnumerable<Expression.Types.SortOrder> order, int depth)
    {
        var keys = new JsonArray();
        var added = new List<(Column, JsonObject)>();
        var reserved = input.Columns.Select(column => column.Native).ToHashSet(StringComparer.Ordinal);
        foreach (var key in order)
        {
            Check(depth);
            bool descending = key.Direction switch
            {
                Expression.Types.SortOrder.Types.SortDirection.Ascending => false,
                Expression.Types.SortOrder.Types.SortDirection.Descending => true,
                _ => throw Invalid("Missing sort direction.")
            };
            bool nullsLast = key.NullOrdering switch
            {
                Expression.Types.SortOrder.Types.NullOrdering.SortNullsFirst => false,
                Expression.Types.SortOrder.Types.NullOrdering.SortNullsLast => true,
                _ => throw Invalid("Missing sort null ordering.")
            };
            string name;
            if (key.Child?.UnresolvedAttribute is not null)
                name = Attribute(key.Child, input).Native;
            else
            {
                name = Fresh(reserved);
                added.Add((new(name, name), Scalar(key.Child, input, depth)));
            }
            keys.Add(new JsonObject { ["column"] = name, ["descending"] = descending, ["nullsFirst"] = !nullsLast });
        }
        var source = added.Count == 0 ? input :
            Project(input, input.Columns.Select(column => (column, Reference(column))).Concat(added));
        var sorted = source with { Node = new() { ["op"] = "sort", ["input"] = source.Node, ["keys"] = keys } };
        return added.Count == 0 ? sorted : Project(sorted, input.Columns.Select(column => (column, Reference(column))));
    }

    private Plan Group(Plan input, Aggregate aggregate, int depth)
    {
        var keys = new JsonArray();
        var metrics = new JsonArray();
        var columns = new List<Column>();
        var reserved = input.Columns.Select(column => column.Native).ToHashSet(StringComparer.Ordinal);
        foreach (var key in aggregate.GroupingExpressions)
        {
            Check(depth);
            var column = Attribute(key, input);
            columns.Add(column with { Hidden = false });
            keys.Add(column.Native);
        }
        foreach (var metric in aggregate.AggregateExpressions)
        {
            Check(depth);
            var function = (metric.Alias?.Expr ?? metric).UnresolvedFunction;
            if (function is not { IsUserDefinedFunction: false, IsInternal: false })
                throw Unsupported("aggregate expression");
            string name = function.FunctionName.ToLowerInvariant();
            int arity = name switch
            {
                "count" or "sum" or "avg" or "min" or "max"
                    or "stddev" or "stddev_samp" or "std" or "stddev_pop"
                    or "variance" or "var_samp" or "var" or "var_pop"
                    or "first" or "last" or "collect_list" or "collect_set"
                    or "approx_count_distinct" or "median" => 1,
                "min_by" or "max_by" => 2,
                _ => throw Unsupported("aggregate function")
            };
            if (name == "approx_count_distinct" && function.Arguments.Count == 2)
                arity = 2;
            if (function.Arguments.Count != arity) throw Unsupported("aggregate function arity");
            var argument = function.Arguments[0];
            if (function.IsDistinct)
            {
                if (name != "count" || argument.UnresolvedAttribute is null)
                    throw Unsupported("distinct aggregates require COUNT of one named column");
                name = "count_distinct";
            }
            bool star = name == "count" && argument.UnresolvedStar is { HasUnparsedTarget: false, HasPlanId: false };
            string resultName = Alias(metric) ?? ExpressionName(metric, input, depth);
            var native = Fresh(reserved);
            columns.Add(new(resultName, native));
            var entry = new JsonObject { ["fn"] = name, ["name"] = native };
            if (!star)
            {
                if (argument.UnresolvedAttribute is not null) entry["column"] = Attribute(argument, input).Native;
                else entry["expr"] = Scalar(argument, input, depth);
            }
            if (name is "min_by" or "max_by") entry["orderExpr"] = Scalar(function.Arguments[1], input, depth);
            metrics.Add(entry);
        }
        return new(new() { ["op"] = "aggregate", ["input"] = input.Node, ["keys"] = keys, ["metrics"] = metrics },
            columns.ToArray());
    }

    private Plan JoinInputs(Plan left, Plan right, Join join, int depth)
    {
        var how = join.JoinType switch
        {
            Join.Types.JoinType.Inner => "inner",
            Join.Types.JoinType.LeftSemi => "left_semi",
            Join.Types.JoinType.LeftAnti => "left_anti",
            Join.Types.JoinType.LeftOuter or Join.Types.JoinType.RightOuter => "left",
            Join.Types.JoinType.FullOuter => "full",
            Join.Types.JoinType.Cross => "cross",
            _ => throw Unsupported("join type")
        };
        if (join.JoinDataType is not null) throw Unsupported("joinWith");
        var reserved = left.Columns.Concat(right.Columns).Select(column => column.Native).ToHashSet(StringComparer.Ordinal);
        var leftItems = RenameSide(left);
        var rightItems = RenameSide(right);
        var leftColumns = leftItems.Select(item => item.Column).ToArray();
        var rightColumns = rightItems.Select(item => item.Column).ToArray();
        if (how == "cross")
        {
            if (join.UsingColumns.Count > 0 || join.JoinCondition is not null)
                throw Invalid("Cross join does not accept USING columns or a join condition.");
            var crossLeft = Project(left, leftItems);
            var crossRight = Project(right, rightItems);
            var crossNode = new JsonObject
            {
                ["op"] = "join",
                ["left"] = crossLeft.Node,
                ["right"] = crossRight.Node,
                ["keys"] = new JsonArray(),
                ["how"] = "cross"
            };
            return Project(new Plan(crossNode, []), leftColumns.Concat(rightColumns).Select(c => (c, Reference(c))));
        }

        bool usingColumns = join.UsingColumns.Count > 0;
        var pairs = new List<(Column Left, Column Right)>();
        if (usingColumns)
        {
            if (join.JoinCondition is not null) throw Invalid("Join has both USING columns and a predicate.");
            foreach (var name in join.UsingColumns)
            {
                Check(depth);
                pairs.Add((Unique(left.Visible.Where(column => column.Name == name)),
                    Unique(right.Visible.Where(column => column.Name == name))));
            }
            if (pairs.Select(pair => pair.Left.Native).Distinct(StringComparer.Ordinal).Count() != pairs.Count)
                throw Invalid("Duplicate USING key.");
        }
        else
            EquiKeys(join.JoinCondition, left, right, pairs, depth);

        bool swap = join.JoinType == Join.Types.JoinType.RightOuter;
        bool full = join.JoinType == Join.Types.JoinType.FullOuter;
        var extraLeft = new List<(Column, JsonObject)>();
        var extraRight = new List<(Column, JsonObject)>();
        var keys = new JsonArray();
        var synthKeys = new List<Column>();
        foreach (var (leftKey, rightKey) in pairs)
        {
            string keyName = Fresh(reserved);
            extraLeft.Add((new(keyName, keyName), Reference(leftKey)));
            extraRight.Add((new(keyName, keyName), Reference(rightKey)));
            keys.Add(keyName);
            synthKeys.Add(new(leftKey.Name, keyName, leftKey.Qualifier, leftKey.Plans));
        }
        var leftPlan = Project(left, leftItems.Concat(extraLeft));
        var rightPlan = Project(right, rightItems.Concat(extraRight));
        var lhs = swap ? rightPlan : leftPlan;
        var rhs = swap ? leftPlan : rightPlan;
        var joinNode = new JsonObject { ["op"] = "join", ["left"] = lhs.Node, ["right"] = rhs.Node,
            ["keys"] = keys, ["how"] = how };
        bool existence = how is "left_semi" or "left_anti";
        IEnumerable<Column> output = existence ? leftColumns : leftColumns.Concat(rightColumns);
        if (usingColumns)
        {
            var leftKeys = pairs.Select(pair => leftColumns[System.Array.IndexOf(left.Columns, pair.Left)]).ToArray();
            var rightKeys = pairs.Select(pair => rightColumns[System.Array.IndexOf(right.Columns, pair.Right)]).ToArray();
            if (full)
            {
                // FullOuterJoin writes the coalesced key into the synthetic key column.
                output = synthKeys.Concat(leftColumns.Except(leftKeys))
                    .Concat(rightColumns.Except(rightKeys))
                    .Concat(leftKeys.Select(column => column with { Hidden = true }))
                    .Concat(rightKeys.Select(column => column with { Hidden = true }));
            }
            else
            {
                var merged = swap ? rightKeys : leftKeys;
                var hidden = swap ? leftKeys : rightKeys;
                output = merged.Concat(leftColumns.Except(leftKeys));
                if (!existence)
                    output = output.Concat(rightColumns.Except(rightKeys))
                        .Concat(hidden.Select(column => column with { Hidden = true }));
            }
        }
        var result = new Plan(joinNode, []);
        return Project(result, output.Select(column => (column, Reference(column))));

        List<(Column Column, JsonObject Expression)> RenameSide(Plan side) => side.Columns.Select(column =>
            (column with { Native = Fresh(reserved) }, Reference(column))).ToList();
    }

    private void EquiKeys(Expression? expression, Plan left, Plan right, List<(Column, Column)> keys, int depth)
    {
        Check(depth);
        if (expression?.UnresolvedFunction is not { IsDistinct: false, IsUserDefinedFunction: false,
                IsInternal: false, Arguments.Count: 2 } function)
            throw Unsupported("join requires equi-keys");
        if (function.FunctionName.Equals("and", StringComparison.OrdinalIgnoreCase))
        {
            EquiKeys(function.Arguments[0], left, right, keys, depth + 1);
            EquiKeys(function.Arguments[1], left, right, keys, depth + 1);
            return;
        }
        if (function.FunctionName is not ("=" or "==")) throw Unsupported("non-equality join condition");
        (bool IsLeft, Column Column) ResolveSide(Expression arg)
        {
            var candidates = Candidates(arg, left).Select(column => (true, column))
                .Concat(Candidates(arg, right).Select(column => (false, column))).Take(2).ToArray();
            if (candidates.Length != 1) throw Invalid("Unknown or ambiguous Connect join key.");
            return candidates[0];
        }

        var first = ResolveSide(function.Arguments[0]);
        var second = ResolveSide(function.Arguments[1]);
        if (first.IsLeft == second.IsLeft) throw Unsupported("join keys must reference both inputs");
        keys.Add(first.IsLeft ? (first.Column, second.Column) : (second.Column, first.Column));
    }
}
