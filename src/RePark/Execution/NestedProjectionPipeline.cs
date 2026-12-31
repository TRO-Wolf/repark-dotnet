using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

public static partial class QueryEngine
{
    // Validate the original scopes before narrowing any intermediate schema.
    // Only unused total aliases may disappear; computed expressions keep their
    // evaluation and dependencies even when the final consumer drops them.
    private static Relation? BindNestedProjectionPipeline(JsonElement root,
        IReadOnlyDictionary<string, string> sources, EngineOptions options, IcebergDeletePlan icebergDeletes)
    {
        string? operation = root.GetProperty("op").GetString();
        if (operation is not ("project" or "aggregate")) return null;
        var consumerExpressions = root.GetProperty(operation == "project" ? "columns" : "metrics");
        if (operation == "project" &&
            (ContainsGenerator(root.GetProperty("columns")) || HasStar(root.GetProperty("columns")))) return null;
        var source = root.GetProperty("input");
        var stages = new List<JsonElement>();
        while (source.GetProperty("op").GetString() is "project" or "filter" or "sort")
        {
            if (source.GetProperty("op").GetString() == "project")
            {
                var columns = source.GetProperty("columns");
                if (HasStar(columns)) return null;
            }
            stages.Add(source);
            source = source.GetProperty("input");
        }
        if (!stages.Any(stage => stage.GetProperty("op").GetString() == "sort" ||
                stage.GetProperty("op").GetString() == "project" &&
                stage.GetProperty("columns").EnumerateArray().Any(column =>
                    !column.GetProperty("expr").TryGetProperty("col", out var name) ||
                    name.GetString() != column.GetProperty("name").GetString())) ||
            source.GetProperty("op").GetString() is not ("parquet" or "snapshot" or "iceberg") ||
            source.TryGetProperty("iceberg", out _)) return null;
        if (!HasAccess(consumerExpressions) && !stages.Any(stage => stage.GetProperty("op").GetString() switch
            {
                "project" => HasAccess(stage.GetProperty("columns")),
                "filter" => HasAccess(stage.GetProperty("predicate")),
                _ => false
            })) return null;

        return BindNestedProjectionStages(root, operation, stages, source, sources, options, icebergDeletes);

        static bool HasStar(JsonElement columns) => columns.EnumerateArray().Any(column => column.TryGetProperty("star", out _));
        static bool HasAccess(JsonElement expression) => expression.ValueKind switch
        {
            JsonValueKind.Array => expression.EnumerateArray().Any(HasAccess),
            JsonValueKind.Object => expression.TryGetProperty("op", out var op) &&
                op.GetString() is "getField" or "getItem" or "get" or "element_at" or "try_element_at" or "inline" or "inline_outer" ||
                expression.EnumerateObject().Any(property => HasAccess(property.Value)),
            _ => false
        };
    }

    // Keep schema binding and rewriting off the JIT path for flat scans.
    private static Relation? BindNestedProjectionStages(JsonElement root, string operation,
        List<JsonElement> stages, JsonElement source, IReadOnlyDictionary<string, string> sources,
        EngineOptions options, IcebergDeletePlan icebergDeletes)
    {
        // Every expression in the innermost projection must bind, including
        // unused aliases. Unreferenced source roots need no Arrow conversion.
        var metadataRoots = new HashSet<string>(StringComparer.Ordinal);
        JsonElement? innermostColumns = null;
        for (int i = stages.Count - 1; i >= 0; i--)
        {
            var stage = stages[i];
            if (stage.GetProperty("op").GetString() == "filter")
                CollectColumnNames(stage.GetProperty("predicate"), metadataRoots);
            else if (stage.GetProperty("op").GetString() == "sort")
                foreach (var key in stage.GetProperty("keys").EnumerateArray())
                    metadataRoots.Add(key.GetProperty("column").GetString()!);
            else
            {
                innermostColumns = stage.GetProperty("columns");
                // Outer names refer to the projection, not the file.
                break;
            }
        }
        using var iceberg = source.GetProperty("op").GetString() == "iceberg"
            ? NativeIcebergScan.Prepare(source, sources, options) : null;
        var parquet = iceberg is null ? PrepareParquetSource(source, sources) : null;
        // Only filters below every projection can prune the source. The first
        // one in execution order must remain first, including throwing filters.
        JsonElement? firstFilter = stages[^1].GetProperty("op").GetString() == "filter"
            ? stages[^1].GetProperty("predicate") : null;
        Relation Scan(HashSet<string> required, IcebergFieldSelection? selection = null) => iceberg is not null
            ? iceberg.Bind(required: required, predicate: firstFilter, selection: selection)
            : BindParquetSource(source, sources, required, SourceFilters(), options, icebergDeletes, false, false, selection, parquet);
        Stack<JsonElement> SourceFilters()
        {
            var filters = new Stack<JsonElement>();
            if (firstFilter is { } predicate) filters.Push(predicate);
            return filters;
        }

        if (innermostColumns is { } sourceColumns)
        {
            HashSet<string>? generated = null;
            if (ContainsGenerator(sourceColumns) && ContainsWindow(sourceColumns))
            {
                // Implicit inline/map names require the original collection
                // shape. This metadata-only binding also keeps scalar names
                // separate from window names that resolve after expansion.
                var arguments = new HashSet<string>(metadataRoots, StringComparer.Ordinal);
                foreach (var column in sourceColumns.EnumerateArray())
                    if (IsGenerator(column.GetProperty("expr")))
                        CollectColumnNames(column.GetProperty("expr").GetProperty("arg"), arguments);
                var generatorInput = Scan(arguments);
                generated = sourceColumns.EnumerateArray().Select(column => column.GetProperty("expr"))
                    .Where(IsGenerator).SelectMany(expression => BindGenerator(expression, generatorInput.Schema).Fields)
                    .Select(field => field.Name).ToHashSet(StringComparer.Ordinal);
            }
            foreach (var column in sourceColumns.EnumerateArray())
                CollectColumnNames(column.GetProperty("expr"), metadataRoots, generated);
        }
        else metadataRoots.UnionWith(RequiredColumns(root, operation)!);

        var original = Scan(metadataRoots);
        var validatedSourceSchema = original.Schema;
        var inputSchemas = new Schema[stages.Count];
        for (int i = stages.Count - 1; i >= 0; i--)
        {
            inputSchemas[i] = original.Schema;
            var stage = stages[i];
            original = ApplyStage(stage, original);
        }
        var expected = operation == "project" ? Project(original, root.GetProperty("columns"), options)
            : RelationalOps.Aggregate(root, original, options);
        var selection = new IcebergFieldSelection();
        if (operation == "project")
        {
            foreach (var column in root.GetProperty("columns").EnumerateArray())
                if (!selection.CollectExpression(column.GetProperty("expr"))) return null;
        }
        else
        {
            foreach (var key in root.GetProperty("keys").EnumerateArray())
                selection.CollectExpression(JsonSerializer.SerializeToElement(new { col = key.GetString() }));
            foreach (var metric in root.GetProperty("metrics").EnumerateArray())
            {
                if (metric.TryGetProperty("column", out var column))
                    selection.CollectExpression(JsonSerializer.SerializeToElement(new { col = column.GetString() }));
                if (metric.TryGetProperty("orderBy", out var orderBy))
                    selection.CollectExpression(JsonSerializer.SerializeToElement(new { col = orderBy.GetString() }));
                if (metric.TryGetProperty("expr", out var expression) && !selection.CollectExpression(expression)) return null;
                if (metric.TryGetProperty("orderExpr", out var order) && !selection.CollectExpression(order)) return null;
            }
        }

        var projected = new JsonElement?[stages.Count];
        var remapInline = new bool[stages.Count];
        for (int i = 0; i < stages.Count; i++)
        {
            var stage = stages[i];
            if (stage.GetProperty("op").GetString() == "filter")
            {
                if (!selection.CollectExpression(stage.GetProperty("predicate"))) return null;
                continue;
            }
            if (stage.GetProperty("op").GetString() == "sort")
            {
                // A sort remains in its original position and retains all its
                // keys even when the consumer drops them. Reuse the ordinary
                // sort binder so null placement, stable ties and limits match.
                foreach (var key in stage.GetProperty("keys").EnumerateArray())
                    selection.CollectExpression(JsonSerializer.SerializeToElement(new { col = key.GetProperty("column").GetString() }));
                continue;
            }
            var previous = new IcebergFieldSelection();
            // Reuse the parsed plan unless a total alias actually disappears.
            // Long rename chains usually retain every column.
            var columns = stage.GetProperty("columns");
            var generatedWindows = new IcebergFieldSelection();
            Dictionary<int, JsonElement>? windowSources = null;
            if (ContainsGenerator(columns) && ContainsWindow(columns))
            {
                var generated = columns.EnumerateArray().Select(column => column.GetProperty("expr"))
                    .Where(IsGenerator).SelectMany(expression => BindGenerator(expression, inputSchemas[i]).Fields)
                    .Select(field => field.Name).ToHashSet(StringComparer.Ordinal);
                windowSources = new();
                int ordinal = 0;
                foreach (var column in columns.EnumerateArray())
                {
                    var expression = column.GetProperty("expr");
                    if (ContainsWindow(expression))
                        windowSources.Add(ordinal, MixedWindowSources(expression, generated, previous, generatedWindows));
                    ordinal++;
                }
            }
            List<JsonElement>? retained = null;
            int index = 0;
            foreach (var column in columns.EnumerateArray())
            {
                index++;
                var expression = column.GetProperty("expr");
                if (IsGenerator(expression))
                {
                    var shape = BindGenerator(expression, inputSchemas[i]);
                    IcebergFieldSelection.Node demand;
                    if (shape.Inline)
                    {
                        remapInline[i] = expression.TryGetProperty("aliases", out _);
                        var fields = ((StructType)((ListType)shape.Collection.Type).ValueDataType).Fields;
                        if (fields.Select(field => field.Name).Distinct(StringComparer.Ordinal).Count() != fields.Count) return null;
                        demand = new();
                        for (int child = 0; child < shape.Fields.Length; child++)
                            if (GeneratedDemand(shape.Fields[child].Name) is { } requested)
                                demand.Children.Add(fields[child].Name, requested);
                        // A generator still determines cardinality when every
                        // generated output is dropped. Avoid empty structs.
                        if (demand.Children.Count == 0) demand.Whole = true;
                    }
                    else
                    {
                        var value = shape.Fields[^1];
                        // Keys and positions do not specify a value subtree.
                        demand = GeneratedDemand(value.Name) ?? new IcebergFieldSelection.Node { Whole = true };
                    }
                    var collection = new IcebergFieldSelection.Node { Element = demand };
                    if (!previous.RequireExpression(expression.GetProperty("arg"), collection)) return null;
                }
                else if (windowSources?.TryGetValue(index - 1, out var sourceExpression) == true)
                {
                    // Window requirements have already been routed to their
                    // proper scope. Keep all ordinary scalar dependencies and
                    // retain the original expression, even when unused.
                    if (!previous.CollectExpression(sourceExpression)) return null;
                }
                else if (selection.Roots.TryGetValue(column.GetProperty("name").GetString()!, out var requested))
                {
                    if (!previous.RequireExpression(expression, requested)) return null;
                }
                else if (TotalAlias(expression))
                {
                    retained ??= columns.EnumerateArray().Take(index - 1).ToList();
                    continue;
                }
                // An unused window still sorts its input, and computed
                // neighbors still evaluate after that sort. Retain both the
                // expression and all window value/partition/order columns.
                else if (!previous.CollectExpression(expression)) return null;
                retained?.Add(column);
            }
            projected[i] = retained is null ? columns : JsonSerializer.SerializeToElement(retained);
            selection = previous;

            IcebergFieldSelection.Node? GeneratedDemand(string name)
            {
                var demands = new[] { selection.Roots.GetValueOrDefault(name), generatedWindows.Roots.GetValueOrDefault(name) }
                    .OfType<IcebergFieldSelection.Node>().ToArray();
                return demands.Length == 0 ? null : IcebergFieldSelection.Node.Merge(demands);
            }
        }
        if (!selection.HasNestedPaths) return null;
        if (iceberg is null) selection.ValidateParquetAgainst(validatedSourceSchema);
        var relation = Scan(selection.Roots.Keys.ToHashSet(StringComparer.Ordinal), selection);
        for (int i = stages.Count - 1; i >= 0; i--)
        {
            if (projected[i] is { } columns)
            {
                if (remapInline[i])
                {
                    if (InlineAliases(columns, inputSchemas[i], relation.Schema) is not { } rewritten) return null;
                    columns = rewritten;
                }
                relation = Project(relation, columns, options);
            }
            else relation = ApplyStage(stages[i], relation);
        }
        relation = operation == "project" ? Project(relation, root.GetProperty("columns"), options)
            : RelationalOps.Aggregate(root, relation, options);
        return SchemaMatches(expected.Schema, relation.Schema) ? relation : null;

        Relation ApplyStage(JsonElement stage, Relation input) => stage.GetProperty("op").GetString() switch
        {
            "project" => Project(input, stage.GetProperty("columns"), options),
            "filter" => Filter(input, stage.GetProperty("predicate"), options),
            "sort" => RelationalOps.Bind(stage, _ => input, options),
            _ => throw new InvalidOperationException("Unknown nested projection stage.")
        };

        static bool Inline(JsonElement expression) => IsGenerator(expression) &&
            expression.GetProperty("op").GetString() is "inline" or "inline_outer";
        static JsonElement? InlineAliases(JsonElement columns, Schema original, Schema narrowed)
        {
            var rewritten = JsonNode.Parse(columns.GetRawText())!.AsArray();
            for (int index = 0; index < columns.GetArrayLength(); index++)
            {
                var expression = columns[index].GetProperty("expr");
                if (!Inline(expression)) continue;
                var shape = BindGenerator(expression, original);
                var fields = ((StructType)((ListType)shape.Collection.Type).ValueDataType).Fields;
                var aliases = fields.Select((field, i) => (field.Name, Alias: shape.Fields[i].Name))
                    .ToDictionary(field => field.Name, field => field.Alias, StringComparer.Ordinal);
                var generated = rewritten[index]!["expr"]!.AsObject();
                generated.Remove("aliases");
                var retained = BindGenerator(JsonSerializer.SerializeToElement(generated), narrowed).Fields;
                if (retained.Any(field => !aliases.ContainsKey(field.Name))) return null;
                // Other consumers can retain more source fields than this
                // generator needs. Remap every surviving physical child.
                generated["aliases"] = new JsonArray(retained.Select(field =>
                    (JsonNode?)JsonValue.Create(aliases[field.Name])).ToArray());
            }
            return JsonSerializer.SerializeToElement(rewritten);
        }
        static bool TotalAlias(JsonElement expression) => expression.GetPropertyCount() == 1 && expression.TryGetProperty("col", out _) ||
            expression.TryGetProperty("op", out var op) && op.GetString() == "getField" && TotalAlias(expression.GetProperty("arg"));
    }
}
