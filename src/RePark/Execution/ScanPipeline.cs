using System.Text.Json;
using Apache.Arrow;

namespace RePark;

public static partial class QueryEngine
{
    // A projection or aggregate can narrow the output of filters immediately
    // above a file. Keep filter evaluation in the user's original order.
    private static Relation? BindScanPipeline(JsonElement root,
        IReadOnlyDictionary<string, string> sources, EngineOptions options, IcebergDeletePlan icebergDeletes,
        bool fullScan = false, HashSet<string>? required = null, ParquetReusePlan? reuse = null,
        Func<Relation, string, Relation>? stage = null, Func<HashSet<string>?>? getExtraVirtuals = null)
    {
        if (!fullScan && required is null &&
            BindNestedProjectionPipeline(root, sources, options, icebergDeletes) is { } nested) return nested;
        if (!fullScan && required is null &&
            BindComputedScanPipeline(root, sources, options, icebergDeletes, stage, getExtraVirtuals) is { } computed)
            return computed;
        var input = root;
        JsonElement? projection = null;
        string? operation = root.GetProperty("op").GetString();
        if (operation is "project" or "aggregate")
        {
            if (operation == "project") projection = input.GetProperty("columns");
            input = input.GetProperty("input");
        }

        var filters = new Stack<JsonElement>();
        while (input.GetProperty("op").GetString() == "filter")
        {
            filters.Push(input.GetProperty("predicate"));
            input = input.GetProperty("input");
        }
        using var iceberg = input.GetProperty("op").GetString() == "iceberg"
            ? NativeIcebergScan.Prepare(input, sources, options) : null;
        ParquetScan.PreparedSource? parquet = null;
        HashSet<string>? generated = null;
        List<(JsonElement Expression, Schema Outputs)>? implicitShapes = null;
        if (required is null && projection is { } projectedColumns &&
            !projectedColumns.EnumerateArray().Any(column => column.TryGetProperty("star", out _)))
        {
            if (TryProjectionGeneratedNames(projectedColumns, out var names)) generated = names;
            else if (input.GetProperty("op").GetString() is "iceberg" or "parquet" or "snapshot" &&
                !input.TryGetProperty("iceberg", out _))
            {
                // Implicit names depend on the collection type (and, for inline,
                // its struct fields). Bind only the generator's source roots to
                // inspect that metadata; no data pages or manifests are read.
                var arguments = new HashSet<string>(StringComparer.Ordinal);
                foreach (var column in projectedColumns.EnumerateArray())
                    if (column.TryGetProperty("expr", out var expression) && IsGenerator(expression))
                        CollectColumnNames(expression.GetProperty("arg"), arguments);
                if (iceberg is null) parquet = PrepareParquetSource(input, sources);
                var generatorInput = iceberg is not null
                    ? iceberg.Bind(arguments)
                    : BindParquetSource(input, sources, arguments, new(), options, icebergDeletes, false, false, prepared: parquet);
                implicitShapes = projectedColumns.EnumerateArray().Select(column => column.GetProperty("expr"))
                    .Where(IsGenerator).Select(expression => (expression,
                        new Schema(BindGenerator(expression, generatorInput.Schema).Fields, null))).ToList();
                generated = implicitShapes.SelectMany(shape => shape.Outputs.FieldsList).Select(field => field.Name)
                    .ToHashSet(StringComparer.Ordinal);
            }
        }
        var selection = required is null && (operation is "project" or "aggregate") &&
            (input.GetProperty("op").GetString() is "iceberg" or "parquet" or "snapshot" or "project")
            ? IcebergFieldSelection.TryPlan(root, ref input, filters, generated) : null;
        string? source = input.GetProperty("op").GetString();
        if (source is not ("parquet" or "snapshot" or "scan" or "iceberg")) return null;
        if (source == "scan" && (filters.Count == 0 || operation is not ("project" or "aggregate"))) return null;

        // Walk from the consumer to the file. An inner filter must carry any
        // fields required by a later predicate, even if the final output drops them.
        required ??= RequiredColumns(root, operation, generated);
        var outputs = new Stack<HashSet<string>>();
        if (required is not null)
        {
            foreach (var predicate in filters.Reverse())
            {
                if (options.NarrowFilterOutput) outputs.Push(new(required, StringComparer.Ordinal));
                CollectColumnNames(predicate, required);
            }
        }

        // Only exhaustive consumers, without residual filters that may raise on an
        // earlier group, can safely use native readers spanning row-group boundaries.
        bool coalesce = (fullScan || operation == "aggregate") && filters.Count == 0;
        var predicateForScan = filters.TryPeek(out var first) ? first : (JsonElement?)null;
        var relation = source == "scan"
            ? Scan(input.GetProperty("name").GetString(), sources, options.BatchSize, input)
            : source == "iceberg"
            ? iceberg?.Bind(required, predicateForScan, selection: selection, extraVirtuals: getExtraVirtuals?.Invoke())
                ?? NativeIcebergScan.Bind(input, sources, options, required, predicateForScan, selection: selection, extraVirtuals: getExtraVirtuals?.Invoke())
            : BindParquetSource(input, sources, required, filters, options, icebergDeletes, coalesce,
                grouped: operation == "aggregate" && root.GetProperty("keys").GetArrayLength() == 1 &&
                    filters.Count == 1 && options.SpillDirectory is null && options.FuseFilteredAggregate &&
                    options.FuseMultiAggregate, selection: selection, prepared: parquet);

        if (implicitShapes is not null)
            foreach (var (expression, expected) in implicitShapes)
                if (!SchemaMatches(expected, new Schema(BindGenerator(expression, relation.Schema).Fields, null)))
                    throw new InvalidDataException("Generator schema changed while binding its implicit output names.");

        if (selection is null && reuse is not null && options.ReuseParquetPages && source == "parquet" && filters.Count == 0 &&
            relation.Schema.FieldsList.Count > 0 && !input.TryGetProperty("iceberg", out _))
        {
            var path = Path.GetFullPath(sources[input.GetProperty("name").GetString()!]);
            var slot = reuse.Register(path, null, relation.Schema);
            relation = ReuseParquetScan(slot, relation.Schema, relation, null, null, null, options, coalesce);
        }

        if (stage is not null && operation == "aggregate") relation = stage(relation, "scanSource");
        if (operation == "aggregate" && options.FuseFilteredAggregate && filters.Count == 1 &&
            RelationalOps.TryFilteredAggregate(root, relation, filters.Peek(), options) is { } fused)
            return fused;

        ParquetReusePlan.Slot? filteredSlot = null;
        foreach (var predicate in filters)
        {
            var select = FilterKernel.BindChecked(predicate, relation.Schema, options.BatchPredicates, out bool total);
            var output = outputs.TryPop(out var columns) && columns.Count < relation.Schema.FieldsList.Count
                ? new SelectionOutput(relation.Schema, columns) : null;
            if (operation == "aggregate" && filters.Count == 1 &&
                RelationalOps.TryFilteredStringGroups(root, relation, select, output, options) is { } grouped)
                return grouped;
            var raw = relation;
            relation = FilterRows(raw, select, output: output, total: total);
            if (options.LateParquetMaterialization && total && source == "parquet" && filters.Count == 1 &&
                !input.TryGetProperty("iceberg", out _))
            {
                var path = Path.GetFullPath(sources[input.GetProperty("name").GetString()!]);
                relation = ParquetScan.LateFilter(path, raw.Schema, relation, predicate, options);
            }
            if (selection is null && reuse is not null && options.ReuseParquetFilters && total && source == "parquet" && filters.Count == 1 &&
                output is not null && output.Schema.FieldsList.Count > 0 && !input.TryGetProperty("iceberg", out _))
            {
                var path = Path.GetFullPath(sources[input.GetProperty("name").GetString()!]);
                filteredSlot = reuse.Register(path, predicate, output.Schema);
                relation = ReuseParquetScan(filteredSlot, raw.Schema, relation, select, output, predicate, options, coalesce);
            }
        }
        if (projection is { } project) return Project(relation, project, options);
        if (operation != "aggregate") return relation;
        if (stage is not null && filters.Count > 0) relation = stage(relation, "scanFilter");
        var aggregate = RelationalOps.Aggregate(root, relation, options, stage);
        return filteredSlot is not null && options.ReuseParquetPages
            ? ReuseParquetAggregate(filteredSlot, root, aggregate, options) : aggregate;
    }

    // Reuse the already-bound projections and total filters for each range.
    // A throwing expression must still run over the full input before the
    // original blocking sort can release its first row.
    private static IEnumerable<Relation> TransformRanges(IEnumerable<Relation> ranges, Schema schema,
        Func<Relation, CancellationToken, IEnumerable<RecordBatch>> read, CancellationToken token)
    {
        foreach (var segment in ranges)
        {
            token.ThrowIfCancellationRequested();
            yield return new Relation(schema, ct => read(segment, ct));
        }
    }

    private static HashSet<string>? RequiredColumns(JsonElement root, string? operation, HashSet<string>? generated = null)
    {
        HashSet<string>? required = null;
        if (operation == "project")
        {
            var columns = root.GetProperty("columns");
            if (columns.EnumerateArray().Any(c => c.TryGetProperty("star", out _))) return null;
            if (generated is null && !TryProjectionGeneratedNames(columns, out generated)) return null;
            required = new(StringComparer.Ordinal);
            foreach (var column in columns.EnumerateArray())
                CollectColumnNames(column.GetProperty("expr"), required, generated);
        }
        if (operation == "aggregate")
        {
            required = new(StringComparer.Ordinal);
            foreach (var key in root.GetProperty("keys").EnumerateArray())
                required.Add(key.GetString() ?? throw new ArgumentException("Expected an aggregate key name."));
            foreach (var metric in root.GetProperty("metrics").EnumerateArray())
            {
                if (metric.TryGetProperty("column", out var column))
                    required.Add(column.GetString() ?? throw new ArgumentException("Expected a metric column name."));
                if (metric.TryGetProperty("expr", out var expression)) CollectColumnNames(expression, required);
                if (metric.TryGetProperty("orderBy", out var order))
                    required.Add(order.GetString() ?? throw new ArgumentException("Expected a metric order column name."));
                if (metric.TryGetProperty("orderExpr", out var orderExpression)) CollectColumnNames(orderExpression, required);
            }
        }
        return required;
    }

    // Window names bind after expansion, whereas ordinary scalar references and
    // generator arguments still bind against the source. Implicit names require
    // the metadata-only generator binding above, never a guess about its syntax.
    internal static bool TryProjectionGeneratedNames(JsonElement columns, out HashSet<string> generated)
    {
        generated = new(StringComparer.Ordinal);
        if (!columns.EnumerateArray().Any(c => c.TryGetProperty("expr", out var expr) && ContainsWindow(expr))) return true;
        foreach (var column in columns.EnumerateArray())
            if (column.TryGetProperty("expr", out var expr) && IsGenerator(expr))
            {
                if (!expr.TryGetProperty("aliases", out var aliases)) return false;
                foreach (var alias in aliases.EnumerateArray()) generated.Add(alias.GetString()!);
            }
        return true;
    }

    private static void CollectColumnNames(JsonElement expr, HashSet<string> required, IReadOnlySet<string>? generated = null)
    {
        if (expr.TryGetProperty("col", out var name))
            required.Add(name.GetString() ?? throw new ArgumentException("Expected a column name."));
        if (expr.TryGetProperty("window", out var window))
        {
            if (window.TryGetProperty("column", out var value))
                AddWindowName(value);
            if (window.TryGetProperty("columns", out var multiCols))
                foreach (var c in multiCols.EnumerateArray()) AddWindowName(c);
            foreach (var key in window.GetProperty("partition").EnumerateArray())
                AddWindowName(key);
            foreach (var key in window.GetProperty("order").EnumerateArray())
                AddWindowName(key.GetProperty("column"));
        }
        if (expr.TryGetProperty("left", out var left)) CollectColumnNames(left, required, generated);
        if (expr.TryGetProperty("right", out var right)) CollectColumnNames(right, required, generated);
        if (expr.TryGetProperty("arg", out var arg)) CollectColumnNames(arg, required, generated);
        if (expr.TryGetProperty("key", out var lookupKey)) CollectColumnNames(lookupKey, required, generated);
        if (expr.TryGetProperty("op", out var op) && op.GetString() == "fillNa")
            CollectColumnNames(expr.GetProperty("value"), required, generated);
        if (expr.TryGetProperty("args", out var args))
            foreach (var argument in args.EnumerateArray()) CollectColumnNames(argument, required, generated);

        void AddWindowName(JsonElement value)
        {
            string name = value.GetString() ?? throw new ArgumentException("Expected a window column name.");
            if (generated?.Contains(name) != true) required.Add(name);
        }
    }

    // Prune unused source columns beneath withColumn / project chains feeding an
    // aggregate or projection, and fuse consecutive independent withColumn nodes.
    private static Relation? BindComputedScanPipeline(JsonElement root,
        IReadOnlyDictionary<string, string> sources, EngineOptions options, IcebergDeletePlan icebergDeletes,
        Func<Relation, string, Relation>? stage, Func<HashSet<string>?>? getExtraVirtuals)
    {
        // Zero-allocation UTF-8 leaf check before allocating stage lists or
        // walking expressions for generators/windows.
        var rootOp = root.GetProperty("op");
        bool isProject = rootOp.ValueEquals("project"u8);
        if (!isProject && !rootOp.ValueEquals("aggregate"u8)) return null;

        var probe = root.GetProperty("input");
        bool hasWithColumnOrProject = false;
        while (true)
        {
            var probeOp = probe.GetProperty("op");
            if (probeOp.ValueEquals("withColumn"u8) || probeOp.ValueEquals("project"u8))
                hasWithColumnOrProject = true;
            else if (!probeOp.ValueEquals("filter"u8))
                break;
            probe = probe.GetProperty("input");
        }
        if (!hasWithColumnOrProject) return null;
        var leafOp = probe.GetProperty("op");
        if ((!leafOp.ValueEquals("parquet"u8) && !leafOp.ValueEquals("snapshot"u8) && !leafOp.ValueEquals("iceberg"u8)) ||
            probe.TryGetProperty("iceberg", out _))
            return null;
        if (HasNestedAccess(root)) return null;
        string operation = isProject ? "project" : "aggregate";
        string sourceOp = leafOp.ValueEquals("iceberg"u8) ? "iceberg" : leafOp.ValueEquals("snapshot"u8) ? "snapshot" : "parquet";
        return BindComputedScanStages(root, operation, sourceOp, sources, options, icebergDeletes, stage, getExtraVirtuals);
    }

    private static Relation? BindComputedScanStages(JsonElement root, string operation, string sourceOp,
        IReadOnlyDictionary<string, string> sources, EngineOptions options, IcebergDeletePlan icebergDeletes,
        Func<Relation, string, Relation>? stage, Func<HashSet<string>?>? getExtraVirtuals)
    {
        if (operation == "project")
        {
            var rootCols = root.GetProperty("columns");
            if (rootCols.EnumerateArray().Any(c => c.TryGetProperty("star", out _))) return null;
            if (!TryProjectionGeneratedNames(rootCols, out var rootGen)) return null;
            if (rootGen.Count > 0) return null;
        }

        var stages = new List<JsonElement>();
        var cursor = root.GetProperty("input");
        while (cursor.GetProperty("op").GetString() is "withColumn" or "project" or "filter")
        {
            string op = cursor.GetProperty("op").GetString()!;
            if (op == "withColumn")
            {
                var expr = cursor.GetProperty("expr");
                if (IsGenerator(expr) || ContainsWindow(expr)) return null;
            }
            else if (op == "project")
            {
                var cols = cursor.GetProperty("columns");
                if (cols.EnumerateArray().Any(c => c.TryGetProperty("star", out _)) ||
                    ContainsGenerator(cols) || ContainsWindow(cols)) return null;
            }
            stages.Add(cursor);
            cursor = cursor.GetProperty("input");
        }

        var required = RequiredColumns(root, operation);
        if (required is null) return null;

        // Validate every stage expression against full source metadata (zero data pages read).
        using var iceberg = sourceOp == "iceberg" ? NativeIcebergScan.Prepare(cursor, sources, options) : null;
        var parquet = iceberg is null ? PrepareParquetSource(cursor, sources) : null;
        var fullSource = iceberg is not null
            ? iceberg.Bind(extraVirtuals: getExtraVirtuals?.Invoke())
            : BindParquetSource(cursor, sources, null, new(), options, icebergDeletes, false, false, prepared: parquet);
        var fullSchema = fullSource.Schema;
        var curSchema = fullSchema;
        for (int i = stages.Count - 1; i >= 0; i--)
        {
            var st = stages[i];
            string op = st.GetProperty("op").GetString()!;
            if (op == "filter")
            {
                _ = ScalarExpression.Bind(st.GetProperty("predicate"), curSchema);
            }
            else if (op == "withColumn")
            {
                string colName = st.GetProperty("name").GetString() ?? throw new ArgumentException("Expected a column name.");
                var bound = ScalarExpression.BindCore(st.GetProperty("expr"), curSchema, allowStruct: true);
                var nextFields = curSchema.FieldsList.ToList();
                int idx = curSchema.GetFieldIndex(colName, StringComparer.Ordinal);
                var field = new Field(colName, bound.Type, bound.Nullable);
                if (idx >= 0) nextFields[idx] = field;
                else nextFields.Add(field);
                curSchema = new Schema(nextFields, null);
            }
            else
            {
                var nextFields = new List<Field>();
                foreach (var c in st.GetProperty("columns").EnumerateArray())
                {
                    string colName = c.GetProperty("name").GetString() ?? throw new ArgumentException("Expected a projection name.");
                    var bound = ScalarExpression.BindCore(c.GetProperty("expr"), curSchema, allowStruct: true);
                    nextFields.Add(new Field(colName, bound.Type, bound.Nullable));
                }
                EnsureUnique(nextFields);
                curSchema = new Schema(nextFields, null);
            }
        }

        // Backward required-column propagation through stages.
        var active = new bool[stages.Count];
        var narrowedProjectCols = new List<JsonElement>?[stages.Count];
        for (int i = 0; i < stages.Count; i++)
        {
            var st = stages[i];
            string op = st.GetProperty("op").GetString()!;
            if (op == "filter")
            {
                active[i] = true;
                CollectColumnNames(st.GetProperty("predicate"), required);
            }
            else if (op == "withColumn")
            {
                string colName = st.GetProperty("name").GetString()!;
                var expr = st.GetProperty("expr");
                if (required.Contains(colName))
                {
                    active[i] = true;
                    required.Remove(colName);
                    CollectColumnNames(expr, required);
                }
                else if (!IsTotalColumnExpression(expr))
                {
                    active[i] = true;
                    CollectColumnNames(expr, required);
                }
            }
            else
            {
                active[i] = true;
                var nextReq = new HashSet<string>(StringComparer.Ordinal);
                var kept = new List<JsonElement>();
                foreach (var c in st.GetProperty("columns").EnumerateArray())
                {
                    string colName = c.GetProperty("name").GetString()!;
                    var expr = c.GetProperty("expr");
                    if (required.Contains(colName) || !IsTotalColumnExpression(expr))
                    {
                        kept.Add(c);
                        CollectColumnNames(expr, nextReq);
                    }
                }
                narrowedProjectCols[i] = kept;
                required = nextReq;
            }
        }

        // Only prune if we actually drop columns or fuse withColumn stages.
        if (required.Count >= fullSchema.FieldsList.Count && active.All(a => a) &&
            stages.Count(s => s.GetProperty("op").GetString() == "withColumn") < 2)
            return null;

        // Collect contiguous bottom filters directly above the source for row-group pruning.
        // Push top-to-bottom so the bottom-most (earliest) filter sits on top of the stack
        // for pruning and runs first during replay.
        int replayStart = stages.Count - 1;
        while (replayStart >= 0 && stages[replayStart].GetProperty("op").GetString() == "filter")
            replayStart--;
        var bottomFilters = new Stack<JsonElement>();
        for (int i = replayStart + 1; i < stages.Count; i++)
            bottomFilters.Push(stages[i].GetProperty("predicate"));
        bool anyFilter = stages.Any(s => s.GetProperty("op").GetString() == "filter");
        bool coalesce = operation == "aggregate" && !anyFilter;
        JsonElement? predicateForScan = bottomFilters.TryPeek(out var firstPred) ? firstPred : null;

        Relation relation = sourceOp == "iceberg"
            ? iceberg!.Bind(required, predicateForScan, extraVirtuals: getExtraVirtuals?.Invoke())
            : BindParquetSource(cursor, sources, required, bottomFilters, options, icebergDeletes, coalesce,
                grouped: false, prepared: parquet);
        if (stage is not null && operation == "aggregate") relation = stage(relation, "scanSource");

        foreach (var pred in bottomFilters)
        {
            var select = FilterKernel.BindChecked(pred, relation.Schema, options.BatchPredicates, out bool total);
            relation = FilterRows(relation, select, total: total);
        }

        // Replay remaining active stages bottom-to-top, fusing consecutive independent withColumns.
        for (int i = replayStart; i >= 0; i--)
        {
            if (!active[i]) continue;
            var st = stages[i];
            string op = st.GetProperty("op").GetString()!;
            if (op == "filter")
            {
                relation = Filter(relation, st.GetProperty("predicate"), options);
            }
            else if (op == "withColumn")
            {
                var columns = ExistingColumns(relation).ToList();
                var addedInRun = new HashSet<string>(StringComparer.Ordinal);
                while (i >= 0 && (!active[i] || stages[i].GetProperty("op").GetString() == "withColumn"))
                {
                    if (!active[i]) { i--; continue; }
                    var cur = stages[i];
                    string colName = cur.GetProperty("name").GetString()!;
                    var exprNode = cur.GetProperty("expr");
                    var refs = new HashSet<string>(StringComparer.Ordinal);
                    CollectColumnNames(exprNode, refs);
                    if (addedInRun.Count > 0 && (refs.Overlaps(addedInRun) || addedInRun.Contains(colName)))
                        break;
                    var bound = ScalarExpression.BindCore(exprNode, relation.Schema, allowStruct: true);
                    int existingIdx = columns.FindIndex(c => c.Name == colName);
                    if (existingIdx >= 0) columns[existingIdx] = (colName, bound);
                    else columns.Add((colName, bound));
                    addedInRun.Add(colName);
                    i--;
                }
                i++; // compensate for outer loop decrement
                relation = Project(relation, columns);
            }
            else
            {
                var kept = narrowedProjectCols[i]!;
                if (kept.Count == 0)
                {
                    // Zero-column projection feeding COUNT(*): keep one lightweight column if needed.
                    if (relation.Schema.FieldsList.Count > 0)
                        relation = Project(relation, [(relation.Schema[0].Name, ScalarExpression.Reference(relation.Schema, 0))]);
                }
                else
                {
                    relation = Project(relation, JsonSerializer.SerializeToElement(kept), options);
                }
            }
        }

        if (operation == "project") return Project(relation, root.GetProperty("columns"), options);
        return RelationalOps.Aggregate(root, relation, options, stage);
    }

    private static bool IsTotalColumnExpression(JsonElement expr) =>
        expr.ValueKind == JsonValueKind.Object && (expr.TryGetProperty("col", out _) || expr.TryGetProperty("lit", out _));

    private static bool HasNestedAccess(JsonElement node) => node.ValueKind switch
    {
        JsonValueKind.Array => node.EnumerateArray().Any(HasNestedAccess),
        JsonValueKind.Object => (node.TryGetProperty("op", out var op) &&
            op.ValueKind == JsonValueKind.String &&
            (op.ValueEquals("getField"u8) || op.ValueEquals("getItem"u8) || op.ValueEquals("get"u8) ||
             op.ValueEquals("element_at"u8) || op.ValueEquals("try_element_at"u8) ||
             op.ValueEquals("inline"u8) || op.ValueEquals("inline_outer"u8))) ||
            node.EnumerateObject().Any(property => HasNestedAccess(property.Value)),
        _ => false
    };
}
