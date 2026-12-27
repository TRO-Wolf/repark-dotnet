using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Google.Protobuf;
using Grpc.Core;
using RePark.Iceberg;
using Spark.Connect;
using SparkRelation = Spark.Connect.Relation;

namespace RePark.Connect;

internal sealed partial class ConnectPlan(
    IReadOnlyDictionary<string, string> tables,
    IReadOnlyDictionary<string, ConnectPlan.SavedView> views,
    IReadOnlyDictionary<string, string> icebergCatalogs,
    IReadOnlyDictionary<string, JsonElement> remoteIcebergCatalogs,
    EngineOptions options,
    CancellationToken token,
    Func<string, bool>? dropView = null)
{
    internal static RpcException Unsupported(string feature) =>
        new(new Status(StatusCode.Unimplemented, $"Unsupported RePark Connect operation: {feature}"));

    internal sealed record Query(Relation Relation, Apache.Arrow.Schema Schema);

    internal sealed record SavedView(JsonObject Node, string[] ColumnNames, IReadOnlyDictionary<string, string> Sources);

    private sealed record Column(string Name, string Native, string? Qualifier = null,
        long[]? Plans = null, bool Hidden = false, bool MatchAnyPlan = false)
    {
        internal bool Matches(long id) => MatchAnyPlan || Plans?.Contains(id) == true;
    }

    private sealed record Plan(JsonObject Node, Column[] Columns)
    {
        internal IEnumerable<Column> Visible => Columns.Where(column => !column.Hidden);
    }

    private static readonly JsonSerializerOptions Serialization = new() { MaxDepth = 128 };
    private static readonly Apache.Arrow.Schema DropViewSchema = new([new Field("value", BooleanType.Default, false)], null);
    private static readonly Apache.Arrow.Schema ShowStringSchema = new([new Field("show_string", StringType.Default, false)], null);
    private static readonly Regex SqlDecimalLiteralRegex = new(@"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$", RegexOptions.CultureInvariant);
    private readonly Dictionary<string, string> sources = new(tables, StringComparer.Ordinal);
    private readonly Dictionary<string, Column[]> tableColumns = new(StringComparer.Ordinal);
    private int steps;
    private int sequence;

    internal JsonObject LowerPredicateForColumns(Spark.Connect.Expression expression, IReadOnlyList<string> columnNames)
    {
        var cols = columnNames.Select(name => new Column(name, name, MatchAnyPlan: true)).ToArray();
        return Scalar(expression, new Plan(new JsonObject(), cols), 0);
    }

    internal Relation BindForWrite(SparkRelation input)
    {
        var plan = VisibleOnly(Lower(input, 0));
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var column in plan.Columns)
        {
            if (string.IsNullOrEmpty(column.Name))
                throw Invalid("Write input column name cannot be empty.");
            if (!seen.Add(column.Name))
                throw Invalid($"Duplicate output column name '{column.Name}' in write input.");
        }
        var relation = BindNative(plan.Node);
        var fields = relation.Schema.FieldsList;
        if (fields.Count != plan.Columns.Length) throw new InvalidOperationException("Unexpected Connect plan schema.");
        if (fields.Select(field => field.Name).SequenceEqual(plan.Columns.Select(column => column.Name)))
            return relation;
        var items = plan.Columns.Select(column => (new Column(column.Name, column.Name), Reference(column)));
        return BindNative(Project(plan, items).Node);
    }

    internal Query Bind(SparkRelation root)
    {
        if (root.Catalog is { } catalog)
            return BindCatalog(catalog);
        if (root.ShowString is { } show)
            return BindShowString(show);
        var plan = Lower(root, 0);
        plan = VisibleOnly(plan);
        var relation = BindNative(plan.Node);
        var fields = relation.Schema.FieldsList;
        if (fields.Count != plan.Columns.Length) throw new InvalidOperationException("Unexpected Connect plan schema.");
        if (fields.Select(field => field.Name).SequenceEqual(plan.Columns.Select(column => column.Name)))
            return new(relation, relation.Schema);
        var schema = new Apache.Arrow.Schema(fields.Select((field, index) =>
            new Field(plan.Columns[index].Name, field.DataType, field.IsNullable, field.Metadata)), relation.Schema.Metadata);
        return new(relation, schema);
    }

    internal string Explain(SparkRelation root)
    {
        var query = Bind(root);
        var sb = new StringBuilder();
        sb.AppendLine("== Physical Plan (RePark C# Arrow) ==");
        sb.Append("Output: ");
        sb.AppendLine(string.Join(", ", query.Schema.FieldsList.Select(f => $"{f.Name}:{SimpleTypeName(f.DataType)}")));
        var joinPlan = query.Relation.ExplainJoinPlan(token);
        if (joinPlan.Decisions.Count > 0)
        {
            sb.AppendLine("Joins:");
            foreach (var d in joinPlan.Decisions)
                sb.AppendLine($"  - build={d.BuildSide} (reason: {d.Reason})");
        }
        return sb.ToString().TrimEnd();
    }

    internal SavedView CaptureView(SparkRelation input)
    {
        var plan = VisibleOnly(Lower(input, 0));
        var relation = BindNative(plan.Node);
        var fields = relation.Schema.FieldsList;
        if (fields.Count != plan.Columns.Length) throw new InvalidOperationException("Unexpected Connect plan schema.");
        var node = plan.Node;
        if (!fields.Select(field => field.Name).SequenceEqual(plan.Columns.Select(column => column.Name)))
        {
            var items = plan.Columns.Select(column => (new Column(column.Name, column.Name), Reference(column)));
            node = Project(plan, items).Node;
        }
        var extraSources = sources
            .Where(kv => !tables.ContainsKey(kv.Key))
            .ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal);
        return new((JsonObject)node.DeepClone(), plan.Columns.Select(c => c.Name).ToArray(), extraSources);
    }

    internal static string[] SplitMultipartIdentifier(string identifier) => SplitIdentifier(identifier);

    internal (Relation Relation, IReadOnlyList<IcebergScanPin> Pins) BindSqlForDml(
        string sql,
        Func<JsonObject, Apache.Arrow.Schema, JsonObject>? rewrite = null)
    {
        var parsed = ResolveSqlTables(SqlPlanner.ParseCatalogQuery(sql), 0);
        var pins = new List<IcebergScanPin>();
        CollectIcebergPins(parsed, pins);
        var relation = BindNative(parsed);
        if (rewrite is not null)
            relation = BindNative(rewrite(parsed, relation.Schema));
        return (relation, pins);
    }

    private static void CollectIcebergPins(JsonNode? node, List<IcebergScanPin> pins)
    {
        if (node is JsonObject obj)
        {
            if (obj["op"]?.GetValue<string>() == "iceberg" && obj["pin"] is { } pinNode)
            {
                var pin = pinNode.Deserialize<IcebergScanPin>(JsonSerializerOptions.Web);
                if (pin is not null) pins.Add(pin);
                return;
            }
            foreach (var prop in obj) CollectIcebergPins(prop.Value, pins);
        }
        else if (node is JsonArray arr)
            foreach (var item in arr) CollectIcebergPins(item, pins);
    }

    private Query BindDropTempView(string viewName)
    {
        if (string.IsNullOrEmpty(viewName)) throw Invalid("A temporary view name is required.");
        bool dropped = dropView?.Invoke(viewName) ?? false;
        var relation = new Relation(DropViewSchema, _ => SingleBoolean(dropped));
        return new(relation, DropViewSchema);

        static IEnumerable<RecordBatch> SingleBoolean(bool value)
        {
            var array = new BooleanArray.Builder().Append(value).Build();
            yield return new RecordBatch(DropViewSchema, [array], 1);
        }
    }

    private Relation BindNative(JsonObject plan)
    {
        token.ThrowIfCancellationRequested();
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(plan, Serialization), sources, options);
    }

    private static RpcException Invalid(string message) => new(new Status(StatusCode.InvalidArgument, message));

    private JsonObject ResolveTable(
        string[] parts,
        long? snapshotId,
        string? reference,
        long? asOfTimestampMs,
        string? metadataTable,
        string? refType = null)
    {
        if (parts.Length == 3 && parts[0].Equals("spark_catalog", StringComparison.Ordinal) &&
            parts[1].Equals("default", StringComparison.Ordinal) &&
            !icebergCatalogs.ContainsKey("spark_catalog") && !remoteIcebergCatalogs.ContainsKey("spark_catalog"))
            parts = [parts[2]];
        else if (parts.Length == 2 && parts[0].Equals("default", StringComparison.Ordinal) &&
            !icebergCatalogs.ContainsKey("default") && !remoteIcebergCatalogs.ContainsKey("default"))
            parts = [parts[1]];

        // Iceberg .branch_<name> and .tag_<name> identifier suffixes.
        if (parts.Length >= 4 &&
            (parts[^1].StartsWith("branch_", StringComparison.Ordinal) || parts[^1].StartsWith("tag_", StringComparison.Ordinal)))
        {
            string kind = parts[^1].StartsWith("branch_", StringComparison.Ordinal) ? "branch" : "tag";
            string suffix = parts[^1][(kind.Length + 1)..];
            if (suffix.Length > 0)
            {
                if (snapshotId is not null || reference is not null || asOfTimestampMs is not null || refType is not null)
                    throw Invalid("Cannot combine .branch_/.tag_ suffix with VERSION AS OF or TIMESTAMP AS OF.");
                reference = suffix;
                refType = kind;
                parts = parts[..^1];
            }
        }
        if (parts.Length >= 4 && metadataTable is null && MetadataTableNames.Contains(parts[^1]))
        {
            string candidate = parts[^1].ToLowerInvariant();
            string[] baseParts = parts[..^1];
            bool baseExists = false;
            if (icebergCatalogs.TryGetValue(baseParts[0], out var localRoot))
            {
                var localCat = new IcebergLocalCatalog(localRoot);
                baseExists = !localCat.TableExists(parts[1..]) && localCat.TableExists(baseParts[1..]);
            }
            else if (remoteIcebergCatalogs.TryGetValue(baseParts[0], out var remoteEl))
            {
                baseExists = !RemoteTableExists(remoteEl, parts[1..]) && RemoteTableExists(remoteEl, baseParts[1..]);
            }
            if (baseExists)
            {
                metadataTable = candidate;
                parts = baseParts;
            }
        }

        if (parts.Length == 1)
        {
            if (snapshotId is not null || reference is not null || asOfTimestampMs is not null || metadataTable is not null)
                throw Invalid("VERSION AS OF / TIMESTAMP AS OF / metadata tables require a mounted Iceberg table.");
            string name = parts[0];
            if (views.TryGetValue(name, out var view))
            {
                foreach (var (key, path) in view.Sources) sources[key] = path;
                return (JsonObject)view.Node.DeepClone();
            }
            if (tables.ContainsKey(name))
                return new() { ["op"] = "parquet", ["name"] = name };
            throw new RpcException(new Status(StatusCode.NotFound, "Unknown server table."));
        }
        if (parts.Length < 3)
            throw new RpcException(new Status(StatusCode.NotFound, "Unknown server table."));

        string alias = parts[0];
        string[] identifier = parts[1..];
        if (icebergCatalogs.TryGetValue(alias, out var warehouseRoot))
        {
            var catalog = new IcebergLocalCatalog(warehouseRoot);
            var table = catalog.LoadTableAsync(identifier, token).AsTask().GetAwaiter().GetResult();
            var pin = IcebergScanPin.Create(table, snapshotId, reference, asOfTimestampMs, refType);
            string sourceKey = $"__iceberg_local_{alias}";
            sources[sourceKey] = Path.Combine(catalog.Root, "warehouse");
            var obj = new JsonObject
            {
                ["op"] = "iceberg",
                ["name"] = sourceKey,
                ["pin"] = JsonSerializer.SerializeToNode(pin, JsonSerializerOptions.Web),
            };
            if (metadataTable is not null) obj["metadataTable"] = metadataTable;
            return obj;
        }
        if (remoteIcebergCatalogs.TryGetValue(alias, out var remoteElement))
        {
            var settings = IcebergRemoteReadFactory.Parse(remoteElement);
            using var context = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
            var table = context.LoadTableAsync(identifier, token).AsTask().GetAwaiter().GetResult();
            var pin = IcebergScanPin.Create(table, snapshotId, reference, asOfTimestampMs, refType);
            var obj = new JsonObject
            {
                ["op"] = "iceberg",
                ["remote"] = JsonNode.Parse(remoteElement.GetRawText()),
                ["pin"] = JsonSerializer.SerializeToNode(pin, JsonSerializerOptions.Web),
                ["identifier"] = new JsonArray(identifier.Select(part => (JsonNode?)JsonValue.Create(part)).ToArray()),
            };
            if (metadataTable is not null) obj["metadataTable"] = metadataTable;
            return obj;
        }
        throw new RpcException(new Status(StatusCode.NotFound, "Unknown server table."));
    }

    private JsonObject ResolveSqlTables(JsonObject node, int depth)
    {
        Check(depth);
        if (node["op"]?.GetValue<string>() == "table" && node["identifier"] is JsonArray idArray)
        {
            var parts = idArray.Select(item => item?.GetValue<string>() ?? throw Invalid("Invalid table identifier.")).ToArray();
            long? snapshotId = null;
            if (node["snapshotId"] is { } snapNode)
            {
                string raw = snapNode.GetValue<string>();
                if (!long.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out long parsed) || parsed <= 0)
                    throw Invalid("Invalid snapshot ID.");
                snapshotId = parsed;
            }
            string? reference = node["ref"]?.GetValue<string>();
            long? asOfMs = node["asOfTimestampMs"] is { } asOfNode ? asOfNode.GetValue<long>() : null;
            return ResolveTable(parts, snapshotId, reference, asOfMs, metadataTable: null);
        }
        foreach (var key in node.Select(kv => kv.Key).ToArray())
        {
            if (node[key] is JsonObject child)
            {
                var resolved = ResolveSqlTables(child, depth + 1);
                if (!ReferenceEquals(resolved, child)) node[key] = resolved;
            }
            else if (node[key] is JsonArray array)
            {
                for (int i = 0; i < array.Count; i++)
                {
                    if (array[i] is JsonObject element)
                    {
                        var resolved = ResolveSqlTables(element, depth + 1);
                        if (!ReferenceEquals(resolved, element)) array[i] = resolved;
                    }
                }
            }
        }
        return node;
    }

    private Plan Lower(SparkRelation? node, int depth)
    {
        Check(depth);
        if (node is null) throw Invalid("An input relation is required.");
        var plan = LowerRelation(node, depth + 1);
        if (plan.Columns.Length > 512)
            throw new RpcException(new Status(StatusCode.ResourceExhausted, "Connect column limit reached."));
        if (node.Common is not { HasPlanId: true } common) return plan;
        return plan with
        {
            Columns = plan.Columns.Select(column => column.Hidden ? column : column with
            {
                Plans = column.Plans is null ? [common.PlanId] : [.. column.Plans, common.PlanId]
            }).ToArray()
        };
    }

    private Plan LowerRelation(SparkRelation node, int depth)
    {
        Plan Input(SparkRelation? child) => Lower(child, depth);

        if (node.Read is { IsStreaming: false, NamedTable: { } table })
            return LowerNamedTable(table);
        if (node.Range is { } range)
        {
            if (range.Step == 0) throw Invalid("Range step must be nonzero.");
            long start = range.HasStart ? range.Start : 0L;
            var rangeNode = new JsonObject { ["op"] = "range", ["start"] = start, ["end"] = range.End, ["step"] = range.Step };
            return new(rangeNode, [new Column("id", "id")]);
        }
        if (node.LocalRelation is { } local)
            return LowerLocalRelation(local);
        if (node.Sql is { } sql)
        {
            string query = BindSqlParameters(sql, null);
            var parsed = ResolveSqlTables(SqlPlanner.ParseCatalogQuery(query), depth);
            return new(parsed, Columns(BindNative(parsed)));
        }
        if (node.SubqueryAlias is { Qualifier.Count: 0 } alias)
        {
            var input = VisibleOnly(Input(alias.Input));
            return input with { Columns = input.Columns.Select(column => column with { Qualifier = alias.Alias }).ToArray() };
        }
        if (node.Filter is { } filter)
        {
            var input = Input(filter.Input);
            return input with { Node = new() { ["op"] = "filter", ["input"] = input.Node,
                ["predicate"] = Scalar(filter.Condition, input, depth) } };
        }
        if (node.Project is { } project) return Select(Input(project.Input), project.Expressions, depth);
        if (node.Offset is { } offset)
        {
            if (offset.Offset_ < 0) throw Invalid("Offset must be nonnegative.");
            var input = Input(offset.Input);
            return input with { Node = new() { ["op"] = "slice", ["input"] = input.Node, ["offset"] = (long)offset.Offset_ } };
        }
        if (node.Limit is { } limit)
        {
            if (limit.Limit_ < 0) throw Invalid("Limit must be nonnegative.");
            var input = Input(limit.Input);
            if (input.Node["op"]?.GetValue<string>() == "slice" && input.Node["length"] is null)
            {
                var fused = (JsonObject)input.Node.DeepClone();
                fused["length"] = (long)limit.Limit_;
                return input with { Node = fused };
            }
            return input with { Node = new() { ["op"] = "limit", ["input"] = input.Node, ["count"] = (long)limit.Limit_ } };
        }
        if (node.Tail is { } tail)
            return LowerTail(Input(tail.Input), tail.Limit);
        if (node.ToDf is { } toDf)
            return LowerToDf(Input(toDf.Input), toDf.ColumnNames);
        if (node.Sort is { IsGlobal: true } sort) return SortBy(Input(sort.Input), sort.Order, depth);
        if (node.Aggregate is { GroupType: Aggregate.Types.GroupType.Groupby, Pivot: null, GroupingSets.Count: 0 } aggregate)
            return Group(Input(aggregate.Input), aggregate, depth);
        if (node.Join is { } join) return JoinInputs(Input(join.Left), Input(join.Right), join, depth);
        if (node.SetOp is { SetOpType: SetOperation.Types.SetOpType.Intersect or SetOperation.Types.SetOpType.Except,
            ByName: false, AllowMissingColumns: false } set)
        {
            var left = VisibleOnly(Input(set.LeftInput));
            var right = VisibleOnly(Input(set.RightInput));
            string op = set.SetOpType == SetOperation.Types.SetOpType.Intersect ? "intersect" : "except";
            return new(new() { ["op"] = op, ["all"] = set.IsAll, ["left"] = left.Node, ["right"] = right.Node },
                left.Columns);
        }
        if (node.SetOp is { SetOpType: SetOperation.Types.SetOpType.Union } union)
            return Union(Input(union.LeftInput), Input(union.RightInput), union);
        if (node.Deduplicate is { WithinWatermark: false } dedup)
        {
            var input = Input(dedup.Input);
            if (dedup.AllColumnsAsKeys || dedup.ColumnNames.Count == 0)
                return Distinct(input);
            return LowerSubsetDeduplicate(input, dedup.ColumnNames);
        }
        if (node.Drop is { } drop)
        {
            var input = Input(drop.Input);
            var removed = new HashSet<string>(StringComparer.Ordinal);
            foreach (var expression in drop.Columns)
            {
                Check(depth);
                var matches = Candidates(expression, input).Take(2).ToArray();
                if (matches.Length > 1) throw Invalid("Ambiguous dropped column.");
                if (matches.Length == 1) removed.Add(matches[0].Native);
            }
            var names = drop.ColumnNames.ToHashSet(StringComparer.Ordinal);
            return Project(input, input.Visible.Where(column => !removed.Contains(column.Native) && !names.Contains(column.Name))
                .Select(column => (column, Reference(column))));
        }
        if (node.WithColumns is { } withColumns) return AddColumns(Input(withColumns.Input), withColumns, depth);
        if (node.WithColumnsRenamed is { } rename) return RenameColumns(Input(rename.Input), rename);
        if (node.FillNa is { } fillNa) return LowerNaFill(Input(fillNa.Input), fillNa);
        if (node.DropNa is { } dropNa) return LowerNaDrop(Input(dropNa.Input), dropNa);
        if (node.Unpivot is { } unpivot) return LowerUnpivot(Input(unpivot.Input), unpivot, depth);
        if (node.ShowString is not null) throw Unsupported("nested ShowString");
        throw Unsupported(node.RelTypeCase.ToString());
    }

    private Plan LowerNamedTable(Read.Types.NamedTable table)
    {
        long? snapshotId = null;
        string? reference = null;
        string? refType = null;
        long? asOfMs = null;
        foreach (var (key, val) in table.Options)
        {
            switch (key.ToLowerInvariant())
            {
                case "snapshot-id":
                    if (!long.TryParse(val, NumberStyles.None, CultureInfo.InvariantCulture, out long snap) || snap <= 0)
                        throw Invalid("Invalid snapshot-id option.");
                    snapshotId = snap;
                    break;
                case "branch":
                case "tag":
                    if (string.IsNullOrWhiteSpace(val)) throw Invalid($"Invalid {key} option.");
                    if (reference is not null) throw Invalid("Cannot specify multiple branch/tag options.");
                    reference = val;
                    refType = key.ToLowerInvariant();
                    break;
                case "as-of-timestamp":
                    if (long.TryParse(val, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out long ms))
                        asOfMs = ms;
                    else if (DateTimeOffset.TryParse(val, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var dto))
                        asOfMs = dto.ToUnixTimeMilliseconds();
                    else
                        throw Invalid("Invalid as-of-timestamp option.");
                    break;
                default:
                    throw Unsupported($"NamedTable option '{key}'");
            }
        }
        var parts = SplitIdentifier(table.UnparsedIdentifier);
        string cacheKey = $"{string.Join("\0", parts)}\0{snapshotId}\0{reference}\0{refType}\0{asOfMs}";
        var read = ResolveTable(parts, snapshotId, reference, asOfMs, metadataTable: null, refType: refType);
        if (!tableColumns.TryGetValue(cacheKey, out var columns))
            tableColumns.Add(cacheKey, columns = Columns(BindNative(read), parts[^1]));
        return new(read, columns);
    }

    private Plan LowerLocalRelation(LocalRelation local)
    {
        Apache.Arrow.Schema? targetSchema = local.HasSchema && !string.IsNullOrWhiteSpace(local.Schema)
            ? ParseLocalRelationSchema(local.Schema)
            : null;

        byte[] bytes;
        if (local.HasData && local.Data.Length > 0)
        {
            if (local.Data.Length > (4 << 20))
                throw new RpcException(new Status(StatusCode.ResourceExhausted, "LocalRelation payload exceeds 4 MiB limit."));
            bytes = local.Data.ToByteArray();
        }
        else if (targetSchema is not null)
        {
            using var ms = new MemoryStream();
            using (var writer = new ArrowStreamWriter(ms, targetSchema, leaveOpen: true))
            {
                writer.WriteStart();
                writer.WriteEnd();
            }
            bytes = ms.ToArray();
        }
        else
            throw Invalid("LocalRelation requires Arrow IPC data or a schema.");

        var node = new JsonObject { ["op"] = "inlineArrow", ["base64"] = Convert.ToBase64String(bytes) };
        var boundRel = BindNative(node);
        var actualCols = Columns(boundRel);
        if (targetSchema is null || !(local.HasData && local.Data.Length > 0))
            return new(node, actualCols);

        var actualFields = boundRel.Schema.FieldsList;
        var targetFields = targetSchema.FieldsList;
        if (actualFields.Count != targetFields.Count)
            throw Invalid($"LocalRelation schema width mismatch: data has {actualFields.Count} columns, schema has {targetFields.Count}.");

        bool needsProject = false;
        for (int i = 0; i < targetFields.Count; i++)
        {
            if (actualFields[i].Name != targetFields[i].Name ||
                !ArrowValues.SameType(actualFields[i].DataType, targetFields[i].DataType))
            {
                needsProject = true;
                break;
            }
        }
        if (!needsProject) return new(node, actualCols);

        var basePlan = new Plan(node, actualCols);
        var reserved = actualCols.Select(c => c.Native).ToHashSet(StringComparer.Ordinal);
        var inlineNulls = new List<(string Native, Field Field)>();
        var items = new List<(Column, JsonObject)>(targetFields.Count);
        for (int i = 0; i < targetFields.Count; i++)
        {
            var srcCol = actualCols[i];
            var srcType = actualFields[i].DataType;
            var dstField = targetFields[i];
            string native = Fresh(reserved);
            JsonObject expr;
            if (ArrowValues.SameType(srcType, dstField.DataType))
                expr = Reference(srcCol);
            else if (srcType is NullType && TryTypedNullForArrow(dstField.DataType, out var nullExpr))
                expr = nullExpr;
            else if (srcType is NullType && ArrowValues.IsPayloadSupported(dstField.DataType))
            {
                string padNative = Fresh(reserved);
                inlineNulls.Add((padNative, dstField));
                expr = new JsonObject { ["col"] = padNative };
            }
            else
                expr = CastExprForArrow(Reference(srcCol), dstField.DataType);
            items.Add((new Column(dstField.Name, native), expr));
        }
        if (inlineNulls.Count > 0)
            basePlan = AttachInlineNulls(basePlan, inlineNulls);
        return Project(basePlan, items);
    }

    private static JsonObject CastExprForArrow(JsonObject arg, IArrowType target)
    {
        if (target is Decimal128Type d)
            return new JsonObject { ["op"] = "cast", ["arg"] = arg, ["type"] = "decimal", ["precision"] = d.Precision, ["scale"] = d.Scale };
        string castType = target switch
        {
            Int32Type => "int",
            Int64Type => "long",
            FloatType => "float",
            DoubleType => "double",
            StringType => "string",
            BinaryType => "binary",
            BooleanType => "boolean",
            Date32Type => "date",
            TimestampType { Unit: TimeUnit.Microsecond } t => t.IsTimeZoneAware ? "timestamp" : "timestamp_ntz",
            _ => throw Unsupported($"cast to Arrow type '{target.Name}'")
        };
        return new JsonObject { ["op"] = "cast", ["arg"] = arg, ["type"] = castType };
    }

    internal static DataType ParseDdlToConnectType(string ddl)
    {
        if (string.IsNullOrWhiteSpace(ddl)) throw Invalid("DDL string cannot be empty.");
        try
        {
            return Schema(ParseSparkDdlSchema(ddl.Trim()));
        }
        catch (RpcException)
        {
            return ToConnectType(ParseSparkSimpleTypeName(ddl.Trim()));
        }
    }

    private static Apache.Arrow.Schema ParseLocalRelationSchema(string schemaText)
    {
        string trimmed = schemaText.Trim();
        if (trimmed.StartsWith('{'))
            return ParseSparkJsonSchema(trimmed);
        return ParseSparkDdlSchema(trimmed);
    }

    private static Apache.Arrow.Schema ParseSparkJsonSchema(string schemaJson)
    {
        using var doc = JsonDocument.Parse(schemaJson);
        if (doc.RootElement.ValueKind != JsonValueKind.Object || !doc.RootElement.TryGetProperty("fields", out var fieldsProp))
            throw Invalid("Invalid LocalRelation JSON schema.");
        var fields = new List<Field>();
        foreach (var f in fieldsProp.EnumerateArray())
        {
            string name = f.GetProperty("name").GetString() ?? throw Invalid("Missing field name in LocalRelation schema.");
            bool nullable = !f.TryGetProperty("nullable", out var n) || n.GetBoolean();
            var dt = ParseSparkJsonType(f.GetProperty("type"));
            fields.Add(new Field(name, dt, nullable));
        }
        return new Apache.Arrow.Schema(fields, null);
    }

    private static IArrowType ParseSparkSimpleTypeName(string raw)
    {
        string s = raw.Trim().ToLowerInvariant();
        if (s == "decimal" || s == "dec" || s == "numeric")
            return new Decimal128Type(10, 0);
        if (DecimalCastRegex.Match(s) is { Success: true } dm)
        {
            if (!int.TryParse(dm.Groups[1].Value, NumberStyles.None, CultureInfo.InvariantCulture, out int p) ||
                (dm.Groups[2].Success
                    ? !int.TryParse(dm.Groups[2].Value, NumberStyles.None, CultureInfo.InvariantCulture, out int sc)
                    : (sc = 0) != 0) ||
                p is < 1 or > 38 || sc < 0 || sc > p)
                throw Invalid($"Invalid decimal type '{raw}'.");
            return new Decimal128Type(p, sc);
        }
        return s switch
        {
            "byte" or "tinyint" => Int8Type.Default,
            "short" or "smallint" => Int16Type.Default,
            "integer" or "int" => Int32Type.Default,
            "long" or "bigint" => Int64Type.Default,
            "float" or "real" => FloatType.Default,
            "double" => DoubleType.Default,
            "string" => StringType.Default,
            "binary" => BinaryType.Default,
            "boolean" or "bool" => BooleanType.Default,
            "date" => Date32Type.Default,
            "timestamp" or "timestamp_ltz" => new TimestampType(TimeUnit.Microsecond, "UTC"),
            "timestamp_ntz" => new TimestampType(TimeUnit.Microsecond, (string?)null),
            "timestamp_ns" or "timestamp_ltz_ns" => new TimestampType(TimeUnit.Nanosecond, "UTC"),
            "timestamp_ntz_ns" => new TimestampType(TimeUnit.Nanosecond, (string?)null),
            "void" or "null" => NullType.Default,
            _ => throw Unsupported($"LocalRelation type '{raw}'")
        };
    }

    private static IArrowType ParseSparkJsonType(JsonElement el)
    {
        if (el.ValueKind == JsonValueKind.String)
            return ParseSparkSimpleTypeName(el.GetString()!);
        if (el.ValueKind == JsonValueKind.Object && el.TryGetProperty("type", out var kind))
        {
            return kind.GetString() switch
            {
                "array" => new ListType(new Field("element", ParseSparkJsonType(el.GetProperty("elementType")),
                    !el.TryGetProperty("containsNull", out var cn) || cn.GetBoolean())),
                "map" => new MapType(
                    new Field("key", ParseSparkJsonType(el.GetProperty("keyType")), false),
                    new Field("value", ParseSparkJsonType(el.GetProperty("valueType")),
                        !el.TryGetProperty("valueContainsNull", out var vn) || vn.GetBoolean())),
                "struct" => new StructType(el.GetProperty("fields").EnumerateArray().Select(f =>
                    new Field(f.GetProperty("name").GetString()!, ParseSparkJsonType(f.GetProperty("type")),
                        !f.TryGetProperty("nullable", out var nu) || nu.GetBoolean())).ToList()),
                _ => throw Unsupported("LocalRelation complex type")
            };
        }
        throw Invalid("Invalid LocalRelation JSON type.");
    }

    private static Apache.Arrow.Schema ParseSparkDdlSchema(string ddl)
    {
        int pos = 0;
        SkipWs();
        if (MatchKeyword("struct") && PeekChar() == '<')
        {
            pos++; // '<'
            var fields = ParseFieldList('>');
            ExpectChar('>');
            SkipWs();
            if (pos != ddl.Length) throw Invalid("Unexpected trailing tokens in DDL schema.");
            return new Apache.Arrow.Schema(fields, null);
        }
        var rootFields = ParseFieldList('\0');
        SkipWs();
        if (pos != ddl.Length) throw Invalid("Unexpected trailing tokens in DDL schema.");
        return new Apache.Arrow.Schema(rootFields, null);

        void SkipWs()
        {
            while (pos < ddl.Length && char.IsWhiteSpace(ddl[pos])) pos++;
        }

        char PeekChar()
        {
            SkipWs();
            return pos < ddl.Length ? ddl[pos] : '\0';
        }

        void ExpectChar(char c)
        {
            SkipWs();
            if (pos >= ddl.Length || ddl[pos] != c)
                throw Invalid($"Expected '{c}' in DDL schema at offset {pos}.");
            pos++;
        }

        bool MatchKeyword(string kw)
        {
            SkipWs();
            int start = pos;
            if (pos + kw.Length > ddl.Length) return false;
            if (!ddl.AsSpan(pos, kw.Length).Equals(kw.AsSpan(), StringComparison.OrdinalIgnoreCase))
                return false;
            int end = pos + kw.Length;
            if (end < ddl.Length && (char.IsAsciiLetterOrDigit(ddl[end]) || ddl[end] == '_'))
                return false;
            pos = end;
            return start != pos;
        }

        string ReadIdentifier()
        {
            SkipWs();
            if (pos >= ddl.Length) throw Invalid("Expected identifier in DDL schema.");
            if (ddl[pos] == '`')
            {
                pos++;
                var sb = new StringBuilder();
                while (pos < ddl.Length)
                {
                    if (ddl[pos] == '`')
                    {
                        pos++;
                        if (pos < ddl.Length && ddl[pos] == '`') { sb.Append('`'); pos++; continue; }
                        if (sb.Length == 0) throw Invalid("Empty quoted identifier in DDL schema.");
                        return sb.ToString();
                    }
                    sb.Append(ddl[pos++]);
                }
                throw Invalid("Unterminated quoted identifier in DDL schema.");
            }
            int start = pos;
            while (pos < ddl.Length && (char.IsAsciiLetterOrDigit(ddl[pos]) || ddl[pos] == '_')) pos++;
            if (pos == start) throw Invalid($"Expected identifier in DDL schema at offset {pos}.");
            return ddl[start..pos];
        }

        void SkipStringLiteral()
        {
            SkipWs();
            if (pos >= ddl.Length || ddl[pos] != '\'') throw Invalid("Expected string literal in DDL schema.");
            pos++;
            while (pos < ddl.Length)
            {
                if (ddl[pos] == '\'')
                {
                    pos++;
                    if (pos < ddl.Length && ddl[pos] == '\'') { pos++; continue; }
                    return;
                }
                pos++;
            }
            throw Invalid("Unterminated string literal in DDL schema.");
        }

        int ReadInt()
        {
            SkipWs();
            int start = pos;
            while (pos < ddl.Length && char.IsAsciiDigit(ddl[pos])) pos++;
            if (pos == start || !int.TryParse(ddl.AsSpan(start, pos - start), NumberStyles.None, CultureInfo.InvariantCulture, out int val))
                throw Invalid($"Expected integer parameter in DDL schema at offset {start}.");
            return val;
        }

        List<Field> ParseFieldList(char terminator)
        {
            var list = new List<Field>();
            SkipWs();
            if (terminator != '\0' && pos < ddl.Length && ddl[pos] == terminator) return list;
            while (true)
            {
                string name = ReadIdentifier();
                SkipWs();
                if (pos < ddl.Length && ddl[pos] == ':') pos++;
                var dt = ParseDdlType();
                bool nullable = true;
                if (MatchKeyword("not"))
                {
                    if (!MatchKeyword("null")) throw Invalid("Expected NULL after NOT in DDL schema.");
                    nullable = false;
                }
                else MatchKeyword("null");
                if (MatchKeyword("comment")) SkipStringLiteral();
                list.Add(new Field(name, dt, nullable));
                SkipWs();
                if (pos < ddl.Length && ddl[pos] == ',') { pos++; continue; }
                break;
            }
            return list;
        }

        IArrowType ParseDdlType()
        {
            string kw = ReadIdentifier().ToLowerInvariant();
            if (kw == "array")
            {
                ExpectChar('<');
                var elem = ParseDdlType();
                ExpectChar('>');
                return new ListType(new Field("element", elem, true));
            }
            if (kw == "map")
            {
                ExpectChar('<');
                var k = ParseDdlType();
                ExpectChar(',');
                var v = ParseDdlType();
                ExpectChar('>');
                return new MapType(new Field("key", k, false), new Field("value", v, true));
            }
            if (kw == "struct")
            {
                ExpectChar('<');
                var fields = ParseFieldList('>');
                ExpectChar('>');
                return new StructType(fields);
            }
            if (kw is "decimal" or "dec" or "numeric")
            {
                int p = 10, s = 0;
                if (PeekChar() == '(')
                {
                    pos++;
                    p = ReadInt();
                    if (PeekChar() == ',') { pos++; s = ReadInt(); }
                    ExpectChar(')');
                }
                if (p is < 1 or > 38 || s < 0 || s > p)
                    throw Invalid($"Invalid decimal({p},{s}) in DDL schema.");
                return new Decimal128Type(p, s);
            }
            if (kw is "varchar" or "char")
            {
                if (PeekChar() == '(')
                {
                    pos++;
                    if (ReadInt() <= 0) throw Invalid($"{kw} length must be positive.");
                    ExpectChar(')');
                }
                return StringType.Default;
            }
            return ParseSparkSimpleTypeName(kw);
        }
    }

    private Plan LowerTail(Plan input, int limit)
    {
        if (limit < 0) throw Invalid("Tail limit must be nonnegative.");
        input = VisibleOnly(input);
        if (limit == 0)
            return input with { Node = new() { ["op"] = "limit", ["input"] = input.Node, ["count"] = 0L } };
        var reserved = input.Columns.Select(c => c.Native).ToHashSet(StringComparer.Ordinal);
        string idxCol = Fresh(reserved);
        var indexed = new JsonObject { ["op"] = "withRowIndex", ["input"] = input.Node, ["name"] = idxCol, ["offset"] = 0L };
        var descSort = new JsonObject
        {
            ["op"] = "sort",
            ["input"] = indexed,
            ["keys"] = new JsonArray(new JsonObject { ["column"] = idxCol, ["descending"] = true, ["nullsFirst"] = false })
        };
        var limited = new JsonObject { ["op"] = "limit", ["input"] = descSort, ["count"] = (long)limit };
        var ascSort = new JsonObject
        {
            ["op"] = "sort",
            ["input"] = limited,
            ["keys"] = new JsonArray(new JsonObject { ["column"] = idxCol, ["descending"] = false, ["nullsFirst"] = true })
        };
        return Project(new Plan(ascSort, input.Columns), input.Visible.Select(c => (c, Reference(c))));
    }

    private static Plan LowerToDf(Plan input, IReadOnlyList<string> names)
    {
        var visible = input.Visible.ToArray();
        if (names.Count != visible.Length)
            throw Invalid($"toDF expected {visible.Length} column names, got {names.Count}.");
        var renamed = visible.Select((c, i) => (c with { Name = names[i], Plans = null }, Reference(c)));
        return Project(input, renamed);
    }

    private Plan LowerSubsetDeduplicate(Plan input, IReadOnlyList<string> subsetNames)
    {
        input = VisibleOnly(input);
        var keys = new JsonArray();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var name in subsetNames)
        {
            var col = Unique(input.Visible.Where(c => c.Name == name));
            if (seen.Add(col.Native)) keys.Add(col.Native);
        }
        var reserved = input.Columns.Select(c => c.Native).ToHashSet(StringComparer.Ordinal);
        string idxCol = Fresh(reserved);
        string rnCol = Fresh(reserved);
        var indexed = new JsonObject { ["op"] = "withRowIndex", ["input"] = input.Node, ["name"] = idxCol, ["offset"] = 0L };
        var winCols = new JsonArray();
        foreach (var col in input.Visible) winCols.Add(Entry(col.Native, Reference(col)));
        winCols.Add(Entry(rnCol, new JsonObject
        {
            ["window"] = new JsonObject
            {
                ["fn"] = "row_number",
                ["partition"] = keys,
                ["order"] = new JsonArray(new JsonObject { ["column"] = idxCol, ["descending"] = false, ["nullsFirst"] = true })
            }
        }));
        var windowed = new JsonObject { ["op"] = "project", ["input"] = indexed, ["columns"] = winCols };
        var filtered = new JsonObject
        {
            ["op"] = "filter",
            ["input"] = windowed,
            ["predicate"] = new JsonObject { ["op"] = "eq", ["left"] = new JsonObject { ["col"] = rnCol }, ["right"] = new JsonObject { ["lit"] = 1 } }
        };
        return Project(new Plan(filtered, input.Columns), input.Visible.Select(c => (c, Reference(c))));
    }

    private Plan LowerNaFill(Plan input, NAFill fill)
    {
        input = VisibleOnly(input);
        var boundSchema = BindNative(input.Node).Schema;
        if (fill.Values.Count == 0) return input;
        if (fill.Cols.Count == 0 && fill.Values.Count > 1)
            throw Invalid("NAFill without column names requires a single fill value.");
        if (fill.Cols.Count > 0 && fill.Values.Count != 1 && fill.Values.Count != fill.Cols.Count)
            throw Invalid("NAFill requires 1 value or one value per column.");
        foreach (var v in fill.Values)
            if (v.LiteralTypeCase == Expression.Types.Literal.LiteralTypeOneofCase.Null)
                throw Invalid("NAFill value cannot be null.");

        var targets = new Dictionary<string, Expression.Types.Literal>(StringComparer.Ordinal);
        if (fill.Cols.Count == 0)
        {
            var lit = fill.Values[0];
            foreach (var col in input.Visible)
                if (NaFillMatches(boundSchema.GetFieldByName(col.Native).DataType, lit))
                    targets[col.Native] = lit;
        }
        else
        {
            for (int i = 0; i < fill.Cols.Count; i++)
            {
                var col = Unique(input.Visible.Where(c => c.Name == fill.Cols[i]));
                var lit = fill.Values.Count == 1 ? fill.Values[0] : fill.Values[i];
                if (NaFillMatches(boundSchema.GetFieldByName(col.Native).DataType, lit))
                    targets[col.Native] = lit;
            }
        }
        if (targets.Count == 0) return input;
        var reserved = input.Columns.Select(c => c.Native).ToHashSet(StringComparer.Ordinal);
        var items = input.Visible.Select(col =>
        {
            if (!targets.TryGetValue(col.Native, out var lit))
                return (col, Reference(col));
            return (col with { Native = Fresh(reserved) },
                new JsonObject { ["op"] = "fillNa", ["arg"] = Reference(col), ["value"] = LiteralNode(lit) });
        });
        return Project(input, items);
    }

    private static bool NaFillMatches(IArrowType type, Expression.Types.Literal lit) => lit.LiteralTypeCase switch
    {
        Expression.Types.Literal.LiteralTypeOneofCase.Boolean => type is BooleanType,
        Expression.Types.Literal.LiteralTypeOneofCase.String => type is StringType,
        Expression.Types.Literal.LiteralTypeOneofCase.Byte or Expression.Types.Literal.LiteralTypeOneofCase.Short
            or Expression.Types.Literal.LiteralTypeOneofCase.Integer or Expression.Types.Literal.LiteralTypeOneofCase.Long
            or Expression.Types.Literal.LiteralTypeOneofCase.Float or Expression.Types.Literal.LiteralTypeOneofCase.Double
            or Expression.Types.Literal.LiteralTypeOneofCase.Decimal =>
            type is Int8Type or Int16Type or Int32Type or Int64Type or FloatType or DoubleType or Decimal128Type,
        _ => false
    };

    private Plan LowerNaDrop(Plan input, NADrop drop)
    {
        input = VisibleOnly(input);
        var boundSchema = BindNative(input.Node).Schema;
        Column[] cols;
        if (drop.Cols.Count == 0)
            cols = input.Visible.ToArray();
        else
        {
            var seen = new HashSet<string>(StringComparer.Ordinal);
            var list = new List<Column>();
            foreach (var name in drop.Cols)
            {
                var col = Unique(input.Visible.Where(c => c.Name == name));
                if (seen.Add(col.Native)) list.Add(col);
            }
            cols = list.ToArray();
        }
        int minNonNulls = drop.HasMinNonNulls ? drop.MinNonNulls : cols.Length;
        if (minNonNulls <= 0) return input;
        if (minNonNulls > cols.Length)
            return input with { Node = new() { ["op"] = "limit", ["input"] = input.Node, ["count"] = 0L } };

        var checks = cols.Select(col =>
        {
            var isNotNull = new JsonObject { ["op"] = "isnotnull", ["arg"] = Reference(col) };
            var dt = boundSchema.GetFieldByName(col.Native).DataType;
            if (dt is FloatType or DoubleType)
            {
                var notNan = new JsonObject { ["op"] = "not", ["arg"] = new JsonObject { ["op"] = "isnan", ["arg"] = Reference(col) } };
                return new JsonObject { ["op"] = "and", ["left"] = isNotNull, ["right"] = notNan };
            }
            return isNotNull;
        }).ToArray();

        JsonObject predicate;
        if (minNonNulls == cols.Length)
        {
            predicate = checks.Aggregate((a, b) => new JsonObject { ["op"] = "and", ["left"] = a, ["right"] = b });
        }
        else if (minNonNulls == 1)
        {
            predicate = checks.Aggregate((a, b) => new JsonObject { ["op"] = "or", ["left"] = a, ["right"] = b });
        }
        else
        {
            var countExpr = checks
                .Select(c => new JsonObject { ["op"] = "cast", ["type"] = "int", ["arg"] = c })
                .Aggregate((a, b) => new JsonObject { ["op"] = "add", ["left"] = a, ["right"] = b });
            predicate = new JsonObject { ["op"] = "ge", ["left"] = countExpr, ["right"] = new JsonObject { ["lit"] = minNonNulls } };
        }
        return input with { Node = new() { ["op"] = "filter", ["input"] = input.Node, ["predicate"] = predicate } };
    }

    private Plan LowerUnpivot(Plan input, Unpivot unpivot, int depth)
    {
        input = VisibleOnly(input);
        var ids = unpivot.Ids.Select(e => Attribute(e, input)).ToArray();
        var idSet = ids.Select(c => c.Native).ToHashSet(StringComparer.Ordinal);
        var valCols = unpivot.Values is not null
            ? unpivot.Values.Values_.Select(e => Attribute(e, input)).ToArray()
            : input.Visible.Where(c => !idSet.Contains(c.Native)).ToArray();
        if (valCols.Length == 0) throw Invalid("Unpivot requires at least one value column.");

        if (string.IsNullOrEmpty(unpivot.VariableColumnName) || string.IsNullOrEmpty(unpivot.ValueColumnName))
            throw Invalid("Unpivot variable and value column names must be nonempty.");
        if (unpivot.VariableColumnName == unpivot.ValueColumnName)
            throw Invalid("Unpivot variable and value column names must be distinct.");
        if (ids.Any(c => c.Name == unpivot.VariableColumnName || c.Name == unpivot.ValueColumnName))
            throw Invalid("Unpivot variable/value column names cannot collide with ID columns.");

        var boundSchema = BindNative(input.Node).Schema;
        IArrowType commonType = valCols
            .Select(vc => boundSchema.GetFieldByName(vc.Native).DataType)
            .Aggregate(PromoteArrowType);

        var reserved = input.Columns.Select(c => c.Native).ToHashSet(StringComparer.Ordinal);
        var idOutCols = ids.Select(c => c with { Native = Fresh(reserved), Hidden = false }).ToArray();
        string varNative = Fresh(reserved);
        string valNative = Fresh(reserved);
        var outColumns = idOutCols
            .Append(new Column(unpivot.VariableColumnName, varNative))
            .Append(new Column(unpivot.ValueColumnName, valNative))
            .ToArray();

        var branches = new List<JsonObject>(valCols.Length);
        foreach (var vc in valCols)
        {
            Check(depth);
            var branchInput = input with { Node = (JsonObject)input.Node.DeepClone() };
            var projCols = new JsonArray();
            for (int i = 0; i < ids.Length; i++)
                projCols.Add(Entry(idOutCols[i].Native, Reference(ids[i])));
            projCols.Add(Entry(varNative, new JsonObject { ["lit"] = vc.Name }));
            var vcType = boundSchema.GetFieldByName(vc.Native).DataType;
            JsonObject valExpr;
            if (ArrowValues.SameKeyType(vcType, commonType))
                valExpr = Reference(vc);
            else if (vcType is NullType && TryTypedNullForArrow(commonType, out var typedNull))
                valExpr = typedNull;
            else if (vcType is NullType && ArrowValues.IsPayloadSupported(commonType))
            {
                string padNative = Fresh(reserved);
                branchInput = AttachInlineNulls(branchInput, [(padNative, new Field(padNative, commonType, true))]);
                valExpr = new JsonObject { ["col"] = padNative };
            }
            else
                valExpr = CastExprForArrow(Reference(vc), commonType);
            projCols.Add(Entry(valNative, valExpr));
            branches.Add(new JsonObject { ["op"] = "project", ["input"] = branchInput.Node, ["columns"] = projCols });
        }
        return new(CombineBalancedUnion(branches, 0, branches.Count), outColumns);
    }

    private static JsonObject CombineBalancedUnion(List<JsonObject> branches, int start, int count)
    {
        if (count == 1) return branches[start];
        int half = count / 2;
        return new JsonObject
        {
            ["op"] = "union",
            ["left"] = CombineBalancedUnion(branches, start, half),
            ["right"] = CombineBalancedUnion(branches, start + half, count - half)
        };
    }

    private static IArrowType PromoteArrowType(IArrowType a, IArrowType b)
    {
        if (ArrowValues.SameKeyType(a, b)) return ArrowValues.MergeNullable(a, b);
        if (a is NullType) return b;
        if (b is NullType) return a;
        if (IsNumericArrow(a) && IsNumericArrow(b))
        {
            if (a is DoubleType or FloatType || b is DoubleType or FloatType)
                return DoubleType.Default;
            if (a is Decimal128Type || b is Decimal128Type)
            {
                var da = ToDecimalPromotion(a);
                var db = ToDecimalPromotion(b);
                int scale = Math.Max(da.Scale, db.Scale);
                int intDigits = Math.Max(da.Precision - da.Scale, db.Precision - db.Scale);
                int precision = Math.Min(38, intDigits + scale);
                int finalScale = Math.Min(scale, Math.Max(0, 38 - intDigits));
                return new Decimal128Type(precision, finalScale);
            }
            if (a is Int64Type || b is Int64Type) return Int64Type.Default;
            return Int32Type.Default;
        }
        if ((a is Date32Type && b is TimestampType tb) || (b is Date32Type && a is TimestampType ta && (tb = ta) is not null))
            return tb;
        throw Invalid($"Unpivot value columns have incompatible types '{a.Name}' and '{b.Name}'.");
    }

    private static bool IsNumericArrow(IArrowType t) =>
        t is Int8Type or Int16Type or Int32Type or Int64Type or FloatType or DoubleType or Decimal128Type;

    private static Decimal128Type ToDecimalPromotion(IArrowType t) => t switch
    {
        Decimal128Type d => d,
        Int8Type => new Decimal128Type(3, 0),
        Int16Type => new Decimal128Type(5, 0),
        Int32Type => new Decimal128Type(10, 0),
        Int64Type => new Decimal128Type(20, 0),
        _ => throw Invalid($"Cannot promote '{t.Name}' to decimal.")
    };

    private Query BindShowString(ShowString show)
    {
        var input = VisibleOnly(Lower(show.Input, 0));
        int numRows = Math.Clamp(show.NumRows, 0, 1000);
        int truncate = show.Truncate;
        bool vertical = show.Vertical;
        var limited = BindNative(new JsonObject { ["op"] = "limit", ["input"] = input.Node, ["count"] = (long)numRows + 1 });
        var names = input.Visible.Select(c => c.Name).ToArray();
        return new(new Relation(ShowStringSchema, ct => ReadShowString(limited, names, numRows, truncate, vertical, ct)), ShowStringSchema);
    }

    private static IEnumerable<RecordBatch> ReadShowString(
        Relation limited,
        string[] names,
        int numRows,
        int truncate,
        bool vertical,
        CancellationToken ct)
    {
        var rows = new List<string[]>();
        foreach (var batch in limited.Read(ct))
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    if ((r & 1023) == 0) ct.ThrowIfCancellationRequested();
                    var row = new string[batch.ColumnCount];
                    for (int c = 0; c < batch.ColumnCount; c++)
                    {
                        string s = FormatArrowCell(batch.Column(c), r);
                        if (truncate > 0 && s.Length > truncate)
                            s = truncate > 3 ? s[..(truncate - 3)] + "..." : s[..truncate];
                        row[c] = s;
                    }
                    rows.Add(row);
                }
            }
        }
        bool hasMore = rows.Count > numRows;
        if (hasMore) rows.RemoveAt(rows.Count - 1);

        var sb = new StringBuilder();
        if (vertical)
        {
            if (rows.Count == 0)
            {
                sb.AppendLine("(0 rows)");
            }
            else
            {
                int keyWidth = Math.Max(5, names.Length == 0 ? 0 : names.Max(n => n.Length));
                for (int i = 0; i < rows.Count; i++)
                {
                    sb.AppendLine($"-RECORD {i}-");
                    for (int c = 0; c < names.Length; c++)
                        sb.AppendLine($" {names[c].PadRight(keyWidth)} | {rows[i][c]}");
                }
            }
        }
        else
        {
            var widths = names.Select((n, i) => Math.Max(3, Math.Max(n.Length, rows.Count == 0 ? 0 : rows.Max(r => r[i].Length)))).ToArray();
            string sep = "+" + string.Join("+", widths.Select(w => new string('-', w))) + "+";
            sb.AppendLine(sep);
            sb.AppendLine("|" + string.Join("|", names.Select((n, i) => n.PadLeft(widths[i]))) + "|");
            sb.AppendLine(sep);
            foreach (var r in rows)
                sb.AppendLine("|" + string.Join("|", r.Select((v, i) => v.PadLeft(widths[i]))) + "|");
            sb.AppendLine(sep);
        }
        if (hasMore) sb.AppendLine(numRows == 1 ? "only showing top 1 row" : $"only showing top {numRows} rows");

        yield return new RecordBatch(ShowStringSchema, [new StringArray.Builder().Append(sb.ToString()).Build()], 1);
    }

    private static string FormatArrowCell(IArrowArray array, int row)
    {
        if (array.IsNull(row)) return "NULL";
        return array switch
        {
            Int8Array a => a.GetValue(row)!.Value.ToString(CultureInfo.InvariantCulture),
            Int16Array a => a.GetValue(row)!.Value.ToString(CultureInfo.InvariantCulture),
            Int32Array a => a.GetValue(row)!.Value.ToString(CultureInfo.InvariantCulture),
            Int64Array a => a.GetValue(row)!.Value.ToString(CultureInfo.InvariantCulture),
            FloatArray a => a.GetValue(row)!.Value.ToString("G", CultureInfo.InvariantCulture),
            DoubleArray a => a.GetValue(row)!.Value.ToString("G", CultureInfo.InvariantCulture),
            BooleanArray a => a.GetValue(row)!.Value ? "true" : "false",
            StringArray a => a.GetString(row),
            LargeStringArray a => a.GetString(row),
            Date32Array a => new DateOnly(1970, 1, 1).AddDays(a.GetValue(row)!.Value).ToString("yyyy-MM-dd", CultureInfo.InvariantCulture),
            TimestampArray a => FormatArrowTimestamp(a.GetValue(row)!.Value, ((TimestampType)a.Data.DataType).Unit),
            Time64Array a => FormatArrowTime64(a.GetValue(row)!.Value, ((Time64Type)a.Data.DataType).Unit),
            Decimal128Array a => FormatArrowDecimal(DecimalMath.Read(a, row)!.Value, ((Decimal128Type)a.Data.DataType).Scale),
            BinaryArray a => FormatHexBytes(a.GetBytes(row)),
            FixedSizeBinaryArray a => FormatHexBytes(a.GetBytes(row)),
            MapArray m => FormatMapCell(m, row),
            ListArray l => FormatListCell(l, row),
            StructArray s => FormatStructCell(s, row),
            NullArray => "NULL",
            _ => Convert.ToString(ArrowValues.Get(array, row), CultureInfo.InvariantCulture) ?? "NULL"
        };
    }

    private static string FormatHexBytes(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length == 0) return "[]";
        var sb = new StringBuilder(bytes.Length * 3 + 1);
        sb.Append('[');
        for (int i = 0; i < bytes.Length; i++)
        {
            if (i > 0) sb.Append(' ');
            sb.Append(bytes[i].ToString("X2", CultureInfo.InvariantCulture));
        }
        sb.Append(']');
        return sb.ToString();
    }

    private static string FormatArrowDecimal(Int128 coeff, int scale)
    {
        string digits = coeff.ToString(CultureInfo.InvariantCulture);
        if (scale == 0) return digits;
        bool neg = digits[0] == '-';
        if (neg) digits = digits[1..];
        digits = digits.PadLeft(scale + 1, '0');
        digits = digits.Insert(digits.Length - scale, ".");
        return neg ? "-" + digits : digits;
    }

    private static string FormatArrowTimestamp(long value, TimeUnit unit)
    {
        long ticks;
        long remNs = 0;
        switch (unit)
        {
            case TimeUnit.Second:
                ticks = checked(value * TimeSpan.TicksPerSecond);
                break;
            case TimeUnit.Millisecond:
                ticks = checked(value * TimeSpan.TicksPerMillisecond);
                break;
            case TimeUnit.Microsecond:
                ticks = checked(value * 10L);
                break;
            case TimeUnit.Nanosecond:
                ticks = Math.DivRem(value, 100L, out remNs);
                if (remNs < 0) { ticks--; remNs += 100; }
                break;
            default:
                return value.ToString(CultureInfo.InvariantCulture);
        }
        var dt = DateTime.UnixEpoch.AddTicks(ticks);
        long subSecTicks = dt.Ticks % TimeSpan.TicksPerSecond;
        if (subSecTicks == 0 && remNs == 0)
            return dt.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture);
        if (unit == TimeUnit.Nanosecond)
        {
            long nanos = subSecTicks * 100L + remNs;
            string frac = nanos.ToString("D9", CultureInfo.InvariantCulture).TrimEnd('0');
            return $"{dt:yyyy-MM-dd HH:mm:ss}.{frac}";
        }
        string micros = (subSecTicks / 10L).ToString("D6", CultureInfo.InvariantCulture).TrimEnd('0');
        return $"{dt:yyyy-MM-dd HH:mm:ss}.{micros}";
    }

    private static string FormatArrowTime64(long value, TimeUnit unit)
    {
        long ticks;
        long remNs = 0;
        if (unit == TimeUnit.Nanosecond)
        {
            ticks = Math.DivRem(value, 100L, out remNs);
            if (remNs < 0) { ticks--; remNs += 100; }
        }
        else
            ticks = checked(value * 10L);
        var ts = TimeSpan.FromTicks(ticks);
        long subSecTicks = ticks % TimeSpan.TicksPerSecond;
        string hms = $"{(int)ts.TotalHours:D2}:{ts.Minutes:D2}:{ts.Seconds:D2}";
        if (subSecTicks == 0 && remNs == 0) return hms;
        if (unit == TimeUnit.Nanosecond)
            return $"{hms}.{(subSecTicks * 100L + remNs).ToString("D9", CultureInfo.InvariantCulture).TrimEnd('0')}";
        return $"{hms}.{(subSecTicks / 10L).ToString("D6", CultureInfo.InvariantCulture).TrimEnd('0')}";
    }

    private static string FormatListCell(ListArray list, int row)
    {
        int start = list.ValueOffsets[row];
        int end = list.ValueOffsets[row + 1];
        var parts = new string[end - start];
        for (int i = start; i < end; i++)
            parts[i - start] = FormatArrowCell(list.Values, i);
        return "[" + string.Join(", ", parts) + "]";
    }

    private static string FormatMapCell(MapArray map, int row)
    {
        int start = map.ValueOffsets[row];
        int end = map.ValueOffsets[row + 1];
        var entries = (StructArray)map.Values;
        var keys = entries.Fields[0];
        var vals = entries.Fields[1];
        var parts = new string[end - start];
        for (int i = start; i < end; i++)
            parts[i - start] = $"{FormatArrowCell(keys, i)} -> {FormatArrowCell(vals, i)}";
        return "{" + string.Join(", ", parts) + "}";
    }

    private static string FormatStructCell(StructArray structure, int row)
    {
        var parts = new string[structure.Fields.Count];
        for (int i = 0; i < structure.Fields.Count; i++)
            parts[i] = FormatArrowCell(structure.Fields[i], row);
        return "{" + string.Join(", ", parts) + "}";
    }

    internal static string BindSqlParameters(SQL sql, SqlCommand? command)
    {
        var named = new Dictionary<string, Expression.Types.Literal>(StringComparer.Ordinal);
        var positional = new List<Expression.Types.Literal>();
#pragma warning disable CS0612
        foreach (var kv in sql.Args) named[kv.Key] = kv.Value;
        foreach (var item in sql.PosArgs) positional.Add(item);
        foreach (var kv in sql.NamedArguments)
            named[kv.Key] = kv.Value.Literal ?? throw Unsupported("non-literal SQL parameter");
        foreach (var item in sql.PosArguments)
            positional.Add(item.Literal ?? throw Unsupported("non-literal SQL parameter"));
        if (command is not null)
        {
            foreach (var kv in command.Args) named[kv.Key] = kv.Value;
            foreach (var item in command.PosArgs) positional.Add(item);
            foreach (var kv in command.NamedArguments)
                named[kv.Key] = kv.Value.Literal ?? throw Unsupported("non-literal SQL parameter");
            foreach (var item in command.PosArguments)
                positional.Add(item.Literal ?? throw Unsupported("non-literal SQL parameter"));
        }
#pragma warning restore CS0612
        if (named.Count == 0 && positional.Count == 0) return sql.Query;
        if (named.Count > 0 && positional.Count > 0)
            throw Invalid("Cannot mix named and positional SQL parameters.");

        string text = sql.Query;
        var sb = new StringBuilder(text.Length + 32);
        int posIdx = 0;
        for (int i = 0; i < text.Length;)
        {
            char ch = text[i];
            if (ch == '\'' || ch == '`')
            {
                sb.Append(ch);
                i++;
                while (i < text.Length)
                {
                    sb.Append(text[i]);
                    if (text[i] == ch)
                    {
                        i++;
                        if (i < text.Length && text[i] == ch) { sb.Append(text[i++]); continue; }
                        break;
                    }
                    i++;
                }
                continue;
            }
            if (ch == '-' && i + 1 < text.Length && text[i + 1] == '-')
            {
                while (i < text.Length && text[i] != '\n') sb.Append(text[i++]);
                continue;
            }
            if (ch == '/' && i + 1 < text.Length && text[i + 1] == '*')
            {
                sb.Append("/*");
                i += 2;
                while (i < text.Length)
                {
                    if (text[i] == '*' && i + 1 < text.Length && text[i + 1] == '/')
                    {
                        sb.Append("*/");
                        i += 2;
                        break;
                    }
                    sb.Append(text[i++]);
                }
                continue;
            }
            if (ch == '?' && positional.Count > 0)
            {
                if (posIdx >= positional.Count) throw Invalid("Too few positional SQL arguments.");
                sb.Append(FormatSqlLiteral(positional[posIdx++]));
                i++;
                continue;
            }
            if (ch == ':' && named.Count > 0 && i + 1 < text.Length && (char.IsAsciiLetter(text[i + 1]) || text[i + 1] == '_'))
            {
                int start = i + 1;
                int end = start;
                while (end < text.Length && (char.IsAsciiLetterOrDigit(text[end]) || text[end] == '_')) end++;
                string key = text[start..end];
                if (!named.TryGetValue(key, out var lit)) throw Invalid($"Missing named SQL parameter '{key}'.");
                sb.Append(FormatSqlLiteral(lit));
                i = end;
                continue;
            }
            sb.Append(ch);
            i++;
        }
        if (positional.Count > 0 && posIdx != positional.Count)
            throw Invalid("Too many positional SQL arguments.");
        return sb.ToString();
    }

    private static string FormatSqlLiteral(Expression.Types.Literal lit)
    {
        static string WrapNeg(string formatted) => formatted.StartsWith('-') ? $"({formatted})" : formatted;

        switch (lit.LiteralTypeCase)
        {
            case Expression.Types.Literal.LiteralTypeOneofCase.Null:
                return FormatSqlTypedNull(lit.Null);
            case Expression.Types.Literal.LiteralTypeOneofCase.Boolean:
                return lit.Boolean ? "TRUE" : "FALSE";
            case Expression.Types.Literal.LiteralTypeOneofCase.Byte:
                return WrapNeg(lit.Byte.ToString(CultureInfo.InvariantCulture));
            case Expression.Types.Literal.LiteralTypeOneofCase.Short:
                return WrapNeg(lit.Short.ToString(CultureInfo.InvariantCulture));
            case Expression.Types.Literal.LiteralTypeOneofCase.Integer:
                return WrapNeg(lit.Integer.ToString(CultureInfo.InvariantCulture));
            case Expression.Types.Literal.LiteralTypeOneofCase.Long:
                return $"CAST({WrapNeg(lit.Long.ToString(CultureInfo.InvariantCulture))} AS BIGINT)";
            case Expression.Types.Literal.LiteralTypeOneofCase.Float:
                if (float.IsNaN(lit.Float)) return "CAST('NaN' AS FLOAT)";
                if (float.IsPositiveInfinity(lit.Float)) return "CAST('inf' AS FLOAT)";
                if (float.IsNegativeInfinity(lit.Float)) return "CAST('-inf' AS FLOAT)";
                return WrapNeg(lit.Float.ToString("R", CultureInfo.InvariantCulture) + "F");
            case Expression.Types.Literal.LiteralTypeOneofCase.Double:
                if (double.IsNaN(lit.Double)) return "CAST('NaN' AS DOUBLE)";
                if (double.IsPositiveInfinity(lit.Double)) return "CAST('inf' AS DOUBLE)";
                if (double.IsNegativeInfinity(lit.Double)) return "CAST('-inf' AS DOUBLE)";
                return WrapNeg(lit.Double.ToString("R", CultureInfo.InvariantCulture) + "D");
            case Expression.Types.Literal.LiteralTypeOneofCase.String:
                return "'" + lit.String.Replace("'", "''") + "'";
            case Expression.Types.Literal.LiteralTypeOneofCase.Binary:
                return $"X'{Convert.ToHexString(lit.Binary.Span)}'";
            case Expression.Types.Literal.LiteralTypeOneofCase.Decimal:
            {
                string raw = lit.Decimal.Value.Trim();
                if (!SqlDecimalLiteralRegex.IsMatch(raw))
                    throw Invalid("Invalid SQL decimal literal parameter.");
                if (raw.StartsWith('+')) raw = raw[1..];
                return WrapNeg(raw + "BD");
            }
            case Expression.Types.Literal.LiteralTypeOneofCase.Date:
            {
                try
                {
                    var d = DateOnly.FromDayNumber(checked(new DateOnly(1970, 1, 1).DayNumber + lit.Date));
                    return $"DATE '{d:yyyy-MM-dd}'";
                }
                catch (Exception ex) when (ex is ArgumentOutOfRangeException or OverflowException)
                {
                    throw Invalid("Date literal parameter is out of range.");
                }
            }
            case Expression.Types.Literal.LiteralTypeOneofCase.Timestamp:
                return $"TIMESTAMP '{FormatSqlTimestampMicros(lit.Timestamp)}'";
            case Expression.Types.Literal.LiteralTypeOneofCase.TimestampNtz:
                return $"CAST('{FormatSqlTimestampMicros(lit.TimestampNtz)}' AS TIMESTAMP_NTZ)";
            default:
                throw Unsupported("SQL literal parameter type");
        }
    }

    private static string FormatSqlTimestampMicros(long micros)
    {
        try
        {
            var dt = DateTime.UnixEpoch.AddTicks(checked(micros * 10L));
            long subSecTicks = dt.Ticks % TimeSpan.TicksPerSecond;
            return subSecTicks == 0
                ? dt.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)
                : $"{dt:yyyy-MM-dd HH:mm:ss}.{(subSecTicks / 10L):D6}";
        }
        catch (Exception ex) when (ex is ArgumentOutOfRangeException or OverflowException)
        {
            throw Invalid("Timestamp literal parameter is out of range.");
        }
    }

    private static string FormatSqlTypedNull(DataType? dt)
    {
        if (dt is null || dt.KindCase is DataType.KindOneofCase.None or DataType.KindOneofCase.Null)
            return "NULL";
        if (dt.KindCase == DataType.KindOneofCase.Decimal)
        {
            int p = dt.Decimal.HasPrecision ? dt.Decimal.Precision : 10;
            int s = dt.Decimal.HasScale ? dt.Decimal.Scale : 0;
            if (p is < 1 or > 38 || s < 0 || s > p)
                throw Invalid("Decimal NULL literal parameter has invalid precision/scale.");
            return $"CAST(NULL AS DECIMAL({p},{s}))";
        }
        string? sqlType = dt.KindCase switch
        {
            DataType.KindOneofCase.Byte or DataType.KindOneofCase.Short or DataType.KindOneofCase.Integer => "INT",
            DataType.KindOneofCase.Long => "BIGINT",
            DataType.KindOneofCase.Float => "FLOAT",
            DataType.KindOneofCase.Double => "DOUBLE",
            DataType.KindOneofCase.String => "STRING",
            DataType.KindOneofCase.Binary => "BINARY",
            DataType.KindOneofCase.Boolean => "BOOLEAN",
            DataType.KindOneofCase.Date => "DATE",
            DataType.KindOneofCase.Timestamp or DataType.KindOneofCase.TimestampLtzNanos => "TIMESTAMP",
            DataType.KindOneofCase.TimestampNtz or DataType.KindOneofCase.TimestampNtzNanos => "TIMESTAMP_NTZ",
            _ => null
        };
        return sqlType is null ? "NULL" : $"CAST(NULL AS {sqlType})";
    }

    private static Column[] Columns(Relation relation, string? qualifier = null) =>
        relation.Schema.FieldsList.Select(field => new Column(field.Name, field.Name, qualifier)).ToArray();

    private void Check(int depth)
    {
        token.ThrowIfCancellationRequested();
        if (depth > 28 || ++steps > 4096)
            throw new RpcException(new Status(StatusCode.ResourceExhausted, "Connect plan complexity limit reached."));
    }

    private string Fresh(ISet<string> reserved)
    {
        string name;
        do { name = $"__repark_connect_{++sequence}"; } while (!reserved.Add(name));
        return name;
    }

    private static JsonObject Reference(Column column) => new() { ["col"] = column.Native };

    private static JsonObject Entry(string name, JsonObject expression) =>
        new() { ["name"] = name, ["expr"] = expression };

    private static Plan Project(Plan input, IEnumerable<(Column Column, JsonObject Expression)> items)
    {
        var columns = new List<Column>();
        var expressions = new JsonArray();
        foreach (var (column, expression) in items)
        {
            columns.Add(column);
            expressions.Add(Entry(column.Native, expression));
        }
        return new(new() { ["op"] = "project", ["input"] = input.Node, ["columns"] = expressions }, columns.ToArray());
    }

    private static bool IsMonotonicallyIncreasingId(Expression expr) =>
        expr.UnresolvedFunction is { IsDistinct: false, IsUserDefinedFunction: false, IsInternal: false, Arguments.Count: 0 } fn &&
        fn.FunctionName.Equals("monotonically_increasing_id", StringComparison.OrdinalIgnoreCase);

    private static bool ContainsMonotonicallyIncreasingId(Expression? expr)
    {
        if (expr is null) return false;
        if (IsMonotonicallyIncreasingId(expr)) return true;
        if (expr.Alias is { } alias) return ContainsMonotonicallyIncreasingId(alias.Expr);
        if (expr.Cast is { } cast) return ContainsMonotonicallyIncreasingId(cast.Expr);
        if (expr.UnresolvedExtractValue is { } ext)
            return ContainsMonotonicallyIncreasingId(ext.Child) || ContainsMonotonicallyIncreasingId(ext.Extraction);
        if (expr.UnresolvedFunction is { } fn)
            return fn.Arguments.Any(ContainsMonotonicallyIncreasingId);
        return false;
    }

    private static bool IsGeneratorCall(Expression expr)
    {
        var value = expr.Alias?.Expr ?? expr;
        if (value.UnresolvedFunction is not { IsDistinct: false, IsUserDefinedFunction: false, IsInternal: false, Arguments.Count: 1 } fn)
            return false;
        string name = fn.FunctionName.ToLowerInvariant();
        return name is "explode" or "explode_outer" or "posexplode" or "posexplode_outer" or "inline" or "inline_outer";
    }

    private Plan Select(Plan input, IEnumerable<Expression> expressions, int depth)
    {
        var exprList = expressions.ToArray();
        var reserved = input.Columns.Select(column => column.Native).ToHashSet(StringComparer.Ordinal);
        bool needsRowIdx = exprList.Any(ContainsMonotonicallyIncreasingId);
        bool hasGenerator = exprList.Any(IsGeneratorCall);

        string? rowIdxNative = null;
        Dictionary<int, List<Column>>? preExpandedGenerators = null;
        if (needsRowIdx && hasGenerator)
        {
            // Expand generator first, then attach row index so each exploded row gets a distinct monotonic ID.
            preExpandedGenerators = [];
            var stageEntries = new JsonArray();
            foreach (var col in input.Columns)
                stageEntries.Add(Entry(col.Native, Reference(col)));
            int genCount = 0;
            for (int i = 0; i < exprList.Length; i++)
            {
                var expression = exprList[i];
                var value = expression.Alias?.Expr ?? expression;
                if (TryLowerGenerator(expression, value, input, reserved, depth, out var genNode, out var genCols))
                {
                    if (++genCount > 1) throw Invalid("Only one generator is supported per SELECT projection.");
                    preExpandedGenerators[i] = genCols;
                    stageEntries.Add(Entry(genCols[0].Native, genNode));
                }
            }
            var expandedNode = new JsonObject { ["op"] = "project", ["input"] = input.Node, ["columns"] = stageEntries };
            rowIdxNative = Fresh(reserved);
            input = input with
            {
                Node = new JsonObject { ["op"] = "withRowIndex", ["input"] = expandedNode, ["name"] = rowIdxNative, ["offset"] = 0L }
            };
        }
        else if (needsRowIdx)
        {
            rowIdxNative = Fresh(reserved);
            input = input with
            {
                Node = new JsonObject { ["op"] = "withRowIndex", ["input"] = input.Node, ["name"] = rowIdxNative, ["offset"] = 0L }
            };
        }

        var outputColumns = new List<Column>();
        var projEntries = new JsonArray();

        for (int i = 0; i < exprList.Length; i++)
        {
            var expression = exprList[i];
            Check(depth);
            if (expression.UnresolvedStar is { } star)
            {
                string? qualifier = null;
                if (star.HasUnparsedTarget)
                {
                    if (!star.UnparsedTarget.EndsWith(".*", StringComparison.Ordinal))
                        throw Unsupported("nested star target");
                    qualifier = Identifier(star.UnparsedTarget[..^2], allowQualifier: false).Name;
                }
                var matches = input.Visible.Where(column => (qualifier is null || column.Qualifier == qualifier) &&
                    (!star.HasPlanId || column.Matches(star.PlanId))).ToArray();
                if (matches.Length == 0 && (qualifier is not null || star.HasPlanId))
                    throw Invalid("Unknown star target.");
                foreach (var column in matches)
                {
                    var col = column with { Native = Fresh(reserved) };
                    outputColumns.Add(col);
                    projEntries.Add(Entry(col.Native, Reference(column)));
                }
            }
            else if (preExpandedGenerators is not null && preExpandedGenerators.TryGetValue(i, out var expandedCols))
            {
                foreach (var gc in expandedCols)
                {
                    var col = new Column(gc.Name, Fresh(reserved));
                    outputColumns.Add(col);
                    projEntries.Add(Entry(col.Native, Reference(gc)));
                }
            }
            else
            {
                var value = expression.Alias?.Expr ?? expression;
                if (TryLowerGenerator(expression, value, input, reserved, depth, out var genNode, out var genCols))
                {
                    outputColumns.AddRange(genCols);
                    projEntries.Add(Entry(genCols[0].Native, genNode));
                }
                else if (expression.Alias is null && value.UnresolvedAttribute is not null && !IsDottedStructPath(value, input))
                {
                    var column = Attribute(value, input);
                    var col = column with { Native = Fresh(reserved), Hidden = false };
                    outputColumns.Add(col);
                    projEntries.Add(Entry(col.Native, Reference(column)));
                }
                else
                {
                    string name = Alias(expression) ?? ExpressionName(value, input, depth);
                    var col = new Column(name, Fresh(reserved));
                    outputColumns.Add(col);
                    projEntries.Add(Entry(col.Native, Scalar(value, input, depth, rowIdxNative)));
                }
            }
            if (outputColumns.Count > 512)
                throw new RpcException(new Status(StatusCode.ResourceExhausted, "Connect column limit reached."));
        }
        return new(new() { ["op"] = "project", ["input"] = input.Node, ["columns"] = projEntries }, outputColumns.ToArray());
    }

    private bool TryLowerGenerator(
        Expression outer,
        Expression value,
        Plan input,
        ISet<string> reserved,
        int depth,
        out JsonObject genNode,
        out List<Column> genCols)
    {
        genNode = null!;
        genCols = [];
        if (value.UnresolvedFunction is not { IsDistinct: false, IsUserDefinedFunction: false, IsInternal: false, Arguments.Count: 1 } fn)
            return false;
        string name = fn.FunctionName.ToLowerInvariant();
        if (name is not ("explode" or "explode_outer" or "posexplode" or "posexplode_outer" or "inline" or "inline_outer"))
            return false;

        var argNode = Scalar(fn.Arguments[0], input, depth + 1);
        var argPlan = new JsonObject
        {
            ["op"] = "project",
            ["input"] = input.Node.DeepClone(),
            ["columns"] = new JsonArray(Entry("__g", (JsonObject)argNode.DeepClone()))
        };
        var argType = BindNative(argPlan).Schema.GetFieldByIndex(0).DataType;
        string[] defaultNames;
        if (name.StartsWith("inline", StringComparison.Ordinal))
        {
            if (argType is not ListType { ValueDataType: StructType s })
                throw Invalid("inline requires an array of structs.");
            if (s.Fields.Count == 0)
                throw Invalid("inline requires a struct with at least one field.");
            defaultNames = s.Fields.Select(f => f.Name).ToArray();
        }
        else if (argType is MapType)
            defaultNames = name.StartsWith("pos", StringComparison.Ordinal) ? ["pos", "key", "value"] : ["key", "value"];
        else if (argType is ListType)
            defaultNames = name.StartsWith("pos", StringComparison.Ordinal) ? ["pos", "col"] : ["col"];
        else
            throw Invalid($"Generator '{name}' requires an array or map operand, got '{argType.Name}'.");

        string[] userNames = outer.Alias is { Name.Count: > 0 } alias
            ? alias.Name.ToArray()
            : defaultNames;
        if (userNames.Length != defaultNames.Length)
            throw Invalid($"Generator '{name}' expects {defaultNames.Length} aliases.");

        var aliases = new JsonArray();
        foreach (var uname in userNames)
        {
            string native = Fresh(reserved);
            aliases.Add(native);
            genCols.Add(new Column(uname, native));
        }
        genNode = new JsonObject { ["op"] = name, ["arg"] = argNode, ["aliases"] = aliases };
        return true;
    }

    private Plan AddColumns(Plan input, WithColumns withColumns, int depth)
    {
        var reserved = input.Columns.Select(column => column.Native).ToHashSet(StringComparer.Ordinal);
        bool needsRowIdx = withColumns.Aliases.Any(a => ContainsMonotonicallyIncreasingId(a.Expr));
        bool hasGenerator = withColumns.Aliases.Any(a => IsGeneratorCall(a.Expr));

        string? rowIdxNative = null;
        var preExpandedGenerators = new Dictionary<string, Column>(StringComparer.Ordinal);
        if (needsRowIdx && hasGenerator)
        {
            var stageEntries = new JsonArray();
            foreach (var col in input.Columns)
                stageEntries.Add(Entry(col.Native, Reference(col)));
            int genCount = 0;
            foreach (var alias in withColumns.Aliases)
            {
                if (alias is not { Name.Count: 1, HasMetadata: false }) throw Unsupported("complex alias");
                if (TryLowerGenerator(new Expression { Alias = alias }, alias.Expr, input, reserved, depth, out var genNode, out var genCols))
                {
                    if (++genCount > 1) throw Invalid("Only one generator is supported per projection.");
                    if (!preExpandedGenerators.TryAdd(alias.Name[0], genCols[0]))
                        throw Invalid("Duplicate column assignment.");
                    stageEntries.Add(Entry(genCols[0].Native, genNode));
                }
            }
            var expandedNode = new JsonObject { ["op"] = "project", ["input"] = input.Node, ["columns"] = stageEntries };
            rowIdxNative = Fresh(reserved);
            input = input with
            {
                Node = new JsonObject { ["op"] = "withRowIndex", ["input"] = expandedNode, ["name"] = rowIdxNative, ["offset"] = 0L }
            };
        }
        else if (needsRowIdx)
        {
            rowIdxNative = Fresh(reserved);
            input = input with
            {
                Node = new JsonObject { ["op"] = "withRowIndex", ["input"] = input.Node, ["name"] = rowIdxNative, ["offset"] = 0L }
            };
        }

        var replacements = new Dictionary<string, (Column Col, JsonObject Expr)>(StringComparer.Ordinal);
        int directGenCount = 0;
        foreach (var alias in withColumns.Aliases)
        {
            if (alias is not { Name.Count: 1, HasMetadata: false }) throw Unsupported("complex alias");
            string targetName = alias.Name[0];
            if (preExpandedGenerators.TryGetValue(targetName, out var preCol))
            {
                if (!replacements.TryAdd(targetName, (new Column(targetName, Fresh(reserved)), Reference(preCol))))
                    throw Invalid("Duplicate column assignment.");
            }
            else if (TryLowerGenerator(new Expression { Alias = alias }, alias.Expr, input, reserved, depth, out var genNode, out var genCols))
            {
                if (++directGenCount > 1) throw Invalid("Only one generator is supported per projection.");
                if (!replacements.TryAdd(targetName, (genCols[0], genNode)))
                    throw Invalid("Duplicate column assignment.");
            }
            else
            {
                var expr = Scalar(alias.Expr, input, depth, rowIdxNative);
                if (!replacements.TryAdd(targetName, (new Column(targetName, Fresh(reserved)), expr)))
                    throw Invalid("Duplicate column assignment.");
            }
        }
        var items = new List<(Column, JsonObject)>();
        var assigned = new HashSet<string>(StringComparer.Ordinal);
        foreach (var column in input.Visible)
        {
            if (!replacements.TryGetValue(column.Name, out var replacement))
            {
                items.Add((column, Reference(column)));
                continue;
            }
            if (!assigned.Add(column.Name)) throw Invalid("Ambiguous column assignment.");
            items.Add(replacement);
        }
        foreach (var (name, replacement) in replacements)
            if (!assigned.Contains(name)) items.Add(replacement);
        return Project(input, items);
    }

    private static Plan RenameColumns(Plan input, WithColumnsRenamed rename)
    {
#pragma warning disable CS0612
        if (rename.RenameColumnsMap.Count != 0) throw Unsupported("legacy column renames");
#pragma warning restore CS0612
        var names = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var item in rename.Renames)
            if (!names.TryAdd(item.ColName, item.NewColName)) throw Invalid("Duplicate column rename.");
        return Project(input, input.Visible.Select(column => (names.TryGetValue(column.Name, out var name)
            ? column with { Name = name, Plans = null } : column, Reference(column))));
    }

    internal static DataType Schema(Apache.Arrow.Schema schema)
    {
        var result = new DataType { Struct = new() };
        foreach (var field in schema.FieldsList)
            result.Struct.Fields.Add(ToConnectField(field));
        return result;
    }

    private static DataType.Types.StructField ToConnectField(Field field)
    {
        if (field.HasMetadata && field.Metadata.TryGetValue("ARROW:extension:name", out var ext) &&
            ext is "iceberg.variant" or "spark.variant")
        {
            return new DataType.Types.StructField
            {
                Name = field.Name,
                DataType = new DataType { Variant = new() },
                Nullable = field.IsNullable
            };
        }
        return new DataType.Types.StructField
        {
            Name = field.Name,
            DataType = ToConnectType(field.DataType),
            Nullable = field.IsNullable
        };
    }

    private static DataType ToConnectType(IArrowType arrowType) => arrowType switch
    {
        Int8Type => new() { Byte = new() },
        Int16Type => new() { Short = new() },
        Int32Type => new() { Integer = new() },
        Int64Type => new() { Long = new() },
        FloatType => new() { Float = new() },
        DoubleType => new() { Double = new() },
        StringType => new() { String = new() },
        Decimal128Type d => new() { Decimal = new() { Precision = d.Precision, Scale = d.Scale } },
        BinaryType or FixedSizeBinaryType => new() { Binary = new() },
        BooleanType => new() { Boolean = new() },
        NullType => new() { Null = new() },
        Date32Type => new() { Date = new() },
        Time64Type => new() { Time = new() },
        TimestampType { Unit: TimeUnit.Nanosecond } tn => string.IsNullOrEmpty(tn.Timezone)
            ? new() { TimestampNtzNanos = new() } : new() { TimestampLtzNanos = new() },
        TimestampType t => string.IsNullOrEmpty(t.Timezone)
            ? new() { TimestampNtz = new() } : new() { Timestamp = new() },
        ListType list => new()
        {
            Array = new()
            {
                ElementType = ToConnectType(list.ValueDataType),
                ContainsNull = list.ValueField.IsNullable
            }
        },
        MapType map => new()
        {
            Map = new()
            {
                KeyType = ToConnectType(map.KeyField.DataType),
                ValueType = ToConnectType(map.ValueField.DataType),
                ValueContainsNull = map.ValueField.IsNullable
            }
        },
        StructType structure => BuildConnectStruct(structure),
        _ => throw Unsupported(arrowType.Name)
    };

    private static DataType BuildConnectStruct(StructType structure)
    {
        var dt = new DataType { Struct = new() };
        foreach (var f in structure.Fields)
            dt.Struct.Fields.Add(ToConnectField(f));
        return dt;
    }
}
