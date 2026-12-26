using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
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
        long[]? Plans = null, bool Hidden = false)
    {
        internal bool Matches(long id) => Plans?.Contains(id) == true;
    }

    private sealed record Plan(JsonObject Node, Column[] Columns)
    {
        internal IEnumerable<Column> Visible => Columns.Where(column => !column.Hidden);
    }

    private static readonly JsonSerializerOptions Serialization = new() { MaxDepth = 128 };
    private static readonly Apache.Arrow.Schema DropViewSchema = new([new Field("value", BooleanType.Default, false)], null);
    private readonly Dictionary<string, string> sources = new(tables, StringComparer.Ordinal);
    private readonly Dictionary<string, Column[]> tableColumns = new(StringComparer.Ordinal);
    private int steps;
    private int sequence;

    internal Query Bind(SparkRelation root)
    {
        if (root.Catalog is { } catalog)
            return BindCatalog(catalog);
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
        string? metadataTable)
    {
        // Iceberg .branch_<name> and .tag_<name> identifier suffixes.
        string? refType = null;
        if (parts.Length >= 4 &&
            (parts[^1].StartsWith("branch_", StringComparison.Ordinal) || parts[^1].StartsWith("tag_", StringComparison.Ordinal)))
        {
            string kind = parts[^1].StartsWith("branch_", StringComparison.Ordinal) ? "branch" : "tag";
            string suffix = parts[^1][(kind.Length + 1)..];
            if (suffix.Length > 0)
            {
                if (snapshotId is not null || reference is not null || asOfTimestampMs is not null)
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
            bool baseExists = icebergCatalogs.TryGetValue(baseParts[0], out var localRoot)
                && new IcebergLocalCatalog(localRoot).TableExists(baseParts[1..]);
            if (baseExists || remoteIcebergCatalogs.ContainsKey(baseParts[0]))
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
            long start = range.HasStart ? range.Start : 0L;
            long step = range.Step == 0 ? 1L : range.Step;
            var rangeNode = new JsonObject { ["op"] = "range", ["start"] = start, ["end"] = range.End, ["step"] = step };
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
        if (node.ShowString is { } show) return LowerShowString(Input(show.Input), show);
        throw Unsupported(node.RelTypeCase.ToString());
    }

    private Plan LowerNamedTable(Read.Types.NamedTable table)
    {
        long? snapshotId = null;
        string? reference = null;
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
                    reference = val;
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
        string cacheKey = $"{string.Join("\0", parts)}\0{snapshotId}\0{reference}\0{asOfMs}";
        var read = ResolveTable(parts, snapshotId, reference, asOfMs, metadataTable: null);
        if (!tableColumns.TryGetValue(cacheKey, out var columns))
            tableColumns.Add(cacheKey, columns = Columns(BindNative(read), parts[^1]));
        return new(read, columns);
    }

    private Plan LowerLocalRelation(LocalRelation local)
    {
        byte[] bytes;
        if (local.HasData && local.Data.Length > 0)
        {
            if (local.Data.Length > (4 << 20))
                throw new RpcException(new Status(StatusCode.ResourceExhausted, "LocalRelation payload exceeds 4 MiB limit."));
            bytes = local.Data.ToByteArray();
        }
        else if (local.HasSchema && !string.IsNullOrWhiteSpace(local.Schema))
        {
            var arrowSchema = ParseSparkJsonSchema(local.Schema);
            using var ms = new MemoryStream();
            using (var writer = new ArrowStreamWriter(ms, arrowSchema, leaveOpen: true))
            {
                writer.WriteStart();
                writer.WriteEnd();
            }
            bytes = ms.ToArray();
        }
        else
            throw Invalid("LocalRelation requires Arrow IPC data or a JSON schema.");

        var node = new JsonObject { ["op"] = "inlineArrow", ["base64"] = Convert.ToBase64String(bytes) };
        return new(node, Columns(BindNative(node)));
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

    private static IArrowType ParseSparkJsonType(JsonElement el)
    {
        if (el.ValueKind == JsonValueKind.String)
        {
            string s = el.GetString()!.Trim().ToLowerInvariant();
            if (s.StartsWith("decimal(", StringComparison.Ordinal) && s.EndsWith(')'))
            {
                var parts = s[8..^1].Split(',');
                return new Decimal128Type(int.Parse(parts[0], CultureInfo.InvariantCulture), int.Parse(parts[1], CultureInfo.InvariantCulture));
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
                "boolean" => BooleanType.Default,
                "date" => Date32Type.Default,
                "timestamp" => new TimestampType(TimeUnit.Microsecond, "UTC"),
                "timestamp_ntz" => new TimestampType(TimeUnit.Microsecond, (string?)null),
                "void" or "null" => NullType.Default,
                _ => throw Unsupported($"LocalRelation type '{s}'")
            };
        }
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
        if (fill.Cols.Count > 0 && fill.Values.Count != 1 && fill.Values.Count != fill.Cols.Count)
            throw Invalid("NAFill requires 1 value or one value per column.");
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
                if (fill.Values.Count > 1 || NaFillMatches(boundSchema.GetFieldByName(col.Native).DataType, lit))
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
        var cols = drop.Cols.Count == 0
            ? input.Visible.ToArray()
            : drop.Cols.Select(name => Unique(input.Visible.Where(c => c.Name == name))).ToArray();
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

        var reserved = input.Columns.Select(c => c.Native).ToHashSet(StringComparer.Ordinal);
        string varNative = Fresh(reserved);
        string valNative = Fresh(reserved);
        var outColumns = ids.Select(c => c with { Hidden = false })
            .Append(new Column(unpivot.VariableColumnName, varNative))
            .Append(new Column(unpivot.ValueColumnName, valNative))
            .ToArray();

        JsonObject? combined = null;
        foreach (var vc in valCols)
        {
            Check(depth);
            var projCols = new JsonArray();
            foreach (var id in ids) projCols.Add(Entry(id.Native, Reference(id)));
            projCols.Add(Entry(varNative, new JsonObject { ["lit"] = vc.Name }));
            projCols.Add(Entry(valNative, Reference(vc)));
            var branch = new JsonObject { ["op"] = "project", ["input"] = (JsonObject)input.Node.DeepClone(), ["columns"] = projCols };
            combined = combined is null ? branch : new JsonObject { ["op"] = "union", ["left"] = combined, ["right"] = branch };
        }
        return new(combined!, outColumns);
    }

    private Plan LowerShowString(Plan input, ShowString show)
    {
        input = VisibleOnly(input);
        int numRows = Math.Clamp(show.NumRows, 0, 1000);
        int truncate = show.Truncate;
        var limited = BindNative(new JsonObject { ["op"] = "limit", ["input"] = input.Node, ["count"] = (long)numRows + 1 });
        var names = input.Visible.Select(c => c.Name).ToArray();
        var rows = new List<string[]>();
        foreach (var batch in limited.Read(token))
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    var row = new string[batch.ColumnCount];
                    for (int c = 0; c < batch.ColumnCount; c++)
                    {
                        var val = ArrowValues.Get(batch.Column(c), r);
                        string s = val is null ? "NULL" : Convert.ToString(val, CultureInfo.InvariantCulture) ?? "NULL";
                        if (truncate > 3 && s.Length > truncate) s = s[..(truncate - 3)] + "...";
                        row[c] = s;
                    }
                    rows.Add(row);
                }
            }
        }
        bool hasMore = rows.Count > numRows;
        if (hasMore) rows.RemoveAt(rows.Count - 1);

        var sb = new StringBuilder();
        var widths = names.Select((n, i) => Math.Max(3, Math.Max(n.Length, rows.Count == 0 ? 0 : rows.Max(r => r[i].Length)))).ToArray();
        string sep = "+" + string.Join("+", widths.Select(w => new string('-', w))) + "+";
        sb.AppendLine(sep);
        sb.AppendLine("|" + string.Join("|", names.Select((n, i) => n.PadLeft(widths[i]))) + "|");
        sb.AppendLine(sep);
        foreach (var r in rows)
            sb.AppendLine("|" + string.Join("|", r.Select((v, i) => v.PadLeft(widths[i]))) + "|");
        sb.AppendLine(sep);
        if (hasMore) sb.AppendLine($"only showing top {numRows} rows");

        var schema = new Apache.Arrow.Schema([new Field("show_string", StringType.Default, false)], null);
        using var ms = new MemoryStream();
        using (var writer = new ArrowStreamWriter(ms, schema, leaveOpen: true))
        {
            writer.WriteStart();
            using var batch = new RecordBatch(schema, [new StringArray.Builder().Append(sb.ToString()).Build()], 1);
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        var node = new JsonObject { ["op"] = "inlineArrow", ["base64"] = Convert.ToBase64String(ms.ToArray()) };
        return new(node, [new Column("show_string", "show_string")]);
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

    private static string FormatSqlLiteral(Expression.Types.Literal lit) => lit.LiteralTypeCase switch
    {
        Expression.Types.Literal.LiteralTypeOneofCase.Null => "NULL",
        Expression.Types.Literal.LiteralTypeOneofCase.Boolean => lit.Boolean ? "TRUE" : "FALSE",
        Expression.Types.Literal.LiteralTypeOneofCase.Byte => lit.Byte.ToString(CultureInfo.InvariantCulture),
        Expression.Types.Literal.LiteralTypeOneofCase.Short => lit.Short.ToString(CultureInfo.InvariantCulture),
        Expression.Types.Literal.LiteralTypeOneofCase.Integer => lit.Integer.ToString(CultureInfo.InvariantCulture),
        Expression.Types.Literal.LiteralTypeOneofCase.Long => lit.Long.ToString(CultureInfo.InvariantCulture),
        Expression.Types.Literal.LiteralTypeOneofCase.Float when float.IsFinite(lit.Float) =>
            lit.Float.ToString("R", CultureInfo.InvariantCulture) + "F",
        Expression.Types.Literal.LiteralTypeOneofCase.Double when double.IsFinite(lit.Double) =>
            lit.Double.ToString("R", CultureInfo.InvariantCulture) + "D",
        Expression.Types.Literal.LiteralTypeOneofCase.String => "'" + lit.String.Replace("'", "''") + "'",
        Expression.Types.Literal.LiteralTypeOneofCase.Decimal => lit.Decimal.Value + "BD",
        Expression.Types.Literal.LiteralTypeOneofCase.Date =>
            $"DATE '{DateOnly.FromDayNumber(new DateOnly(1970, 1, 1).DayNumber + lit.Date):yyyy-MM-dd}'",
        _ => throw Unsupported("SQL literal parameter type")
    };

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

    private Plan Select(Plan input, IEnumerable<Expression> expressions, int depth)
    {
        var exprList = expressions.ToArray();
        var reserved = input.Columns.Select(column => column.Native).ToHashSet(StringComparer.Ordinal);
        string? rowIdxNative = null;
        if (exprList.Any(e => IsMonotonicallyIncreasingId(e.Alias?.Expr ?? e)))
        {
            rowIdxNative = Fresh(reserved);
            input = input with
            {
                Node = new JsonObject { ["op"] = "withRowIndex", ["input"] = input.Node, ["name"] = rowIdxNative, ["offset"] = 0L }
            };
        }

        var outputColumns = new List<Column>();
        var projEntries = new JsonArray();

        foreach (var expression in exprList)
        {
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
            else
            {
                var value = expression.Alias?.Expr ?? expression;
                if (IsMonotonicallyIncreasingId(value))
                {
                    string name = Alias(expression) ?? "monotonically_increasing_id()";
                    var col = new Column(name, Fresh(reserved));
                    outputColumns.Add(col);
                    projEntries.Add(Entry(col.Native, new JsonObject { ["col"] = rowIdxNative }));
                }
                else if (TryLowerGenerator(expression, value, input, reserved, depth, out var genNode, out var genCols))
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
                    projEntries.Add(Entry(col.Native, Scalar(value, input, depth)));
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
            defaultNames = s.Fields.Select(f => f.Name).ToArray();
        }
        else if (argType is MapType)
            defaultNames = name.StartsWith("pos", StringComparison.Ordinal) ? ["pos", "key", "value"] : ["key", "value"];
        else
            defaultNames = name.StartsWith("pos", StringComparison.Ordinal) ? ["pos", "col"] : ["col"];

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
        string? rowIdxNative = null;
        if (withColumns.Aliases.Any(a => IsMonotonicallyIncreasingId(a.Expr)))
        {
            rowIdxNative = Fresh(reserved);
            input = input with
            {
                Node = new JsonObject { ["op"] = "withRowIndex", ["input"] = input.Node, ["name"] = rowIdxNative, ["offset"] = 0L }
            };
        }

        var names = new Dictionary<string, JsonObject>(StringComparer.Ordinal);
        foreach (var alias in withColumns.Aliases)
        {
            if (alias is not { Name.Count: 1, HasMetadata: false }) throw Unsupported("complex alias");
            JsonObject expr = IsMonotonicallyIncreasingId(alias.Expr)
                ? new JsonObject { ["col"] = rowIdxNative }
                : Scalar(alias.Expr, input, depth);
            if (!names.TryAdd(alias.Name[0], expr))
                throw Invalid("Duplicate column assignment.");
        }
        var items = new List<(Column, JsonObject)>();
        var assigned = new HashSet<string>(StringComparer.Ordinal);
        foreach (var column in input.Visible)
        {
            if (!names.TryGetValue(column.Name, out var replacement))
            {
                items.Add((column, Reference(column)));
                continue;
            }
            if (!assigned.Add(column.Name)) throw Invalid("Ambiguous column assignment.");
            items.Add((new(column.Name, Fresh(reserved)), replacement));
        }
        foreach (var (name, expression) in names)
            if (!assigned.Contains(name)) items.Add((new(name, Fresh(reserved)), expression));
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
