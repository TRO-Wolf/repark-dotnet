using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using Grpc.Core;
using QEngine.Iceberg;
using Spark.Connect;
using SparkRelation = Spark.Connect.Relation;

namespace QEngine.Connect;

internal sealed partial class ConnectPlan(
    IReadOnlyDictionary<string, string> tables,
    IReadOnlyDictionary<string, ConnectPlan.SavedView> views,
    IReadOnlyDictionary<string, string> icebergCatalogs,
    IReadOnlyDictionary<string, JsonElement> remoteIcebergCatalogs,
    CancellationToken token,
    Func<string, bool>? dropView = null)
{
    internal static RpcException Unsupported(string feature) =>
        new(new Status(StatusCode.Unimplemented, $"Unsupported QEngine Connect operation: {feature}"));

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

    private static readonly EngineOptions Options = new(BatchSize: 2048);
    private static readonly JsonSerializerOptions Serialization = new() { MaxDepth = 128 };
    private static readonly Apache.Arrow.Schema DropViewSchema = new([new Field("value", BooleanType.Default, false)], null);
    private readonly Dictionary<string, string> sources = new(tables, StringComparer.Ordinal);
    private readonly Dictionary<string, Column[]> tableColumns = new(StringComparer.Ordinal);
    private int steps;
    private int sequence;

    internal Query Bind(SparkRelation root)
    {
        if (root.Catalog?.DropTempView is { } drop)
            return BindDropTempView(drop.ViewName);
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
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(plan, Serialization), sources, Options);
    }

    private static RpcException Invalid(string message) => new(new Status(StatusCode.InvalidArgument, message));

    private JsonObject ResolveTable(string[] parts, long? snapshotId)
    {
        if (parts.Length == 1)
        {
            if (snapshotId is not null) throw Invalid("VERSION AS OF requires a mounted Iceberg table.");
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
            var pin = IcebergScanPin.Create(table, snapshotId);
            string sourceKey = $"__iceberg_local_{alias}";
            sources[sourceKey] = Path.Combine(catalog.Root, "warehouse");
            return new()
            {
                ["op"] = "iceberg",
                ["name"] = sourceKey,
                ["pin"] = JsonSerializer.SerializeToNode(pin, JsonSerializerOptions.Web),
            };
        }
        if (remoteIcebergCatalogs.TryGetValue(alias, out var remoteElement))
        {
            var settings = IcebergRemoteReadFactory.Parse(remoteElement);
            using var context = IcebergRemoteReadFactory.Open(settings);
            var table = context.LoadTableAsync(identifier, token).AsTask().GetAwaiter().GetResult();
            var pin = IcebergScanPin.Create(table, snapshotId);
            return new()
            {
                ["op"] = "iceberg",
                ["remote"] = JsonNode.Parse(remoteElement.GetRawText()),
                ["pin"] = JsonSerializer.SerializeToNode(pin, JsonSerializerOptions.Web),
                ["identifier"] = new JsonArray(identifier.Select(part => (JsonNode?)JsonValue.Create(part)).ToArray()),
            };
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
            return ResolveTable(parts, snapshotId);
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

        if (node.Read is { IsStreaming: false, NamedTable: { Options.Count: 0 } table })
        {
            var parts = SplitIdentifier(table.UnparsedIdentifier);
            string cacheKey = string.Join("\0", parts);
            var read = ResolveTable(parts, snapshotId: null);
            if (!tableColumns.TryGetValue(cacheKey, out var columns))
                tableColumns.Add(cacheKey, columns = Columns(BindNative(read), parts[^1]));
            return new(read, columns);
        }
        if (node.Sql is { } sql)
        {
#pragma warning disable CS0612
            if (sql.NamedArguments.Count != 0 || sql.PosArguments.Count != 0 ||
                sql.Args.Count != 0 || sql.PosArgs.Count != 0)
                throw Unsupported("parameterized SQL");
#pragma warning restore CS0612
            var parsed = ResolveSqlTables(SqlPlanner.ParseCatalogQuery(sql.Query), depth);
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
        if (node.Limit is { } limit)
        {
            var input = Input(limit.Input);
            return input with { Node = new() { ["op"] = "limit", ["input"] = input.Node, ["count"] = limit.Limit_ } };
        }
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
        if (node.SetOp is { SetOpType: SetOperation.Types.SetOpType.Union, AllowMissingColumns: false } union)
            return Union(Input(union.LeftInput), Input(union.RightInput), union);
        if (node.Deduplicate is { AllColumnsAsKeys: true, WithinWatermark: false, ColumnNames.Count: 0 } distinct)
            return Distinct(Input(distinct.Input));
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
        throw Unsupported(node.RelTypeCase.ToString());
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
        do { name = $"__qengine_connect_{++sequence}"; } while (!reserved.Add(name));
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

    private Plan Select(Plan input, IEnumerable<Expression> expressions, int depth)
    {
        var items = new List<(Column, JsonObject)>();
        var reserved = input.Columns.Select(column => column.Native).ToHashSet(StringComparer.Ordinal);
        foreach (var expression in expressions)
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
                    items.Add((column with { Native = Fresh(reserved) }, Reference(column)));
            }
            else
            {
                var value = expression.Alias?.Expr ?? expression;
                if (expression.Alias is null && value.UnresolvedAttribute is not null)
                {
                    var column = Attribute(value, input);
                    items.Add((column with { Native = Fresh(reserved), Hidden = false }, Reference(column)));
                }
                else
                {
                    string name = Alias(expression) ?? ExpressionName(value, input, depth);
                    items.Add((new(name, Fresh(reserved)), Scalar(value, input, depth)));
                }
            }
            if (items.Count > 512)
                throw new RpcException(new Status(StatusCode.ResourceExhausted, "Connect column limit reached."));
        }
        return Project(input, items);
    }

    private Plan AddColumns(Plan input, WithColumns withColumns, int depth)
    {
        var reserved = input.Columns.Select(column => column.Native).ToHashSet(StringComparer.Ordinal);
        var names = new Dictionary<string, JsonObject>(StringComparer.Ordinal);
        foreach (var alias in withColumns.Aliases)
        {
            if (alias is not { Name.Count: 1, HasMetadata: false }) throw Unsupported("complex alias");
            if (!names.TryAdd(alias.Name[0], Scalar(alias.Expr, input, depth)))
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
            result.Struct.Fields.Add(new DataType.Types.StructField
            {
                Name = field.Name,
                DataType = ToConnectType(field.DataType),
                Nullable = field.IsNullable
            });
        return result;
    }

    private static DataType ToConnectType(IArrowType arrowType) => arrowType switch
    {
        Int32Type => new() { Integer = new() },
        Int64Type => new() { Long = new() },
        FloatType => new() { Float = new() },
        DoubleType => new() { Double = new() },
        StringType => new() { String = new() },
        BinaryType => new() { Binary = new() },
        BooleanType => new() { Boolean = new() },
        NullType => new() { Null = new() },
        Decimal128Type d => new() { Decimal = new() { Precision = d.Precision, Scale = d.Scale } },
        Date32Type => new() { Date = new() },
        TimestampType { Unit: TimeUnit.Microsecond } t => string.IsNullOrEmpty(t.Timezone)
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
            dt.Struct.Fields.Add(new DataType.Types.StructField
            {
                Name = f.Name,
                DataType = ToConnectType(f.DataType),
                Nullable = f.IsNullable
            });
        return dt;
    }
}
