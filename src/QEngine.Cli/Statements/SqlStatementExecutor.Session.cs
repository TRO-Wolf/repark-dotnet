using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine.Cli;

// USE, SHOW, DESCRIBE and DROP VIEW. None of these publishes a catalog change.
internal sealed partial class SqlStatementExecutor
{
    private void Use(UseStatement use)
    {
        var parts = use.Parts;
        var catalogs = session.Catalogs;
        string? catalog = session.CurrentCatalog;
        string[]? ns = session.CurrentNamespace;
        switch (use.Target)
        {
            case UseTarget.Catalog:
                if (parts.Length != 1 || !catalogs.ContainsKey(parts[0]))
                    throw SqlStatementException.Invalid($"Unknown catalog {SqlStatementLexer.Repr(string.Join('.', parts))}");
                (catalog, ns) = (parts[0], null);
                break;
            case UseTarget.Namespace:
                if (parts.Length >= 2 && catalogs.ContainsKey(parts[0])) (catalog, ns) = (parts[0], parts[1..]);
                else if (catalog is null)
                {
                    if (catalogs.Count != 1)
                        throw SqlStatementException.Invalid("Specify a catalog before USE NAMESPACE, e.g. USE <catalog>.<namespace>");
                    (catalog, ns) = (catalogs.Keys.First(), parts);
                }
                else ns = parts;
                break;
            default:
                if (parts.Length == 1 && catalogs.ContainsKey(parts[0])) (catalog, ns) = (parts[0], null);
                else if (parts.Length >= 2 && catalogs.ContainsKey(parts[0])) (catalog, ns) = (parts[0], parts[1..]);
                else if (catalog is not null) ns = parts;
                else throw SqlStatementException.Invalid($"Unknown catalog {SqlStatementLexer.Repr(parts[0])}");
                break;
        }
        session.CurrentCatalog = catalog;
        session.CurrentNamespace = ns;
        outcome.SessionChanged = true;
        outcome.CurrentCatalog = catalog;
        outcome.CurrentNamespace = ns;
    }

    private void ShowCatalogs() =>
        Result(("catalog", Strings(session.Catalogs.Keys.Order(StringComparer.Ordinal))));

    private void ShowViews()
    {
        var names = session.ViewNames.Order(StringComparer.Ordinal).ToList();
        Result(("namespace", Strings(names.Select(_ => ""))), ("viewName", Strings(names)),
            ("isTemporary", Booleans(names.Select(_ => true))));
    }

    private void DropView(DropViewStatement drop)
    {
        string name = string.Join('.', drop.View);
        if (session.IsView(name)) outcome.DropViews.Add(name);
        else if (!drop.IfExists) throw SqlStatementException.NotFound($"No such view {SqlStatementLexer.Repr(name)}");
    }

    private async Task ShowNamespacesAsync(ShowNamespacesStatement show)
    {
        var parts = show.Parts;
        SqlCatalog catalog;
        string[]? parent = null;
        if (parts.Length == 0)
        {
            if (session.HasCurrentCatalog) catalog = Use(session.CurrentCatalog!);
            else if (session.Catalogs.Count == 1) catalog = Use(session.Catalogs.Keys.First());
            else throw SqlStatementException.Invalid("Specify a catalog, e.g. SHOW NAMESPACES IN <catalog>");
        }
        else if (session.Catalogs.ContainsKey(parts[0]))
        {
            catalog = Use(parts[0]);
            parent = parts.Length > 1 ? parts[1..] : null;
        }
        else if (session.HasCurrentCatalog && await SafeNamespaceExistsAsync(Use(session.CurrentCatalog!), parts))
        {
            catalog = Use(session.CurrentCatalog!);
            parent = parts;
        }
        else throw SqlStatementException.Invalid($"Unknown catalog {SqlStatementLexer.Repr(parts[0])}");
        var rows = (await ListNamespacesAsync(catalog, parent)).Select(ns => string.Join('.', ns)).Order(StringComparer.Ordinal);
        Result(("namespace", Strings(rows)));
    }

    private async Task ShowTablesAsync(ShowTablesStatement show)
    {
        var parts = show.Parts;
        if (parts.Length == 0)
        {
            var namespaces = new List<string>();
            var names = new List<string>();
            var temporary = new List<bool>();
            if (session.HasCurrentCatalog && session.CurrentNamespace is { Length: > 0 } current)
            {
                string nsText = string.Join('.', current);
                foreach (var table in (await ListTablesAsync(Use(session.CurrentCatalog!), nsText)).Order(StringComparer.Ordinal))
                {
                    namespaces.Add(nsText);
                    names.Add(table);
                    temporary.Add(false);
                }
            }
            foreach (var view in session.ViewNames.Order(StringComparer.Ordinal))
            {
                namespaces.Add("");
                names.Add(view);
                temporary.Add(true);
            }
            Result(("namespace", Strings(namespaces)), ("tableName", Strings(names)), ("isTemporary", Booleans(temporary)));
            return;
        }
        SqlCatalog catalog;
        string ns;
        if (parts.Length == 1)
        {
            if (session.HasCurrentCatalog) catalog = Use(session.CurrentCatalog!);
            else if (session.Catalogs.Count == 1) catalog = Use(session.Catalogs.Keys.First());
            else throw SqlStatementException.Invalid("Specify catalog and namespace, e.g. SHOW TABLES IN <catalog>.<namespace>");
            ns = parts[0];
        }
        else if (session.Catalogs.ContainsKey(parts[0]))
        {
            catalog = Use(parts[0]);
            ns = string.Join('.', parts[1..]);
        }
        else if (session.HasCurrentCatalog && await SafeNamespaceExistsAsync(Use(session.CurrentCatalog!), parts))
        {
            catalog = Use(session.CurrentCatalog!);
            ns = string.Join('.', parts);
        }
        else throw SqlStatementException.Invalid($"Unknown catalog {SqlStatementLexer.Repr(parts[0])}");
        var tables = (await ListTablesAsync(catalog, ns)).Order(StringComparer.Ordinal).ToList();
        Result(("namespace", Strings(tables.Select(_ => ns))), ("tableName", Strings(tables)),
            ("isTemporary", Booleans(tables.Select(_ => false))));
    }

    private async Task ShowTablePropertiesAsync(ShowTablePropertiesStatement show)
    {
        var (catalog, parts) = await ResolveCatalogAsync(show.Table);
        var properties = Properties(await DescribeAsync(catalog, parts));
        if (show.Key is { } key)
        {
            string value = properties.TryGetValue(key, out var found)
                ? found
                : $"Table {string.Join('.', show.Table)} does not have property: {key}";
            Result(("key", Strings([key])), ("value", Strings([value])));
            return;
        }
        var items = properties.OrderBy(p => p.Key, StringComparer.Ordinal).ToList();
        Result(("key", Strings(items.Select(p => p.Key))), ("value", Strings(items.Select(p => p.Value))));
    }

    private static Dictionary<string, string> Properties(JsonObject info) =>
        info["properties"] is JsonObject map
            ? map.ToDictionary(p => p.Key, p => PythonText(p.Value), StringComparer.Ordinal)
            : new(StringComparer.Ordinal);

    /// <summary>Render a JSON scalar the way Python's str() rendered the decoded value.</summary>
    private static string PythonText(JsonNode? node) => node is null ? "None" : node.GetValueKind() switch
    {
        JsonValueKind.String => node.GetValue<string>(),
        JsonValueKind.True => "True",
        JsonValueKind.False => "False",
        JsonValueKind.Null => "None",
        _ => node.ToJsonString(),
    };

    private async Task ShowPartitionsAsync(ShowPartitionsStatement show)
    {
        var (catalog, parts) = await ResolveCatalogAsync(show.Table);
        var request = Request("icebergMetadataTable", catalog, parts);
        request["metadataTable"] = "partitions";
        request["snapshotId"] = null;
        request["reference"] = null;
        var (schema, batches) = await RequestDispatch.InvokeArrowAsync(request, remoteCache, token);
        try
        {
            ResultBatches(schema, batches);
        }
        finally
        {
            foreach (var batch in batches) batch.Dispose();
        }
    }

    private async Task ShowCreateTableAsync(ShowCreateTableStatement show)
    {
        var (alias, parts) = await ResolveTableIdentifierAsync(show.Table);
        var info = await DescribeAsync(Use(alias), parts);
        var columns = new List<string>();
        foreach (var field in info["fields"]!.AsArray())
        {
            string nullability = field!["required"]?.GetValue<bool>() == true ? " NOT NULL" : "";
            string doc = field["doc"]?.GetValue<string>() ?? "";
            string comment = doc.Length > 0 ? $" COMMENT '{doc.Replace("'", "''")}'" : "";
            columns.Add($"  `{field["name"]!.GetValue<string>()}` {FormatIcebergType(field["type"])}{nullability}{comment}");
        }
        string statement = $"CREATE TABLE {alias}.{string.Join('.', parts)} (\n" + string.Join(",\n", columns) + "\n)\nUSING iceberg";
        if (info["partition_fields"] is JsonArray { Count: > 0 } partitionFields)
        {
            var terms = new List<string>();
            foreach (var field in partitionFields)
            {
                string transform = PythonText(field!["transform"]);
                string source = field["source_column"]?.GetValue<string>() is { Length: > 0 } column ? column : PythonText(field["name"]);
                if (transform == "identity") terms.Add(source);
                else if (transform is "year" or "month" or "day" or "hour") terms.Add($"{transform}s({source})");
                else if ((transform.StartsWith("bucket[", StringComparison.Ordinal) || transform.StartsWith("truncate[", StringComparison.Ordinal))
                    && transform.EndsWith(']'))
                {
                    var pieces = transform[..^1].Split('[', 2);
                    terms.Add($"{pieces[0]}({pieces[1]}, {source})");
                }
                else terms.Add(source);
            }
            statement += $"\nPARTITIONED BY ({string.Join(", ", terms)})";
        }
        var properties = Properties(info);
        properties.TryAdd("format-version", PythonText(info["format_version"]));
        statement += "\nTBLPROPERTIES (" + string.Join(", ",
            properties.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => $"'{p.Key}' = '{p.Value}'")) + ")";
        Result(("createtab_stmt", Strings([statement])));
    }

    /// <summary>Spark-style text for an Iceberg type from the native describe view.</summary>
    private static string FormatIcebergType(JsonNode? node)
    {
        if (node is JsonValue value && value.GetValueKind() == JsonValueKind.String) return value.GetValue<string>();
        if (node is JsonObject obj)
        {
            string? kind = obj["kind"]?.GetValue<string>() ?? obj["type"]?.GetValue<string>();
            switch (kind)
            {
                case "list":
                    return $"array<{FormatIcebergType(obj["element_type"] ?? obj["element"])}>";
                case "map":
                    return $"map<{FormatIcebergType(obj["key_type"] ?? obj["key"])},{FormatIcebergType(obj["value_type"] ?? obj["value"])}>";
                case "struct":
                    return "struct<" + string.Join(",", (obj["fields"] as JsonArray ?? []).Select(f =>
                        $"{f!["name"]!.GetValue<string>()}:{FormatIcebergType(f["type"])}")) + ">";
            }
        }
        return PythonText(node);
    }

    private async Task DescribeNamespaceAsync(DescribeNamespaceStatement describe)
    {
        var (alias, ns) = ResolveNamespaceTarget(describe.Namespace);
        if (!await NamespaceExistsAsync(Use(alias), ns))
            throw SqlStatementException.NotFound(
                $"Namespace {SqlStatementLexer.Repr(string.Join('.', ns))} does not exist in catalog {SqlStatementLexer.Repr(alias)}");
        var rows = new List<(string, string)> { ("Catalog Name", alias), ("Namespace Name", string.Join('.', ns)) };
        if (describe.Extended) rows.Add(("Properties", "{}"));
        Result(("info_name", Strings(rows.Select(r => r.Item1))), ("info_value", Strings(rows.Select(r => r.Item2))));
    }

    private async Task DescribeTableAsync(DescribeTableStatement describe)
    {
        var rows = new List<(string Name, string Type, string Comment)>();
        string fullName = string.Join('.', describe.Table);
        if (session.IsView(fullName))
        {
            var schema = await AnalyzeAsync(session.ExpandView(fullName), session.Sources);
            foreach (var field in schema.FieldsList) rows.Add((field.Name, SparkTypeName(field.DataType), ""));
        }
        else
        {
            var (alias, parts) = await ResolveTableIdentifierAsync(describe.Table);
            var info = await DescribeAsync(Use(alias), parts);
            foreach (var field in info["fields"]!.AsArray())
                rows.Add((PythonText(field!["name"]), FormatIcebergType(field["type"]), field["doc"]?.GetValue<string>() ?? ""));
            if (info["partition_fields"] is JsonArray { Count: > 0 } partitionFields)
            {
                rows.Add(("", "", ""));
                rows.Add(("# Partition Information", "", ""));
                rows.Add(("# col_name", "data_type", "comment"));
                foreach (var field in partitionFields)
                    rows.Add((PythonText(field!["name"]), PythonText(field["transform"]), ""));
            }
            if (describe.Extended)
            {
                rows.Add(("", "", ""));
                rows.Add(("# Detailed Table Information", "", ""));
                rows.Add(("Catalog", alias, ""));
                rows.Add(("Namespace", Namespace(parts), ""));
                rows.Add(("Table", parts[^1], ""));
                rows.Add(("Format", "iceberg", ""));
                rows.Add(("Format Version", PythonText(info["format_version"]), ""));
                rows.Add(("Table UUID", PythonText(info["uuid"]), ""));
                rows.Add(("Current Snapshot ID", PythonText(info["snapshot_id"]), ""));
                rows.Add(("Location", PythonText(info["location"]), ""));
                var properties = Properties(info);
                if (properties.Count > 0)
                    rows.Add(("Table Properties", "[" + string.Join(", ",
                        properties.OrderBy(p => p.Key, StringComparer.Ordinal).Select(p => $"{p.Key}={p.Value}")) + "]", ""));
            }
        }
        Result(("col_name", Strings(rows.Select(r => r.Name))), ("data_type", Strings(rows.Select(r => r.Type))),
            ("comment", Strings(rows.Select(r => r.Comment))));
    }

    /// <summary>The Spark simpleString of an Arrow type, as the Python facade's type mapping reports it.</summary>
    internal static string SparkTypeName(IArrowType type) => type switch
    {
        NullType => "void",
        BooleanType => "boolean",
        Int8Type => "tinyint",
        Int16Type => "smallint",
        Int32Type => "int",
        Int64Type => "bigint",
        FloatType => "float",
        DoubleType => "double",
        StringType or LargeStringType => "string",
        Decimal128Type d => $"decimal({d.Precision},{d.Scale})",
        BinaryType or LargeBinaryType or FixedSizeBinaryType => "binary",
        Date32Type or Date64Type => "date",
        TimestampType t => string.IsNullOrEmpty(t.Timezone) ? "timestamp_ntz" : "timestamp",
        MapType m => $"map<{SparkTypeName(m.KeyField.DataType)},{SparkTypeName(m.ValueField.DataType)}>",
        ListType l => $"array<{SparkTypeName(l.ValueDataType)}>",
        StructType s => "struct<" + string.Join(",", s.Fields.Select(f => $"{f.Name}:{SparkTypeName(f.DataType)}")) + ">",
        _ => type.Name.ToLowerInvariant(),
    };
}
