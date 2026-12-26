using Apache.Arrow;
using Apache.Arrow.Types;
using Grpc.Core;
using RePark.Iceberg;
using Spark.Connect;

namespace RePark.Connect;

internal sealed partial class ConnectPlan
{
    private static readonly HashSet<string> MetadataTableNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "snapshots", "history", "files", "data_files", "delete_files", "manifests", "all_manifests",
        "all_data_files", "all_delete_files", "all_entries", "entries", "partitions", "refs", "properties"
    };

    private static readonly Apache.Arrow.Schema SingleStringSchema = new([new Field("value", StringType.Default, false)], null);
    private static readonly Apache.Arrow.Schema SingleBoolSchema = new([new Field("value", BooleanType.Default, false)], null);

    private static readonly Apache.Arrow.Schema CatalogListSchema = new([
        new Field("name", StringType.Default, false),
        new Field("description", StringType.Default, true),
    ], null);

    private static readonly Apache.Arrow.Schema DatabaseListSchema = new([
        new Field("name", StringType.Default, false),
        new Field("catalog", StringType.Default, true),
        new Field("description", StringType.Default, true),
        new Field("locationUri", StringType.Default, false),
    ], null);

    private static readonly Apache.Arrow.Schema TableListSchema = new([
        new Field("name", StringType.Default, false),
        new Field("catalog", StringType.Default, true),
        new Field("namespace", new ListType(new Field("element", StringType.Default, true)), true),
        new Field("description", StringType.Default, true),
        new Field("tableType", StringType.Default, false),
        new Field("isTemporary", BooleanType.Default, false),
    ], null);

    private static readonly Apache.Arrow.Schema ColumnListSchema = new([
        new Field("name", StringType.Default, false),
        new Field("description", StringType.Default, true),
        new Field("dataType", StringType.Default, false),
        new Field("nullable", BooleanType.Default, false),
        new Field("isPartition", BooleanType.Default, false),
        new Field("isBucket", BooleanType.Default, false),
        new Field("isCluster", BooleanType.Default, false),
    ], null);

    private Query BindCatalog(Catalog catalog) => catalog.CatTypeCase switch
    {
        Catalog.CatTypeOneofCase.DropTempView => BindDropTempView(catalog.DropTempView.ViewName),
        Catalog.CatTypeOneofCase.CurrentCatalog => SingleRowString("catalog", "spark_catalog"),
        Catalog.CatTypeOneofCase.CurrentDatabase => SingleRowString("namespace", "default"),
        Catalog.CatTypeOneofCase.ListCatalogs => BindListCatalogs(),
        Catalog.CatTypeOneofCase.ListDatabases => BindListDatabases(catalog.ListDatabases),
        Catalog.CatTypeOneofCase.DatabaseExists => SingleRowBool(DatabaseExistsCore(catalog.DatabaseExists.DbName)),
        Catalog.CatTypeOneofCase.ListTables => BindListTables(catalog.ListTables),
        Catalog.CatTypeOneofCase.TableExists => SingleRowBool(TableExistsCore(catalog.TableExists.TableName,
            catalog.TableExists.HasDbName ? catalog.TableExists.DbName : null)),
        Catalog.CatTypeOneofCase.ListColumns => BindListColumns(catalog.ListColumns),
        _ => throw Unsupported($"catalog.{catalog.CatTypeCase}")
    };

    private static Query SingleRowString(string fieldName, string value)
    {
        var schema = new Apache.Arrow.Schema([new Field(fieldName, StringType.Default, false)], null);
        return new(new Relation(schema, _ => Yield(schema, value)), schema);

        static IEnumerable<RecordBatch> Yield(Apache.Arrow.Schema s, string v)
        {
            yield return new RecordBatch(s, [new StringArray.Builder().Append(v).Build()], 1);
        }
    }

    private static Query SingleRowBool(bool value)
    {
        return new(new Relation(SingleBoolSchema, _ => Yield(value)), SingleBoolSchema);

        static IEnumerable<RecordBatch> Yield(bool v)
        {
            yield return new RecordBatch(SingleBoolSchema, [new BooleanArray.Builder().Append(v).Build()], 1);
        }
    }

    private Query BindListCatalogs()
    {
        var names = new List<string> { "spark_catalog" };
        names.AddRange(icebergCatalogs.Keys.OrderBy(k => k, StringComparer.Ordinal));
        names.AddRange(remoteIcebergCatalogs.Keys.OrderBy(k => k, StringComparer.Ordinal));
        return new(new Relation(CatalogListSchema, _ => Yield(names)), CatalogListSchema);

        static IEnumerable<RecordBatch> Yield(List<string> items)
        {
            var n = new StringArray.Builder();
            var d = new StringArray.Builder();
            foreach (var item in items) { n.Append(item); d.AppendNull(); }
            yield return new RecordBatch(CatalogListSchema, [n.Build(), d.Build()], items.Count);
        }
    }

    private Query BindListDatabases(ListDatabases request)
    {
        var rows = new List<(string Name, string Catalog, string Location)> { ("default", "spark_catalog", "") };
        foreach (var (alias, root) in icebergCatalogs.OrderBy(kv => kv.Key, StringComparer.Ordinal))
        {
            var cat = new IcebergLocalCatalog(root);
            foreach (var ns in cat.ListNamespaces())
                rows.Add((string.Join('.', ns), alias, Path.Combine(cat.Root, "warehouse", Path.Combine(ns))));
        }
        if (request.HasPattern && !string.IsNullOrEmpty(request.Pattern))
            rows = rows.Where(r => MatchesCatalogPattern(r.Name, request.Pattern)).ToList();

        return new(new Relation(DatabaseListSchema, _ => Yield(rows)), DatabaseListSchema);

        static IEnumerable<RecordBatch> Yield(List<(string Name, string Catalog, string Location)> items)
        {
            var n = new StringArray.Builder();
            var c = new StringArray.Builder();
            var d = new StringArray.Builder();
            var l = new StringArray.Builder();
            foreach (var item in items)
            {
                n.Append(item.Name);
                c.Append(item.Catalog);
                d.AppendNull();
                l.Append(item.Location);
            }
            yield return new RecordBatch(DatabaseListSchema, [n.Build(), c.Build(), d.Build(), l.Build()], items.Count);
        }
    }

    private bool DatabaseExistsCore(string dbName)
    {
        if (string.IsNullOrWhiteSpace(dbName)) return false;
        if (dbName.Equals("default", StringComparison.Ordinal)) return true;
        var parts = SplitIdentifier(dbName);
        if (parts.Length >= 2 && icebergCatalogs.TryGetValue(parts[0], out var root))
        {
            var cat = new IcebergLocalCatalog(root);
            return cat.ListNamespaces().Any(ns => ns.SequenceEqual(parts[1..], StringComparer.Ordinal));
        }
        return false;
    }

    private Query BindListTables(ListTables request)
    {
        var rows = new List<(string Name, string? Catalog, string[]? Namespace, string TableType, bool IsTemp)>();
        string? dbFilter = request.HasDbName && !string.IsNullOrEmpty(request.DbName) ? request.DbName : null;

        if (dbFilter is null || dbFilter.Equals("default", StringComparison.Ordinal))
        {
            foreach (var t in tables.Keys.OrderBy(k => k, StringComparer.Ordinal))
                rows.Add((t, "spark_catalog", ["default"], "EXTERNAL", false));
            foreach (var v in views.Keys.OrderBy(k => k, StringComparer.Ordinal))
                rows.Add((v, null, null, "TEMPORARY", true));
        }
        if (dbFilter is not null && !dbFilter.Equals("default", StringComparison.Ordinal))
        {
            var parts = SplitIdentifier(dbFilter);
            if (parts.Length >= 2 && icebergCatalogs.TryGetValue(parts[0], out var root))
            {
                var cat = new IcebergLocalCatalog(root);
                var ns = parts[1..];
                foreach (var tbl in cat.ListTables(string.Join('.', ns)))
                    rows.Add((tbl, parts[0], ns, "MANAGED", false));
            }
        }
        if (request.HasPattern && !string.IsNullOrEmpty(request.Pattern))
            rows = rows.Where(r => MatchesCatalogPattern(r.Name, request.Pattern)).ToList();

        return new(new Relation(TableListSchema, _ => Yield(rows)), TableListSchema);

        static IEnumerable<RecordBatch> Yield(List<(string Name, string? Catalog, string[]? Namespace, string TableType, bool IsTemp)> items)
        {
            var name = new StringArray.Builder();
            var cat = new StringArray.Builder();
            var nsValues = new List<object?>();
            var desc = new StringArray.Builder();
            var kind = new StringArray.Builder();
            var temp = new BooleanArray.Builder();
            foreach (var item in items)
            {
                name.Append(item.Name);
                if (item.Catalog is null) cat.AppendNull(); else cat.Append(item.Catalog);
                nsValues.Add(item.Namespace?.Cast<object?>().ToArray());
                desc.AppendNull();
                kind.Append(item.TableType);
                temp.Append(item.IsTemp);
            }
            var nsArr = ArrowValues.Build(TableListSchema.GetFieldByIndex(2).DataType, nsValues);
            yield return new RecordBatch(TableListSchema,
                [name.Build(), cat.Build(), nsArr, desc.Build(), kind.Build(), temp.Build()], items.Count);
        }
    }

    private bool TableExistsCore(string tableName, string? dbName)
    {
        if (string.IsNullOrWhiteSpace(tableName)) return false;
        string full = string.IsNullOrWhiteSpace(dbName) ? tableName : $"{dbName}.{tableName}";
        try
        {
            var parts = SplitIdentifier(full);
            if (parts.Length == 1) return views.ContainsKey(parts[0]) || tables.ContainsKey(parts[0]);
            if (parts.Length == 2 && parts[0].Equals("default", StringComparison.Ordinal))
                return views.ContainsKey(parts[1]) || tables.ContainsKey(parts[1]);
            if (parts.Length >= 3 && icebergCatalogs.TryGetValue(parts[0], out var root))
            {
                var cat = new IcebergLocalCatalog(root);
                return cat.TableExists(parts[1..]);
            }
            if (parts.Length >= 3 && remoteIcebergCatalogs.TryGetValue(parts[0], out var remoteEl))
            {
                var settings = IcebergRemoteReadFactory.Parse(remoteEl);
                using var ctx = IcebergRemoteReadFactory.Open(settings, options.RemoteCache);
                _ = ctx.LoadTableAsync(parts[1..], token).AsTask().GetAwaiter().GetResult();
                return true;
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return false;
        }
        return false;
    }

    private Query BindListColumns(ListColumns request)
    {
        string full = request.HasDbName && !string.IsNullOrEmpty(request.DbName)
            ? $"{request.DbName}.{request.TableName}" : request.TableName;
        var parts = SplitIdentifier(full);
        if (parts.Length == 2 && parts[0].Equals("default", StringComparison.Ordinal))
            parts = [parts[1]];
        var resolved = ResolveTable(parts, snapshotId: null, reference: null, asOfTimestampMs: null, metadataTable: null);
        var rel = BindNative(resolved);
        var fields = rel.Schema.FieldsList;
        return new(new Relation(ColumnListSchema, _ => Yield(fields)), ColumnListSchema);

        static IEnumerable<RecordBatch> Yield(IReadOnlyList<Field> items)
        {
            var n = new StringArray.Builder();
            var d = new StringArray.Builder();
            var dt = new StringArray.Builder();
            var nu = new BooleanArray.Builder();
            var part = new BooleanArray.Builder();
            var bkt = new BooleanArray.Builder();
            var clus = new BooleanArray.Builder();
            foreach (var f in items)
            {
                n.Append(f.Name);
                d.AppendNull();
                dt.Append(SimpleTypeName(f.DataType));
                nu.Append(f.IsNullable);
                part.Append(false);
                bkt.Append(false);
                clus.Append(false);
            }
            yield return new RecordBatch(ColumnListSchema,
                [n.Build(), d.Build(), dt.Build(), nu.Build(), part.Build(), bkt.Build(), clus.Build()], items.Count);
        }
    }

    private static string SimpleTypeName(IArrowType type) => type switch
    {
        Int8Type => "tinyint",
        Int16Type => "smallint",
        Int32Type => "int",
        Int64Type => "bigint",
        FloatType => "float",
        DoubleType => "double",
        BooleanType => "boolean",
        StringType => "string",
        Decimal128Type d => $"decimal({d.Precision},{d.Scale})",
        BinaryType or FixedSizeBinaryType => "binary",
        Date32Type => "date",
        TimestampType t => t.IsTimeZoneAware ? "timestamp" : "timestamp_ntz",
        Time64Type => "time",
        ListType l => $"array<{SimpleTypeName(l.ValueDataType)}>",
        MapType m => $"map<{SimpleTypeName(m.KeyField.DataType)},{SimpleTypeName(m.ValueField.DataType)}>",
        StructType s => "struct<" + string.Join(",", s.Fields.Select(f => $"{f.Name}:{SimpleTypeName(f.DataType)}")) + ">",
        _ => type.Name
    };

    private static bool MatchesCatalogPattern(string name, string pattern)
    {
        if (pattern is "*" or "") return true;
        foreach (var part in pattern.Split('|'))
        {
            string regex = "^" + System.Text.RegularExpressions.Regex.Escape(part.Trim()).Replace("\\*", ".*") + "$";
            if (System.Text.RegularExpressions.Regex.IsMatch(name, regex, System.Text.RegularExpressions.RegexOptions.IgnoreCase))
                return true;
        }
        return false;
    }
}
