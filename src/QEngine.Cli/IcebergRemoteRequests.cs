using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;

namespace QEngine.Cli;

internal static class IcebergRemoteRequests
{
    internal static IcebergRemoteReadContext Open(JsonObject request, out string[] identifier)
    {
        var config = request["remote"]?.Deserialize<JsonElement>() ?? throw new ArgumentException("Missing remote Iceberg settings.");
        identifier = request["identifier"]?.Deserialize<string[]>() ?? [];
        return IcebergRemoteReadFactory.Open(IcebergRemoteReadFactory.Parse(config));
    }

    internal static async Task<string> ReadAsync(JsonObject request, CancellationToken token)
    {
        using var context = Open(request, out var identifier);
        string? view = request["view"]?.GetValue<string>();
        if (view == "tables")
        {
            if (context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest)
            {
                using var glue = context.OpenGlueCatalog();
                string db = string.Join('.', identifier);
                var glueTables = new List<string>();
                await foreach (var t in glue.ListTablesAsync(db, cancellationToken: token))
                {
                    if (glueTables.Count >= 10_000) throw new InvalidDataException("Remote table listing exceeds its response admission limit.");
                    glueTables.Add(t.Name);
                }
                return JsonSerializer.Serialize(glueTables);
            }
            using var catalog = await context.ConnectCatalogAsync(token);
            var names = new List<string>();
            long bytes = 0;
            await foreach (var table in catalog.ListTablesAsync(identifier, cancellationToken: token))
            {
                bytes += 128L + table.Name.Length * 2L;
                if (names.Count >= 10_000 || bytes > 16L << 20) throw new InvalidDataException("Remote table listing exceeds its response admission limit.");
                names.Add(table.Name);
            }
            return JsonSerializer.Serialize(names);
        }
        if (view == "namespaces")
        {
            if (context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest)
            {
                using var glue = context.OpenGlueCatalog();
                var dbs = new List<string[]>();
                await foreach (var d in glue.ListDatabasesAsync(cancellationToken: token))
                {
                    if (dbs.Count >= 10_000) throw new InvalidDataException("Remote namespace listing exceeds its response admission limit.");
                    dbs.Add([d.Name]);
                }
                return JsonSerializer.Serialize(dbs);
            }
            using var catalog = await context.ConnectCatalogAsync(token);
            var namespaces = new List<string[]>();
            await foreach (var ns in catalog.ListNamespacesAsync(identifier.Length > 0 ? identifier : null, cancellationToken: token))
            {
                if (namespaces.Count >= 10_000) throw new InvalidDataException("Remote namespace listing exceeds its response admission limit.");
                namespaces.Add(ns.ToArray());
            }
            return JsonSerializer.Serialize(namespaces);
        }
        IcebergTable tableMetadata;
        try { tableMetadata = await context.LoadTableAsync(identifier, token); }
        catch (KeyNotFoundException) when (view == "exists") { return "false"; }
        if (view == "exists") return "true";
        if (view == "proof")
            return await IcebergSnapshotProof.ReadAsync(tableMetadata, request["snapshotId"]!.GetValue<long>(), token);
        if (request["action"]?.GetValue<string>() == "icebergInspect" && view != "plan")
            return IcebergInspectionResponse.Render(tableMetadata.Metadata, request);
        var pin = IcebergScanPin.Create(tableMetadata, request["snapshotId"]?.GetValue<long>(), request["reference"]?.GetValue<string>(),
            request["asOfTimestampMs"]?.GetValue<long>(), request["referenceType"]?.GetValue<string>());
        if (request["appendRange"] is not null) throw new NotSupportedException("Remote incremental append requests are not qualified by this read profile.");
        if (view == "plan")
        {
            var estimate = await NativeIcebergScan.EstimateAsync(tableMetadata, pin, request["columns"]?.Deserialize<string[]>(),
                request["predicate"]?.Deserialize<JsonElement>(), request["options"]?["maxMemoryBytes"]?.GetValue<long>() ?? 64L << 20, token);
            return JsonSerializer.Serialize(estimate, JsonSerializerOptions.Web);
        }
        return JsonSerializer.Serialize(pin, JsonSerializerOptions.Web);
    }

    internal static async Task<string> RefAsync(JsonObject request, Guid operationId, CancellationToken token)
    {
        using var context = Open(request, out var identifier);
        var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing writeNamespaces grants.");
        IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grants);
        string op = request["refAction"]?.GetValue<string>() ?? throw new ArgumentException("Missing refAction.");
        string? expectedUuid = request["expectedTableUuid"]?.GetValue<string>();
        if (expectedUuid is not null && !Guid.TryParseExact(expectedUuid, "D", out _))
            throw new ArgumentException("Invalid expectedTableUuid.");
        IcebergRefOptions? refOptions = request["refOptions"]?.Deserialize<IcebergRefOptions>(JsonSerializerOptions.Web);

        string ReqString(string key) => request[key]?.GetValue<string>() ?? throw new ArgumentException($"Missing required field '{key}'.");
        long ReqLong(string key) => request[key]?.GetValue<long>() ?? throw new ArgumentException($"Missing required field '{key}'.");

        (IcebergTableMetadata Updated, string AffectedRef, bool IsRemove) ApplyRef(IcebergTableMetadata current) => op switch
        {
            "createBranch" => (IcebergRefOperations.CreateBranch(current, ReqString("name"), ReqLong("snapshotId"), refOptions), ReqString("name"), false),
            "replaceBranch" => (IcebergRefOperations.ReplaceBranch(current, ReqString("name"), ReqLong("snapshotId"), refOptions), ReqString("name"), false),
            "dropBranch" => (IcebergRefOperations.DropBranch(current, ReqString("name"), request["ifExists"]?.GetValue<bool>() ?? false), ReqString("name"), true),
            "createTag" => (IcebergRefOperations.CreateTag(current, ReqString("name"), ReqLong("snapshotId"), request["maxRefAgeMs"]?.GetValue<long>()), ReqString("name"), false),
            "replaceTag" => (IcebergRefOperations.ReplaceTag(current, ReqString("name"), ReqLong("snapshotId"), request["maxRefAgeMs"]?.GetValue<long>()), ReqString("name"), false),
            "dropTag" => (IcebergRefOperations.DropTag(current, ReqString("name"), request["ifExists"]?.GetValue<bool>() ?? false), ReqString("name"), true),
            "fastForward" => (IcebergRefOperations.FastForward(current, ReqString("fromBranch"), ReqString("toBranch")), ReqString("fromBranch"), false),
            "rollbackToSnapshot" => (IcebergRefOperations.RollbackToSnapshot(current, ReqLong("snapshotId"),
                request["branch"]?.GetValue<string>() ?? "main", request["requireAncestor"]?.GetValue<bool>() ?? true),
                request["branch"]?.GetValue<string>() ?? "main", false),
            "rollbackToTimestamp" => (IcebergRefOperations.RollbackToTimestamp(current, ReqLong("timestampMs"),
                request["branch"]?.GetValue<string>() ?? "main"),
                request["branch"]?.GetValue<string>() ?? "main", false),
            "cherryPick" => (IcebergRefOperations.CherryPick(current, ReqLong("snapshotId")), "main", false),
            _ => throw new ArgumentException($"Unknown Iceberg refAction '{op}'.")
        };

        long? AffectedSnapshot(IcebergTableMetadata meta, string refName, bool isRemove) => isRemove
            ? meta.CurrentSnapshotId
            : meta.References.TryGetValue(refName, out var r) ? r.SnapshotId : meta.CurrentSnapshotId;

        if (context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest)
        {
            using var glue = context.OpenGlueCatalog();
            var priorRecord = await glue.LoadTableRecordAsync(identifier, token);
            var priorMeta = priorRecord.Table.Metadata;
            if (expectedUuid is not null && !string.Equals(priorMeta.TableUuid, expectedUuid, StringComparison.OrdinalIgnoreCase))
                throw new IcebergConflictException("Glue table UUID does not match expectedTableUuid.");
            var (updated, affectedRef, isRemove) = ApplyRef(priorMeta);
            if (ReferenceEquals(updated, priorMeta))
            {
                return JsonSerializer.Serialize(new IcebergWriteReceipt(priorMeta.TableUuid,
                    AffectedSnapshot(priorMeta, affectedRef, isRemove), operationId, 0, false, Unchanged: true, Kind: "ref"),
                    JsonSerializerOptions.Web);
            }
            string baseLoc = priorMeta.Location.TrimEnd('/');
            IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);
            string remoteMetaLoc = $"{baseLoc}/metadata/{Guid.NewGuid():N}.metadata.json";
            var committed = await glue.CommitMetadataAsync(identifier, priorRecord, updated, remoteMetaLoc,
                writerStorage: context.WriteStorage, cancellationToken: token);
            var committedMeta = committed.Table.Metadata;
            return JsonSerializer.Serialize(new IcebergWriteReceipt(committedMeta.TableUuid,
                AffectedSnapshot(committedMeta, affectedRef, isRemove), operationId, 0, false, Kind: "ref"),
                JsonSerializerOptions.Web);
        }

        using var rest = await context.ConnectCatalogAsync(token);
        var loaded = await context.LoadTableAsync(identifier, token);
        var currentMeta = loaded.Metadata;
        if (expectedUuid is not null && !string.Equals(currentMeta.TableUuid, expectedUuid, StringComparison.OrdinalIgnoreCase))
            throw new IcebergConflictException("Remote table UUID does not match expectedTableUuid.");
        var (nextMeta, targetRef, removeRef) = ApplyRef(currentMeta);
        if (ReferenceEquals(nextMeta, currentMeta))
        {
            return JsonSerializer.Serialize(new IcebergWriteReceipt(currentMeta.TableUuid,
                AffectedSnapshot(currentMeta, targetRef, removeRef), operationId, 0, false, Unchanged: true, Kind: "ref"),
                JsonSerializerOptions.Web);
        }
        long? expectedRefSnap = targetRef == "main"
            ? currentMeta.CurrentSnapshotId
            : currentMeta.References.TryGetValue(targetRef, out var prevRef) ? prevRef.SnapshotId : null;
        var requirements = new JsonArray(
            new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = currentMeta.TableUuid },
            new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = targetRef, ["snapshot-id"] = expectedRefSnap });
        var updates = new JsonArray();
        if (removeRef)
        {
            updates.Add(IcebergRefOperations.BuildRemoveRefUpdate(targetRef));
        }
        else
        {
            var newRef = nextMeta.References[targetRef];
            var opts = new IcebergRefOptions(newRef.MinSnapshotsToKeep, newRef.MaxSnapshotAgeMs, newRef.MaxRefAgeMs);
            updates.Add(IcebergRefOperations.BuildSetRefUpdate(targetRef, newRef.Type, newRef.SnapshotId, opts));
        }
        var committedRest = await rest.CommitUpdatesAsync(identifier, requirements, updates, token);
        return JsonSerializer.Serialize(new IcebergWriteReceipt(committedRest.TableUuid,
            AffectedSnapshot(committedRest, targetRef, removeRef), operationId, 0, false, Kind: "ref"),
            JsonSerializerOptions.Web);
    }

    internal static async Task<string> CatalogCommandAsync(JsonObject request, CancellationToken token)
    {
        using var context = Open(request, out var identifier);
        string op = request["catalogAction"]?.GetValue<string>() ?? throw new ArgumentException("Missing catalogAction.");
        AuthorizeRemoteCatalogAction(op, identifier, request);
        var props = request["properties"]?.Deserialize<Dictionary<string, string>>();

        if (op.StartsWith("s3Tables", StringComparison.Ordinal))
            return await S3TablesControlPlaneAsync(context, op, request, token);

        if (context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest)
            return await GlueCommandAsync(context, op, identifier, request, props, token);

        using var rest = await context.ConnectCatalogAsync(token);
        switch (op)
        {
            case "listNamespaces":
            {
                var result = new List<string[]>();
                await foreach (var ns in rest.ListNamespacesAsync(identifier.Length > 0 ? identifier : null, cancellationToken: token))
                    result.Add(ns.ToArray());
                return JsonSerializer.Serialize(result, JsonSerializerOptions.Web);
            }
            case "createNamespace":
            {
                Dictionary<string, string>? nsProps = props is null ? null : new Dictionary<string, string>(props, StringComparer.Ordinal);
                if (request["location"]?.GetValue<string>() is { } nsLocation)
                {
                    if (context.Settings.Storage is IcebergRemoteS3Storage s3)
                        IcebergRemoteReadFactory.RequireAllowedS3Location(nsLocation, s3);
                    nsProps ??= new Dictionary<string, string>(StringComparer.Ordinal);
                    nsProps["location"] = nsLocation;
                }
                var created = await rest.CreateNamespaceAsync(identifier, nsProps, token);
                return JsonSerializer.Serialize(created, JsonSerializerOptions.Web);
            }
            case "dropNamespace":
                await rest.DropNamespaceAsync(identifier, token);
                return "{}";
            case "namespaceExists":
                return JsonSerializer.Serialize(await rest.NamespaceExistsAsync(identifier, token));
            case "tableExists":
                return JsonSerializer.Serialize(await rest.TableExistsAsync(identifier, token));
            case "dropTable":
                await rest.DropTableAsync(identifier, request["purge"]?.GetValue<bool>() ?? false, token);
                return "{}";
            case "renameTable":
            {
                var dest = request["destination"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing destination identifier.");
                await rest.RenameTableAsync(identifier, dest, token);
                return "{}";
            }
            case "createTable":
            {
                var schemaNode = request["schema"]?.AsObject() ?? throw new ArgumentException("Missing schema object.");
                string? location = request["location"]?.GetValue<string>();
                if (location is not null)
                    IcebergRemoteReadFactory.RequireAllowedS3Location(location, context.Settings.Storage as IcebergRemoteS3Storage);
                var tableProps = props is null
                    ? new Dictionary<string, string>(StringComparer.Ordinal)
                    : new Dictionary<string, string>(props, StringComparer.Ordinal);
                int fmtVer;
                int? requestedFmtVer = request["formatVersion"]?.GetValue<int>();
                if (requestedFmtVer.HasValue)
                {
                    fmtVer = requestedFmtVer.Value;
                    if (fmtVer is not (2 or 3))
                        throw new ArgumentOutOfRangeException("formatVersion", "Iceberg formatVersion must be 2 or 3.");
                    string verText = fmtVer.ToString(System.Globalization.CultureInfo.InvariantCulture);
                    if (tableProps.TryGetValue("format-version", out string? existingVer) && existingVer != verText)
                        throw new ArgumentException("Conflicting format-version property and formatVersion parameter.");
                    tableProps["format-version"] = verText;
                }
                else if (tableProps.TryGetValue("format-version", out string? propVer))
                {
                    if (!int.TryParse(propVer, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out fmtVer) ||
                        fmtVer is not (2 or 3))
                        throw new ArgumentException("Iceberg format-version property must be 2 or 3.");
                }
                else
                {
                    fmtVer = 2;
                    tableProps["format-version"] = "2";
                }
                var wrapper = new JsonObject
                {
                    ["format-version"] = fmtVer,
                    ["table-uuid"] = "00000000-0000-4000-8000-000000000001",
                    ["location"] = "s3://placeholder/table",
                    ["last-sequence-number"] = 0,
                    ["last-updated-ms"] = 0,
                    ["last-column-id"] = 2147483447,
                    ["current-schema-id"] = schemaNode["schema-id"]?.GetValue<int>() ?? 0,
                    ["schemas"] = new JsonArray(schemaNode.DeepClone()),
                    ["default-spec-id"] = 0,
                    ["last-partition-id"] = 999,
                    ["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = new JsonArray() }),
                    ["default-sort-order-id"] = 0,
                    ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() })
                };
                if (fmtVer >= 3) wrapper["next-row-id"] = 0L;
                var parsedSchema = IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(wrapper)).CurrentSchema;
                var (createdMeta, createdMetaLoc) = await context.CreateRemoteTableAsync(rest, identifier, parsedSchema,
                    location: location, properties: tableProps,
                    stageCreate: request["stageCreate"]?.GetValue<bool>() ?? false, token);
                return JsonSerializer.Serialize(new
                {
                    tableUuid = createdMeta.TableUuid,
                    metadataLocation = createdMetaLoc,
                    formatVersion = createdMeta.FormatVersion
                }, JsonSerializerOptions.Web);
            }
            case "upgradeFormatVersion":
            {
                if (request["targetFormatVersion"]?.GetValue<int>() is { } targetFmt && targetFmt != 3)
                    throw new NotSupportedException("Only upgrades to Iceberg format version 3 are supported.");
                string? expectedUuid = request["expectedTableUuid"]?.GetValue<string>();
                if (expectedUuid is not null && !Guid.TryParseExact(expectedUuid, "D", out _))
                    throw new ArgumentException("Invalid expectedTableUuid.");
                var table = await context.LoadTableAsync(identifier, token);
                if (expectedUuid is not null &&
                    !string.Equals(table.Metadata.TableUuid, expectedUuid, StringComparison.OrdinalIgnoreCase))
                    throw new IcebergConflictException("Remote table UUID does not match expectedTableUuid.");
                var (reqs, updates) = IcebergFormatUpgrade.BuildRestUpgradeToV3(table.Metadata);
                var updated = await rest.CommitUpdatesAsync(identifier, reqs, updates, token);
                return JsonSerializer.Serialize(new
                {
                    tableUuid = updated.TableUuid,
                    formatVersion = updated.FormatVersion
                }, JsonSerializerOptions.Web);
            }
            default:
                throw new ArgumentException($"Unknown remote catalogAction '{op}'.");
        }
    }

    private static void AuthorizeRemoteCatalogAction(string op, string[] identifier, JsonObject request)
    {
        bool mutating = op is "createNamespace" or "dropNamespace" or "createTable" or "dropTable" or "renameTable"
            or "upgradeFormatVersion" or "s3TablesCreateBucket" or "s3TablesDeleteBucket"
            or "s3TablesCreateNamespace" or "s3TablesDeleteNamespace" or "s3TablesDeleteTable";
        if (!mutating) return;
        if (!string.Equals(Environment.GetEnvironmentVariable("QENGINE_ICEBERG_REMOTE_CATALOG_WRITE"), "1", StringComparison.Ordinal))
            throw new UnauthorizedAccessException("Remote Iceberg catalog mutations require QENGINE_ICEBERG_REMOTE_CATALOG_WRITE=1.");
        string[]? grants = request["writeNamespaces"]?.Deserialize<string[]>();
        if (grants is null || grants.Length == 0)
            throw new UnauthorizedAccessException("Remote Iceberg catalog mutations require explicit writeNamespaces grants.");
        var allowed = new HashSet<string>(grants, StringComparer.Ordinal);
        switch (op)
        {
            case "createNamespace":
            case "dropNamespace":
                if (identifier.Length == 0) throw new ArgumentException("Missing namespace identifier.");
                RequireNamespaceGrant(allowed, string.Join('.', identifier));
                break;
            case "createTable":
            case "dropTable":
            case "upgradeFormatVersion":
                if (identifier.Length < 2) throw new ArgumentException("Missing table identifier.");
                RequireNamespaceGrant(allowed, string.Join('.', identifier.SkipLast(1)));
                break;
            case "renameTable":
            {
                if (identifier.Length < 2) throw new ArgumentException("Missing source table identifier.");
                var dest = request["destination"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing destination identifier.");
                if (dest.Length < 2) throw new ArgumentException("Missing destination table identifier.");
                RequireNamespaceGrant(allowed, string.Join('.', identifier.SkipLast(1)));
                RequireNamespaceGrant(allowed, string.Join('.', dest.SkipLast(1)));
                break;
            }
            case "s3TablesCreateNamespace":
            {
                var nsParts = request["namespace"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing namespace.");
                if (nsParts.Length == 0) throw new ArgumentException("Missing namespace.");
                RequireNamespaceGrant(allowed, string.Join('.', nsParts));
                break;
            }
            case "s3TablesDeleteNamespace":
            case "s3TablesDeleteTable":
            {
                string nsName = request["namespaceName"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespaceName.");
                if (string.IsNullOrWhiteSpace(nsName)) throw new ArgumentException("Missing namespaceName.");
                RequireNamespaceGrant(allowed, nsName);
                break;
            }
            case "s3TablesCreateBucket":
            case "s3TablesDeleteBucket":
                break;
        }
    }

    private static void RequireNamespaceGrant(HashSet<string> allowed, string targetNamespace)
    {
        if (string.IsNullOrWhiteSpace(targetNamespace) || !allowed.Contains(targetNamespace))
            throw new UnauthorizedAccessException($"Remote Iceberg namespace '{targetNamespace}' is not authorized in writeNamespaces.");
    }

    private static async Task<string> GlueCommandAsync(IcebergRemoteReadContext context, string op,
        string[] identifier, JsonObject request, Dictionary<string, string>? props, CancellationToken token)
    {
        using var glue = context.OpenGlueCatalog();
        switch (op)
        {
            case "listNamespaces":
            {
                var dbs = new List<string[]>();
                await foreach (var d in glue.ListDatabasesAsync(cancellationToken: token))
                    dbs.Add([d.Name]);
                return JsonSerializer.Serialize(dbs, JsonSerializerOptions.Web);
            }
            case "createNamespace":
            {
                string? location = request["location"]?.GetValue<string>();
                if (location is not null)
                    IcebergRemoteReadFactory.RequireAllowedS3Location(location, context.Settings.Storage as IcebergRemoteS3Storage);
                await glue.CreateDatabaseAsync(
                    string.Join('.', identifier),
                    locationUri: location,
                    description: request["description"]?.GetValue<string>(),
                    parameters: props,
                    cancellationToken: token);
                return "{}";
            }
            case "dropNamespace":
                await glue.DeleteDatabaseAsync(string.Join('.', identifier), token);
                return "{}";
            case "namespaceExists":
                return JsonSerializer.Serialize(await glue.DatabaseExistsAsync(string.Join('.', identifier), token));
            case "tableExists":
                return JsonSerializer.Serialize(await glue.TableExistsAsync(identifier, token));
            case "dropTable":
                await glue.DeleteTableAsync(identifier, token);
                return "{}";
            default:
                throw new ArgumentException($"Unsupported Glue RPC catalogAction '{op}'.");
        }
    }

    private static async Task<string> S3TablesControlPlaneAsync(IcebergRemoteReadContext context, string op,
        JsonObject request, CancellationToken token)
    {
        Uri? controlEndpoint = request["controlEndpoint"]?.GetValue<string>() is { } ep ? new Uri(ep) : null;
        string? bucketArn = request["tableBucketArn"]?.GetValue<string>();
        using var cp = context.OpenS3TablesControlPlane(bucketArn, controlEndpoint);
        switch (op)
        {
            case "s3TablesListBuckets":
            {
                var buckets = new List<S3TableBucketSummary>();
                await foreach (var b in cp.ListTableBucketsAsync(request["prefix"]?.GetValue<string>(), cancellationToken: token))
                    buckets.Add(b);
                return JsonSerializer.Serialize(buckets, JsonSerializerOptions.Web);
            }
            case "s3TablesGetBucket":
                return JsonSerializer.Serialize(await cp.GetTableBucketAsync(bucketArn, token), JsonSerializerOptions.Web);
            case "s3TablesCreateBucket":
                return JsonSerializer.Serialize(new { arn = await cp.CreateTableBucketAsync(
                    request["name"]?.GetValue<string>() ?? throw new ArgumentException("Missing bucket name."), token) }, JsonSerializerOptions.Web);
            case "s3TablesDeleteBucket":
                await cp.DeleteTableBucketAsync(bucketArn, token);
                return "{}";
            case "s3TablesListNamespaces":
            {
                var nsList = new List<S3TablesNamespaceSummary>();
                await foreach (var ns in cp.ListNamespacesAsync(request["prefix"]?.GetValue<string>(), cancellationToken: token))
                    nsList.Add(ns);
                return JsonSerializer.Serialize(nsList, JsonSerializerOptions.Web);
            }
            case "s3TablesCreateNamespace":
                return JsonSerializer.Serialize(await cp.CreateNamespaceAsync(
                    request["namespace"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing namespace."), token), JsonSerializerOptions.Web);
            case "s3TablesDeleteNamespace":
                await cp.DeleteNamespaceAsync(
                    request["namespaceName"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespaceName."), token);
                return "{}";
            case "s3TablesListTables":
            {
                var tables = new List<S3TablesTableSummary>();
                await foreach (var t in cp.ListTablesAsync(request["namespaceName"]?.GetValue<string>(), request["prefix"]?.GetValue<string>(), cancellationToken: token))
                    tables.Add(t);
                return JsonSerializer.Serialize(tables, JsonSerializerOptions.Web);
            }
            case "s3TablesDeleteTable":
                await cp.DeleteTableAsync(
                    request["namespaceName"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespaceName."),
                    request["name"]?.GetValue<string>() ?? throw new ArgumentException("Missing table name."),
                    request["versionToken"]?.GetValue<string>(), token);
                return "{}";
            case "s3TablesMaintenanceStatus":
                return JsonSerializer.Serialize(await cp.GetTableMaintenanceJobStatusAsync(
                    request["namespaceName"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespaceName."),
                    request["name"]?.GetValue<string>() ?? throw new ArgumentException("Missing table name."), token), JsonSerializerOptions.Web);
            default:
                throw new ArgumentException($"Unknown S3 Tables control-plane action '{op}'.");
        }
    }
}
