using System.Text.Json;
using System.Text.Json.Nodes;
using RePark.Iceberg;

namespace RePark.Cli;

internal static partial class IcebergRequests
{
    internal static (IcebergLocalCatalog Catalog, string[] Identifier) LocalTarget(JsonObject request)
    {
        if (request["remote"] is not null) throw new NotSupportedException("Expected local Iceberg catalog settings.");
        string Required(string name) => request[name]?.GetValue<string>() ??
            throw new ArgumentException($"Missing Iceberg request field '{name}'.");
        string root = Required("root");
        if (!Path.IsPathFullyQualified(root)) throw new ArgumentException("Expected an absolute catalog root.");
        var catalog = new IcebergLocalCatalog(root, Required("catalog"), request["logicalPrefix"]?.GetValue<string>());
        var identifier = request["identifier"]?.Deserialize<string[]>() ??
            throw new ArgumentException("Missing Iceberg identifier.");
        return (catalog, identifier);
    }

    internal static async Task<string> ReadAsync(JsonObject request, CancellationToken token, IcebergRemoteCache? remoteCache = null)
    {
        if (request["remote"] is not null) return await IcebergRemoteRequests.ReadAsync(request, token, remoteCache);
        string? inspectView = request["action"]!.GetValue<string>() == "icebergInspect"
            ? request["view"]?.GetValue<string>()
            : null;
        if (inspectView is "tables" or "namespaces" or "exists" or "namespaceExists")
        {
            string root = request["root"]?.GetValue<string>() ?? throw new ArgumentException("Missing Iceberg request field 'root'.");
            if (!Path.IsPathFullyQualified(root)) throw new ArgumentException("Expected an absolute catalog root.");
            if (string.IsNullOrWhiteSpace(request["catalog"]?.GetValue<string>()))
                throw new ArgumentException("Missing Iceberg request field 'catalog'.");
            var probeId = request["identifier"]?.Deserialize<string[]>() ??
                throw new ArgumentException("Missing Iceberg identifier.");
            string fullRoot = Path.GetFullPath(root);
            if (!IcebergLocalCatalog.IsInitialized(fullRoot))
            {
                ValidateMetadataProbeIdentifier(inspectView, probeId);
                return inspectView is "exists" or "namespaceExists" ? "false" : "[]";
            }
        }
        var (catalog, identifier) = LocalTarget(request);
        if (request["action"]!.GetValue<string>() == "icebergInspect")
        {
            if (request["view"]?.GetValue<string>() is "snapshots" or "snapshot")
                return IcebergInspectionResponse.History(await catalog.InspectAsync(identifier, token), request);
            if (request["view"]?.GetValue<string>() == "tables")
                return JsonSerializer.Serialize(catalog.ListTables(string.Join('.', identifier)));
            if (request["view"]?.GetValue<string>() == "namespaces")
                return JsonSerializer.Serialize(catalog.ListNamespaces(identifier.Length > 0 ? identifier : null));
            if (request["view"]?.GetValue<string>() == "writeStagingInventory")
            {
                if (!Guid.TryParseExact(request["expectedTableUuid"]?.GetValue<string>(), "D", out var tableUuid))
                    throw new ArgumentException("Expected a recorded Iceberg table UUID.");
                return await IcebergInspectionResponse.WriteStagingInventoryAsync(catalog, identifier, Operation(request),
                    tableUuid, token);
            }
            if (request["view"]?.GetValue<string>() == "creationStagingInventory")
                return IcebergInspectionResponse.CreationStagingInventory(catalog, identifier, Operation(request), token);
            if (request["view"]?.GetValue<string>() == "creationInventory")
                return IcebergInspectionResponse.CreationInventory(catalog, identifier, token);
            if (request["view"]?.GetValue<string>() == "exists")
                return JsonSerializer.Serialize(catalog.TableExists(identifier));
            if (request["view"]?.GetValue<string>() == "namespaceExists")
                return JsonSerializer.Serialize(catalog.NamespaceExists(string.Join('.', identifier)));
        }
        var revision = request["pinnedRevision"]?.Deserialize<IcebergScanPin>(JsonSerializerOptions.Web);
        if (revision is not null && request["view"]?.GetValue<string>() != "plan")
            throw new ArgumentException("Only manifest estimates accept a preselected revision.");
        if (request["action"]!.GetValue<string>() == "icebergInspect" && request["view"]?.GetValue<string>() == "metadataInventory")
            return await IcebergInspectionResponse.MetadataInventoryAsync(catalog, identifier, request, token);
        var table = revision is null ? await catalog.LoadTableAsync(identifier, token)
            : await revision.ReopenAsync(catalog.Files, token);
        if (request["action"]!.GetValue<string>() == "icebergInspect" && request["view"]?.GetValue<string>() == "retention")
            return await IcebergInspectionResponse.RetentionAsync(table, token);
        if (request["view"]?.GetValue<string>() == "proof")
            return await IcebergSnapshotProof.ReadAsync(table, request["snapshotId"]!.GetValue<long>(), token);
        if (request["action"]!.GetValue<string>() == "icebergInspect" && request["view"]?.GetValue<string>() == "files")
            return await IcebergInspectionResponse.FilesAsync(table, request["snapshotId"]?.GetValue<long>(), token);
        if (request["action"]!.GetValue<string>() == "icebergInspect" && request["view"]?.GetValue<string>() != "plan")
            return IcebergInspectionResponse.Render(table.Metadata, request);
        if (request["appendRange"] is JsonObject range)
        {
            var append = new IcebergIncrementalPlanner().BindAppendRange(table,
                range["tableUuid"]!.GetValue<string>(), range["start"]!.GetValue<long>(),
                range["end"]!.GetValue<long>(), range["reference"]!.GetValue<string>());
            return JsonSerializer.Serialize(append.Pin, JsonSerializerOptions.Web);
        }
        var pin = IcebergScanPin.Create(table, request["snapshotId"]?.GetValue<long>(),
            request["reference"]?.GetValue<string>(), request["asOfTimestampMs"]?.GetValue<long>(),
            request["referenceType"]?.GetValue<string>());
        if (request["view"]?.GetValue<string>() == "plan")
        {
            if (revision is not null && revision != pin)
                throw new InvalidDataException("Iceberg plan selector differs from its pinned revision.");
            // Manifest-only planning has its own index ceiling, independent of the execution-state and cache budgets.
            var estimate = await NativeIcebergScan.EstimateAsync(table, pin, request["columns"]?.Deserialize<string[]>(),
                request["predicate"]?.Deserialize<JsonElement>(), new IcebergPlanningLimits().MaxIndexBytes, token);
            return JsonSerializer.Serialize(estimate, JsonSerializerOptions.Web);
        }
        return JsonSerializer.Serialize(pin, JsonSerializerOptions.Web);
    }

    private static IcebergLocalCatalog Writable(JsonObject request, bool recovery = false)
    {
        var root = request["root"]?.GetValue<string>() ?? throw new ArgumentException("Missing catalog root.");
        if (!Path.IsPathFullyQualified(root) || request["logicalPrefix"] is not null || request["remote"] is not null)
            throw new UnauthorizedAccessException("Writes require an absolute local catalog without location remapping.");
        Func<string, IEnumerable<string>, string, IcebergLocalCatalog> open = recovery
            ? IcebergLocalCatalog.OpenForRecovery : IcebergLocalCatalog.OpenWritable;
        return open(root,
            request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing write grants."),
            request["catalog"]?.GetValue<string>() ?? throw new ArgumentException("Missing catalog name."));
    }

    private static Task<IcebergRestWriter> RemoteWriter(JsonObject request, CancellationToken token) =>
        IcebergRestWriter.OpenAsync(IcebergRemoteReadFactory.Parse(request["remote"]!.Deserialize<JsonElement>()),
            request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing table identifier."),
            request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing namespace grant."), token);

    private static void ValidateMetadataProbeIdentifier(string view, string[] identifier)
    {
        if (view == "exists")
        {
            if (identifier.Length < 2 || identifier.Any(p => string.IsNullOrWhiteSpace(p) || p.Contains('.') || p.Contains('\0')))
                throw new ArgumentException("Expected namespace and table name as separate segments.");
            return;
        }
        if (view is "tables" or "namespaceExists")
        {
            string ns = string.Join('.', identifier);
            if (string.IsNullOrWhiteSpace(ns))
                throw new ArgumentException("Invalid Iceberg namespace or table path segment.");
            foreach (string seg in ns.Split('.'))
                if (string.IsNullOrWhiteSpace(seg) || seg.Length > 255 ||
                    seg.Any(c => char.IsControl(c) || c is '.' or '/' or '\\' or '%' or ':' or '?' or '#'))
                    throw new ArgumentException("Invalid Iceberg namespace or table path segment.");
            return;
        }
        foreach (string part in identifier)
        {
            if (string.IsNullOrWhiteSpace(part))
                throw new ArgumentException("Invalid Iceberg namespace or table path segment.");
            foreach (string seg in part.Split('.'))
                if (string.IsNullOrWhiteSpace(seg) || seg.Length > 255 ||
                    seg.Any(c => char.IsControl(c) || c is '.' or '/' or '\\' or '%' or ':' or '?' or '#'))
                    throw new ArgumentException("Invalid Iceberg namespace or table path segment.");
        }
    }

    private static Guid Operation(JsonObject request) =>
        Guid.TryParseExact(request["operationId"]?.GetValue<string>(), "D", out var id) && id != Guid.Empty ? id :
            throw new ArgumentException("Expected a nonempty Iceberg operation UUID.");

    internal static async Task<string> CommandAsync(JsonObject request, string action, CancellationToken token)
    {
        if (action == "icebergInitJournal")
        {
            var remote = request["remote"] ?? throw new NotSupportedException("Journal initialization requires a remote catalog.");
            _ = IcebergRemoteReadFactory.Parse(remote.Deserialize<JsonElement>());
            var remoteIdentifier = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing table identifier.");
            var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing namespace grant.");
            IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(remoteIdentifier, grants);
            _ = new IcebergRestJournal(readOnly: false);
            return "{}";
        }
        if (action == "icebergInspectUploads" || (action == "icebergReconcile" && request["remote"] is not null))
        {
            var remote = request["remote"] ?? throw new NotSupportedException("Upload inventory requires REST storage.");
            var settings = IcebergRemoteReadFactory.Parse(remote.Deserialize<JsonElement>());
            var remoteIdentifier = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing table identifier.");
            var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing namespace grant.");
            if (action == "icebergReconcile")
            {
                var recovered = settings.GlueCatalogId is not null && !settings.GlueUseRest
                    ? await IcebergGlueWriter.ReconcileAsync(settings, remoteIdentifier, grants, Operation(request), token)
                    : await IcebergRestWriter.ReconcileAsync(settings, remoteIdentifier, grants, Operation(request), token);
                return JsonSerializer.Serialize(recovered, JsonSerializerOptions.Web);
            }
            string expectedUuid = request["expectedTableUuid"]?.GetValue<string>() ??
                throw new ArgumentException("Missing expected table UUID.");
            var result = settings.GlueCatalogId is not null && !settings.GlueUseRest
                ? await IcebergGlueWriter.InspectUploadsAsync(settings, remoteIdentifier, grants, Operation(request), expectedUuid, token)
                : await IcebergRestWriter.InspectUploadsAsync(settings, remoteIdentifier, grants, Operation(request), expectedUuid, token);
            return JsonSerializer.Serialize(result, JsonSerializerOptions.Web);
        }
        if (action is "icebergDropNamespace" or "icebergDropTable" or "icebergRenameTable")
        {
            string dropRoot = request["root"]?.GetValue<string>() ?? throw new ArgumentException("Missing catalog root.");
            if (!Path.IsPathFullyQualified(dropRoot) || request["logicalPrefix"] is not null || request["remote"] is not null)
                throw new UnauthorizedAccessException("Writes require an absolute local catalog without location remapping.");
            string fullDropRoot = Path.GetFullPath(dropRoot);
            if (!IcebergLocalCatalog.IsInitialized(fullDropRoot))
                throw new KeyNotFoundException(action == "icebergDropNamespace"
                    ? "No such Iceberg namespace."
                    : "No such Iceberg table.");
        }
        var catalog = Writable(request, recovery: action is "icebergDropNamespace" or "icebergDropTable" or "icebergRenameTable" or "icebergReconcile" or "icebergInspectUploads" or "icebergEpochRejection" or "icebergFence" or "icebergRecoverMergeStaging" or "icebergInspectMergePromotion" or "icebergFenceMerge" or "icebergReserveMerge" or "icebergRegisterReader" or "icebergReleaseReader" or "icebergLookupMerge");
        if (action == "icebergNamespace")
        {
            catalog.CreateNamespace(request["namespace"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespace."),
                request["ifNotExists"]?.GetValue<bool>() ?? false);
            return "{}";
        }
        if (action == "icebergDropNamespace")
        {
            catalog.DropNamespace(request["namespace"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespace."));
            return "{}";
        }
        if (action == "icebergDropTable")
        {
            var dropId = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier.");
            catalog.DropTable(dropId, purge: request["purge"]?.GetValue<bool>() ?? false);
            return "{}";
        }
        if (action == "icebergRenameTable")
        {
            var srcId = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing source Iceberg identifier.");
            var destId = request["destination"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing destination Iceberg identifier.");
            catalog.RenameTable(srcId, destId);
            return "{}";
        }
        var identifier = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier.");
        if (action is "icebergRegisterReader" or "icebergReleaseReader")
        {
            var reader = request["reader"]?.Deserialize<IcebergReaderRegistration>(JsonSerializerOptions.Web)
                ?? throw new ArgumentException("Missing Iceberg reader registration.");
            token.ThrowIfCancellationRequested();
            if (action == "icebergRegisterReader")
                await catalog.RegisterReaderAsync(identifier, reader, token);
            else
                catalog.ReleaseReader(identifier, reader);
            return JsonSerializer.Serialize(new { reader, released = action == "icebergReleaseReader" }, JsonSerializerOptions.Web);
        }
        if (action == "icebergEpochRejection")
        {
            var operationId = Operation(request);
            var attemptId = request["epochAttemptId"]?.Deserialize<Guid>() ?? throw new ArgumentException("Missing epoch attempt ID.");
            string tableUuid = request["expectedTableUuid"]?.GetValue<string>() ?? throw new ArgumentException("Missing table UUID.");
            string contextSha256 = request["contextSha256"]?.GetValue<string>() ?? throw new ArgumentException("Missing epoch context.");
            bool rejected = catalog.WasEpochStageRejected(identifier, operationId, attemptId, tableUuid, contextSha256);
            return JsonSerializer.Serialize(new { operationId, attemptId, tableUuid, contextSha256, rejected });
        }
        if (action is "icebergInspectMergePromotion" or "icebergFenceMerge" or "icebergReserveMerge" or "icebergLookupMerge")
        {
            if (request.ContainsKey("apply"))
                throw new ArgumentException("This action does not accept an apply option.");
            if (!Guid.TryParseExact(request["expectedTableUuid"]?.GetValue<string>(), "D", out var uuid) || uuid == Guid.Empty)
                throw new ArgumentException("Expected a nonempty table UUID.");
            if (action == "icebergLookupMerge")
            {
                var result = catalog.LookupMergeOperation(identifier, Operation(request), uuid.ToString("D"));
                return JsonSerializer.Serialize(result, JsonSerializerOptions.Web);
            }
            if (action == "icebergReserveMerge")
            {
                var result = catalog.ReserveMergeOperation(identifier, Operation(request), uuid.ToString("D"));
                return JsonSerializer.Serialize(result, JsonSerializerOptions.Web);
            }
            if (action == "icebergFenceMerge")
            {
                var result = catalog.FenceMergeUnacknowledged(identifier, Operation(request), uuid.ToString("D"));
                return JsonSerializer.Serialize(result, JsonSerializerOptions.Web);
            }
            var inventory = await catalog.InspectMergePromotionAsync(identifier, Operation(request), uuid.ToString("D"), token);
            return JsonSerializer.Serialize(inventory, JsonSerializerOptions.Web);
        }
        if (action == "icebergRecoverMergeStaging")
        {
            bool apply = request.ContainsKey("apply")
                ? request["apply"]?.GetValue<bool>() ?? throw new ArgumentException("Expected a boolean for apply.")
                : false;
            var result = catalog.RecoverMergeStaging(identifier, Operation(request), apply);
            return JsonSerializer.Serialize(result, JsonSerializerOptions.Web);
        }
        if (action == "icebergFence")
        {
            catalog.FenceUnacknowledged(identifier, Operation(request));
            return "{}";
        }
        var receipt = await catalog.ReconcileVerifiedAsync(identifier, Operation(request), token);
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }

    internal static async Task<string> MergeAsync(JsonObject request, Relation source, EngineOptions engine, CancellationToken token)
    {
        var maxStage = request["maxStageBytes"]?.GetValue<long>() ?? 1L << 30;
        var limits = new IcebergMergeOptions
        {
            MaxStageBytes = maxStage,
            MaxInputBytes = maxStage,
            MaxDecodedBytes = Math.Max(128L << 20, engine.MaxMemoryBytes),
            MaxMemoryBytes = engine.MaxMemoryBytes, MaxSpillBytes = engine.MaxSpillBytes,
            MaxRows = engine.MaxStateRows, BatchRows = engine.BatchSize
        };
        var merge = new IcebergMergeRequest(
            request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier."),
            Operation(request), request["expectedTableUuid"]?.GetValue<string>(),
            request["expectedSnapshotId"]?.GetValue<long>() ?? throw new ArgumentException("Missing snapshot ID."),
            request["keys"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing merge keys."),
            request["stampColumns"]?.Deserialize<string[]>(), request["deleteMissingIn"]?.Deserialize<JsonElement>(), limits);
        IDisposable? remoteOwner = null;
        IIcebergMergeCatalog catalog;
        if (request["remote"] is not null)
        {
            var settings = IcebergRemoteReadFactory.Parse(request["remote"]!.Deserialize<JsonElement>());
            var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing namespace grant.");
            if (settings.GlueCatalogId is not null && !settings.GlueUseRest)
            {
                var glueWriter = await IcebergGlueWriter.OpenFromContextAsync(settings, merge.Identifier, grants, readOnly: false, token);
                remoteOwner = glueWriter;
                catalog = glueWriter;
            }
            else
            {
                var restWriter = await IcebergRestWriter.OpenAsync(settings, merge.Identifier, grants, token);
                remoteOwner = restWriter;
                catalog = restWriter;
            }
        }
        else
        {
            catalog = Writable(request);
        }
        using (remoteOwner)
        {
            var receipt = await IcebergMerge.MergeAsync(catalog, source, merge, token);
            return JsonSerializer.Serialize(receipt.Write, JsonSerializerOptions.Web);
        }
    }

    internal static async Task<string> CompactAsync(JsonObject request, EngineOptions engineOptions, CancellationToken token)
    {
        if (request["remote"] is not null)
            return await IcebergRemoteRequests.CompactAsync(request, Operation(request), engineOptions, token);
        if (!request.ContainsKey("expectedSnapshotId"))
            throw new ArgumentException("Missing expected snapshot ID.");
        var limits = request["limits"]?.Deserialize<IcebergCompactionOptions>(JsonSerializerOptions.Web)
            ?? throw new ArgumentException("Missing Iceberg compaction limits.");
        var compact = new IcebergCompactionRequest(
            request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier."),
            Operation(request), request["expectedTableUuid"]?.GetValue<string>() ?? throw new ArgumentException("Missing table UUID."),
            request["expectedSnapshotId"]?.GetValue<long>(),
            request["expectedSchemaId"]?.GetValue<int>() ?? throw new ArgumentException("Missing schema ID."), limits);
        var receipt = await IcebergCompaction.CompactAsync(Writable(request), compact, engineOptions, cancellationToken: token);
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }

    internal static async Task<string> PartitionAsync(JsonObject request, CancellationToken token)
    {
        if (request["remote"] is not null)
            return await IcebergRemoteRequests.EvolvePartitionAsync(request, Operation(request), token);
        if (!request.ContainsKey("expectedSnapshotId"))
            throw new ArgumentException("Missing expected snapshot ID.");
        var changes = request["changes"]?.Deserialize<IcebergPartitionChange[]>(JsonSerializerOptions.Web)
            ?? throw new ArgumentException("Missing Iceberg partition changes.");
        var evolution = new IcebergPartitionEvolutionRequest(
            request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier."),
            Operation(request), request["expectedTableUuid"]?.GetValue<string>() ?? throw new ArgumentException("Missing table UUID."),
            request["expectedSnapshotId"]?.GetValue<long>(),
            request["expectedSchemaId"]?.GetValue<int>() ?? throw new ArgumentException("Missing schema ID."),
            request["expectedSpecId"]?.GetValue<int>() ?? throw new ArgumentException("Missing spec ID."), changes);
        var receipt = await Writable(request).EvolvePartitionAsync(evolution, token);
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }

    internal static async Task<string> EvolveAsync(JsonObject request, CancellationToken token)
    {
        if (request["remote"] is not null)
            return await IcebergRemoteRequests.EvolveSchemaAsync(request, Operation(request), token);
        if (!request.ContainsKey("expectedSnapshotId"))
            throw new ArgumentException("Missing expected snapshot ID.");
        var changes = request["changes"]?.Deserialize<IcebergSchemaChange[]>(JsonSerializerOptions.Web)
            ?? throw new ArgumentException("Missing Iceberg schema changes.");
        var evolution = new IcebergSchemaEvolutionRequest(
            request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier."),
            Operation(request), request["expectedTableUuid"]?.GetValue<string>() ?? throw new ArgumentException("Missing table UUID."),
            request["expectedSnapshotId"]?.GetValue<long>(),
            request["expectedSchemaId"]?.GetValue<int>() ?? throw new ArgumentException("Missing schema ID."), changes);
        var receipt = await Writable(request).EvolveSchemaAsync(evolution, token);
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }

    internal static async Task<string> PropertiesAsync(JsonObject request, CancellationToken token)
    {
        if (request["remote"] is not null)
            return await IcebergRemoteRequests.UpdatePropertiesAsync(request, Operation(request), token);
        if (!request.ContainsKey("expectedSnapshotId"))
            throw new ArgumentException("Missing expected snapshot ID.");
        var evolution = new IcebergPropertiesEvolutionRequest(
            request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier."),
            Operation(request), request["expectedTableUuid"]?.GetValue<string>() ?? throw new ArgumentException("Missing table UUID."),
            request["expectedSnapshotId"]?.GetValue<long>(),
            request["updates"]?.Deserialize<Dictionary<string, string>>(),
            request["removals"]?.Deserialize<string[]>());
        var receipt = await Writable(request).UpdatePropertiesAsync(evolution, token);
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }

    internal static async Task<string> CreateEmptyAsync(JsonObject request, Apache.Arrow.Schema schema, CancellationToken token)
    {
        var identifier = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier.");
        int formatVersion = request["formatVersion"]?.GetValue<int>() ?? 2;
        var initialPartition = request["initialPartition"]?.Deserialize<IcebergPartitionChange[]>(JsonSerializerOptions.Web);
        var tableProperties = request["tableProperties"]?.Deserialize<Dictionary<string, string>>();
        if (request["remote"] is not null)
        {
            var settings = IcebergRemoteReadFactory.Parse(request["remote"]!.Deserialize<JsonElement>());
            var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing namespace grant.");
            var writeReq = new IcebergWriteRequest(identifier, IcebergWriteMode.CreateEmpty, Operation(request),
                IcebergDataWriter.SchemaJson(schema, formatVersion), InitialPartition: initialPartition)
            {
                FormatVersion = formatVersion,
                TableProperties = tableProperties
            };
            static IcebergStagedData EmptyStage(IcebergSchema _, IcebergPartitionSpec __, string ___, CancellationToken ____) =>
                throw new InvalidOperationException("CreateEmpty should not stage data.");
            long maxStage = request["maxStageBytes"]?.GetValue<long>() ?? 1L << 30;
            var remoteReceipt = settings.GlueCatalogId is not null && !settings.GlueUseRest
                ? await IcebergGlueWriter.CreateTableWithDataAsync(settings, identifier, grants, writeReq,
                    request["location"]?.GetValue<string>(), EmptyStage, maxStage, token)
                : await IcebergRestWriter.CreateTableWithDataAsync(settings, identifier, grants, writeReq,
                    request["location"]?.GetValue<string>(), EmptyStage, maxStage, token);
            return JsonSerializer.Serialize(remoteReceipt, JsonSerializerOptions.Web);
        }
        var receipt = await IcebergDataWriter.CreateEmptyAsync(Writable(request), identifier, schema, Operation(request),
            token, formatVersion, initialPartition, tableProperties);
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }

    internal static async Task<string> ReplaceTableAsync(JsonObject request, Apache.Arrow.Schema schema,
        Relation? relation, EngineOptions engineOptions, CancellationToken token)
    {
        if (request["remote"] is not null)
            return await IcebergRemoteRequests.ReplaceTableAsync(request, schema, relation, engineOptions, token);

        var identifier = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier.");
        int? requestedFmt = request["formatVersion"]?.GetValue<int>();
        var newPartition = request["initialPartition"]?.Deserialize<IcebergPartitionChange[]>(JsonSerializerOptions.Web);
        var tableProperties = request["tableProperties"]?.Deserialize<Dictionary<string, string>>();
        string? expectedUuid = request["expectedTableUuid"]?.GetValue<string>();
        long? expectedSnapshotId = request["expectedSnapshotId"]?.GetValue<long>();
        long maxStageBytes = request["maxStageBytes"]?.GetValue<long>() ?? 1L << 30;
        var baseLimits = new IcebergDataWriteOptions { MaxStageBytes = maxStageBytes };

        var catalog = Writable(request);
        var prior = await catalog.LoadTableAsync(identifier, token);
        int schemaFmt = requestedFmt ?? prior.Metadata.FormatVersion;
        string newSchemaJson = IcebergDataWriter.SchemaJson(schema, schemaFmt);
        Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData>? stage = relation is null
            ? null
            : (targetSchema, targetSpec, dataDir, ct) =>
            {
                var tableLimits = IcebergDataWriteOptions.FromTableProperties(
                    tableProperties ?? prior.Metadata.Properties, baseLimits, 0);
                var execRel = new Relation(relation.Schema, c => QueryResources.Execute(relation, engineOptions, c, null));
                var written = IcebergDataWriter.WriteWithDigest(execRel, targetSchema, targetSpec, dataDir, ct, tableLimits);
                return new IcebergStagedData(written.Files, written.InputSha256);
            };
        var receipt = await catalog.ReplaceTableAsync(identifier, Operation(request), newSchemaJson, stage,
            newPartition, requestedFmt, tableProperties, expectedUuid, expectedSnapshotId, token);
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }

    internal static async Task<string> WriteAsync(JsonObject request, Relation relation, EngineOptions engineOptions, CancellationToken token)
    {
        var mode = request["mode"]?.GetValue<string>() switch
        {
            "createEmpty" => IcebergWriteMode.CreateEmpty,
            "create" => IcebergWriteMode.Create, "append" => IcebergWriteMode.Append,
            "overwrite" => IcebergWriteMode.Overwrite,
            "overwritePartitions" => IcebergWriteMode.OverwritePartitions,
            _ => throw new NotSupportedException("Unknown Iceberg write mode.")
        };
        int formatVersion = request["formatVersion"]?.GetValue<int>() ?? 2;
        int schemaFormatVersion = mode is IcebergWriteMode.Create or IcebergWriteMode.CreateEmpty ? formatVersion : 3;
        var write = new IcebergWriteRequest(request["identifier"]?.Deserialize<string[]>() ??
            throw new ArgumentException("Missing Iceberg identifier."), mode, Operation(request),
            IcebergDataWriter.SchemaJson(relation.Schema, schemaFormatVersion), request["expectedTableUuid"]?.GetValue<string>(),
            request["expectedSnapshotId"]?.GetValue<long>(), request["requireExpectedSnapshot"]?.GetValue<bool>() ?? false,
            request["epoch"]?.Deserialize<IcebergEpoch>(JsonSerializerOptions.Web),
            request["initialPartition"]?.Deserialize<IcebergPartitionChange[]>(JsonSerializerOptions.Web),
            request["expectedSchemaId"]?.GetValue<int>(), request["expectedSpecId"]?.GetValue<int>())
        {
            EpochAttemptId = request["epochAttemptId"]?.Deserialize<Guid>(),
            FormatVersion = formatVersion,
            Branch = request["branch"]?.GetValue<string>(),
            TableProperties = request["tableProperties"]?.Deserialize<Dictionary<string, string>>()
        };
        long maxStageBytes = request["maxStageBytes"]?.GetValue<long>() ?? 1L << 30;
        var baseLimits = new IcebergDataWriteOptions { MaxStageBytes = maxStageBytes };
        IcebergStagedData StageCreate(IcebergSchema schema, IcebergPartitionSpec spec, string directory, CancellationToken ct)
        {
            var limits = IcebergDataWriteOptions.FromTableProperties(write.TableProperties, baseLimits);
            var staged = IcebergDataWriter.WriteWithDigest(relation, schema, spec, directory, ct, limits);
            return new(staged.Files, staged.InputSha256);
        }
        IcebergStagedData StageMetadata(IcebergTableMetadata metadata, string directory, CancellationToken ct)
        {
            var staged = IcebergDataWriter.WriteForTableWithDigest(relation, metadata, directory, engineOptions, ct, baseLimits);
            return new(staged.Files, staged.InputSha256);
        }
        string DigestMetadata(IcebergTableMetadata metadata, CancellationToken ct) =>
            IcebergDataWriter.ComputeInputDigestForTable(relation, metadata, engineOptions, ct, baseLimits);

        IcebergWriteReceipt receipt;
        if (request["remote"] is not null)
        {
            var settings = IcebergRemoteReadFactory.Parse(request["remote"]!.Deserialize<JsonElement>());
            var remoteId = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing table identifier.");
            var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing namespace grant.");
            if (mode is IcebergWriteMode.Create or IcebergWriteMode.CreateEmpty)
            {
                string? explicitLocation = request["location"]?.GetValue<string>();
                receipt = settings.GlueCatalogId is not null && !settings.GlueUseRest
                    ? await IcebergGlueWriter.CreateTableWithDataAsync(settings, remoteId, grants, write,
                        explicitLocation, StageCreate, maxStageBytes, token)
                    : await IcebergRestWriter.CreateTableWithDataAsync(settings, remoteId, grants, write,
                        explicitLocation, StageCreate, maxStageBytes, token);
            }
            else if (settings.GlueCatalogId is not null && !settings.GlueUseRest)
            {
                using var glueWriter = await IcebergGlueWriter.OpenFromContextAsync(settings, remoteId, grants, readOnly: false, token);
                receipt = await glueWriter.WriteWithMetadataAsync(write, StageMetadata, token, DigestMetadata);
            }
            else
            {
                using var remote = await IcebergRestWriter.OpenAsync(settings, remoteId, grants, token);
                receipt = await remote.WriteWithMetadataAsync(write, StageMetadata, token, DigestMetadata);
            }
        }
        else
        {
            receipt = await Writable(request).WriteWithMetadataAsync(write, StageMetadata, token, DigestMetadata);
        }
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }
}
