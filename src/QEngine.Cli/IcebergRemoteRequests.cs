using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;

namespace QEngine.Cli;

internal static partial class IcebergRemoteRequests
{
    private static string MetadataOpFingerprint<T>(T value) =>
        Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(value)));

    private static string? TryReplayJournaledOp(Guid operationId, string fingerprint)
    {
        if (operationId == Guid.Empty || !IcebergRestJournal.IsConfigured) return null;
        var replayed = new IcebergRestJournal().TryReadMetadataOp(operationId, fingerprint);
        return replayed is null ? null : JsonSerializer.Serialize(replayed, JsonSerializerOptions.Web);
    }

    private static string RecordAndSerializeOp(Guid operationId, string fingerprint, IcebergWriteReceipt receipt)
    {
        if (operationId != Guid.Empty && IcebergRestJournal.IsConfigured)
            new IcebergRestJournal().RecordMetadataOp(operationId, fingerprint, receipt);
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }
    internal static IcebergRemoteReadContext Open(JsonObject request, out string[] identifier, IcebergRemoteCache? remoteCache = null)
    {
        var config = request["remote"]?.Deserialize<JsonElement>() ?? throw new ArgumentException("Missing remote Iceberg settings.");
        identifier = request["identifier"]?.Deserialize<string[]>() ?? [];
        return IcebergRemoteReadFactory.Open(IcebergRemoteReadFactory.Parse(config), remoteCache);
    }

    internal static async Task<string> ReadAsync(JsonObject request, CancellationToken token, IcebergRemoteCache? remoteCache = null)
    {
        using var context = Open(request, out var identifier, remoteCache);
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
        if (request["appendRange"] is JsonObject range)
        {
            var append = new IcebergIncrementalPlanner().BindAppendRange(tableMetadata,
                range["tableUuid"]!.GetValue<string>(), range["start"]!.GetValue<long>(),
                range["end"]!.GetValue<long>(), range["reference"]!.GetValue<string>());
            return JsonSerializer.Serialize(append.Pin, JsonSerializerOptions.Web);
        }
        var pin = IcebergScanPin.Create(tableMetadata, request["snapshotId"]?.GetValue<long>(), request["reference"]?.GetValue<string>(),
            request["asOfTimestampMs"]?.GetValue<long>(), request["referenceType"]?.GetValue<string>());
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

        string opFingerprint = MetadataOpFingerprint(new
        {
            action = "remote-ref",
            context.Settings.Uri,
            identifier,
            op,
            expectedUuid,
            name = request["name"]?.GetValue<string>(),
            snapshotId = request["snapshotId"]?.GetValue<long>(),
            fromBranch = request["fromBranch"]?.GetValue<string>(),
            toBranch = request["toBranch"]?.GetValue<string>(),
            branch = request["branch"]?.GetValue<string>(),
            timestampMs = request["timestampMs"]?.GetValue<long>()
        });
        if (TryReplayJournaledOp(operationId, opFingerprint) is { } replayedRef)
            return replayedRef;

        if (op == "cherryPick")
        {
            long snapId = request["snapshotId"]?.GetValue<long>() ?? throw new ArgumentException("Missing snapshotId.");
            return await CherryPickRemoteAsync(context, identifier, operationId, opFingerprint, snapId, expectedUuid, token);
        }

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
                return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(priorMeta.TableUuid,
                    AffectedSnapshot(priorMeta, affectedRef, isRemove), operationId, 0, false, Unchanged: true, Kind: "ref"));
            }
            string baseLoc = priorMeta.Location.TrimEnd('/');
            IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);
            string remoteMetaLoc = $"{baseLoc}/metadata/{Guid.NewGuid():N}.metadata.json";
            var committed = await glue.CommitMetadataAsync(identifier, priorRecord, updated, remoteMetaLoc,
                writerStorage: context.WriteStorage, cancellationToken: token);
            var committedMeta = committed.Table.Metadata;
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedMeta.TableUuid,
                AffectedSnapshot(committedMeta, affectedRef, isRemove), operationId, 0, false, Kind: "ref"));
        }

        using var rest = await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: true);
        var loaded = await context.LoadTableAsync(identifier, token);
        var currentMeta = loaded.Metadata;
        if (expectedUuid is not null && !string.Equals(currentMeta.TableUuid, expectedUuid, StringComparison.OrdinalIgnoreCase))
            throw new IcebergConflictException("Remote table UUID does not match expectedTableUuid.");
        var (nextMeta, targetRef, removeRef) = ApplyRef(currentMeta);
        if (ReferenceEquals(nextMeta, currentMeta))
        {
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(currentMeta.TableUuid,
                AffectedSnapshot(currentMeta, targetRef, removeRef), operationId, 0, false, Unchanged: true, Kind: "ref"));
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
        return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedRest.TableUuid,
            AffectedSnapshot(committedRest, targetRef, removeRef), operationId, 0, false, Kind: "ref"));
    }

    internal static async Task<string> EvolveSchemaAsync(JsonObject request, Guid operationId, CancellationToken token)
    {
        if (!request.ContainsKey("expectedSnapshotId"))
            throw new ArgumentException("Missing expected snapshot ID.");
        using var context = Open(request, out var identifier);
        var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing writeNamespaces grants.");
        IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grants);
        var changes = IcebergSchemaEvolution.Normalize(request["changes"]?.Deserialize<IcebergSchemaChange[]>(JsonSerializerOptions.Web)
            ?? throw new ArgumentException("Missing Iceberg schema changes."));
        string expectedUuidStr = request["expectedTableUuid"]?.GetValue<string>() ?? throw new ArgumentException("Missing table UUID.");
        if (!Guid.TryParse(expectedUuidStr, out var expectedUuid))
            throw new ArgumentException("Invalid expectedTableUuid.");
        long? expectedSnapshotId = request["expectedSnapshotId"]?.GetValue<long>();
        int expectedSchemaId = request["expectedSchemaId"]?.GetValue<int>() ?? throw new ArgumentException("Missing schema ID.");

        string opFingerprint = MetadataOpFingerprint(new
        {
            action = "remote-schema",
            context.Settings.Uri,
            identifier,
            expectedUuid,
            expectedSnapshotId,
            expectedSchemaId,
            changes
        });
        if (TryReplayJournaledOp(operationId, opFingerprint) is { } replayedSchema)
            return replayedSchema;

        if (context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest)
        {
            using var glue = context.OpenGlueCatalog();
            var priorRecord = await glue.LoadTableRecordAsync(identifier, token);
            var priorMeta = priorRecord.Table.Metadata;
            if (Guid.Parse(priorMeta.TableUuid) != expectedUuid || priorMeta.CurrentSnapshotId != expectedSnapshotId ||
                priorMeta.CurrentSchemaId != expectedSchemaId)
                throw new IcebergConflictException("The Iceberg table identity, snapshot or schema differs from the expected base.");
            var evolved = IcebergSchemaEvolution.Apply(priorMeta, changes);
            if (ReferenceEquals(evolved, priorMeta))
                return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(priorMeta.TableUuid, priorMeta.CurrentSnapshotId,
                    operationId, priorMeta.CurrentSchemaId, false, Unchanged: true, Kind: "schema"));
            string baseLoc = priorMeta.Location.TrimEnd('/');
            IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);
            string remoteMetaLoc = $"{baseLoc}/metadata/{Guid.NewGuid():N}.metadata.json";
            var committed = await glue.CommitMetadataAsync(identifier, priorRecord, evolved, remoteMetaLoc,
                writerStorage: context.WriteStorage, cancellationToken: token);
            var committedMeta = committed.Table.Metadata;
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedMeta.TableUuid, committedMeta.CurrentSnapshotId,
                operationId, committedMeta.CurrentSchemaId, false, Kind: "schema"));
        }

        using var rest = await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: true);
        var loaded = await context.LoadTableAsync(identifier, token);
        var currentMeta = loaded.Metadata;
        if (Guid.Parse(currentMeta.TableUuid) != expectedUuid || currentMeta.CurrentSnapshotId != expectedSnapshotId ||
            currentMeta.CurrentSchemaId != expectedSchemaId)
            throw new IcebergConflictException("The Iceberg table identity, snapshot or schema differs from the expected base.");
        var nextMeta = IcebergSchemaEvolution.Apply(currentMeta, changes);
        if (ReferenceEquals(nextMeta, currentMeta))
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(currentMeta.TableUuid, currentMeta.CurrentSnapshotId,
                operationId, currentMeta.CurrentSchemaId, false, Unchanged: true, Kind: "schema"));

        var nextRoot = JsonNode.Parse(nextMeta.RawJson.GetRawText())!.AsObject();
        var addedSchema = nextRoot["schemas"]!.AsArray()
            .Single(s => s!["schema-id"]!.GetValue<int>() == nextMeta.CurrentSchemaId)!.DeepClone();
        var requirements = new JsonArray(
            new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = currentMeta.TableUuid },
            new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = "main", ["snapshot-id"] = currentMeta.CurrentSnapshotId },
            new JsonObject { ["type"] = "assert-current-schema-id", ["current-schema-id"] = currentMeta.CurrentSchemaId },
            new JsonObject { ["type"] = "assert-last-assigned-field-id", ["last-assigned-field-id"] = currentMeta.LastColumnId });
        var updates = new JsonArray(
            new JsonObject { ["action"] = "add-schema", ["schema"] = addedSchema, ["last-column-id"] = nextMeta.LastColumnId },
            new JsonObject { ["action"] = "set-current-schema", ["schema-id"] = -1 });
        if (nextMeta.Properties.TryGetValue("schema.name-mapping.default", out string? nm) &&
            (!currentMeta.Properties.TryGetValue("schema.name-mapping.default", out string? oldNm) || oldNm != nm))
        {
            updates.Add(new JsonObject
            {
                ["action"] = "set-properties",
                ["updates"] = new JsonObject { ["schema.name-mapping.default"] = nm }
            });
        }
        var committedRest = await rest.CommitUpdatesAsync(identifier, requirements, updates, token);
        return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedRest.TableUuid, committedRest.CurrentSnapshotId,
            operationId, committedRest.CurrentSchemaId, false, Kind: "schema"));
    }

    internal static async Task<string> EvolvePartitionAsync(JsonObject request, Guid operationId, CancellationToken token)
    {
        if (!request.ContainsKey("expectedSnapshotId"))
            throw new ArgumentException("Missing expected snapshot ID.");
        using var context = Open(request, out var identifier);
        var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing writeNamespaces grants.");
        IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grants);
        var changes = IcebergPartitionEvolution.Normalize(request["changes"]?.Deserialize<IcebergPartitionChange[]>(JsonSerializerOptions.Web)
            ?? throw new ArgumentException("Missing Iceberg partition changes."));
        string expectedUuidStr = request["expectedTableUuid"]?.GetValue<string>() ?? throw new ArgumentException("Missing table UUID.");
        if (!Guid.TryParse(expectedUuidStr, out var expectedUuid))
            throw new ArgumentException("Invalid expectedTableUuid.");
        long? expectedSnapshotId = request["expectedSnapshotId"]?.GetValue<long>();
        int expectedSchemaId = request["expectedSchemaId"]?.GetValue<int>() ?? throw new ArgumentException("Missing schema ID.");
        int expectedSpecId = request["expectedSpecId"]?.GetValue<int>() ?? throw new ArgumentException("Missing spec ID.");

        string opFingerprint = MetadataOpFingerprint(new
        {
            action = "remote-partition",
            context.Settings.Uri,
            identifier,
            expectedUuid,
            expectedSnapshotId,
            expectedSchemaId,
            expectedSpecId,
            changes
        });
        if (TryReplayJournaledOp(operationId, opFingerprint) is { } replayedPart)
            return replayedPart;

        if (context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest)
        {
            using var glue = context.OpenGlueCatalog();
            var priorRecord = await glue.LoadTableRecordAsync(identifier, token);
            var priorMeta = priorRecord.Table.Metadata;
            if (Guid.Parse(priorMeta.TableUuid) != expectedUuid || priorMeta.CurrentSnapshotId != expectedSnapshotId ||
                priorMeta.CurrentSchemaId != expectedSchemaId || priorMeta.DefaultSpecId != expectedSpecId)
                throw new IcebergConflictException("The Iceberg table identity, snapshot, schema or spec differs from the expected base.");
            var evolved = IcebergPartitionEvolution.Apply(priorMeta, changes);
            if (ReferenceEquals(evolved, priorMeta))
                return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(priorMeta.TableUuid, priorMeta.CurrentSnapshotId,
                    operationId, priorMeta.DefaultSpecId, false, Unchanged: true, Kind: "partition"));
            string baseLoc = priorMeta.Location.TrimEnd('/');
            IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);
            string remoteMetaLoc = $"{baseLoc}/metadata/{Guid.NewGuid():N}.metadata.json";
            var committed = await glue.CommitMetadataAsync(identifier, priorRecord, evolved, remoteMetaLoc,
                writerStorage: context.WriteStorage, cancellationToken: token);
            var committedMeta = committed.Table.Metadata;
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedMeta.TableUuid, committedMeta.CurrentSnapshotId,
                operationId, committedMeta.DefaultSpecId, false, Kind: "partition"));
        }

        using var rest = await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: true);
        var loaded = await context.LoadTableAsync(identifier, token);
        var currentMeta = loaded.Metadata;
        if (Guid.Parse(currentMeta.TableUuid) != expectedUuid || currentMeta.CurrentSnapshotId != expectedSnapshotId ||
            currentMeta.CurrentSchemaId != expectedSchemaId || currentMeta.DefaultSpecId != expectedSpecId)
            throw new IcebergConflictException("The Iceberg table identity, snapshot, schema or spec differs from the expected base.");
        var nextMeta = IcebergPartitionEvolution.Apply(currentMeta, changes);
        if (ReferenceEquals(nextMeta, currentMeta))
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(currentMeta.TableUuid, currentMeta.CurrentSnapshotId,
                operationId, currentMeta.DefaultSpecId, false, Unchanged: true, Kind: "partition"));

        var requirements = new JsonArray(
            new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = currentMeta.TableUuid },
            new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = "main", ["snapshot-id"] = currentMeta.CurrentSnapshotId },
            new JsonObject { ["type"] = "assert-current-schema-id", ["current-schema-id"] = currentMeta.CurrentSchemaId },
            new JsonObject { ["type"] = "assert-default-spec-id", ["default-spec-id"] = currentMeta.DefaultSpecId },
            new JsonObject { ["type"] = "assert-last-assigned-partition-id", ["last-assigned-partition-id"] = currentMeta.LastPartitionId });
        var updates = new JsonArray();
        bool addedSpec = !currentMeta.PartitionSpecs.Any(s => s.SpecId == nextMeta.DefaultSpecId);
        if (addedSpec)
        {
            var nextRoot = JsonNode.Parse(nextMeta.RawJson.GetRawText())!.AsObject();
            var newSpec = nextRoot["partition-specs"]!.AsArray()
                .Single(s => s!["spec-id"]!.GetValue<int>() == nextMeta.DefaultSpecId)!.DeepClone();
            updates.Add(new JsonObject { ["action"] = "add-spec", ["spec"] = newSpec });
            updates.Add(new JsonObject { ["action"] = "set-default-spec", ["spec-id"] = -1 });
        }
        else
        {
            updates.Add(new JsonObject { ["action"] = "set-default-spec", ["spec-id"] = nextMeta.DefaultSpecId });
        }
        var committedRest = await rest.CommitUpdatesAsync(identifier, requirements, updates, token);
        return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedRest.TableUuid, committedRest.CurrentSnapshotId,
            operationId, committedRest.DefaultSpecId, false, Kind: "partition"));
    }

    internal static async Task<string> FormatUpgradeAsync(JsonObject request, Guid operationId, CancellationToken token)
    {
        using var context = Open(request, out var identifier);
        var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing writeNamespaces grants.");
        IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grants);
        int targetVersion = request["targetFormatVersion"]?.GetValue<int>() ?? 3;
        if (targetVersion != 3)
            throw new NotSupportedException($"Only upgrades to Iceberg format version 3 are supported (got {targetVersion}).");
        string? expectedUuid = request["expectedTableUuid"]?.GetValue<string>();
        if (expectedUuid is not null && !Guid.TryParse(expectedUuid, out _))
            throw new ArgumentException("Invalid expectedTableUuid.");

        string opFingerprint = MetadataOpFingerprint(new
        {
            action = "remote-format-upgrade",
            context.Settings.Uri,
            identifier,
            expectedUuid,
            targetVersion
        });
        if (TryReplayJournaledOp(operationId, opFingerprint) is { } replayed)
            return replayed;

        if (context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest)
        {
            using var glue = context.OpenGlueCatalog();
            var priorRecord = await glue.LoadTableRecordAsync(identifier, token);
            var priorMeta = priorRecord.Table.Metadata;
            if (expectedUuid is not null && !string.Equals(priorMeta.TableUuid, expectedUuid, StringComparison.OrdinalIgnoreCase))
                throw new IcebergConflictException("Glue table UUID does not match expectedTableUuid.");
            var upgraded = IcebergFormatUpgrade.UpgradeToV3(priorMeta);
            if (ReferenceEquals(upgraded, priorMeta))
                return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(priorMeta.TableUuid,
                    priorMeta.CurrentSnapshotId, operationId, priorMeta.FormatVersion, false, Unchanged: true, Kind: "format"));
            string baseLoc = priorMeta.Location.TrimEnd('/');
            IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);
            string remoteMetaLoc = $"{baseLoc}/metadata/{Guid.NewGuid():N}.metadata.json";
            var committed = await glue.CommitMetadataAsync(identifier, priorRecord, upgraded, remoteMetaLoc,
                writerStorage: context.WriteStorage, cancellationToken: token);
            var committedMeta = committed.Table.Metadata;
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedMeta.TableUuid,
                committedMeta.CurrentSnapshotId, operationId, committedMeta.FormatVersion, false, Kind: "format"));
        }

        using var rest = await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: true);
        var loaded = await context.LoadTableAsync(identifier, token);
        var currentMeta = loaded.Metadata;
        if (expectedUuid is not null && !string.Equals(currentMeta.TableUuid, expectedUuid, StringComparison.OrdinalIgnoreCase))
            throw new IcebergConflictException("Remote table UUID does not match expectedTableUuid.");
        if (currentMeta.FormatVersion == 3)
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(currentMeta.TableUuid,
                currentMeta.CurrentSnapshotId, operationId, 3, false, Unchanged: true, Kind: "format"));
        var (requirements, updates) = IcebergFormatUpgrade.BuildRestUpgradeToV3(currentMeta);
        var committedRest = await rest.CommitUpdatesAsync(identifier, requirements, updates, token);
        return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedRest.TableUuid,
            committedRest.CurrentSnapshotId, operationId, committedRest.FormatVersion, false, Kind: "format"));
    }

    internal static async Task<string> EvolveSortOrderAsync(JsonObject request, Guid operationId, CancellationToken token)
    {
        if (!request.ContainsKey("expectedSnapshotId"))
            throw new ArgumentException("Missing expected snapshot ID.");
        using var context = Open(request, out var identifier);
        var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing writeNamespaces grants.");
        IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grants);
        var fields = request["fields"]?.Deserialize<IcebergSortFieldSpec[]>(JsonSerializerOptions.Web)
            ?? throw new ArgumentException("Missing Iceberg sort order fields.");
        string expectedUuidStr = request["expectedTableUuid"]?.GetValue<string>() ?? throw new ArgumentException("Missing table UUID.");
        if (!Guid.TryParse(expectedUuidStr, out var expectedUuid))
            throw new ArgumentException("Invalid expectedTableUuid.");
        long? expectedSnapshotId = request["expectedSnapshotId"]?.GetValue<long>();
        int expectedSchemaId = request["expectedSchemaId"]?.GetValue<int>() ?? throw new ArgumentException("Missing schema ID.");

        string opFingerprint = MetadataOpFingerprint(new
        {
            action = "remote-sort-order",
            context.Settings.Uri,
            identifier,
            expectedUuid,
            expectedSnapshotId,
            expectedSchemaId,
            fields
        });
        if (TryReplayJournaledOp(operationId, opFingerprint) is { } replayedSort)
            return replayedSort;

        if (context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest)
        {
            using var glue = context.OpenGlueCatalog();
            var priorRecord = await glue.LoadTableRecordAsync(identifier, token);
            var priorMeta = priorRecord.Table.Metadata;
            if (Guid.Parse(priorMeta.TableUuid) != expectedUuid || priorMeta.CurrentSnapshotId != expectedSnapshotId ||
                priorMeta.CurrentSchemaId != expectedSchemaId)
                throw new IcebergConflictException("The Iceberg table identity, snapshot or schema differs from the expected base.");
            var evolved = IcebergSortOrderEvolution.Apply(priorMeta, fields);
            if (ReferenceEquals(evolved, priorMeta))
                return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(priorMeta.TableUuid, priorMeta.CurrentSnapshotId,
                    operationId, priorMeta.DefaultSortOrderId, false, Unchanged: true, Kind: "sort"));
            string baseLoc = priorMeta.Location.TrimEnd('/');
            IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);
            string remoteMetaLoc = $"{baseLoc}/metadata/{Guid.NewGuid():N}.metadata.json";
            var committed = await glue.CommitMetadataAsync(identifier, priorRecord, evolved, remoteMetaLoc,
                writerStorage: context.WriteStorage, cancellationToken: token);
            var committedMeta = committed.Table.Metadata;
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedMeta.TableUuid, committedMeta.CurrentSnapshotId,
                operationId, committedMeta.DefaultSortOrderId, false, Kind: "sort"));
        }

        using var rest = await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: true);
        var loaded = await context.LoadTableAsync(identifier, token);
        var currentMeta = loaded.Metadata;
        if (Guid.Parse(currentMeta.TableUuid) != expectedUuid || currentMeta.CurrentSnapshotId != expectedSnapshotId ||
            currentMeta.CurrentSchemaId != expectedSchemaId)
            throw new IcebergConflictException("The Iceberg table identity, snapshot or schema differs from the expected base.");
        var nextMeta = IcebergSortOrderEvolution.Apply(currentMeta, fields);
        if (ReferenceEquals(nextMeta, currentMeta))
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(currentMeta.TableUuid, currentMeta.CurrentSnapshotId,
                operationId, currentMeta.DefaultSortOrderId, false, Unchanged: true, Kind: "sort"));

        var requirements = new JsonArray(
            new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = currentMeta.TableUuid },
            new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = "main", ["snapshot-id"] = currentMeta.CurrentSnapshotId },
            new JsonObject { ["type"] = "assert-current-schema-id", ["current-schema-id"] = currentMeta.CurrentSchemaId },
            new JsonObject { ["type"] = "assert-default-sort-order-id", ["default-sort-order-id"] = currentMeta.DefaultSortOrderId });
        var updates = new JsonArray();
        bool addedOrder = !currentMeta.SortOrders.Any(o => o.OrderId == nextMeta.DefaultSortOrderId);
        if (addedOrder)
        {
            var nextRoot = JsonNode.Parse(nextMeta.RawJson.GetRawText())!.AsObject();
            var newOrder = nextRoot["sort-orders"]!.AsArray()
                .Single(o => o!["order-id"]!.GetValue<int>() == nextMeta.DefaultSortOrderId)!.DeepClone();
            updates.Add(new JsonObject { ["action"] = "add-sort-order", ["sort-order"] = newOrder });
            updates.Add(new JsonObject { ["action"] = "set-default-sort-order", ["sort-order-id"] = -1 });
        }
        else
        {
            updates.Add(new JsonObject { ["action"] = "set-default-sort-order", ["sort-order-id"] = nextMeta.DefaultSortOrderId });
        }
        var committedRest = await rest.CommitUpdatesAsync(identifier, requirements, updates, token);
        return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedRest.TableUuid, committedRest.CurrentSnapshotId,
            operationId, committedRest.DefaultSortOrderId, false, Kind: "sort"));
    }

    internal static async Task<string> UpdatePropertiesAsync(JsonObject request, Guid operationId, CancellationToken token)
    {
        if (!request.ContainsKey("expectedSnapshotId"))
            throw new ArgumentException("Missing expected snapshot ID.");
        using var context = Open(request, out var identifier);
        var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing writeNamespaces grants.");
        IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grants);
        string expectedUuidStr = request["expectedTableUuid"]?.GetValue<string>() ?? throw new ArgumentException("Missing table UUID.");
        if (!Guid.TryParse(expectedUuidStr, out var expectedUuid))
            throw new ArgumentException("Invalid expectedTableUuid.");
        long? expectedSnapshotId = request["expectedSnapshotId"]?.GetValue<long>();
        var propUpdates = request["updates"]?.Deserialize<Dictionary<string, string>>();
        var propRemovals = request["removals"]?.Deserialize<string[]>();

        string opFingerprint = MetadataOpFingerprint(new
        {
            action = "remote-properties",
            context.Settings.Uri,
            identifier,
            expectedUuid,
            expectedSnapshotId,
            updates = propUpdates?.OrderBy(kv => kv.Key, StringComparer.Ordinal).ToArray(),
            removals = propRemovals?.OrderBy(k => k, StringComparer.Ordinal).ToArray()
        });
        if (TryReplayJournaledOp(operationId, opFingerprint) is { } replayedProps)
            return replayedProps;

        if (context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest)
        {
            using var glue = context.OpenGlueCatalog();
            var priorRecord = await glue.LoadTableRecordAsync(identifier, token);
            var priorMeta = priorRecord.Table.Metadata;
            if (Guid.Parse(priorMeta.TableUuid) != expectedUuid || priorMeta.CurrentSnapshotId != expectedSnapshotId)
                throw new IcebergConflictException("The Iceberg table identity or snapshot differs from the expected base.");
            var evolved = IcebergPropertiesEvolution.Apply(priorMeta, propUpdates, propRemovals);
            if (ReferenceEquals(evolved, priorMeta))
                return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(priorMeta.TableUuid, priorMeta.CurrentSnapshotId,
                    operationId, 0, false, Unchanged: true, Kind: "properties"));
            string baseLoc = priorMeta.Location.TrimEnd('/');
            IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);
            string remoteMetaLoc = $"{baseLoc}/metadata/{Guid.NewGuid():N}.metadata.json";
            var committed = await glue.CommitMetadataAsync(identifier, priorRecord, evolved, remoteMetaLoc,
                writerStorage: context.WriteStorage, cancellationToken: token);
            var committedMeta = committed.Table.Metadata;
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedMeta.TableUuid, committedMeta.CurrentSnapshotId,
                operationId, 0, false, Kind: "properties"));
        }

        using var rest = await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: true);
        var loaded = await context.LoadTableAsync(identifier, token);
        var currentMeta = loaded.Metadata;
        if (Guid.Parse(currentMeta.TableUuid) != expectedUuid || currentMeta.CurrentSnapshotId != expectedSnapshotId)
            throw new IcebergConflictException("The Iceberg table identity or snapshot differs from the expected base.");
        var evolvedCheck = IcebergPropertiesEvolution.Apply(currentMeta, propUpdates, propRemovals);
        if (ReferenceEquals(evolvedCheck, currentMeta))
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(currentMeta.TableUuid, currentMeta.CurrentSnapshotId,
                operationId, 0, false, Unchanged: true, Kind: "properties"));
        var (requirements, restUpdates) = IcebergPropertiesEvolution.BuildRestUpdates(currentMeta, propUpdates, propRemovals);
        var committedRest = await rest.CommitUpdatesAsync(identifier, requirements, restUpdates, token);
        return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(committedRest.TableUuid, committedRest.CurrentSnapshotId,
            operationId, 0, false, Kind: "properties"));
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

        using var rest = await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: IsMutatingCatalogAction(op));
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
                if (nsProps is not null && context.Settings.Storage is IcebergRemoteS3Storage propS3)
                {
                    foreach (var kv in nsProps)
                    {
                        if (string.Equals(kv.Key, "location", StringComparison.OrdinalIgnoreCase))
                            IcebergRemoteReadFactory.RequireAllowedS3Location(kv.Value, propS3);
                    }
                }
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
            {
                bool purge = (request["purge"]?.GetValue<bool>() ?? false) || context.Settings.S3TableBucketArn is not null;
                await rest.DropTableAsync(identifier, purge, token);
                return "{}";
            }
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
                if (table.Metadata.FormatVersion == 3)
                {
                    return JsonSerializer.Serialize(new
                    {
                        tableUuid = table.Metadata.TableUuid,
                        formatVersion = 3,
                        unchanged = true
                    }, JsonSerializerOptions.Web);
                }
                var (reqs, updates) = IcebergFormatUpgrade.BuildRestUpgradeToV3(table.Metadata);
                var updated = await rest.CommitUpdatesAsync(identifier, reqs, updates, token);
                return JsonSerializer.Serialize(new
                {
                    tableUuid = updated.TableUuid,
                    formatVersion = updated.FormatVersion,
                    unchanged = false
                }, JsonSerializerOptions.Web);
            }
            default:
                throw new ArgumentException($"Unknown remote catalogAction '{op}'.");
        }
    }

    private static bool IsMutatingCatalogAction(string op) =>
        op is "createNamespace" or "dropNamespace" or "createTable" or "dropTable" or "renameTable"
            or "upgradeFormatVersion" or "s3TablesCreateBucket" or "s3TablesDeleteBucket"
            or "s3TablesCreateNamespace" or "s3TablesDeleteNamespace" or "s3TablesDeleteTable"
            or "s3TablesRenameTable" or "s3TablesPutMaintenanceConfig"
            or "s3TablesPutBucketMaintenanceConfig" or "s3TablesPutBucketEncryption";

    private static void AuthorizeRemoteCatalogAction(string op, string[] identifier, JsonObject request)
    {
        if (!IsMutatingCatalogAction(op)) return;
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
            case "s3TablesPutMaintenanceConfig":
            {
                string nsName = request["namespaceName"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespaceName.");
                if (string.IsNullOrWhiteSpace(nsName)) throw new ArgumentException("Missing namespaceName.");
                RequireNamespaceGrant(allowed, nsName);
                break;
            }
            case "s3TablesRenameTable":
            {
                string nsName = request["namespaceName"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespaceName.");
                if (string.IsNullOrWhiteSpace(nsName)) throw new ArgumentException("Missing namespaceName.");
                RequireNamespaceGrant(allowed, nsName);
                if (request["newNamespaceName"]?.GetValue<string>() is { Length: > 0 } destNs)
                    RequireNamespaceGrant(allowed, destNs);
                break;
            }
            case "s3TablesCreateBucket":
            case "s3TablesDeleteBucket":
            case "s3TablesPutBucketMaintenanceConfig":
            case "s3TablesPutBucketEncryption":
                break;
        }
    }

    private static void RequireNamespaceGrant(HashSet<string> allowed, string targetNamespace)
    {
        if (!IcebergRemoteReadFactory.IsNamespaceAuthorized(targetNamespace, allowed))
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
            {
                string dbName = string.Join('.', identifier);
                await foreach (var _ in glue.ListTablesAsync(dbName, icebergOnly: false, maxResults: 1, cancellationToken: token))
                    throw new IcebergConflictException($"Cannot drop non-empty Glue database '{dbName}'.");
                await glue.DeleteDatabaseAsync(dbName, token);
                return "{}";
            }
            case "namespaceExists":
                return JsonSerializer.Serialize(await glue.DatabaseExistsAsync(string.Join('.', identifier), token));
            case "tableExists":
                return JsonSerializer.Serialize(await glue.TableExistsAsync(identifier, token));
            case "dropTable":
                if (request["purge"]?.GetValue<bool>() == true)
                    throw new NotSupportedException("Glue RPC DROP TABLE PURGE is not supported; omit PURGE to unregister the Glue table.");
                await glue.DeleteTableAsync(identifier, token);
                return "{}";
            case "renameTable":
            {
                var dest = request["destination"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing destination identifier.");
                await glue.RenameTableAsync(identifier, dest, token);
                return "{}";
            }
            case "createTable":
            {
                var schemaNode = request["schema"]?.AsObject() ?? throw new ArgumentException("Missing schema object.");
                var s3 = context.Settings.Storage as IcebergRemoteS3Storage
                    ?? throw new NotSupportedException("Glue table creation requires S3 storage.");
                string? location = request["location"]?.GetValue<string>();
                if (string.IsNullOrWhiteSpace(location))
                {
                    var db = await glue.GetDatabaseAsync(identifier[0], token);
                    location = !string.IsNullOrWhiteSpace(db.LocationUri)
                        ? $"{db.LocationUri.TrimEnd('/')}/{identifier[1]}"
                        : !string.IsNullOrWhiteSpace(context.Settings.Warehouse)
                            ? $"{context.Settings.Warehouse.TrimEnd('/')}/{identifier[0]}/{identifier[1]}"
                            : $"{s3.AllowedLocations[0].TrimEnd('/')}/{identifier[0]}/{identifier[1]}";
                }
                else
                {
                    location = location.TrimEnd('/');
                }
                IcebergRemoteReadFactory.RequireAllowedS3Location(location, s3);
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
                }
                tableProps.Remove("format-version");
                var initialMeta = IcebergGlueCatalog.CreateInitialMetadata(location, schemaNode.ToJsonString(), null, fmtVer, tableProps);
                string metaLoc = $"{location}/metadata/00000-{Guid.NewGuid():N}.metadata.json";
                var created = await glue.CreateTableAsync(identifier, initialMeta, metaLoc,
                    writerStorage: context.WriteStorage, cancellationToken: token);
                return JsonSerializer.Serialize(new
                {
                    tableUuid = created.Table.Metadata.TableUuid,
                    metadataLocation = created.Table.MetadataLocation,
                    formatVersion = created.Table.Metadata.FormatVersion
                }, JsonSerializerOptions.Web);
            }
            case "upgradeFormatVersion":
            {
                if (request["targetFormatVersion"]?.GetValue<int>() is { } targetFmt && targetFmt != 3)
                    throw new NotSupportedException("Only upgrades to Iceberg format version 3 are supported.");
                string? expectedUuid = request["expectedTableUuid"]?.GetValue<string>();
                if (expectedUuid is not null && !Guid.TryParseExact(expectedUuid, "D", out _))
                    throw new ArgumentException("Invalid expectedTableUuid.");
                var priorRecord = await glue.LoadTableRecordAsync(identifier, token);
                var priorMeta = priorRecord.Table.Metadata;
                if (expectedUuid is not null &&
                    !string.Equals(priorMeta.TableUuid, expectedUuid, StringComparison.OrdinalIgnoreCase))
                    throw new IcebergConflictException("Glue table UUID does not match expectedTableUuid.");
                var upgraded = IcebergFormatUpgrade.UpgradeToV3(priorMeta);
                bool unchanged = ReferenceEquals(upgraded, priorMeta);
                if (!unchanged)
                {
                    string baseLoc = priorMeta.Location.TrimEnd('/');
                    IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);
                    string remoteMetaLoc = $"{baseLoc}/metadata/{Guid.NewGuid():N}.metadata.json";
                    var committed = await glue.CommitMetadataAsync(identifier, priorRecord, upgraded, remoteMetaLoc,
                        writerStorage: context.WriteStorage, cancellationToken: token);
                    upgraded = committed.Table.Metadata;
                }
                return JsonSerializer.Serialize(new
                {
                    tableUuid = upgraded.TableUuid,
                    formatVersion = upgraded.FormatVersion,
                    unchanged
                }, JsonSerializerOptions.Web);
            }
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
            case "s3TablesGetTable":
                return JsonSerializer.Serialize(await cp.GetTableAsync(
                    request["namespaceName"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespaceName."),
                    request["name"]?.GetValue<string>() ?? throw new ArgumentException("Missing table name."), token), JsonSerializerOptions.Web);
            case "s3TablesRenameTable":
                await cp.RenameTableAsync(
                    request["namespaceName"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespaceName."),
                    request["name"]?.GetValue<string>() ?? throw new ArgumentException("Missing table name."),
                    request["newNamespaceName"]?.GetValue<string>(),
                    request["newName"]?.GetValue<string>(),
                    request["versionToken"]?.GetValue<string>(), token);
                return "{}";
            case "s3TablesGetMaintenanceConfig":
                return JsonSerializer.Serialize(await cp.GetTableMaintenanceConfigurationAsync(
                    request["namespaceName"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespaceName."),
                    request["name"]?.GetValue<string>() ?? throw new ArgumentException("Missing table name."), token), JsonSerializerOptions.Web);
            case "s3TablesPutMaintenanceConfig":
                await cp.PutTableMaintenanceConfigurationAsync(
                    request["namespaceName"]?.GetValue<string>() ?? throw new ArgumentException("Missing namespaceName."),
                    request["name"]?.GetValue<string>() ?? throw new ArgumentException("Missing table name."),
                    request["maintenanceType"]?.GetValue<string>() ?? throw new ArgumentException("Missing maintenanceType."),
                    request["value"]?.AsObject() ?? throw new ArgumentException("Missing value object."), token);
                return "{}";
            case "s3TablesGetBucketMaintenanceConfig":
                return JsonSerializer.Serialize(await cp.GetTableBucketMaintenanceConfigurationAsync(bucketArn, token), JsonSerializerOptions.Web);
            case "s3TablesPutBucketMaintenanceConfig":
                await cp.PutTableBucketMaintenanceConfigurationAsync(
                    request["maintenanceType"]?.GetValue<string>() ?? throw new ArgumentException("Missing maintenanceType."),
                    request["value"]?.AsObject() ?? throw new ArgumentException("Missing value object."),
                    bucketArn, token);
                return "{}";
            case "s3TablesGetBucketEncryption":
                return JsonSerializer.Serialize(await cp.GetTableBucketEncryptionAsync(bucketArn, token), JsonSerializerOptions.Web);
            case "s3TablesPutBucketEncryption":
                await cp.PutTableBucketEncryptionAsync(
                    request["sseAlgorithm"]?.GetValue<string>() ?? throw new ArgumentException("Missing sseAlgorithm."),
                    request["kmsKeyArn"]?.GetValue<string>(),
                    bucketArn, token);
                return "{}";
            default:
                throw new ArgumentException($"Unknown S3 Tables control-plane action '{op}'.");
        }
    }
}
