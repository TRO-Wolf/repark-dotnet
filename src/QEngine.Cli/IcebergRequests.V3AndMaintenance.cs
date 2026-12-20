using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;

namespace QEngine.Cli;

internal static partial class IcebergRequests
{
    internal static async Task<string> FormatUpgradeAsync(JsonObject request, CancellationToken token)
    {
        if (request["remote"] is not null)
            return await IcebergRemoteRequests.FormatUpgradeAsync(request, Operation(request), token);
        var catalog = Writable(request);
        var identifier = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier.");
        int targetVersion = request["targetFormatVersion"]?.GetValue<int>() ?? 3;
        var receipt = await catalog.UpgradeFormatVersionAsync(identifier, Operation(request), targetVersion,
            request["expectedTableUuid"]?.GetValue<string>(), token);
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }

    internal static async Task<string> RefAsync(JsonObject request, CancellationToken token)
    {
        if (request["remote"] is not null)
            return await IcebergRemoteRequests.RefAsync(request, Operation(request), token);
        var catalog = Writable(request);
        var identifier = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier.");
        string op = request["refAction"]?.GetValue<string>() ?? throw new ArgumentException("Missing refAction.");
        var operationId = Operation(request);
        string? expectedUuid = request["expectedTableUuid"]?.GetValue<string>();
        IcebergRefOptions? refOptions = request["refOptions"]?.Deserialize<IcebergRefOptions>(JsonSerializerOptions.Web);

        IcebergWriteReceipt receipt = op switch
        {
            "createBranch" => await catalog.CreateBranchAsync(identifier, operationId,
                RequiredString(request, "name"), RequiredLong(request, "snapshotId"), expectedUuid, refOptions, token),
            "replaceBranch" => await catalog.ReplaceBranchAsync(identifier, operationId,
                RequiredString(request, "name"), RequiredLong(request, "snapshotId"), expectedUuid, refOptions, token),
            "dropBranch" => await catalog.DropBranchAsync(identifier, operationId,
                RequiredString(request, "name"), request["ifExists"]?.GetValue<bool>() ?? false, expectedUuid, token),
            "createTag" => await catalog.CreateTagAsync(identifier, operationId,
                RequiredString(request, "name"), RequiredLong(request, "snapshotId"), expectedUuid,
                request["maxRefAgeMs"]?.GetValue<long>(), token),
            "replaceTag" => await catalog.ReplaceTagAsync(identifier, operationId,
                RequiredString(request, "name"), RequiredLong(request, "snapshotId"), expectedUuid,
                request["maxRefAgeMs"]?.GetValue<long>(), token),
            "dropTag" => await catalog.DropTagAsync(identifier, operationId,
                RequiredString(request, "name"), request["ifExists"]?.GetValue<bool>() ?? false, expectedUuid, token),
            "fastForward" => await catalog.FastForwardBranchAsync(identifier, operationId,
                RequiredString(request, "fromBranch"), RequiredString(request, "toBranch"), expectedUuid, token),
            "rollbackToSnapshot" => await catalog.RollbackToSnapshotAsync(identifier, operationId,
                RequiredLong(request, "snapshotId"), request["branch"]?.GetValue<string>() ?? "main",
                request["requireAncestor"]?.GetValue<bool>() ?? true, expectedUuid, token),
            "rollbackToTimestamp" => await catalog.RollbackToTimestampAsync(identifier, operationId,
                RequiredLong(request, "timestampMs"), request["branch"]?.GetValue<string>() ?? "main", expectedUuid, token),
            "cherryPick" => await catalog.CherryPickAsync(identifier, operationId,
                RequiredLong(request, "snapshotId"), expectedUuid, token),
            _ => throw new ArgumentException($"Unknown Iceberg refAction '{op}'.")
        };
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }

    internal static async Task<string> SortOrderAsync(JsonObject request, CancellationToken token)
    {
        if (request["remote"] is not null)
            return await IcebergRemoteRequests.EvolveSortOrderAsync(request, Operation(request), token);
        if (!request.ContainsKey("expectedSnapshotId"))
            throw new ArgumentException("Missing expected snapshot ID.");
        var fields = request["fields"]?.Deserialize<IcebergSortFieldSpec[]>(JsonSerializerOptions.Web)
            ?? throw new ArgumentException("Missing Iceberg sort order fields.");
        var evolution = new IcebergSortOrderEvolutionRequest(
            request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier."),
            Operation(request),
            request["expectedTableUuid"]?.GetValue<string>() ?? throw new ArgumentException("Missing table UUID."),
            request["expectedSnapshotId"]?.GetValue<long>(),
            request["expectedSchemaId"]?.GetValue<int>() ?? throw new ArgumentException("Missing schema ID."),
            fields);
        var receipt = await Writable(request).EvolveSortOrderAsync(evolution, token);
        return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
    }

    internal static async Task<string> DeleteAsync(JsonObject request, Relation? equalityKeys, EngineOptions engineOptions, CancellationToken token)
    {
        var identifier = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier.");
        string deleteKind = request["deleteKind"]?.GetValue<string>() ?? throw new ArgumentException("Missing deleteKind.");
        string expectedUuid = request["expectedTableUuid"]?.GetValue<string>() ?? throw new ArgumentException("Missing expectedTableUuid.");
        long? expectedSnapshotId = request["expectedSnapshotId"]?.GetValue<long>();
        var commitReq = new IcebergDeleteCommitRequest(identifier, Operation(request), expectedUuid, expectedSnapshotId,
            Branch: request["branch"]?.GetValue<string>());

        IDisposable? remoteOwner = null;
        IIcebergDeleteCatalog catalog;
        if (request["remote"] is not null)
        {
            var settings = IcebergRemoteReadFactory.Parse(request["remote"]!.Deserialize<JsonElement>());
            var grants = request["writeNamespaces"]?.Deserialize<string[]>() ?? throw new UnauthorizedAccessException("Missing namespace grant.");
            if (settings.GlueCatalogId is not null && !settings.GlueUseRest)
            {
                var glueWriter = await IcebergGlueWriter.OpenFromContextAsync(settings, identifier, grants, readOnly: false, token);
                remoteOwner = glueWriter;
                catalog = glueWriter;
            }
            else
            {
                var restWriter = await IcebergRestWriter.OpenAsync(settings, identifier, grants, token);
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
            IcebergWriteReceipt receipt = deleteKind switch
            {
                "position" => await CommitPositionDeletesAsync(catalog, commitReq, request, token),
                "deletionVector" => await CommitDeletionVectorsAsync(catalog, commitReq, request, token),
                "predicate" => await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(catalog, commitReq,
                    ParsePredicate(request["predicate"], request["targetAlias"]?.GetValue<string>()), engineOptions, token),
                "equality" => await CommitEqualityDeletesAsync(catalog, commitReq, request,
                    equalityKeys ?? throw new ArgumentException("Equality delete requires an input relation."), engineOptions, token),
                _ => throw new ArgumentException($"Unknown Iceberg deleteKind '{deleteKind}'.")
            };
            return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
        }
    }

    private static Task<IcebergWriteReceipt> CommitPositionDeletesAsync(IIcebergDeleteCatalog catalog,
        IcebergDeleteCommitRequest commitReq, JsonObject request, CancellationToken token)
    {
        var entries = ParseDeletePositions(request["positions"]);
        var req = commitReq with { IntentFingerprint = PositionsFingerprint("position", entries) };
        return catalog.CommitDeletesAsync(req, (tbl, dataDir, _, ct) =>
            IcebergDeleteWriter.WritePositionDeletesAsync(tbl, entries, dataDir, ct), token);
    }

    private static Task<IcebergWriteReceipt> CommitDeletionVectorsAsync(IIcebergDeleteCatalog catalog,
        IcebergDeleteCommitRequest commitReq, JsonObject request, CancellationToken token)
    {
        var entries = ParseDeletePositions(request["positions"]);
        var byFile = new Dictionary<string, IReadOnlyList<long>>(StringComparer.Ordinal);
        foreach (var (fp, pos) in entries)
        {
            if (!byFile.TryGetValue(fp, out var list))
                byFile[fp] = list = new List<long>();
            ((List<long>)list).Add(pos);
        }
        var req = commitReq with { IntentFingerprint = PositionsFingerprint("deletionVector", entries) };
        return catalog.CommitDeletesAsync(req, (tbl, dataDir, snapshotId, ct) =>
            IcebergDeleteWriter.WriteDeletionVectorsAsync(tbl, byFile, dataDir,
                snapshotId, tbl.Metadata.LastSequenceNumber + 1, ct), token);
    }

    private static string PositionsFingerprint(string kind, List<(string FilePath, long Pos)> entries)
    {
        var sorted = entries.OrderBy(p => p.FilePath, StringComparer.Ordinal).ThenBy(p => p.Pos).Distinct()
            .Select(p => new { p.FilePath, p.Pos }).ToArray();
        return Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(
            JsonSerializer.SerializeToUtf8Bytes(new { kind, positions = sorted })));
    }

    private static Task<IcebergWriteReceipt> CommitEqualityDeletesAsync(IIcebergDeleteCatalog catalog,
        IcebergDeleteCommitRequest commitReq, JsonObject request, Relation keys, EngineOptions engineOptions, CancellationToken token)
    {
        var equalityIds = request["equalityFieldIds"]?.Deserialize<int[]>()
            ?? throw new ArgumentException("Missing equalityFieldIds.");
        long maxStageBytes = request["maxStageBytes"]?.GetValue<long>() ?? 1L << 30;
        var writeOpts = new IcebergDataWriteOptions
        {
            RowGroupRows = engineOptions.BatchSize,
            RowGroupBytes = Math.Max(1, Math.Min(8L << 20, engineOptions.MaxMemoryBytes / 8)),
            MaxValueBytes = (int)Math.Max(1, Math.Min(1L << 20, engineOptions.MaxMemoryBytes / 16)),
            MaxBoundBytes = (int)Math.Max(1, Math.Min(16L << 10, engineOptions.MaxMemoryBytes / 16)),
            MaxBufferedBytes = Math.Max(1, Math.Min(64L << 20, engineOptions.MaxMemoryBytes / 2)),
            MaxPartitionKeyBytes = Math.Max(1, Math.Min(16L << 20, engineOptions.MaxMemoryBytes / 8)),
            MaxPartitions = Math.Max(1, Math.Min(1024, engineOptions.MaxStateRows)),
            MaxStageBytes = maxStageBytes
        };
        return catalog.CommitDeletesAsync(commitReq, (tbl, dataDir, _, ct) =>
        {
            var spec = tbl.Metadata.PartitionSpecs.Single(s => s.SpecId == tbl.Metadata.DefaultSpecId);
            return Task.FromResult(IcebergDeleteWriter.WriteEqualityDeletes(keys, tbl.Metadata.CurrentSchema, spec, equalityIds, dataDir,
                cancellationToken: ct, options: writeOpts));
        }, token);
    }

    private static List<(string FilePath, long Pos)> ParseDeletePositions(JsonNode? node)
    {
        if (node is not JsonArray arr) throw new ArgumentException("Missing positions array.");
        var result = new List<(string, long)>(arr.Count);
        foreach (var item in arr)
        {
            if (item is not JsonObject obj) throw new ArgumentException("Expected {filePath, pos} position entry.");
            string fp = obj["filePath"]?.GetValue<string>() ?? throw new ArgumentException("Missing filePath.");
            long pos = obj["pos"]?.GetValue<long>() ?? throw new ArgumentException("Missing pos.");
            result.Add((fp, pos));
        }
        return result;
    }

    internal static async Task<string> MaintenanceAsync(JsonObject request, CancellationToken token)
    {
        if (request["remote"] is not null)
            return await IcebergRemoteRequests.MaintenanceAsync(request, token);
        bool hasApply = request.ContainsKey("apply");
        bool apply = request["apply"]?.GetValue<bool>() ?? false;
        string kind = request["maintenanceKind"]?.GetValue<string>() ?? throw new ArgumentException("Missing maintenanceKind.");
        var identifier = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier.");
        var catalog = apply ? Writable(request) : LocalTarget(request).Catalog;
        if (kind == "expiration")
        {
            long olderThanMs = RequiredLong(request, "olderThanMs");
            int retainLast = request["retainLast"]?.GetValue<int>() ?? 1;
            long[]? pins = request["pinnedSnapshotIds"]?.Deserialize<long[]>();
            long? nowMs = request["nowMs"]?.GetValue<long>();
            var opts = new IcebergExpirationDryRunOptions(olderThanMs, retainLast, pins, NowMs: nowMs);
            if (!hasApply)
            {
                var plan = await catalog.PlanSnapshotExpirationAsync(identifier, opts, token);
                return JsonSerializer.Serialize(plan, JsonSerializerOptions.Web);
            }
            Guid? opId = request["operationId"]?.Deserialize<Guid>();
            var res = await catalog.ExpireSnapshotsAsync(identifier, opts, apply: apply, operationId: opId, cancellationToken: token);
            return JsonSerializer.Serialize(res, JsonSerializerOptions.Web);
        }
        if (kind == "orphans")
        {
            long olderThanMs = RequiredLong(request, "olderThanMs");
            int maxScanned = request["maxScannedFiles"]?.GetValue<int>() ?? 500_000;
            var opts = new IcebergOrphanDryRunOptions(olderThanMs, maxScanned);
            if (!hasApply)
            {
                var plan = await catalog.PlanOrphanFilesAsync(identifier, opts, token);
                return JsonSerializer.Serialize(plan, JsonSerializerOptions.Web);
            }
            var res = await catalog.RemoveOrphanFilesAsync(identifier, opts, apply: apply, cancellationToken: token);
            return JsonSerializer.Serialize(res, JsonSerializerOptions.Web);
        }
        throw new ArgumentException($"Unknown Iceberg maintenanceKind '{kind}'.");
    }

    internal static async Task<(Relation Relation, IDisposable? Owner)> MetadataTableAsync(JsonObject request, CancellationToken token)
    {
        string metadataTable = RequiredString(request, "metadataTable");
        long? snapshotId = request["snapshotId"]?.GetValue<long>();
        string? reference = request["reference"]?.GetValue<string>();
        if (request["remote"] is not null)
        {
            var context = IcebergRemoteRequests.Open(request, out var remoteId);
            try
            {
                var remoteTable = await context.LoadTableAsync(remoteId, token);
                return (QueryEngine.BindIcebergMetadataTable(remoteTable, metadataTable, snapshotId, reference), context);
            }
            catch
            {
                context.Dispose();
                throw;
            }
        }
        var (catalog, identifier) = LocalTarget(request);
        var table = await catalog.LoadTableAsync(identifier, token);
        return (QueryEngine.BindIcebergMetadataTable(table, metadataTable, snapshotId, reference), null);
    }

    private static JsonElement ParsePredicate(JsonNode? node, string? targetAlias = null) => node switch
    {
        JsonObject expression => JsonSerializer.SerializeToElement(expression),
        JsonValue value when value.TryGetValue<string>(out var sql) => JsonSerializer.SerializeToElement(SqlPlanner.ParsePredicate(sql, targetAlias)),
        _ => throw new ArgumentException("Missing or invalid predicate.")
    };

    private static string RequiredString(JsonObject obj, string key) =>
        obj[key]?.GetValue<string>() ?? throw new ArgumentException($"Missing required field '{key}'.");

    private static long RequiredLong(JsonObject obj, string key) =>
        obj[key]?.GetValue<long>() ?? throw new ArgumentException($"Missing required field '{key}'.");
}
