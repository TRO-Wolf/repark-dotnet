using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;

namespace QEngine.Cli;

internal static partial class IcebergRemoteRequests
{
    internal static async Task<string> CompactAsync(JsonObject request, Guid operationId, EngineOptions engineOptions, CancellationToken token)
    {
        if (!request.ContainsKey("expectedSnapshotId"))
            throw new ArgumentException("Missing expected snapshot ID.");
        using var context = Open(request, out var identifier);
        var grants = request["writeNamespaces"]?.Deserialize<string[]>()
            ?? throw new UnauthorizedAccessException("Missing writeNamespaces grants.");
        IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grants);
        var limits = request["limits"]?.Deserialize<IcebergCompactionOptions>(JsonSerializerOptions.Web)
            ?? throw new ArgumentException("Missing Iceberg compaction limits.");
        string expectedUuidStr = request["expectedTableUuid"]?.GetValue<string>()
            ?? throw new ArgumentException("Missing table UUID.");
        if (!Guid.TryParse(expectedUuidStr, out var expectedUuid))
            throw new ArgumentException("Invalid expectedTableUuid.");
        long? expectedSnapshotId = request["expectedSnapshotId"]?.GetValue<long>();
        int expectedSchemaId = request["expectedSchemaId"]?.GetValue<int>()
            ?? throw new ArgumentException("Missing schema ID.");

        string opFingerprint = MetadataOpFingerprint(new
        {
            action = "remote-compact",
            context.Settings.Uri,
            identifier,
            expectedUuid,
            expectedSnapshotId,
            expectedSchemaId,
            limits
        });
        if (TryReplayJournaledOp(operationId, opFingerprint) is { } replayed)
            return replayed;

        bool isGlueRpc = context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest;
        using var glue = isGlueRpc ? context.OpenGlueCatalog() : null;
        using var rest = isGlueRpc ? null : await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: true);

        IcebergGlueTableRecord? glueRecord = null;
        IcebergTable table;
        IcebergS3FileIO writeStorage;
        if (isGlueRpc)
        {
            glueRecord = await glue!.LoadTableRecordAsync(identifier, token);
            table = glueRecord.Table;
            writeStorage = context.WriteStorage ?? throw new UnauthorizedAccessException("Glue compaction requires writable S3 storage.");
        }
        else
        {
            (table, writeStorage) = await context.LoadTableWithWriteStorageAsync(identifier, token);
        }

        var metadata = table.Metadata;
        if (Guid.Parse(metadata.TableUuid) != expectedUuid ||
            metadata.CurrentSnapshotId != expectedSnapshotId ||
            metadata.CurrentSchemaId != expectedSchemaId)
            throw new IcebergConflictException("Compaction target identity, snapshot or schema changed from its expected base.");

        var plan = await IcebergCompactionPlan.CreateAsync(table, limits, token);
        if (plan.IsNoOp)
        {
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(
                metadata.TableUuid, metadata.CurrentSnapshotId, operationId, 0, false,
                Unchanged: true, Kind: "compaction"));
        }

        string baseLoc = metadata.Location.TrimEnd('/');
        if (!context.Settings.RequestVendedCredentials &&
            !(context.Settings.S3TableBucketArn is not null && IcebergRestCatalog.IsDedicatedS3TablesLocation(baseLoc)))
            IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);

        string tempRoot = IcebergScratchDirectory.CreateSubdirectory(
            (context.Settings.Storage as IcebergRemoteS3Storage)?.ScratchDirectory, "qengine-remote-compact-").FullName;
        string dataDir = Path.Combine(tempRoot, "data");
        string metaDir = Path.Combine(tempRoot, "metadata");
        Directory.CreateDirectory(dataDir);
        Directory.CreateDirectory(metaDir);
        var uploadedKeys = new List<string>();
        bool committed = false;
        try
        {
            var staged = IcebergCompaction.Rewrite(plan, dataDir, token, engineOptions);
            long totalRows = staged.Files.Sum(f => f.RecordCount);
            var uploadBatch = new List<(string Destination, string SourcePath, byte[] Sha256)>();
            var remoteDataFiles = new List<IcebergDataFile>(staged.Files.Count);

            foreach (var localFile in staged.Files)
            {
                string localPath = new Uri(localFile.FilePath).LocalPath;
                string remoteUri = $"{baseLoc}/data/{Guid.NewGuid():N}.parquet";
                byte[] hash = await ComputeFileSha256Async(localPath, token);
                uploadBatch.Add((remoteUri, localPath, hash));
                uploadedKeys.Add(remoteUri);
                remoteDataFiles.Add(localFile with { FilePath = remoteUri });
            }

            var artifacts = new List<string>();
            var commit = new IcebergCompactionCommit(plan, table.Files, metaDir, artifacts,
                remoteMetadataRoot: $"{baseLoc}/metadata");
            var stagedCommit = await commit.StageRemoteAsync(operationId, remoteDataFiles, writeMetadataFile: isGlueRpc, token);

            foreach (var (localPath, remoteUri) in stagedCommit.RemoteArtifacts)
            {
                byte[] hash = await ComputeFileSha256Async(localPath, token);
                uploadBatch.Add((remoteUri, localPath, hash));
                uploadedKeys.Add(remoteUri);
            }

            await writeStorage.UploadPlannedAsync(uploadBatch, token);

            if (isGlueRpc)
            {
                _ = await glue!.CommitMetadataAsync(identifier, glueRecord!, stagedCommit.UpdatedMetadata,
                    stagedCommit.MetadataLocation!, writerStorage: null, cancellationToken: token);
            }
            else
            {
                var requirements = new JsonArray(
                    new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = metadata.TableUuid },
                    new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = "main", ["snapshot-id"] = metadata.CurrentSnapshotId },
                    new JsonObject { ["type"] = "assert-current-schema-id", ["current-schema-id"] = metadata.CurrentSchemaId });
                var updates = new JsonArray(
                    new JsonObject { ["action"] = "add-snapshot", ["snapshot"] = stagedCommit.AddedSnapshotJson.DeepClone() },
                    IcebergRefOperations.BuildSetRefUpdate("main", "branch", stagedCommit.SnapshotId,
                        metadata.References.TryGetValue("main", out var prevMain)
                            ? new IcebergRefOptions(prevMain.MinSnapshotsToKeep, prevMain.MaxSnapshotAgeMs, prevMain.MaxRefAgeMs) : null));
                _ = await rest!.CommitUpdatesAsync(identifier, requirements, updates, token);
            }

            committed = true;
            var receipt = new IcebergWriteReceipt(metadata.TableUuid, stagedCommit.SnapshotId, operationId,
                totalRows, false, Kind: "compaction", InputFiles: plan.SelectedFiles.Count, OutputFiles: remoteDataFiles.Count);
            return RecordAndSerializeOp(operationId, opFingerprint, receipt);
        }
        finally
        {
            if (!committed)
            {
                foreach (var uri in uploadedKeys)
                    try { await writeStorage.DeleteObjectAsync(uri, CancellationToken.None); } catch { }
            }
            try { Directory.Delete(tempRoot, recursive: true); } catch { }
        }
    }

    internal static async Task<string> CherryPickRemoteAsync(
        IcebergRemoteReadContext context, string[] identifier, Guid operationId, string opFingerprint,
        long snapshotId, string? expectedUuid, CancellationToken token)
    {
        bool isGlueRpc = context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest;
        using var glue = isGlueRpc ? context.OpenGlueCatalog() : null;
        using var rest = isGlueRpc ? null : await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: true);

        IcebergGlueTableRecord? glueRecord = null;
        IcebergTable table;
        IcebergS3FileIO? writeStorage = null;
        if (isGlueRpc)
        {
            glueRecord = await glue!.LoadTableRecordAsync(identifier, token);
            table = glueRecord.Table;
            writeStorage = context.WriteStorage;
        }
        else
        {
            (table, writeStorage) = await context.LoadTableWithWriteStorageAsync(identifier, token);
        }

        var priorMeta = table.Metadata;
        if (expectedUuid is not null && !string.Equals(priorMeta.TableUuid, expectedUuid, StringComparison.OrdinalIgnoreCase))
            throw new IcebergConflictException("Remote table UUID does not match expectedTableUuid.");

        string baseLoc = priorMeta.Location.TrimEnd('/');
        string tempDir = IcebergScratchDirectory.CreateSubdirectory(
            (context.Settings.Storage as IcebergRemoteS3Storage)?.ScratchDirectory, "qengine-remote-cherry-").FullName;
        var remoteArtifacts = new List<(string LocalPath, string RemoteUri)>();
        bool committed = false;
        try
        {
            var result = await IcebergRefOperations.StageCherryPickAsync(table, snapshotId, operationId, suffix =>
            {
                string fileName = $"{Guid.NewGuid():N}.{suffix}";
                string localPath = Path.Combine(tempDir, fileName);
                string remoteUri = $"{baseLoc}/metadata/{fileName}";
                var fs = new FileStream(localPath, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024, FileOptions.Asynchronous);
                remoteArtifacts.Add((localPath, remoteUri));
                return (remoteUri, (Stream)fs);
            }, token);

            if (ReferenceEquals(result.Metadata, priorMeta))
            {
                return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(
                    priorMeta.TableUuid, priorMeta.CurrentSnapshotId, operationId, 0, false, Unchanged: true, Kind: "ref"));
            }

            if (remoteArtifacts.Count > 0)
            {
                if (writeStorage is null)
                    throw new UnauthorizedAccessException("Non-fast-forward cherry-pick requires writable S3 storage.");
                if (!context.Settings.RequestVendedCredentials &&
                    !(context.Settings.S3TableBucketArn is not null && IcebergRestCatalog.IsDedicatedS3TablesLocation(baseLoc)))
                    IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);
                var uploadBatch = new List<(string Destination, string SourcePath, byte[] Sha256)>(remoteArtifacts.Count);
                foreach (var (localPath, remoteUri) in remoteArtifacts)
                    uploadBatch.Add((remoteUri, localPath, await ComputeFileSha256Async(localPath, token)));
                await writeStorage.UploadPlannedAsync(uploadBatch, token);
            }

            if (isGlueRpc)
            {
                IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);
                string remoteMetaLoc = $"{baseLoc}/metadata/{Guid.NewGuid():N}.metadata.json";
                var updated = await glue!.CommitMetadataAsync(identifier, glueRecord!, result.Metadata, remoteMetaLoc,
                    writerStorage: writeStorage, cancellationToken: token);
                committed = true;
                return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(
                    updated.Table.Metadata.TableUuid, updated.Table.Metadata.CurrentSnapshotId, operationId, 0, false, Kind: "ref"));
            }

            var requirements = new JsonArray(
                new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = priorMeta.TableUuid },
                new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = "main", ["snapshot-id"] = priorMeta.CurrentSnapshotId });
            var updates = new JsonArray();
            if (!result.IsFastForward && result.AddedSnapshotJson is not null)
                updates.Add(new JsonObject { ["action"] = "add-snapshot", ["snapshot"] = result.AddedSnapshotJson.DeepClone() });
            var mainRef = result.Metadata.References["main"];
            updates.Add(IcebergRefOperations.BuildSetRefUpdate("main", "branch", mainRef.SnapshotId,
                new IcebergRefOptions(mainRef.MinSnapshotsToKeep, mainRef.MaxSnapshotAgeMs, mainRef.MaxRefAgeMs)));
            var committedRest = await rest!.CommitUpdatesAsync(identifier, requirements, updates, token);
            committed = true;
            return RecordAndSerializeOp(operationId, opFingerprint, new IcebergWriteReceipt(
                committedRest.TableUuid, committedRest.CurrentSnapshotId, operationId, 0, false, Kind: "ref"));
        }
        finally
        {
            if (!committed && writeStorage is not null)
            {
                foreach (var (_, remoteUri) in remoteArtifacts)
                    try { await writeStorage.DeleteObjectAsync(remoteUri, CancellationToken.None); } catch { }
            }
            try { Directory.Delete(tempDir, recursive: true); } catch { }
        }
    }

    internal static async Task<string> MaintenanceAsync(JsonObject request, CancellationToken token)
    {
        using var context = Open(request, out var identifier);
        string kind = request["maintenanceKind"]?.GetValue<string>() ?? throw new ArgumentException("Missing maintenanceKind.");
        bool apply = request["apply"]?.GetValue<bool>() ?? false;
        if (apply)
        {
            var grants = request["writeNamespaces"]?.Deserialize<string[]>()
                ?? throw new UnauthorizedAccessException("Missing writeNamespaces grants.");
            IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grants);
        }

        bool isS3Tables = context.Settings.S3TableBucketArn is not null;
        bool isGlueRpc = context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest;

        if (kind == "expiration")
        {
            long olderThanMs = request["olderThanMs"]?.GetValue<long>() ?? throw new ArgumentException("Missing olderThanMs.");
            int retainLast = request["retainLast"]?.GetValue<int>() ?? 1;
            long[]? pins = request["pinnedSnapshotIds"]?.Deserialize<long[]>();
            long? nowMs = request["nowMs"]?.GetValue<long>();
            var opts = new IcebergExpirationDryRunOptions(olderThanMs, retainLast, pins, NowMs: nowMs);

            if (isS3Tables && !apply)
            {
                var s3tTable = await context.LoadTableAsync(identifier, token);
                var emptyPlan = new IcebergOrphanInventory(s3tTable.Metadata.TableUuid, s3tTable.MetadataSha256,
                    olderThanMs, 0, 0, [], 0, false, []);
                if (!request.ContainsKey("apply"))
                    return JsonSerializer.Serialize(emptyPlan, JsonSerializerOptions.Web);
                var dryRun = new IcebergOrphanExecutionResult(emptyPlan, Applied: false, 0, 0,
                    DelegatedToManagedMaintenance: true,
                    ManagedMaintenanceMessage: "AWS S3 Tables manages unreferenced file removal natively (icebergUnreferencedFileRemoval); ListObjectsV2 is not supported on --table-s3 buckets.");
                return JsonSerializer.Serialize(dryRun, JsonSerializerOptions.Web);
            }

            if (isS3Tables && apply)
            {
                var table = await context.LoadTableAsync(identifier, token);
                var detailedS3t = await IcebergMaintenanceInventory.PlanSnapshotExpirationDetailedAsync(table, opts, cancellationToken: token);
                long refNow = nowMs ?? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                int maxAgeHours = (int)Math.Max(1, Math.Ceiling(Math.Max(0, refNow - olderThanMs) / 3_600_000.0));
                Uri? controlEp = request["controlEndpoint"]?.GetValue<string>() is { } ep ? new Uri(ep) : null;
                using var cp = context.OpenS3TablesControlPlane(context.Settings.S3TableBucketArn, controlEp);
                var cfgValue = new JsonObject
                {
                    ["status"] = "enabled",
                    ["settings"] = new JsonObject
                    {
                        ["icebergSnapshotManagement"] = new JsonObject
                        {
                            ["minSnapshotsToKeep"] = Math.Max(1, retainLast),
                            ["maxSnapshotAgeHours"] = maxAgeHours
                        }
                    }
                };
                await cp.PutTableMaintenanceConfigurationAsync(string.Join('.', identifier[..^1]), identifier[^1],
                    "icebergSnapshotManagement", cfgValue, token);
                var delegated = new IcebergExpirationExecutionResult(detailedS3t.Inventory, Applied: true,
                    0, 0, 0, 0, 0, DelegatedToManagedMaintenance: true,
                    ManagedMaintenanceMessage: $"Delegated snapshot expiration to S3 Tables managed icebergSnapshotManagement (minSnapshotsToKeep={Math.Max(1, retainLast)}, maxSnapshotAgeHours={maxAgeHours}).");
                return JsonSerializer.Serialize(delegated, JsonSerializerOptions.Web);
            }

            IcebergGlueTableRecord? glueRec = null;
            using var glue = isGlueRpc ? context.OpenGlueCatalog() : null;
            using var rest = isGlueRpc ? null : await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: apply);
            IcebergTable loadedTable;
            IcebergS3FileIO? writeStorage = null;
            if (isGlueRpc)
            {
                glueRec = await glue!.LoadTableRecordAsync(identifier, token);
                loadedTable = glueRec.Table;
                writeStorage = context.WriteStorage;
            }
            else if (apply)
            {
                (loadedTable, writeStorage) = await context.LoadTableWithWriteStorageAsync(identifier, token);
            }
            else
            {
                loadedTable = await context.LoadTableAsync(identifier, token);
            }

            var detailed = await IcebergMaintenanceInventory.PlanSnapshotExpirationDetailedAsync(loadedTable, opts, cancellationToken: token);
            if (!request.ContainsKey("apply"))
                return JsonSerializer.Serialize(detailed.Inventory, JsonSerializerOptions.Web);
            if (!apply || detailed.Inventory.ExpirableSnapshotIds.Count == 0)
            {
                return JsonSerializer.Serialize(new IcebergExpirationExecutionResult(
                    detailed.Inventory, Applied: false, 0, 0, 0, 0, 0), JsonSerializerOptions.Web);
            }
            if (detailed.Inventory.BlockedByActivity)
                throw new IcebergConflictException("Cannot expire snapshots while active catalog activity exists.");

            if (isGlueRpc)
            {
                var updated = IcebergMaintenanceInventory.BuildExpiredMetadata(loadedTable.Metadata, detailed.Inventory.ExpirableSnapshotIds);
                string baseLoc = loadedTable.Metadata.Location.TrimEnd('/');
                IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);
                string nextMetaLoc = $"{baseLoc}/metadata/{Guid.NewGuid():N}.metadata.json";
                _ = await glue!.CommitMetadataAsync(identifier, glueRec!, updated, nextMetaLoc,
                    writerStorage: writeStorage, cancellationToken: token);
            }
            else
            {
                var reqs = new JsonArray(
                    new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = loadedTable.Metadata.TableUuid },
                    new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = "main", ["snapshot-id"] = loadedTable.Metadata.CurrentSnapshotId });
                var updates = new JsonArray(IcebergMaintenanceInventory.BuildRestRemoveSnapshotsUpdate(detailed.Inventory.ExpirableSnapshotIds));
                _ = await rest!.CommitUpdatesAsync(identifier, reqs, updates, token);
            }

            int delData = 0, delDeletes = 0, delManifests = 0;
            long delBytes = 0;
            if (writeStorage is not null)
            {
                foreach (var (uri, size) in detailed.ReclaimableData)
                    if (await TryDeleteS3Async(writeStorage, uri, token)) { delData++; delBytes = checked(delBytes + size); }
                foreach (var (uri, size) in detailed.ReclaimableDeletes)
                    if (await TryDeleteS3Async(writeStorage, uri, token)) { delDeletes++; delBytes = checked(delBytes + size); }
                foreach (var (uri, size) in detailed.ReclaimableManifests)
                    if (await TryDeleteS3Async(writeStorage, uri, token)) { delManifests++; delBytes = checked(delBytes + size); }
            }
            return JsonSerializer.Serialize(new IcebergExpirationExecutionResult(
                detailed.Inventory, Applied: true, detailed.Inventory.ExpirableSnapshotIds.Count,
                delData, delDeletes, delManifests, delBytes), JsonSerializerOptions.Web);
        }

        if (kind == "orphans")
        {
            long olderThanMs = request["olderThanMs"]?.GetValue<long>() ?? throw new ArgumentException("Missing olderThanMs.");
            int maxScanned = request["maxScannedFiles"]?.GetValue<int>() ?? 500_000;
            var opts = new IcebergOrphanDryRunOptions(olderThanMs, maxScanned);

            if (isS3Tables && !apply)
            {
                var s3tTable = await context.LoadTableAsync(identifier, token);
                var emptyPlan = new IcebergOrphanInventory(s3tTable.Metadata.TableUuid, s3tTable.MetadataSha256,
                    olderThanMs, 0, 0, [], 0, false, []);
                if (!request.ContainsKey("apply"))
                    return JsonSerializer.Serialize(emptyPlan, JsonSerializerOptions.Web);
                var dryRun = new IcebergOrphanExecutionResult(emptyPlan, Applied: false, 0, 0,
                    DelegatedToManagedMaintenance: true,
                    ManagedMaintenanceMessage: "AWS S3 Tables manages unreferenced file removal natively (icebergUnreferencedFileRemoval); ListObjectsV2 is not supported on --table-s3 buckets.");
                return JsonSerializer.Serialize(dryRun, JsonSerializerOptions.Web);
            }

            if (isS3Tables && apply)
            {
                long refNow = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                int unrefDays = (int)Math.Max(1, Math.Ceiling(Math.Max(0, refNow - olderThanMs) / 86_400_000.0));
                Uri? controlEp = request["controlEndpoint"]?.GetValue<string>() is { } ep ? new Uri(ep) : null;
                using var cp = context.OpenS3TablesControlPlane(context.Settings.S3TableBucketArn, controlEp);
                var cfgValue = new JsonObject
                {
                    ["status"] = "enabled",
                    ["settings"] = new JsonObject
                    {
                        ["icebergUnreferencedFileRemoval"] = new JsonObject
                        {
                            ["unreferencedDays"] = unrefDays,
                            ["nonCurrentDays"] = unrefDays
                        }
                    }
                };
                await cp.PutTableBucketMaintenanceConfigurationAsync("icebergUnreferencedFileRemoval", cfgValue,
                    context.Settings.S3TableBucketArn, token);
                var s3tTable = await context.LoadTableAsync(identifier, token);
                var emptyPlan = new IcebergOrphanInventory(s3tTable.Metadata.TableUuid, s3tTable.MetadataSha256,
                    olderThanMs, 0, 0, [], 0, false, []);
                var delegated = new IcebergOrphanExecutionResult(emptyPlan, Applied: true, 0, 0,
                    DelegatedToManagedMaintenance: true,
                    ManagedMaintenanceMessage: $"Delegated orphan cleanup to S3 Tables managed icebergUnreferencedFileRemoval (unreferencedDays={unrefDays}).");
                return JsonSerializer.Serialize(delegated, JsonSerializerOptions.Web);
            }

            IcebergTable loadedTable;
            IcebergS3FileIO? writeStorage = null;
            if (isGlueRpc)
            {
                using var glue = context.OpenGlueCatalog();
                loadedTable = (await glue.LoadTableRecordAsync(identifier, token)).Table;
                writeStorage = context.WriteStorage;
            }
            else if (apply)
            {
                (loadedTable, writeStorage) = await context.LoadTableWithWriteStorageAsync(identifier, token);
            }
            else
            {
                loadedTable = await context.LoadTableAsync(identifier, token);
            }

            var plan = await IcebergMaintenanceInventory.PlanOrphanFilesAsync(loadedTable, opts, cancellationToken: token);
            if (!request.ContainsKey("apply"))
                return JsonSerializer.Serialize(plan, JsonSerializerOptions.Web);
            if (!apply || plan.CandidateOrphans.Count == 0)
                return JsonSerializer.Serialize(new IcebergOrphanExecutionResult(plan, Applied: false, 0, 0), JsonSerializerOptions.Web);
            if (plan.BlockedByActivity)
                throw new IcebergConflictException("Cannot remove orphan files while unreadable metadata or active operations exist.");
            if (writeStorage is null)
                throw new UnauthorizedAccessException("Removing remote orphan files requires writable S3 storage.");

            // Re-verify metadata location has not changed before deleting any S3 object.
            var recheck = await context.LoadTableAsync(identifier, token);
            if (!string.Equals(recheck.MetadataLocation, loadedTable.MetadataLocation, StringComparison.Ordinal))
                throw new IcebergConflictException("Remote table metadata changed during orphan file scan; aborting deletion safely.");

            int deleted = 0;
            long deletedBytes = 0;
            foreach (var candidate in plan.CandidateOrphans)
            {
                if (await TryDeleteS3Async(writeStorage, candidate.FilePath, token))
                {
                    deleted++;
                    deletedBytes = checked(deletedBytes + candidate.SizeBytes);
                }
            }
            return JsonSerializer.Serialize(new IcebergOrphanExecutionResult(plan, Applied: true, deleted, deletedBytes),
                JsonSerializerOptions.Web);
        }

        throw new ArgumentException($"Unknown Iceberg maintenanceKind '{kind}'.");
    }

    private static async Task<bool> TryDeleteS3Async(IcebergS3FileIO storage, string uri, CancellationToken token)
    {
        try
        {
            await storage.DeleteObjectAsync(uri, token);
            return true;
        }
        catch (Exception ex) when (ex is IOException or KeyNotFoundException)
        {
            return false;
        }
    }

    private static async Task<byte[]> ComputeFileSha256Async(string path, CancellationToken token)
    {
        await using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 65536,
            FileOptions.Asynchronous | FileOptions.SequentialScan);
        return await SHA256.HashDataAsync(stream, token);
    }
}
