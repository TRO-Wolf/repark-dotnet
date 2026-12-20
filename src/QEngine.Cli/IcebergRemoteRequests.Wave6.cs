using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using QEngine.Iceberg;

namespace QEngine.Cli;

internal static partial class IcebergRemoteRequests
{
    internal static async Task<string> ReplaceTableAsync(
        JsonObject request,
        Schema schema,
        Relation? relation,
        EngineOptions engineOptions,
        CancellationToken token)
    {
        using var context = Open(request, out var identifier);
        var grants = request["writeNamespaces"]?.Deserialize<string[]>()
            ?? throw new UnauthorizedAccessException("Missing writeNamespaces grants.");
        IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grants);

        Guid operationId = request["operationId"]?.Deserialize<Guid>() ?? Guid.NewGuid();
        if (operationId == Guid.Empty) throw new ArgumentException("Missing operationId.");
        int? requestedFmt = request["formatVersion"]?.GetValue<int>();
        var newPartition = request["initialPartition"]?.Deserialize<IcebergPartitionChange[]>(JsonSerializerOptions.Web);
        var tableProperties = request["tableProperties"]?.Deserialize<Dictionary<string, string>>();
        string? expectedUuid = request["expectedTableUuid"]?.GetValue<string>();
        long? expectedSnapshotId = request["expectedSnapshotId"]?.GetValue<long>();
        long maxStageBytes = request["maxStageBytes"]?.GetValue<long>() ?? 1L << 30;
        var baseLimits = new IcebergDataWriteOptions { MaxStageBytes = maxStageBytes };

        bool isGlueRpc = context.Settings.GlueCatalogId is not null && !context.Settings.GlueUseRest;
        using var glue = isGlueRpc ? context.OpenGlueCatalog() : null;
        using var rest = isGlueRpc ? null : await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: true);

        IcebergGlueTableRecord? glueRecord = null;
        IcebergTable prior;
        IcebergS3FileIO writeStorage;
        if (isGlueRpc)
        {
            glueRecord = await glue!.LoadTableRecordAsync(identifier, token);
            prior = glueRecord.Table;
            writeStorage = context.WriteStorage ?? throw new UnauthorizedAccessException("Glue table replacement requires writable S3 storage.");
        }
        else
        {
            (prior, writeStorage) = await context.LoadTableWithWriteStorageAsync(identifier, token);
        }

        var priorMeta = prior.Metadata;
        if (expectedUuid is not null && !string.Equals(priorMeta.TableUuid, expectedUuid, StringComparison.OrdinalIgnoreCase))
            throw new IcebergConflictException("Remote table UUID does not match expectedTableUuid.");
        if (expectedSnapshotId.HasValue && priorMeta.CurrentSnapshotId != expectedSnapshotId.Value)
            throw new IcebergConflictException("Remote table snapshot does not match expectedSnapshotId.");

        int schemaFmt = requestedFmt ?? priorMeta.FormatVersion;
        string newSchemaJson = IcebergDataWriter.SchemaJson(schema, schemaFmt);
        var plan = IcebergTableReplacement.Prepare(priorMeta, newSchemaJson, newPartition, requestedFmt, tableProperties);

        string baseLoc = priorMeta.Location.TrimEnd('/');
        if (!context.Settings.RequestVendedCredentials &&
            !(context.Settings.S3TableBucketArn is not null && IcebergRestCatalog.IsDedicatedS3TablesLocation(baseLoc)))
            IcebergRemoteReadFactory.RequireAllowedS3Location(baseLoc, context.Settings.Storage as IcebergRemoteS3Storage);

        string tempRoot = IcebergScratchDirectory.CreateSubdirectory(
            (context.Settings.Storage as IcebergRemoteS3Storage)?.ScratchDirectory, "qengine-remote-replace-").FullName;
        string dataDir = Path.Combine(tempRoot, "data");
        string metaDir = Path.Combine(tempRoot, "metadata");
        Directory.CreateDirectory(dataDir);
        Directory.CreateDirectory(metaDir);
        var uploadedKeys = new List<string>();
        bool committed = false;
        try
        {
            var uploadBatch = new List<(string Destination, string SourcePath, byte[] Sha256)>();
            var remoteDataFiles = new List<IcebergDataFile>();
            if (relation is not null)
            {
                var tableLimits = IcebergDataWriteOptions.FromTableProperties(
                    plan.NextBaseMetadata.Properties, baseLimits, plan.NextBaseMetadata.DefaultSortOrderId);
                var execRel = new Relation(relation.Schema, ct => QueryResources.Execute(relation, engineOptions, ct, null));
                var staged = IcebergDataWriter.WriteWithDigest(execRel, plan.NewSchema, plan.NewSpec, dataDir, token, tableLimits);
                foreach (var localFile in staged.Files)
                {
                    string localPath = new Uri(localFile.FilePath).LocalPath;
                    string remoteUri = $"{baseLoc}/data/{Guid.NewGuid():N}.parquet";
                    byte[] hash = await ComputeFileSha256Async(localPath, token);
                    uploadBatch.Add((remoteUri, localPath, hash));
                    uploadedKeys.Add(remoteUri);
                    remoteDataFiles.Add(localFile with { FilePath = remoteUri });
                }
            }

            var artifacts = new List<string>();
            var localFiles = new IcebergLocalFileIO(tempRoot);
            var commit = new IcebergSnapshotCommit(localFiles, prior, plan.NextBaseMetadata, metaDir, artifacts,
                remoteMetadataRoot: $"{baseLoc}/metadata");
            var (localMetaUri, snapshotId) = await commit.StageAsync(
                IcebergWriteMode.Overwrite, operationId, remoteDataFiles, token);

            string localMetaPath = new Uri(localMetaUri).LocalPath;
            var updatedMeta = IcebergTableMetadata.Parse(await File.ReadAllBytesAsync(localMetaPath, token));
            string? remoteMetaUri = null;
            foreach (var artifactPath in artifacts)
            {
                if (string.Equals(artifactPath, localMetaPath, StringComparison.Ordinal))
                {
                    if (!isGlueRpc) continue;
                    remoteMetaUri = $"{baseLoc}/metadata/{Path.GetFileName(artifactPath)}";
                }
                else
                {
                    remoteMetaUri = $"{baseLoc}/metadata/{Path.GetFileName(artifactPath)}";
                }
                byte[] hash = await ComputeFileSha256Async(artifactPath, token);
                uploadBatch.Add((remoteMetaUri, artifactPath, hash));
                uploadedKeys.Add(remoteMetaUri);
            }

            if (uploadBatch.Count > 0)
                await writeStorage.UploadPlannedAsync(uploadBatch, token);

            if (isGlueRpc)
            {
                string metaTarget = $"{baseLoc}/metadata/{Path.GetFileName(localMetaPath)}";
                _ = await glue!.CommitMetadataAsync(identifier, glueRecord!, updatedMeta, metaTarget,
                    writerStorage: null, cancellationToken: token);
            }
            else
            {
                var (requirements, updates) = IcebergTableReplacement.BuildRestCommit(priorMeta, plan, updatedMeta, snapshotId);
                _ = await rest!.CommitUpdatesAsync(identifier, requirements, updates, token);
            }

            committed = true;
            long totalRows = remoteDataFiles.Sum(f => f.RecordCount);
            var receipt = new IcebergWriteReceipt(priorMeta.TableUuid, snapshotId, operationId, totalRows, false);
            return JsonSerializer.Serialize(receipt, JsonSerializerOptions.Web);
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
}
