using System.Security.Cryptography;
using System.Text.Json;

namespace QEngine.Iceberg;

public sealed partial class IcebergLocalCatalog
{
    /// <summary>Conditionally replace a bounded group of small or delete-bearing files after streaming compaction.</summary>
    public async Task<IcebergWriteReceipt> CompactAsync(IcebergCompactionRequest request,
        Func<IcebergCompactionPlan, string, CancellationToken, IcebergStagedData> rewrite,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(rewrite);
        var options = request.Options ?? new(); options.Validate();
        if (request.OperationId == Guid.Empty || !Guid.TryParse(request.ExpectedTableUuid, out var expectedUuid) ||
            request.ExpectedSchemaId < 0 || request.ExpectedSnapshotId < 0)
            throw new ArgumentException("Compaction requires an operation ID and expected table, snapshot and schema IDs.");
        cancellationToken.ThrowIfCancellationRequested();
        var identifier = request.Identifier.ToArray();
        var (ns, name) = WritableName(identifier);
        string fingerprint = Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
        {
            ns, name, kind = "compaction-v1", tableUuid = expectedUuid.ToString("D"), request.ExpectedSnapshotId,
            request.ExpectedSchemaId, options
        })));
        using (var db = Open())
            if (Receipt(db, null, ns, name, request.OperationId, fingerprint, "compaction") is { } replay) return replay;
        var table = await LoadTableAsync(identifier, cancellationToken).ConfigureAwait(false);
        var metadata = table.Metadata;
        if (Guid.Parse(metadata.TableUuid) != expectedUuid || metadata.CurrentSnapshotId != request.ExpectedSnapshotId ||
            metadata.CurrentSchemaId != request.ExpectedSchemaId)
            throw new IcebergConflictException("Compaction target identity, snapshot or schema changed from its expected base.");
        var plan = await IcebergCompactionPlan.CreateAsync(table, options, cancellationToken).ConfigureAwait(false);
        if (plan.IsNoOp)
            return Publish(new(ns, name, request.OperationId, fingerprint, table.MetadataLocation, table.MetadataLocation,
                metadata.TableUuid, metadata.CurrentSnapshotId, 0, "compaction", Unchanged: true), cancellationToken);
        string root = Files.Resolve(metadata.Location);
        if (root == Files.Warehouse) throw new UnauthorizedAccessException("Compaction requires a dedicated table directory.");
        Guid attemptId = Guid.NewGuid();
        string dataDirectory = Files.Resolve(Path.Combine(root, "data", "compact-" + attemptId.ToString("N")));
        string metadataDirectory = Files.Resolve(Path.Combine(root, "metadata"));
        List<string> artifacts = [];
        var attempt = RegisterWriteAttempt(ns, name, table, "compaction", request.OperationId, attemptId, cancellationToken);
        bool retain = false;
        try
        {
            Directory.CreateDirectory(dataDirectory); Directory.CreateDirectory(metadataDirectory);
            var staged = rewrite(plan, dataDirectory, cancellationToken);
            if (staged.InputSha256.Length != 64 || !staged.InputSha256.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Compaction must produce a logical SHA-256 digest.");
            if (!plan.HasDeletes && staged.Files.Count == 0)
                throw new InvalidDataException("Compaction without deletes must produce at least one output file.");
            long totalOutputBytes = 0, totalOutputRows = 0;
            foreach (var added in staged.Files)
            {
                string dataPath = Files.Resolve(added.FilePath);
                if (Path.GetDirectoryName(dataPath) != dataDirectory || added.Content != IcebergFileContent.Data ||
                    added.FileFormat != "PARQUET" || added.FileSizeInBytes <= 0 ||
                    new FileInfo(dataPath).Length != added.FileSizeInBytes)
                    throw new InvalidDataException("Invalid, oversized or unowned compaction output file.");
                totalOutputBytes = checked(totalOutputBytes + added.FileSizeInBytes);
                totalOutputRows = checked(totalOutputRows + added.RecordCount);
                if (totalOutputBytes > options.MaxOutputBytes)
                    throw new InvalidDataException("Compaction output exceeds max_output_bytes.");
                using var handle = File.OpenHandle(dataPath, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
                RandomAccess.FlushToDisk(handle);
            }
            if (!plan.HasDeletes && totalOutputRows != plan.Rows)
                throw new InvalidDataException("Compaction output row count differs from its selected input rows.");
            if (plan.HasDeletes && totalOutputRows > plan.Rows)
                throw new InvalidDataException("Compaction output row count cannot exceed selected input rows.");

            var commit = new IcebergCompactionCommit(plan, Files, metadataDirectory, artifacts);
            var (location, snapshot) = await commit.StageAsync(request.OperationId, staged.Files, cancellationToken).ConfigureAwait(false);
            var intentBytes = JsonSerializer.SerializeToUtf8Bytes(new
            {
                format = "qengine.compaction.intent.v1", request.OperationId, fingerprint, baseLocation = table.MetadataLocation,
                baseSha256 = table.MetadataSha256, metadata.TableUuid, snapshot, location,
                inputFiles = plan.SelectedFiles.Select(entry => new
                {
                    entry.DataFile.FilePath, entry.DataFile.FileSizeInBytes, entry.DataFile.RecordCount,
                    entry.SnapshotId, entry.SequenceNumber, entry.FileSequenceNumber
                }),
                outputs = staged.Files,
                staged.InputSha256
            });
            if (intentBytes.Length > options.MaxPlanningBytes) throw new InvalidDataException("Compaction intent exceeds max_planning_bytes.");
            string intentPath = Files.Resolve(Path.Combine(metadataDirectory, $"{Guid.NewGuid():N}.compaction-intent.json"));
            var envelope = JsonSerializer.SerializeToUtf8Bytes(new
            {
                sha256 = Convert.ToHexStringLower(SHA256.HashData(intentBytes)), intent = JsonSerializer.Deserialize<JsonElement>(intentBytes)
            });
            await using (var intent = new FileStream(intentPath, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024, FileOptions.Asynchronous))
            {
                artifacts.Add(intentPath);
                await intent.WriteAsync(envelope, cancellationToken).ConfigureAwait(false); intent.Flush(true);
            }
            IcebergDurability.SyncDirectories(dataDirectory, metadataDirectory, Files.Warehouse);
            return Publish(new(ns, name, request.OperationId, fingerprint, table.MetadataLocation, location,
                metadata.TableUuid, snapshot, totalOutputRows, "compaction", InputFiles: plan.SelectedFiles.Count, OutputFiles: staged.Files.Count),
                cancellationToken, committing: () => retain = true, writeAttempt: attempt);
        }
        finally
        {
            if (!retain) CleanupStagedOutput(attempt, artifacts, dataDirectory);
        }
    }

    public IcebergWriteReceipt? ReconcileCompaction(IReadOnlyList<string> identifier, Guid operationId)
    {
        if (operationId == Guid.Empty) throw new ArgumentException("A valid operation ID is required.", nameof(operationId));
        var (ns, name) = WritableName(identifier);
        using var db = Open();
        return Receipt(db, null, ns, name, operationId, null, "compaction");
    }
}
