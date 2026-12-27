using System.Security.Cryptography;
using System.Text.Json;

namespace RePark.Iceberg;

public sealed partial class IcebergLocalCatalog
{
    /// <summary>
    /// Atomically replace an existing local Iceberg table's schema, partition spec, properties,
    /// and live data in one metadata commit while preserving table-uuid and snapshot history.
    /// </summary>
    public async Task<IcebergWriteReceipt> ReplaceTableAsync(
        IReadOnlyList<string> identifier,
        Guid operationId,
        string newSchemaJson,
        Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData>? stage = null,
        IReadOnlyList<IcebergPartitionChange>? newPartition = null,
        int? formatVersion = null,
        IReadOnlyDictionary<string, string>? tableProperties = null,
        string? expectedTableUuid = null,
        long? expectedSnapshotId = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(identifier);
        if (operationId == Guid.Empty) throw new ArgumentException("A valid operation ID is required.", nameof(operationId));
        cancellationToken.ThrowIfCancellationRequested();

        var id = identifier.ToArray();
        var (ns, name) = WritableName(id);
        var prior = await LoadTableAsync(id, cancellationToken).ConfigureAwait(false);
        var priorMeta = prior.Metadata;
        if (expectedTableUuid is not null && !string.Equals(priorMeta.TableUuid, expectedTableUuid, StringComparison.OrdinalIgnoreCase))
            throw new IcebergConflictException("Iceberg target UUID does not match expectedTableUuid.");

        string root = Files.Resolve(priorMeta.Location);
        if (root == Files.Warehouse)
            throw new UnauthorizedAccessException("A writable table needs a dedicated directory.");

        IcebergWriteReceipt? existingReceipt;
        using (var db = Open())
            existingReceipt = Receipt(db, null, ns, name, operationId, null);
        if (existingReceipt is null && expectedSnapshotId.HasValue && priorMeta.CurrentSnapshotId != expectedSnapshotId.Value)
            throw new IcebergConflictException("Iceberg target snapshot does not match expectedSnapshotId.");

        var plan = IcebergTableReplacement.Prepare(priorMeta, newSchemaJson, newPartition, formatVersion, tableProperties);
        Files.ValidateTable(plan.NextBaseMetadata);
        if (stage is null && existingReceipt is not null)
        {
            string emptySha = Convert.ToHexStringLower(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(newSchemaJson)));
            string emptyFp = ComputeFingerprint(emptySha);
            using var db = Open();
            var replay = Receipt(db, null, ns, name, operationId, emptyFp)
                ?? throw new IcebergCommitUnknownException(operationId,
                    new InvalidDataException("The completed Iceberg receipt is no longer available."));
            return await VerifyReceiptAsync(id, replay, cancellationToken).ConfigureAwait(false);
        }

        var dataId = Guid.NewGuid();
        string dataRoot = Files.Resolve(Path.Combine(root, "data", dataId.ToString("N")));
        string metadataRoot = Files.Resolve(Path.Combine(root, "metadata"));
        var artifacts = new List<string>();
        var attempt = RegisterWriteAttempt(ns, name, prior, WriteStagingKind("data", null), operationId, dataId, cancellationToken);
        bool retain = false;
        try
        {
            Directory.CreateDirectory(dataRoot);
            Directory.CreateDirectory(metadataRoot);
            IcebergDataFile[] added = [];
            string inputSha = Convert.ToHexStringLower(SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(newSchemaJson)));
            if (stage is not null)
            {
                var staged = stage(plan.NewSchema, plan.NewSpec, dataRoot, cancellationToken);
                added = staged.Files.ToArray();
                inputSha = staged.InputSha256;
            }
            if (inputSha is not { Length: 64 } || !inputSha.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Iceberg writer requires a SHA-256 input fingerprint.");

            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var file in added)
            {
                cancellationToken.ThrowIfCancellationRequested();
                string path = Files.Resolve(file.FilePath);
                if (Path.GetDirectoryName(path) != dataRoot || !seen.Add(path) || file.Content != IcebergFileContent.Data ||
                    file.FileFormat != "PARQUET" || file.Partition.Count != plan.NewSpec.Fields.Count ||
                    plan.NewSpec.Fields.Any(field => !file.Partition.ContainsKey(field.FieldId)) || file.RecordCount <= 0 ||
                    file.FileSizeInBytes <= 0 || new FileInfo(path).Length != file.FileSizeInBytes)
                    throw new InvalidDataException("Invalid or unowned staged Iceberg data file.");
                using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
                RandomAccess.FlushToDisk(handle);
            }

            string fingerprint = ComputeFingerprint(inputSha);
            using (var db = Open())
                if (Receipt(db, null, ns, name, operationId, fingerprint) is { } replay)
                    return await VerifyReceiptAsync(id, replay, cancellationToken).ConfigureAwait(false);
            if (expectedSnapshotId.HasValue && priorMeta.CurrentSnapshotId != expectedSnapshotId.Value)
                throw new IcebergConflictException("Iceberg target snapshot does not match expectedSnapshotId.");

            long receiptRows = added.Sum(f => f.RecordCount);
            var commit = new IcebergSnapshotCommit(Files, prior, plan.NextBaseMetadata, metadataRoot, artifacts);
            var (location, snapshot) = await commit.StageAsync(IcebergWriteMode.Overwrite, operationId, added, cancellationToken).ConfigureAwait(false);
            IcebergDurability.SyncDirectories(dataRoot, metadataRoot, Files.Warehouse);
            return Publish(new(ns, name, operationId, fingerprint, prior.MetadataLocation, location,
                priorMeta.TableUuid, snapshot, receiptRows), cancellationToken, () => retain = true, attempt);
        }
        finally
        {
            if (!retain) CleanupStagedOutput(attempt, artifacts, dataRoot, creationRoot: null);
        }

        string ComputeFingerprint(string sha) => Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(new
        {
            op = "replaceTable", ns, name, newSchemaJson, newPartition, formatVersion, tableProperties, inputSha = sha
        })));
    }
}
