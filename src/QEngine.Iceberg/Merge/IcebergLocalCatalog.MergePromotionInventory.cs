using System.Text.Json;
using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

public sealed partial class IcebergLocalCatalog
{
    private const int InventoryAttempts = 100, InventoryFiles = 10_000, InventorySnapshots = 1000,
        InventoryManifests = 10_000, InventoryEntries = 1_000_000, InventoryProofBytes = 4 * 1024 * 1024;

    private sealed record PromotionCatalogState(string? Location, string ReceiptState, bool Fenced,
        bool RegistrationAvailable, string[] Attempts);

    /// <summary>
    /// Inspect only explicitly registered SQL MERGE attempts for the supplied recorded UUID and
    /// operation. Never initializes a catalog, fences a writer, modifies proof, or deletes data.
    /// Reads at most 100 attempts, 10,000 recorded files, 1,000 retained snapshots, 10,000 manifest
    /// list entries and 1,000,000 manifest entries. Proof is bounded to 4 MiB per attempt and
    /// 16 MiB in total. Incomplete or changing evidence remains unknown.
    /// </summary>
    public async Task<IcebergMergePromotionInventory> InspectMergePromotionAsync(IReadOnlyList<string> identifier,
        Guid operationId, string expectedTableUuid, CancellationToken token = default)
    {
        var (ns, name) = WritableName(identifier);
        if (operationId == Guid.Empty || !Guid.TryParse(expectedTableUuid, out var tableId) || tableId == Guid.Empty)
            throw new ArgumentException("A valid recorded table UUID and operation ID are required.");
        token.ThrowIfCancellationRequested();
        string uuid = tableId.ToString("D");
        var before = ReadPromotionState(ns, name, uuid, operationId);
        var issues = new List<string>();
        IcebergTableMetadata? metadata = null;
        if (before.Location is not null)
        {
            try
            {
                var bytes = await IcebergTable.ReadMetadataAsync(Files, before.Location, token).ConfigureAwait(false);
                metadata = IcebergTableMetadata.Parse(bytes, inspectionOnly: true);
                Files.ValidateTable(metadata);
            }
            catch (Exception error) when (InventoryError(error)) { issues.Add("current_metadata_unavailable"); }
        }
        else issues.Add("current_table_missing");
        bool identity = metadata is not null && Guid.Parse(metadata.TableUuid) == tableId;
        if (metadata is not null && !identity) issues.Add("current_table_uuid_differs");
        if (!before.RegistrationAvailable) issues.Add("registration_schema_missing");
        if (before.Attempts.Length > InventoryAttempts) issues.Add("attempt_limit");
        var attempts = new List<IcebergMergePromotionAttempt>();
        int totalFiles = 0;
        long totalProofBytes = 0;
        foreach (string attemptText in before.Attempts.Take(InventoryAttempts))
        {
            token.ThrowIfCancellationRequested();
            if (!Guid.TryParseExact(attemptText, "D", out var attemptId))
            { issues.Add("invalid_attempt_registration"); continue; }
            var owner = new IcebergMergeStaging.Owner(1, Name, ns, name, uuid, operationId, attemptId);
            var attemptIssues = new List<string>();
            string directory = IcebergMergeStaging.AttemptPath(Root, uuid, operationId, attemptId);
            bool? active = null;
            string? target = null;
            string state = "missing_proof";
            var found = new List<IcebergMergePromotionFile>();
            try
            {
                IcebergLocalFileIO.RejectLinks(directory);
                if (!Directory.Exists(directory) && Directory.Exists(directory + ".recovering"))
                    directory += ".recovering";
                IcebergLocalFileIO.RejectLinks(directory);
                // A momentary read-only lease probe observes a live writer; it is never held
                // while reading catalog or manifest files and establishes no lasting exclusion.
                using (var lease = IcebergMergeStaging.TryLease(directory, readOnly: true)) active = lease is null;
                IcebergMergeStaging.Inspect(directory, owner, requirePayload: false);
                string proofPath = Path.Combine(directory, "promotion.json");
                IcebergLocalFileIO.RejectLinks(proofPath);
                if (!File.Exists(proofPath)) attemptIssues.Add("promotion_proof_missing");
                else
                {
                    var proofData = await ReadPromotionProof(proofPath,
                        (int)Math.Min(InventoryProofBytes, 16 * 1024 * 1024 - totalProofBytes), token).ConfigureAwait(false);
                    long proofBytes = proofData.Length;
                    totalProofBytes += proofBytes;
                    if (proofBytes > InventoryProofBytes || totalProofBytes > 16 * 1024 * 1024)
                        throw new InvalidDataException("Oversized MERGE promotion proof.");
                    var proof = JsonSerializer.Deserialize<IcebergMergeStaging.Promotion>(proofData)
                        ?? throw new InvalidDataException("Missing MERGE promotion proof.");
                    if (proof.Version != 1 || proof.Owner != owner || proof.Files is null || proof.Files.Length > InventoryFiles - totalFiles)
                        throw new InvalidDataException("Invalid or excessive MERGE promotion proof.");
                    string tableRoot = Files.Resolve(proof.TableLocation);
                    string targetPath = Files.Resolve(proof.TargetDirectory);
                    if (tableRoot == Files.Warehouse || Path.GetDirectoryName(targetPath) != Path.Combine(tableRoot, "data") ||
                        !Guid.TryParseExact(Path.GetFileName(targetPath), "N", out _) || proof.BaseMetadataLocation is null)
                        throw new InvalidDataException("Unscoped MERGE promotion target.");
                    // The old base remains authoritative when the table name has been recreated.
                    var baseBytes = await IcebergTable.ReadMetadataAsync(Files, proof.BaseMetadataLocation, token).ConfigureAwait(false);
                    var pinned = IcebergTableMetadata.Parse(baseBytes, inspectionOnly: true);
                    if (Guid.Parse(pinned.TableUuid) != tableId || Files.Resolve(pinned.Location) != tableRoot)
                        throw new InvalidDataException("MERGE promotion base identity differs.");
                    var paths = new HashSet<string>(StringComparer.Ordinal);
                    foreach (var file in proof.Files)
                    {
                        token.ThrowIfCancellationRequested();
                        if (file is null) throw new InvalidDataException("Missing MERGE promotion descriptor.");
                        string path = Files.Resolve(file.FilePath);
                        if (Path.GetDirectoryName(path) != targetPath || !paths.Add(path) || file.ExpectedBytes <= 0)
                            throw new InvalidDataException("Unscoped MERGE promotion descriptor.");
                    }
                    target = proof.TargetDirectory;
                    totalFiles += proof.Files.Length;
                    bool complete = Directory.Exists(targetPath) && !Directory.Exists(Path.Combine(directory, "payload"));
                    foreach (var file in proof.Files)
                    {
                        token.ThrowIfCancellationRequested();
                        bool? exists = null;
                        long? bytes = null;
                        try
                        {
                            string path = Files.Resolve(file.FilePath);
                            if ((File.GetAttributes(path) & (FileAttributes.Directory | FileAttributes.ReparsePoint)) != 0)
                                throw new InvalidDataException("Unsupported MERGE promotion object.");
                            bytes = new FileInfo(path).Length;
                            exists = true;
                        }
                        catch (Exception error) when (error is FileNotFoundException or DirectoryNotFoundException) { exists = false; }
                        catch (Exception error) when (InventoryError(error)) { attemptIssues.Add("file_observation_unavailable"); }
                        complete &= exists == true && bytes == file.ExpectedBytes;
                        found.Add(new(file.FilePath, file.ExpectedBytes, exists, bytes, false, [], [], "unknown"));
                    }
                    state = complete ? "observed" : Directory.Exists(Path.Combine(directory, "payload")) && !Directory.Exists(targetPath)
                        ? "not_observed" : "unknown";
                    if (state == "unknown") attemptIssues.Add("promotion_incomplete_or_changed");
                }
            }
            catch (Exception error) when (InventoryError(error)) { attemptIssues.Add("attempt_proof_unavailable_or_invalid"); }
            if (active == true) attemptIssues.Add("writer_active_observation");
            attempts.Add(new(attemptId, state, active, target, found, attemptIssues.Distinct().ToArray()));
        }
        if (attempts.Count == 0) issues.Add("attempt_proof_absent_or_cleaned");

        bool referencesComplete = identity;
        var references = new Dictionary<string, HashSet<long>>(StringComparer.Ordinal);
        foreach (var file in attempts.SelectMany(attempt => attempt.Files)) references.TryAdd(Files.Resolve(file.FilePath), []);
        if (identity && references.Count != 0)
            referencesComplete = await ReadPromotionReferences(metadata!, references, issues, token).ConfigureAwait(false);
        var after = ReadPromotionState(ns, name, uuid, operationId);
        bool stable = before.Location == after.Location && before.ReceiptState == after.ReceiptState && before.Fenced == after.Fenced &&
            before.RegistrationAvailable == after.RegistrationAvailable && before.Attempts.SequenceEqual(after.Attempts);
        if (!stable) issues.Add("catalog_changed_during_inventory");
        attempts = attempts.Select(attempt => attempt with
        {
            Files = attempt.Files.Select(file =>
            {
                var snapshots = references[Files.Resolve(file.FilePath)].Order().ToArray();
                var names = identity ? metadata!.References.Where(pair => snapshots.Contains(pair.Value.SnapshotId))
                    .Select(pair => pair.Key).Order(StringComparer.Ordinal).ToArray() : [];
                bool current = identity && metadata!.CurrentSnapshotId.HasValue && snapshots.Contains(metadata.CurrentSnapshotId.Value);
                return file with { ReferencedByCurrent = current, RetainedSnapshotIds = snapshots, NamedReferences = names,
                    ReferenceState = !stable ? "unknown" : snapshots.Length > 0 ? "referenced" : referencesComplete ? "not_observed" : "unknown" };
            }).ToArray()
        }).ToList();
        return new(operationId, uuid, metadata?.TableUuid, before.Location, identity, stable, before.ReceiptState,
            before.Fenced, before.RegistrationAvailable, attempts, issues.Distinct().ToArray());
    }

    private PromotionCatalogState ReadPromotionState(string ns, string name, string uuid, Guid operation)
    {
        using var db = Open();
        using var tx = db.BeginTransaction(deferred: true);
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.Parameters.AddWithValue("$catalog", Name); sql.Parameters.AddWithValue("$ns", ns);
        sql.Parameters.AddWithValue("$name", name); sql.Parameters.AddWithValue("$uuid", uuid);
        sql.Parameters.AddWithValue("$operation", operation.ToString("D"));
        var filter = TableFilter(sql);
        sql.CommandText = "SELECT metadata_location FROM iceberg_tables WHERE catalog_name=$catalog AND table_namespace=$ns AND table_name=$name" + filter;
        string? location = sql.ExecuteScalar() as string;
        bool HasTable(string table)
        {
            sql.CommandText = "SELECT 1 FROM sqlite_master WHERE type='table' AND name=$schema";
            sql.Parameters.AddWithValue("$schema", table);
            bool exists = sql.ExecuteScalar() is not null;
            sql.Parameters.RemoveAt("$schema");
            return exists;
        }
        bool fenced = false;
        if (HasTable("qengine_iceberg_uncertain"))
        {
            sql.CommandText = "SELECT 1 FROM qengine_iceberg_uncertain WHERE catalog_name=$catalog AND operation_id=$operation";
            fenced = sql.ExecuteScalar() is not null;
        }
        fenced |= IsMergeFenced(db, tx, ns, name, uuid, operation);
        string receipt = fenced ? "fenced_without_receipt" : "no_receipt";
        if (HasTable("qengine_iceberg_commits"))
        {
            sql.CommandText = "SELECT namespace,table_name,table_uuid FROM qengine_iceberg_commits WHERE catalog_name=$catalog AND operation_id=$operation";
            using var row = sql.ExecuteReader();
            if (row.Read()) receipt = row.GetString(0) == ns && row.GetString(1) == name &&
                Guid.TryParse(row.GetString(2), out var receiptUuid) && receiptUuid == Guid.Parse(uuid) ? "committed" : "conflicting_receipt";
        }
        bool available = HasTable("qengine_iceberg_merge_staging");
        var attempts = new List<string>();
        if (available)
        {
            sql.CommandText = """
                SELECT attempt_id FROM qengine_iceberg_merge_staging WHERE catalog_name=$catalog AND namespace=$ns
                AND table_name=$name AND table_uuid=$uuid AND operation_id=$operation ORDER BY attempt_id LIMIT 101
                """;
            using var rows = sql.ExecuteReader();
            while (rows.Read()) attempts.Add(rows.GetString(0));
        }
        return new(location, receipt, fenced, available, attempts.ToArray());
    }

    private async Task<bool> ReadPromotionReferences(IcebergTableMetadata metadata, Dictionary<string, HashSet<long>> references,
        List<string> issues, CancellationToken token)
    {
        bool complete = true;
        int entries = 0, manifestVisits = 0;
        var manifests = new Dictionary<string, (IcebergManifest Manifest, HashSet<long> Snapshots)>(StringComparer.Ordinal);
        var reader = new IcebergManifestReader();
        if (metadata.Snapshots.Count > InventorySnapshots) { issues.Add("snapshot_limit"); complete = false; }
        foreach (var snapshot in metadata.Snapshots.OrderByDescending(snapshot => snapshot.SnapshotId == metadata.CurrentSnapshotId)
            .ThenBy(snapshot => snapshot.SnapshotId).Take(InventorySnapshots))
        {
            try
            {
                await using var list = await Files.OpenReadAsync(snapshot.ManifestList, token).ConfigureAwait(false);
                await foreach (var manifest in reader.ReadManifestListAsync(list, token).ConfigureAwait(false))
                {
                    if (++manifestVisits > InventoryManifests) { issues.Add("manifest_list_visit_limit"); return false; }
                    string path = Files.Resolve(manifest.ManifestPath);
                    if (!manifests.TryGetValue(path, out var item))
                    {
                        if (manifests.Count == InventoryManifests) { issues.Add("manifest_limit"); return false; }
                        item = (manifest, []);
                        manifests.Add(path, item);
                    }
                    item.Snapshots.Add(snapshot.SnapshotId);
                }
            }
            catch (Exception error) when (InventoryError(error)) { issues.Add("snapshot_reference_scan_incomplete"); complete = false; }
        }
        foreach (var (manifest, snapshots) in manifests.Values)
        {
            try
            {
                await using var input = await Files.OpenReadAsync(manifest.ManifestPath, token).ConfigureAwait(false);
                await foreach (var entry in reader.ReadManifestAsync(input, manifest, token).ConfigureAwait(false))
                {
                    if (++entries > InventoryEntries) { issues.Add("manifest_entry_limit"); return false; }
                    if (entry.Status == IcebergEntryStatus.Deleted) continue;
                    if (references.TryGetValue(Files.Resolve(entry.DataFile.FilePath), out var observed)) observed.UnionWith(snapshots);
                    if (entry.DataFile.ReferencedDataFile is { } target)
                    {
                        if (references.TryGetValue(Files.Resolve(target), out var targetReferences)) targetReferences.UnionWith(snapshots);
                    }
                    else if (entry.DataFile.Content == IcebergFileContent.PositionDeletes)
                    {
                        issues.Add("position_delete_targets_not_inspected");
                        complete = false; // Resolving targets would require reading delete-file content.
                    }
                }
            }
            catch (Exception error) when (InventoryError(error)) { issues.Add("manifest_reference_scan_incomplete"); complete = false; }
        }
        return complete;
    }

    private static bool InventoryError(Exception error) => error is IOException or UnauthorizedAccessException or
        InvalidDataException or NotSupportedException or JsonException or ArgumentException;

    private static async Task<byte[]> ReadPromotionProof(string path, int limit, CancellationToken token)
    {
        using var input = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read);
        if (limit <= 0 || input.Length > limit) throw new InvalidDataException("Oversized MERGE promotion proof.");
        using var output = new MemoryStream();
        byte[] buffer = new byte[16 * 1024];
        while (true)
        {
            int read = await input.ReadAsync(buffer, token).ConfigureAwait(false);
            if (read == 0) return output.ToArray();
            if (output.Length + read > limit) throw new InvalidDataException("Oversized MERGE promotion proof.");
            output.Write(buffer, 0, read);
        }
    }
}
