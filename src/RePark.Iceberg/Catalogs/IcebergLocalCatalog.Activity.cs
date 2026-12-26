using Microsoft.Data.Sqlite;

namespace RePark.Iceberg;

/// <summary>Table-scoped catalog records, not a census of processes or uncommitted files.</summary>
public sealed record IcebergCatalogActivity(int RegisteredReaders, int RegisteredSnapshots, int RegisteredRevisions,
    int MergeStagingAttempts, int UnresolvedMergeReservations)
{
    public int SchemaStagingAttempts { get; init; }
    public int PartitionStagingAttempts { get; init; }
    public int KeyedMergeStagingAttempts { get; init; }
    public int EpochStagingAttempts { get; init; }
    public int DataStagingAttempts { get; init; }
    public int CompactionStagingAttempts { get; init; }
}

public sealed partial class IcebergLocalCatalog
{
    /// <summary>Include registered readers and local write evidence. Retry the inspection after a concurrent catalog change.</summary>
    public async Task<IcebergMetadataInventory> InspectMetadataAsync(IReadOnlyList<string> identifier,
        IReadOnlyCollection<long>? pinnedSnapshotIds = null, string? expectedMetadataSha256 = null,
        IcebergMetadataInspectionLimits? limits = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var parts = identifier.ToArray();
        using var db = Open();
        // Keep the same connection for both samples, without holding a SQLite read lock over the
        // manifest walk. A commit by another connection also invalidates an A -> B -> A change.
        long before = CatalogVersion(db);
        string location = Locate(parts, db);
        var table = await IcebergTable.LoadAsync(Files, location, expectedMetadataSha256, cancellationToken)
            .ConfigureAwait(false);
        var readers = new Dictionary<string, HashSet<long>>(StringComparer.Ordinal);
        var activity = ReadActivity(db, string.Join('.', parts[..^1]), parts[^1],
            Guid.Parse(table.Metadata.TableUuid).ToString("D"), readers, cancellationToken);
        var result = await IcebergMetadataInspection.InspectRegisteredAsync(table, pinnedSnapshotIds,
            limits, readers, cancellationToken).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        if (Locate(parts, db) != location || CatalogVersion(db) != before)
            throw new InvalidDataException("Iceberg catalog changed during metadata inventory. Repeat the inspection.");
        return result with { Activity = activity };
    }

    public async Task<IcebergExpirationInventory> PlanSnapshotExpirationAsync(IReadOnlyList<string> identifier,
        IcebergExpirationDryRunOptions options, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var parts = identifier.ToArray();
        using var db = Open();
        long before = CatalogVersion(db);
        string location = Locate(parts, db);
        var table = await IcebergTable.LoadAsync(Files, location, cancellationToken: cancellationToken).ConfigureAwait(false);
        var readers = new Dictionary<string, HashSet<long>>(StringComparer.Ordinal);
        var activity = ReadActivity(db, string.Join('.', parts[..^1]), parts[^1],
            Guid.Parse(table.Metadata.TableUuid).ToString("D"), readers, cancellationToken);
        var registeredPins = readers.Values.SelectMany(ids => ids).Distinct().ToArray();
        var plan = await IcebergMaintenanceInventory.PlanSnapshotExpirationAsync(table, options, activity,
            registeredPins, cancellationToken).ConfigureAwait(false);
        if (Locate(parts, db) != location || CatalogVersion(db) != before)
            throw new InvalidDataException("Iceberg catalog changed during expiration dry-run. Repeat the inspection.");
        return plan;
    }

    public async Task<IcebergOrphanInventory> PlanOrphanFilesAsync(IReadOnlyList<string> identifier,
        IcebergOrphanDryRunOptions options, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var parts = identifier.ToArray();
        using var db = Open();
        long before = CatalogVersion(db);
        string location = Locate(parts, db);
        var table = await IcebergTable.LoadAsync(Files, location, cancellationToken: cancellationToken).ConfigureAwait(false);
        var readers = new Dictionary<string, HashSet<long>>(StringComparer.Ordinal);
        var activity = ReadActivity(db, string.Join('.', parts[..^1]), parts[^1],
            Guid.Parse(table.Metadata.TableUuid).ToString("D"), readers, cancellationToken);
        var plan = await IcebergMaintenanceInventory.PlanOrphanFilesAsync(table, options, activity, cancellationToken)
            .ConfigureAwait(false);
        if (Locate(parts, db) != location || CatalogVersion(db) != before)
            throw new InvalidDataException("Iceberg catalog changed during orphan file dry-run. Repeat the inspection.");
        return plan;
    }

    public async Task<IcebergExpirationExecutionResult> ExpireSnapshotsAsync(IReadOnlyList<string> identifier,
        IcebergExpirationDryRunOptions options, bool apply = false, Guid? operationId = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var parts = identifier.ToArray();
        var (ns, name) = apply ? WritableName(parts) : (string.Join('.', parts[..^1]), parts[^1]);
        using var db = Open();
        long before = CatalogVersion(db);
        string location = Locate(parts, db);
        var table = await IcebergTable.LoadAsync(Files, location, cancellationToken: cancellationToken).ConfigureAwait(false);
        var readers = new Dictionary<string, HashSet<long>>(StringComparer.Ordinal);
        var activity = ReadActivity(db, ns, name, Guid.Parse(table.Metadata.TableUuid).ToString("D"), readers, cancellationToken);
        var registeredPins = readers.Values.SelectMany(ids => ids).Distinct().ToArray();
        var detailed = await IcebergMaintenanceInventory.PlanSnapshotExpirationDetailedAsync(table, options, activity,
            registeredPins, cancellationToken).ConfigureAwait(false);
        if (Locate(parts, db) != location || CatalogVersion(db) != before)
            throw new IcebergConflictException("Iceberg catalog changed during snapshot expiration. Repeat the operation.");
        var inv = detailed.Inventory;
        if (!apply || inv.ExpirableSnapshotIds.Count == 0)
            return new(inv, Applied: false, 0, 0, 0, 0, 0);
        if (inv.BlockedByActivity)
            throw new IcebergConflictException("Cannot expire snapshots while active catalog staging or unresolved reservations exist.");

        var updated = IcebergMaintenanceInventory.BuildExpiredMetadata(table.Metadata, inv.ExpirableSnapshotIds);
        Guid opId = operationId is { } id && id != Guid.Empty ? id : Guid.NewGuid();
        string fingerprint = Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
            {
                ns, name, mode = "expire-v1", tableUuid = table.Metadata.TableUuid, expired = inv.ExpirableSnapshotIds
            })));
        _ = await PublishEvolutionAsync(ns, name, opId, fingerprint, table, updated, "properties", cancellationToken,
            expiredSnapshotIds: inv.ExpirableSnapshotIds).ConfigureAwait(false);

        string tableRoot = Path.TrimEndingDirectorySeparator(Files.Resolve(table.Metadata.Location));
        int delData = 0, delDeletes = 0, delManifests = 0;
        long delBytes = 0;
        foreach (var (uri, size) in detailed.ReclaimableData)
            if (TryDeleteOwnedFile(tableRoot, uri)) { delData++; delBytes = checked(delBytes + size); }
        foreach (var (uri, size) in detailed.ReclaimableDeletes)
            if (TryDeleteOwnedFile(tableRoot, uri)) { delDeletes++; delBytes = checked(delBytes + size); }
        foreach (var (uri, size) in detailed.ReclaimableManifests)
            if (TryDeleteOwnedFile(tableRoot, uri)) { delManifests++; delBytes = checked(delBytes + size); }

        return new(inv, Applied: true, inv.ExpirableSnapshotIds.Count, delData, delDeletes, delManifests, delBytes);
    }

    public async Task<IcebergOrphanExecutionResult> RemoveOrphanFilesAsync(IReadOnlyList<string> identifier,
        IcebergOrphanDryRunOptions options, bool apply = false, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var parts = identifier.ToArray();
        var (ns, name) = apply ? WritableName(parts) : (string.Join('.', parts[..^1]), parts[^1]);
        using var db = Open();
        long before = CatalogVersion(db);
        string location = Locate(parts, db);
        var table = await IcebergTable.LoadAsync(Files, location, cancellationToken: cancellationToken).ConfigureAwait(false);
        var readers = new Dictionary<string, HashSet<long>>(StringComparer.Ordinal);
        var activity = ReadActivity(db, ns, name, Guid.Parse(table.Metadata.TableUuid).ToString("D"), readers, cancellationToken);
        var plan = await IcebergMaintenanceInventory.PlanOrphanFilesAsync(table, options, activity, cancellationToken)
            .ConfigureAwait(false);
        if (Locate(parts, db) != location || CatalogVersion(db) != before)
            throw new IcebergConflictException("Iceberg catalog changed during orphan file scan. Repeat the operation.");
        if (!apply || plan.CandidateOrphans.Count == 0)
            return new(plan, Applied: false, 0, 0);
        if (plan.BlockedByActivity)
            throw new IcebergConflictException("Cannot remove orphan files while active staging, reservations, or unreadable metadata exist.");

        string tableRoot = Path.TrimEndingDirectorySeparator(Files.Resolve(table.Metadata.Location));
        int deleted = 0;
        long deletedBytes = 0;
        foreach (var candidate in plan.CandidateOrphans)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (Locate(parts, db) != location || CatalogVersion(db) != before)
                throw new IcebergConflictException("Iceberg catalog changed during orphan file deletion; stopping safely.");
            if (TryDeleteOwnedFile(tableRoot, candidate.FilePath))
            {
                deleted++;
                deletedBytes = checked(deletedBytes + candidate.SizeBytes);
            }
        }
        return new(plan, Applied: true, deleted, deletedBytes);
    }

    private bool TryDeleteOwnedFile(string tableRoot, string uri)
    {
        try
        {
            string resolved = Files.Resolve(uri);
            string rel = Path.GetRelativePath(tableRoot, resolved);
            if (string.IsNullOrEmpty(rel) || rel == "." || Path.IsPathRooted(rel) ||
                rel == ".." || rel.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal))
                return false;
            if (!File.Exists(resolved)) return false;
            var attrs = File.GetAttributes(resolved);
            if ((attrs & FileAttributes.ReparsePoint) != 0) return false;
            File.Delete(resolved);
            return true;
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException)
        {
            return false;
        }
    }

    private static long CatalogVersion(SqliteConnection db)
    {
        using var sql = db.CreateCommand();
        sql.CommandText = "PRAGMA data_version";
        return (long)sql.ExecuteScalar()!;
    }

    private IcebergCatalogActivity ReadActivity(SqliteConnection db, string ns, string name, string uuid,
        Dictionary<string, HashSet<long>> readers, CancellationToken token)
    {
        using var tx = db.BeginTransaction(deferred: true);
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", ns);
        sql.Parameters.AddWithValue("$name", name);
        sql.Parameters.AddWithValue("$uuid", uuid);
        int count = 0;
        if (HasCatalogTable(db, tx, "repark_iceberg_readers"))
        {
            // An equality filter on table_uuid would silently hide a malformed active pin.
            // Scope the active-reader index by name, then distinguish earlier table identities.
            sql.CommandText = """
                SELECT metadata_sha256,snapshot_id,table_uuid,reader_id FROM repark_iceberg_readers
                WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$name AND released=0
                """;
            using var rows = sql.ExecuteReader();
            while (rows.Read())
            {
                token.ThrowIfCancellationRequested();
                if (rows.GetValue(2) is not string owner || (owner != uuid && !CanonicalRegistrationId(owner, out _)))
                    throw new InvalidDataException("Invalid Iceberg reader registration.");
                if (owner != uuid) continue;
                if (++count > MaxRegisteredReaders) throw new InvalidDataException("Iceberg reader registration limit exceeded.");
                if (!CanonicalRegistrationId(rows.GetValue(3), out var readerId) || readerId == Guid.Empty ||
                    rows.GetValue(0) is not string { Length: 64 } digest ||
                    rows.GetValue(1) is not long snapshot || snapshot <= 0)
                    throw new InvalidDataException("Invalid Iceberg reader registration.");
                if (!readers.TryGetValue(digest, out var ids)) readers.Add(digest, ids = []);
                ids.Add(snapshot);
            }
        }

        int compactions = 0, data = 0, epochs = 0, schemas = 0, partitions = 0, keyedMerges = 0;
        if (HasCatalogTable(db, tx, "repark_iceberg_write_staging"))
        {
            sql.CommandText = """
                SELECT kind,count(*),table_uuid FROM repark_iceberg_write_staging
                WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$name
                GROUP BY table_uuid,kind
                """;
            using var rows = sql.ExecuteReader();
            while (rows.Read())
            {
                token.ThrowIfCancellationRequested();
                if (rows.GetValue(2) is not string owner || (owner != uuid && !CanonicalRegistrationId(owner, out _)))
                    throw new InvalidDataException("Invalid Iceberg write staging registration.");
                if (owner != uuid) continue;
                int total = checked((int)rows.GetInt64(1));
                switch (rows.GetValue(0))
                {
                    case "schema" or "format" or "ref" or "sort" or "properties": schemas = checked(schemas + total); break;
                    case "partition": partitions = total; break;
                    case "merge": keyedMerges = total; break;
                    case "compaction": compactions = total; break;
                    case "epoch": epochs = total; break;
                    case "data" or "delete": data = checked(data + total); break;
                    default: throw new InvalidDataException("Unknown Iceberg write staging kind.");
                }
            }
        }
        int attempts = 0, unresolved = 0;
        if (HasCatalogTable(db, tx, "repark_iceberg_merge_staging"))
        {
            sql.CommandText = """
                SELECT count(*) FROM repark_iceberg_merge_staging
                WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$name
                    AND lower(replace(table_uuid,'-',''))=replace($uuid,'-','')
                """;
            attempts = checked((int)(long)sql.ExecuteScalar()!);
        }
        if (HasCatalogTable(db, tx, "repark_iceberg_merge_reservations"))
        {
            // A reservation survives publication and fencing. Only exact family receipts and
            // table-scoped fences resolve it. Do not infer ownership of catalog-wide uncertainty.
            sql.CommandText = """
                SELECT count(*) FROM pragma_table_info('repark_iceberg_commits')
                WHERE name IN ('kind','operation_family')
                """;
            bool hasFamilyProof = (long)sql.ExecuteScalar()! == 2;
            sql.CommandText = """
                SELECT count(*) FROM repark_iceberg_merge_reservations r
                WHERE r.catalog_name=$catalog AND r.namespace=$ns AND r.table_name=$name AND r.table_uuid=$uuid
                """;
            if (hasFamilyProof)
            {
                sql.CommandText += """
                     AND NOT EXISTS (SELECT 1 FROM repark_iceberg_commits c WHERE c.catalog_name=$catalog
                         AND c.operation_id=r.operation_id AND c.namespace=$ns AND c.table_name=$name
                         AND lower(replace(c.table_uuid,'-',''))=replace($uuid,'-','')
                         AND c.kind='data' AND c.operation_family=$family)
                    """;
                sql.Parameters.AddWithValue("$family", SqlMergeOperationFamily);
            }
            if (HasCatalogTable(db, tx, "repark_iceberg_merge_fences"))
                sql.CommandText += """
                     AND NOT EXISTS (SELECT 1 FROM repark_iceberg_merge_fences f WHERE f.catalog_name=$catalog
                         AND f.namespace=$ns AND f.table_name=$name AND f.table_uuid=$uuid AND f.operation_id=r.operation_id)
                    """;
            unresolved = checked((int)(long)sql.ExecuteScalar()!);
        }
        return new(count, readers.Values.SelectMany(ids => ids).Distinct().Count(), readers.Count, attempts, unresolved)
        {
            SchemaStagingAttempts = schemas,
            PartitionStagingAttempts = partitions,
            KeyedMergeStagingAttempts = keyedMerges,
            EpochStagingAttempts = epochs,
            DataStagingAttempts = data,
            CompactionStagingAttempts = compactions
        };
    }
}
