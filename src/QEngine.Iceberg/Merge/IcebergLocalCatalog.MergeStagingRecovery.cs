using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

/// <summary>Counts concern only private payload files for the requested table identity and operation.</summary>
public sealed record IcebergMergeStagingRecoveryResult(Guid OperationId, string TableUuid, bool Applied,
    int ExaminedAttempts, int EligibleAttempts, int EligibleFiles, long EligibleBytes,
    int DeletedAttempts, int DeletedFiles, long DeletedBytes, int ActiveAttempts, int SkippedAttempts);

public sealed partial class IcebergLocalCatalog
{
    private const string MergeStagingOwnerFilter = """
        WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$name AND table_uuid=$uuid
        AND operation_id=$operation AND attempt_id=$attempt
        """;

    internal IcebergMergeStaging StartMergeStaging(string ns, string name, string tableUuid, Guid operationId)
    {
        using var db = Open(write: true, create: false);
        using var tx = db.BeginTransaction();
        ThrowIfMergeFenced(db, tx, ns, name, tableUuid, operationId);
        var staging = new IcebergMergeStaging(Root, Name, ns, name, tableUuid, operationId);
        try
        {
            using var sql = db.CreateCommand();
            sql.Transaction = tx;
            sql.CommandText = """
                INSERT INTO qengine_iceberg_merge_staging(catalog_name,namespace,table_name,table_uuid,operation_id,attempt_id)
                VALUES($catalog,$ns,$name,$uuid,$operation,$attempt)
                """;
            AddOwner(sql, staging.Proof);
            sql.ExecuteNonQuery();
            sql.CommandText = "SELECT 1 FROM qengine_iceberg_merge_staging " + MergeStagingOwnerFilter;
            VerifyRecoveryInsert(db, tx, operationId, sql.ExecuteScalar() is not null);
            tx.Commit();
            return staging;
        }
        catch
        {
            try
            {
                var files = IcebergMergeStaging.Inspect(staging.DirectoryPath, staging.Proof, requirePayload: false);
                IcebergMergeStaging.DeleteContents(staging.DirectoryPath, files);
                IcebergMergeStaging.PruneEmptyParents(staging.DirectoryPath, Root);
            }
            catch (Exception error) when (error is IOException or InvalidDataException or UnauthorizedAccessException) { }
            finally { staging.Dispose(); }
            throw;
        }
    }

    // The writer retains its lease until after this best-effort cleanup. Recovery never waits
    // for a lease while holding its SQLite transaction, so this lock order cannot deadlock.
    private void CleanupMergeStaging(IcebergMergeStaging staging)
    {
        try
        {
            var files = IcebergMergeStaging.Inspect(staging.DirectoryPath, staging.Proof, requirePayload: false);
            using var db = Open(write: true, create: false);
            using var tx = db.BeginTransaction();
            // Keep the registration and private proof on a refused retirement. A cleanup
            // trigger must never invalidate the already settled receipt or table head.
            if (!TryRetireMergeAttempt(db, tx, staging.Proof)) return;
            IcebergMergeStaging.DeleteContents(staging.DirectoryPath, files);
            tx.Commit();
            IcebergMergeStaging.PruneEmptyParents(staging.DirectoryPath, Root);
        }
        catch (Exception error) when (error is IOException or InvalidDataException or UnauthorizedAccessException or SqliteException) { }
    }

    /// <summary>
    /// Preview (the default), or reclaim, abandoned unpublished SQL MERGE attempts for one table
    /// and operation. An existing lost-response fence, matching database and filesystem ownership
    /// proof, and an exclusive lease are required. This method never creates a fence or scans data
    /// in the warehouse; promoted, historical, legacy, active, and unproven files remain untouched.
    /// </summary>
    public IcebergMergeStagingRecoveryResult RecoverMergeStaging(IReadOnlyList<string> identifier, Guid operationId, bool apply = false)
    {
        var (ns, name) = WritableName(identifier);
        if (operationId == Guid.Empty) throw new ArgumentException("A valid operation ID is required.", nameof(operationId));
        var table = LoadTableAsync(identifier).AsTask().GetAwaiter().GetResult();
        string uuid = Guid.Parse(table.Metadata.TableUuid).ToString("D");
        int examined = 0, eligible = 0, eligibleFiles = 0, deleted = 0, deletedFiles = 0, active = 0, skipped = 0;
        long eligibleBytes = 0, deletedBytes = 0;
        using var db = Open(write: apply, create: false);
        using var tx = db.BeginTransaction(deferred: !apply);
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='qengine_iceberg_merge_staging'";
        if (sql.ExecuteScalar() is null) return Result(); // Read-only compatibility with 0.79 catalogs.
        if (!OperatingSystem.IsLinux()) throw new PlatformNotSupportedException("Local MERGE staging recovery requires Linux leases.");
        sql.CommandText = """
            SELECT attempt_id FROM qengine_iceberg_merge_staging WHERE catalog_name=$catalog
            AND namespace=$ns AND table_name=$name AND table_uuid=$uuid AND operation_id=$operation
            ORDER BY attempt_id LIMIT 10001
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", ns);
        sql.Parameters.AddWithValue("$name", name);
        sql.Parameters.AddWithValue("$uuid", uuid);
        sql.Parameters.AddWithValue("$operation", operationId.ToString("D"));
        var attempts = new List<string>();
        using (var rows = sql.ExecuteReader()) while (rows.Read()) attempts.Add(rows.GetString(0));
        if (attempts.Count > 10_000) throw new InvalidDataException("Too many MERGE attempts for one recovery request.");
        sql.CommandText = """
            SELECT 1 WHERE EXISTS(SELECT 1 FROM qengine_iceberg_uncertain WHERE catalog_name=$catalog AND operation_id=$operation)
            AND NOT EXISTS(SELECT 1 FROM qengine_iceberg_commits WHERE catalog_name=$catalog AND operation_id=$operation)
            AND EXISTS(SELECT 1 FROM iceberg_tables WHERE catalog_name=$catalog AND table_namespace=$ns
                AND table_name=$name AND metadata_location=$location)
            """;
        sql.Parameters.AddWithValue("$location", table.MetadataLocation);
        bool fenced = sql.ExecuteScalar() is not null;
        if (!fenced && IsMergeFenced(db, tx, ns, name, uuid, operationId))
        {
            sql.CommandText = """
                SELECT 1 WHERE NOT EXISTS(SELECT 1 FROM qengine_iceberg_commits WHERE catalog_name=$catalog AND operation_id=$operation)
                AND EXISTS(SELECT 1 FROM iceberg_tables WHERE catalog_name=$catalog AND table_namespace=$ns
                    AND table_name=$name AND metadata_location=$location)
                """;
            fenced = sql.ExecuteScalar() is not null;
        }
        foreach (var attemptText in attempts)
        {
            examined++;
            if (!fenced || !Guid.TryParseExact(attemptText, "D", out var attempt)) { skipped++; continue; }
            var owner = new IcebergMergeStaging.Owner(1, Name, ns, name, uuid, operationId, attempt);
            string original = IcebergMergeStaging.AttemptPath(Root, uuid, operationId, attempt);
            string claiming = original + ".recovering";
            try
            {
                IcebergLocalFileIO.RejectLinks(original);
                IcebergLocalFileIO.RejectLinks(claiming);
                // A deterministic private rename lets a later recovery finish an interrupted reclaim.
                if (Directory.Exists(original) && Directory.Exists(claiming)) throw new InvalidDataException("Ambiguous MERGE recovery directory.");
                string directory = Directory.Exists(original) ? original : claiming;
                using var lease = IcebergMergeStaging.TryLease(directory);
                if (lease is null) { active++; continue; }
                var files = IcebergMergeStaging.Inspect(directory, owner, requirePayload: directory == original);
                long bytes = 0;
                foreach (var file in files) bytes = checked(bytes + new FileInfo(file).Length);
                eligible++; eligibleFiles = checked(eligibleFiles + files.Length); eligibleBytes = checked(eligibleBytes + bytes);
                if (!apply) continue;
                // Prove the exact delete is isolated before touching the filesystem.
                // A failed attempt must not undo earlier retirements or endanger later ones.
                tx.Save("attempt");
                try
                {
                    if (!TryRetireMergeAttempt(db, tx, owner))
                        throw new InvalidDataException("MERGE staging retirement was not isolated.");
                    if (directory == original) Directory.Move(original, claiming);
                    files = IcebergMergeStaging.Inspect(claiming, owner, requirePayload: false);
                    IcebergMergeStaging.DeleteContents(claiming, files);
                }
                catch (Exception error) when (error is IOException or InvalidDataException or UnauthorizedAccessException)
                {
                    tx.Rollback("attempt");
                    tx.Release("attempt");
                    skipped++;
                    continue;
                }
                tx.Release("attempt");
                deleted++; deletedFiles = checked(deletedFiles + files.Length); deletedBytes = checked(deletedBytes + bytes);
                try { IcebergMergeStaging.PruneEmptyParents(claiming, Root); }
                catch (Exception error) when (error is IOException or UnauthorizedAccessException) { }
            }
            catch (Exception error) when (error is IOException or InvalidDataException or UnauthorizedAccessException) { skipped++; }
        }
        if (apply) tx.Commit();
        return Result();

        IcebergMergeStagingRecoveryResult Result() => new(operationId, uuid, apply, examined, eligible, eligibleFiles,
            eligibleBytes, deleted, deletedFiles, deletedBytes, active, skipped);
    }

    private static void AddOwner(SqliteCommand sql, IcebergMergeStaging.Owner owner)
    {
        sql.Parameters.AddWithValue("$catalog", owner.Catalog);
        sql.Parameters.AddWithValue("$ns", owner.Namespace);
        sql.Parameters.AddWithValue("$name", owner.Table);
        sql.Parameters.AddWithValue("$uuid", owner.TableUuid);
        sql.Parameters.AddWithValue("$operation", owner.OperationId.ToString("D"));
        sql.Parameters.AddWithValue("$attempt", owner.AttemptId.ToString("D"));
    }

    private static bool TryRetireMergeAttempt(SqliteConnection db, SqliteTransaction tx, IcebergMergeStaging.Owner owner)
    {
        // SQLite includes trigger writes and rolled-back savepoints in the cumulative count.
        // Take a fresh baseline for each attempt handled by this connection.
        long before = TotalChanges(db, tx);
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = "DELETE FROM qengine_iceberg_merge_staging " + MergeStagingOwnerFilter;
        AddOwner(sql, owner);
        return sql.ExecuteNonQuery() == 1 && TotalChanges(db, tx) == before + 1;
    }
}
