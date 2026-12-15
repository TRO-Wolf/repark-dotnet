using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

public sealed partial class IcebergLocalCatalog
{
    // Operation IDs are replay identities. Different writers can stage the same operation
    // concurrently, so publication and cleanup must retire only their own attempt.
    private sealed record WriteAttempt(string Namespace, string Table, string TableUuid,
        string Kind, Guid OperationId, Guid AttemptId);

    // An append epoch keeps its existing data receipt and context. Its directory has a
    // separate identity from the caller's attempt ID used to prove a staging rejection.
    private static string WriteStagingKind(string receiptKind, string? contextSha256) =>
        receiptKind == "data" && contextSha256 is not null ? "epoch" : receiptKind;

    private WriteAttempt RegisterWriteAttempt(string ns, string name, IcebergTable table, string kind,
        Guid operationId, Guid attemptId, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var attempt = new WriteAttempt(ns, name, table.Metadata.TableUuid, kind, operationId, attemptId);
        using var db = Open(write: true, create: false);
        using var tx = db.BeginTransaction();
        using var sql = WriteAttemptCommand(db, tx, attempt);
        sql.CommandText = """
            CREATE TABLE IF NOT EXISTS qengine_iceberg_write_staging (
                catalog_name TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, kind TEXT NOT NULL, operation_id TEXT NOT NULL,
                attempt_id TEXT NOT NULL, base_sha256 TEXT NOT NULL,
                PRIMARY KEY(catalog_name,attempt_id));
            CREATE INDEX IF NOT EXISTS qengine_iceberg_write_staging_owner
                ON qengine_iceberg_write_staging(catalog_name,namespace,table_name,table_uuid,kind);
            """;
        sql.ExecuteNonQuery();
        sql.CommandText = """
            INSERT INTO qengine_iceberg_write_staging
                (catalog_name,namespace,table_name,table_uuid,kind,operation_id,attempt_id,base_sha256)
                VALUES($catalog,$ns,$name,$uuid,$kind,$operation,$attempt,$digest)
            """;
        sql.Parameters.AddWithValue("$digest", table.MetadataSha256);
        if (sql.ExecuteNonQuery() != 1)
            throw new IcebergConflictException("Iceberg write staging registration was not recorded.");
        token.ThrowIfCancellationRequested();
        tx.Commit();
        return attempt;
    }

    private SqliteCommand WriteAttemptCommand(SqliteConnection db, SqliteTransaction tx, WriteAttempt attempt)
    {
        var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", attempt.Namespace);
        sql.Parameters.AddWithValue("$name", attempt.Table);
        sql.Parameters.AddWithValue("$uuid", Guid.Parse(attempt.TableUuid).ToString("D"));
        sql.Parameters.AddWithValue("$kind", attempt.Kind);
        sql.Parameters.AddWithValue("$operation", attempt.OperationId.ToString("D"));
        sql.Parameters.AddWithValue("$attempt", attempt.AttemptId.ToString("D"));
        return sql;
    }

    private bool RetireWriteAttempt(SqliteConnection db, SqliteTransaction tx, WriteAttempt attempt)
    {
        using var sql = WriteAttemptCommand(db, tx, attempt);
        sql.CommandText = attempt.Kind == "create" ? """
            DELETE FROM qengine_iceberg_create_staging
            WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$name AND table_uuid=$uuid
                AND operation_id=$operation AND attempt_id=$attempt
            """ : """
            DELETE FROM qengine_iceberg_write_staging
            WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$name AND table_uuid=$uuid
                AND kind=$kind AND operation_id=$operation AND attempt_id=$attempt
            """;
        return sql.ExecuteNonQuery() == 1;
    }

    private void CleanupStagedOutput(WriteAttempt? attempt, List<string> artifacts, string? dataDirectory,
        string? creationRoot = null)
    {
        // Try every owned path. Never remove a shared table directory or retire a partially cleaned attempt.
        bool cleaned = true;
        foreach (string path in artifacts) cleaned &= Cleanup(() => File.Delete(Files.Resolve(path)));
        if (dataDirectory is not null)
            cleaned &= Cleanup(() => Directory.Delete(Files.Resolve(dataDirectory), recursive: true));
        // Only the losing creator owns this provisional root. An unexpected file anywhere
        // outside its private data directory prevents removal and retains the registration.
        if (cleaned && creationRoot is not null)
        {
            cleaned &= Cleanup(() => Directory.Delete(Files.Resolve(Path.Combine(creationRoot, "metadata"))));
            cleaned &= Cleanup(() => Directory.Delete(Files.Resolve(Path.Combine(creationRoot, "data"))));
            if (cleaned) cleaned = Cleanup(() => Directory.Delete(Files.Resolve(creationRoot)));
        }
        if (cleaned && attempt is not null) RetireCleanedAttempt(attempt);
    }

    private static bool Cleanup(Action action)
    {
        try { action(); return true; }
        catch (Exception e) when (e is IOException or UnauthorizedAccessException) { return false; }
    }

    private void RetireCleanedAttempt(WriteAttempt attempt)
    {
        // Called only after known failure, no-op or replay and successful cleanup of private output.
        // An inaccessible catalog must not mask the original exception or a winning receipt.
        try
        {
            using var db = Open(write: true, create: false);
            using var tx = db.BeginTransaction();
            if (RetireWriteAttempt(db, tx, attempt)) tx.Commit();
        }
        catch (Exception e) when (e is SqliteException or IOException or UnauthorizedAccessException) { }
    }
}
