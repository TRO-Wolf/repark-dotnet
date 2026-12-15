using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

/// <summary>Published pointer and pending creators for one catalog name, across provisional table UUIDs.</summary>
public sealed record IcebergCreationInventory(bool TableExists, int StagingAttempts);

public sealed partial class IcebergLocalCatalog
{
    // A creator has a private root and a provisional table UUID, but no prior metadata digest.
    // Keep its evidence separate from attempts scoped to the UUID of an existing table.
    private WriteAttempt RegisterCreateAttempt(string ns, string name, string tableUuid, Guid operationId,
        Guid directoryId, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var attempt = new WriteAttempt(ns, name, tableUuid, "create", operationId, directoryId, BaseSha256: null);
        using var db = Open(write: true, create: false);
        using var tx = db.BeginTransaction();
        using var sql = WriteAttemptCommand(db, tx, attempt);
        sql.CommandText = """
            CREATE TABLE IF NOT EXISTS qengine_iceberg_create_staging (
                catalog_name TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, operation_id TEXT NOT NULL, attempt_id TEXT NOT NULL,
                PRIMARY KEY(catalog_name,attempt_id));
            CREATE INDEX IF NOT EXISTS qengine_iceberg_create_staging_owner
                ON qengine_iceberg_create_staging(catalog_name,namespace,table_name);
            """;
        sql.ExecuteNonQuery();
        sql.CommandText = """
            INSERT INTO qengine_iceberg_create_staging
                (catalog_name,namespace,table_name,table_uuid,operation_id,attempt_id)
                VALUES($catalog,$ns,$name,$uuid,$operation,$attempt)
            """;
        VerifyAttemptRegistration(sql, attempt);
        token.ThrowIfCancellationRequested();
        tx.Commit();
        return attempt;
    }

    /// <summary>Read one SQLite snapshot even before a table exists. Counts cannot authorize cleanup or replay.</summary>
    public IcebergCreationInventory InspectCreation(IReadOnlyList<string> identifier, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(identifier);
        token.ThrowIfCancellationRequested();
        var parts = identifier.ToArray();
        using var db = Open();
        using var tx = db.BeginTransaction(deferred: true);
        bool exists = CreationPointer(parts, db, tx) is not null;
        if (!HasCatalogTable(db, tx, "qengine_iceberg_create_staging")) return new(exists, 0);
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            SELECT count(*) FROM qengine_iceberg_create_staging
            WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$name
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", string.Join('.', parts[..^1]));
        sql.Parameters.AddWithValue("$name", parts[^1]);
        token.ThrowIfCancellationRequested();
        return new(exists, checked((int)(long)sql.ExecuteScalar()!));
    }

    private string? CreationPointer(string[] parts, SqliteConnection db, SqliteTransaction tx)
    {
        try { return Locate(parts, db, tx); }
        catch (KeyNotFoundException) { return null; }
    }
}
