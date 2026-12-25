using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

public sealed record IcebergMergeFenceResult(Guid OperationId, string TableUuid, string Status,
    IcebergWriteReceipt? Receipt = null);

public sealed partial class IcebergLocalCatalog
{
    /// <summary>
    /// Fence one reserved or registered SQL MERGE intent using the recorded table UUID and operation
    /// ID. The current table identity and exact reservation or native attempt registration authorize
    /// the fence; caller-supplied IDs alone do not. Without either authority, the result is unknown
    /// and nothing is changed. No warehouse
    /// object is removed. Publication, including a no-op, and fencing serialize in SQLite.
    /// Already-committed requires a matching verified SQL MERGE family receipt; legacy data receipts
    /// without family proof produce an unknown outcome. Other operation families are conflicts.
    /// </summary>
    public IcebergMergeFenceResult FenceMergeUnacknowledged(IReadOnlyList<string> identifier,
        Guid operationId, string expectedTableUuid)
    {
        var (ns, name) = WritableName(identifier);
        if (operationId == Guid.Empty || !Guid.TryParse(expectedTableUuid, out var tableId) || tableId == Guid.Empty)
            throw new ArgumentException("A valid recorded table UUID and operation ID are required.");
        string uuid = tableId.ToString("D");
        // ReadWrite, rather than ReadWriteCreate: recovery must not create an absent catalog.
        using var db = Open(write: true, create: false);
        using var tx = db.BeginTransaction();
        var bytes = ReadMergeRecoveryMetadata(db, tx, ns, name, tableId);
        if (VerifiedMergeRecoveryReceipt(db, tx, ns, name, operationId, tableId, bytes) is { } receipt)
            return new(operationId, uuid, "already-committed", receipt);
        if (IsMergeFenced(db, tx, ns, name, uuid, operationId))
            return new(operationId, uuid, "already-fenced");
        if (!IsMergeReserved(db, tx, ns, name, uuid, operationId) &&
            !HasMergeRegistration(db, tx, ns, name, tableId, operationId))
            return new(operationId, uuid, "unknown");
        // Install only after the existing catalog has proved this exact intent. The trigger also
        // protects 0.80/0.81 writers: ROLLBACK undoes their pointer CAS as well as the receipt insert.
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            CREATE TABLE IF NOT EXISTS qengine_iceberg_merge_fences (
                catalog_name TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, operation_id TEXT NOT NULL,
                PRIMARY KEY(catalog_name,namespace,table_name,table_uuid,operation_id));
            CREATE TRIGGER IF NOT EXISTS qengine_iceberg_merge_fence_guard
            BEFORE INSERT ON qengine_iceberg_commits
            WHEN EXISTS(SELECT 1 FROM qengine_iceberg_merge_fences AS fence
                WHERE fence.catalog_name=NEW.catalog_name AND fence.namespace=NEW.namespace
                AND fence.table_name=NEW.table_name
                AND replace(fence.table_uuid,'-','')=lower(replace(NEW.table_uuid,'-',''))
                AND fence.operation_id=NEW.operation_id)
            BEGIN SELECT RAISE(ROLLBACK,'QEngine SQL MERGE operation is fenced.'); END;
            INSERT INTO qengine_iceberg_merge_fences(catalog_name,namespace,table_name,table_uuid,operation_id)
            VALUES($catalog,$ns,$name,$uuid,$operation);
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", ns);
        sql.Parameters.AddWithValue("$name", name);
        sql.Parameters.AddWithValue("$uuid", uuid);
        sql.Parameters.AddWithValue("$operation", operationId.ToString("D"));
        sql.ExecuteNonQuery();
        VerifyRecoveryInsert(db, tx, operationId, IsMergeFenced(db, tx, ns, name, uuid, operationId));
        tx.Commit();
        return new(operationId, uuid, "fenced");
    }

    private bool HasMergeRegistration(SqliteConnection db, SqliteTransaction tx, string ns, string name,
        Guid tableId, Guid operationId)
    {
        if (!HasCatalogTable(db, tx, "qengine_iceberg_merge_staging")) return false;
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            SELECT namespace,table_name,table_uuid FROM qengine_iceberg_merge_staging
            WHERE catalog_name=$catalog AND operation_id=$operation
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$operation", operationId.ToString("D"));
        bool unrelated = false;
        using var rows = sql.ExecuteReader();
        while (rows.Read())
        {
            if (rows.GetString(0) == ns && rows.GetString(1) == name &&
                Guid.TryParse(rows.GetString(2), out var registeredId) && registeredId == tableId)
                return true;
            unrelated = true;
        }
        if (unrelated)
            throw new IcebergConflictException("The SQL MERGE operation registration belongs to another table identity.");
        return false;
    }

    private static bool HasCatalogTable(SqliteConnection db, SqliteTransaction? tx, string table)
    {
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = "SELECT 1 FROM sqlite_master WHERE type='table' AND name=$schema";
        sql.Parameters.AddWithValue("$schema", table);
        return sql.ExecuteScalar() is not null;
    }

    private bool IsMergeFenced(SqliteConnection db, SqliteTransaction? tx, string ns, string name,
        string uuid, Guid operationId)
    {
        if (!HasCatalogTable(db, tx, "qengine_iceberg_merge_fences")) return false;
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            SELECT 1 FROM qengine_iceberg_merge_fences WHERE catalog_name=$catalog AND namespace=$ns
            AND table_name=$name AND table_uuid=$uuid AND operation_id=$operation
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", ns);
        sql.Parameters.AddWithValue("$name", name);
        sql.Parameters.AddWithValue("$uuid", Guid.Parse(uuid).ToString("D"));
        sql.Parameters.AddWithValue("$operation", operationId.ToString("D"));
        return sql.ExecuteScalar() is not null;
    }

    private void ThrowIfMergeFenced(SqliteConnection db, SqliteTransaction? tx, string ns, string name,
        string uuid, Guid operationId)
    {
        if (IsMergeFenced(db, tx, ns, name, uuid, operationId))
            throw new IcebergCommitUnknownException(operationId,
                new InvalidOperationException("The registered SQL MERGE operation was fenced after a lost response."));
    }
}
