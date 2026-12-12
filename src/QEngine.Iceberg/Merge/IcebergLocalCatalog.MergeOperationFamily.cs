using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

public sealed partial class IcebergLocalCatalog
{
    private const string SqlMergeOperationFamily = "sql-merge";

    // Nullable for compatibility: pre-0.86 writers omit this column. Never infer the family
    // from kind=data, a reservation, counts, or a fingerprint that an old writer supplied.
    private void EnsureMergeOperationFamilyGuard(SqliteConnection db, SqliteTransaction tx)
    {
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = "SELECT 1 FROM pragma_table_info('qengine_iceberg_commits') WHERE name='operation_family'";
        if (sql.ExecuteScalar() is null)
        {
            sql.CommandText = "ALTER TABLE qengine_iceberg_commits ADD COLUMN operation_family TEXT";
            sql.ExecuteNonQuery();
        }
        InstallMergePublicationFamilyGuard(db, tx);
        sql.CommandText = """
            CREATE TRIGGER IF NOT EXISTS qengine_iceberg_merge_reservation_family_guard
            BEFORE INSERT ON qengine_iceberg_commits
            WHEN coalesce(NEW.operation_family,'') <> 'sql-merge'
                AND EXISTS(SELECT 1 FROM qengine_iceberg_merge_reservations AS reservation
                    WHERE reservation.catalog_name=NEW.catalog_name AND reservation.operation_id=NEW.operation_id)
            BEGIN SELECT RAISE(ROLLBACK,'QEngine operation ID is reserved for SQL MERGE.'); END;
            """;
        sql.ExecuteNonQuery();
    }

    private void InstallMergePublicationFamilyGuard(SqliteConnection db, SqliteTransaction tx)
    {
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        // A delayed old writer may have checked for a receipt before the new MERGE committed.
        // ROLLBACK, rather than ABORT, also undoes any metadata pointer CAS it already executed.
        sql.CommandText = """
            CREATE TRIGGER IF NOT EXISTS qengine_iceberg_merge_publication_family_guard
            BEFORE INSERT ON qengine_iceberg_commits
            WHEN EXISTS(SELECT 1 FROM qengine_iceberg_commits AS committed
                WHERE committed.catalog_name=NEW.catalog_name AND committed.operation_id=NEW.operation_id
                AND committed.operation_family='sql-merge')
            BEGIN SELECT RAISE(ROLLBACK,'QEngine SQL MERGE operation is already published.'); END;
            """;
        sql.ExecuteNonQuery();
    }

    private void ThrowIfMergeFamilyReserved(SqliteConnection db, SqliteTransaction tx, Guid operationId, string family)
    {
        if (family == SqlMergeOperationFamily || !HasCatalogTable(db, tx, "qengine_iceberg_merge_reservations")) return;
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = "SELECT 1 FROM qengine_iceberg_merge_reservations WHERE catalog_name=$catalog AND operation_id=$operation";
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$operation", operationId.ToString("D"));
        if (sql.ExecuteScalar() is not null)
            throw new IcebergConflictException("Iceberg operation ID is reserved for the SQL MERGE operation family.");
    }
}
