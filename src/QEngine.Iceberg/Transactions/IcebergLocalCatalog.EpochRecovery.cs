using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

public sealed partial class IcebergLocalCatalog
{
    private const string MatchingEpochRejection = """
        FROM qengine_iceberg_epoch_rejections
        WHERE catalog_name=$catalog AND operation_id=$operation AND attempt_id=$attempt
          AND namespace=$ns AND table_name=$name AND table_uuid=$uuid AND context_sha256=$context
        """;

    // Create this optional ledger only on the failure path. The operation UUID stays
    // fixed across retries. The attempt UUID identifies a single native invocation.
    private void RecordEpochRejection(string ns, string name, string tableUuid, IcebergWriteRequest request)
    {
        using var db = Open(write: true, create: false);
        using var tx = db.BeginTransaction();
        if (Receipt(db, tx, ns, name, request.OperationId, null, kind: null) is not null) return;
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            CREATE TABLE IF NOT EXISTS qengine_iceberg_epoch_rejections (
                catalog_name TEXT NOT NULL, operation_id TEXT NOT NULL, attempt_id TEXT NOT NULL,
                namespace TEXT NOT NULL, table_name TEXT NOT NULL, table_uuid TEXT NOT NULL, context_sha256 TEXT NOT NULL,
                PRIMARY KEY(catalog_name, operation_id, attempt_id));
            INSERT INTO qengine_iceberg_epoch_rejections
                (catalog_name, operation_id, attempt_id, namespace, table_name, table_uuid, context_sha256)
                VALUES($catalog,$operation,$attempt,$ns,$name,$uuid,$context) ON CONFLICT DO NOTHING;
            """;
        BindEpochAttempt(sql, request.OperationId, request.EpochAttemptId!.Value, ns, name, tableUuid, request.Epoch!.ContextSha256);
        // A duplicate is safe only for the exact original identity. This fresh
        // connection may have inserted that row and changed nothing else.
        int inserted = sql.ExecuteNonQuery();
        sql.CommandText = "SELECT total_changes() " + MatchingEpochRejection;
        if (inserted is not (0 or 1) || sql.ExecuteScalar() is not long changes || changes != inserted)
            throw new IcebergConflictException("Iceberg epoch staging rejection could not be verified.");
        tx.Commit();
    }

    /// <summary>Check a durable rejection for exactly one append attempt. Absence is never permission to retry.
    /// The coordinator must still check the original target base and plan and submit a fresh attempt ID.</summary>
    public bool WasEpochStageRejected(IReadOnlyList<string> identifier, Guid operationId, Guid attemptId,
        string expectedTableUuid, string contextSha256)
    {
        var (ns, name) = WritableName(identifier);
        if (operationId == Guid.Empty || attemptId == Guid.Empty || !Guid.TryParse(expectedTableUuid, out var tableId) ||
            tableId == Guid.Empty || contextSha256 is not { Length: 64 } || !contextSha256.All(char.IsAsciiHexDigit))
            throw new ArgumentException("Invalid epoch attempt identity.");
        using var db = Open();
        using var tx = db.BeginTransaction(deferred: true);
        if (!HasCatalogTable(db, tx, "qengine_iceberg_epoch_rejections") ||
            Receipt(db, tx, ns, name, operationId, null, kind: null) is not null ||
            IsMergeFenced(db, tx, ns, name, expectedTableUuid, operationId)) return false;
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = "SELECT 1 " + MatchingEpochRejection +
            " AND NOT EXISTS (SELECT 1 FROM qengine_iceberg_uncertain WHERE catalog_name=$catalog AND operation_id=$operation)";
        BindEpochAttempt(sql, operationId, attemptId, ns, name, tableId.ToString("D"), contextSha256);
        return sql.ExecuteScalar() is not null;
    }

    private void BindEpochAttempt(SqliteCommand sql, Guid operation, Guid attempt, string ns, string name,
        string tableUuid, string context)
    {
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$operation", operation.ToString("D"));
        sql.Parameters.AddWithValue("$attempt", attempt.ToString("D"));
        sql.Parameters.AddWithValue("$ns", ns);
        sql.Parameters.AddWithValue("$name", name);
        sql.Parameters.AddWithValue("$uuid", tableUuid);
        sql.Parameters.AddWithValue("$context", context);
    }

    // A duplicate delivery of a rejected attempt may not publish. Retire the
    // evidence in the same transaction as the winning pointer and receipt.
    private int ClearRejectedEpochAttempts(SqliteConnection db, SqliteTransaction tx, IcebergPublishRequest change)
    {
        if (!HasCatalogTable(db, tx, "qengine_iceberg_epoch_rejections")) return 0;
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            SELECT count(*), coalesce(max(attempt_id=$attempt OR namespace<>$ns OR table_name<>$name
                OR table_uuid<>$uuid OR context_sha256<>$context), 0)
            FROM qengine_iceberg_epoch_rejections WHERE catalog_name=$catalog AND operation_id=$operation
            """;
        BindEpochAttempt(sql, change.OperationId, change.EpochAttemptId ?? Guid.Empty,
            change.Namespace, change.Name, change.TableUuid, change.ContextSha256!);
        long expected;
        using (var row = sql.ExecuteReader())
        {
            if (!row.Read() || row.GetBoolean(1))
                throw new IcebergConflictException("A rejected epoch requires the same intent and a fresh attempt ID.");
            expected = row.GetInt64(0);
        }
        sql.CommandText = "DELETE FROM qengine_iceberg_epoch_rejections WHERE catalog_name=$catalog AND operation_id=$operation";
        int removed = sql.ExecuteNonQuery();
        if (removed != expected)
            throw new IcebergConflictException("Iceberg publication did not retire every rejected epoch attempt.");
        return removed;
    }
}
