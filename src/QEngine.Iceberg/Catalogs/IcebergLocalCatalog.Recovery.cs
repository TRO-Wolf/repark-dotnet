using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

public sealed partial class IcebergLocalCatalog
{
    /// <summary>Resolve proof against the current table identity without replaying any mutations.</summary>
    public async Task<IcebergWriteReceipt?> ReconcileVerifiedAsync(IReadOnlyList<string> identifier, Guid operationId,
        CancellationToken token = default)
    {
        var receipt = Reconcile(identifier, operationId);
        return receipt is null ? null : await VerifyReceiptAsync(identifier, receipt, token).ConfigureAwait(false);
    }

    private async Task<IcebergWriteReceipt> VerifyReceiptAsync(IReadOnlyList<string> identifier,
        IcebergWriteReceipt receipt, CancellationToken token)
    {
        try
        {
            var current = await LoadTableAsync(identifier, token).ConfigureAwait(false);
            if (current.Metadata.TableUuid != receipt.TableUuid)
                throw new InvalidDataException("The committed Iceberg table identity is no longer current.");
            return receipt;
        }
        catch (Exception error) when (error is IOException or KeyNotFoundException or InvalidDataException)
        {
            throw new IcebergCommitUnknownException(receipt.OperationId, error);
        }
    }

    /// <summary>
    /// Serialize a lost-response fence against publication. An already committed operation remains recoverable.
    /// Otherwise, this ID cannot be resubmitted or published by a late writer.
    /// </summary>
    public void FenceUnacknowledged(IReadOnlyList<string> identifier, Guid operationId)
    {
        var (ns, name) = WritableName(identifier);
        if (operationId == Guid.Empty) throw new ArgumentException("A valid operation ID is required.");
        using var db = Open(write: true, create: false);
        using var tx = db.BeginTransaction();
        if (Receipt(db, tx, ns, name, operationId, null, kind: null) is not null ||
            IsUncertain(db, tx, operationId)) return;
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            INSERT INTO qengine_iceberg_uncertain(catalog_name,operation_id)
            VALUES($catalog,$operation)
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$operation", operationId.ToString("D"));
        sql.ExecuteNonQuery();
        VerifyRecoveryInsert(db, tx, operationId, IsUncertain(db, tx, operationId));
        tx.Commit();
    }

    private bool IsUncertain(SqliteConnection db, SqliteTransaction tx, Guid operationId)
    {
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = "SELECT 1 FROM qengine_iceberg_uncertain WHERE catalog_name=$catalog AND operation_id=$operation";
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$operation", operationId.ToString("D"));
        return sql.ExecuteScalar() is not null;
    }

    private static void VerifyRecoveryInsert(SqliteConnection db, SqliteTransaction tx, Guid operationId, bool present)
    {
        // Each recovery transaction owns a fresh, unpooled connection and writes one marker.
        // Check its identity after triggers run and reject side effects even if the marker survived.
        if (!present || TotalChanges(db, tx) != 1)
            throw new IcebergCommitUnknownException(operationId,
                new InvalidDataException("Could not verify an isolated Iceberg recovery marker insert."));
    }

    private static long TotalChanges(SqliteConnection db, SqliteTransaction tx)
    {
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = "SELECT total_changes()";
        return (long)sql.ExecuteScalar()!;
    }
}
