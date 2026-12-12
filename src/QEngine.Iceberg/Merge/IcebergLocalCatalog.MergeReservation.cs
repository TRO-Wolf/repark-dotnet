using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

public sealed record IcebergMergeReservationResult(Guid OperationId, string TableUuid, string Status,
    IcebergWriteReceipt? Receipt = null);

public sealed partial class IcebergLocalCatalog
{
    /// <summary>
    /// Durably reserve authority to fence a local SQL MERGE before its writer starts. The caller
    /// must recover this acknowledgement before submission. The reservation is scoped to the
    /// granted namespace, table name, expected table UUID and operation ID, survives attempt cleanup,
    /// and does not validate the writer's snapshot, SQL or input. It writes only the existing catalog.
    /// A matching verified SQL MERGE family receipt wins; other families conflict and legacy data
    /// receipts without family proof remain unknown without changing the catalog. The reservation
    /// blocks other operation families from publishing the same catalog-wide operation ID.
    /// An older catalog-wide uncertain marker cannot establish this identity and remains blocked.
    /// </summary>
    public IcebergMergeReservationResult ReserveMergeOperation(IReadOnlyList<string> identifier,
        Guid operationId, string expectedTableUuid)
    {
        var (ns, name) = WritableName(identifier);
        if (operationId == Guid.Empty || !Guid.TryParse(expectedTableUuid, out var tableId) || tableId == Guid.Empty)
            throw new ArgumentException("A valid recorded table UUID and operation ID are required.");
        string uuid = tableId.ToString("D");
        using var db = Open(write: true, create: false);
        using var tx = db.BeginTransaction();
        var bytes = ReadMergeRecoveryMetadata(db, tx, ns, name, tableId);
        if (VerifiedMergeRecoveryReceipt(db, tx, ns, name, operationId, tableId, bytes) is { } receipt)
            return new(operationId, uuid, "already-committed", receipt);
        if (IsMergeFenced(db, tx, ns, name, uuid, operationId))
            return new(operationId, uuid, "already-fenced");
        if (HasCatalogTable(db, tx, "qengine_iceberg_uncertain"))
        {
            using var uncertain = db.CreateCommand();
            uncertain.Transaction = tx;
            uncertain.CommandText = "SELECT 1 FROM qengine_iceberg_uncertain WHERE catalog_name=$catalog AND operation_id=$operation";
            uncertain.Parameters.AddWithValue("$catalog", Name);
            uncertain.Parameters.AddWithValue("$operation", operationId.ToString("D"));
            if (uncertain.ExecuteScalar() is not null)
                throw new IcebergCommitUnknownException(operationId,
                    new InvalidOperationException("An earlier catalog-wide uncertain operation has no table identity proof."));
        }
        bool alreadyReserved = IsMergeReserved(db, tx, ns, name, uuid, operationId);
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            CREATE TABLE IF NOT EXISTS qengine_iceberg_merge_reservations (
                catalog_name TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, operation_id TEXT NOT NULL,
                PRIMARY KEY(catalog_name,namespace,table_name,table_uuid,operation_id));
            INSERT INTO qengine_iceberg_merge_reservations(catalog_name,namespace,table_name,table_uuid,operation_id)
            VALUES($catalog,$ns,$name,$uuid,$operation) ON CONFLICT DO NOTHING;
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", ns);
        sql.Parameters.AddWithValue("$name", name);
        sql.Parameters.AddWithValue("$uuid", uuid);
        sql.Parameters.AddWithValue("$operation", operationId.ToString("D"));
        sql.ExecuteNonQuery();
        EnsureMergeOperationFamilyGuard(db, tx);
        tx.Commit();
        return new(operationId, uuid, alreadyReserved ? "already-reserved" : "reserved");
    }

    private bool IsMergeReserved(SqliteConnection db, SqliteTransaction? tx, string ns, string name,
        string uuid, Guid operationId)
    {
        if (!HasCatalogTable(db, tx, "qengine_iceberg_merge_reservations")) return false;
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            SELECT 1 FROM qengine_iceberg_merge_reservations WHERE catalog_name=$catalog AND namespace=$ns
            AND table_name=$name AND table_uuid=$uuid AND operation_id=$operation
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", ns);
        sql.Parameters.AddWithValue("$name", name);
        sql.Parameters.AddWithValue("$uuid", Guid.Parse(uuid).ToString("D"));
        sql.Parameters.AddWithValue("$operation", operationId.ToString("D"));
        return sql.ExecuteScalar() is not null;
    }

    private ReadOnlyMemory<byte> ReadMergeRecoveryMetadata(SqliteConnection db, SqliteTransaction tx, string ns,
        string name, Guid tableId)
    {
        if (!HasCatalogTable(db, tx, "iceberg_tables") || !HasCatalogTable(db, tx, "qengine_iceberg_commits"))
            throw new NotSupportedException("This catalog has no QEngine commit authority.");
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        var filter = TableFilter(sql);
        sql.CommandText = """
            SELECT metadata_location FROM iceberg_tables WHERE catalog_name=$catalog AND table_namespace=$ns
            AND table_name=$name
            """ + filter + " LIMIT 2";
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", ns);
        sql.Parameters.AddWithValue("$name", name);
        string location;
        using (var rows = sql.ExecuteReader())
        {
            if (!rows.Read()) throw new KeyNotFoundException("No such Iceberg table.");
            if (rows.IsDBNull(0)) throw new InvalidDataException("Missing Iceberg metadata location.");
            location = rows.GetString(0);
            if (rows.Read()) throw new InvalidDataException("Duplicate catalog record.");
        }
        // Hold publication's writer transaction through identity and receipt verification. Read
        // this one object once, so neither a changed pointer nor a second lookup can substitute it.
        var bytes = IcebergTable.ReadMetadataAsync(Files, location, default).AsTask().GetAwaiter().GetResult();
        var metadata = IcebergTableMetadata.Parse(bytes, inspectionOnly: true);
        Files.ValidateTable(metadata);
        if (Guid.Parse(metadata.TableUuid) != tableId)
            throw new IcebergConflictException("The recorded SQL MERGE table UUID is no longer current.");
        return bytes;
    }

    private IcebergWriteReceipt? VerifiedMergeRecoveryReceipt(SqliteConnection db, SqliteTransaction tx,
        string ns, string name, Guid operationId, Guid tableId, ReadOnlyMemory<byte> bytes)
    {
        var receipt = Receipt(db, tx, ns, name, operationId, null, kind: "data", compatible: true,
            operationFamily: SqlMergeOperationFamily);
        if (receipt is null) return null;
        if (receipt.Kind != "data")
            throw new IcebergConflictException("The SQL MERGE operation ID belongs to another operation kind.");
        if (!Guid.TryParse(receipt.TableUuid, out var receiptId) || receiptId != tableId)
            throw new IcebergConflictException("The SQL MERGE operation receipt belongs to another table identity.");
        // Match ReconcileVerifiedAsync's strict metadata validation on these same bytes.
        try { _ = IcebergTableMetadata.Parse(bytes); }
        catch (InvalidDataException error) { throw new IcebergCommitUnknownException(operationId, error); }
        return receipt;
    }
}
