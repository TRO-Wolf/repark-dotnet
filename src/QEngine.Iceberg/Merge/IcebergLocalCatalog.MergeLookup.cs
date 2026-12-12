namespace QEngine.Iceberg;

/// <summary>
/// A point-in-time local MERGE observation. Status is absent, reserved, fenced, committed or
/// conflict. Only committed includes a verified receipt. Absent does not authorize resubmission.
/// </summary>
public sealed record IcebergMergeLookupResult(Guid OperationId, string TableUuid, string Status,
    IcebergWriteReceipt? Receipt = null);

public sealed partial class IcebergLocalCatalog
{
    /// <summary>
    /// Read the state of one local SQL MERGE intent without creating a catalog, changing its
    /// schema, reserving or fencing an operation, or modifying staging or warehouse objects.
    /// Requires the same explicit namespace grant and recorded UUIDs as reservation and fencing.
    /// Catalog state and the current metadata identity are verified in one read transaction.
    /// A matching verified SQL MERGE family receipt wins, followed by an exact scoped fence and reservation.
    /// Legacy data receipts without operation-family proof produce an unknown outcome. A missing or
    /// replaced table, incompatible receipt or unrelated registration without scoped authority
    /// is conflict. Unrelated reservations do not establish authority for this identity.
    /// A catalog-wide uncertain marker without a matching receipt or scoped fence throws
    /// IcebergCommitUnknownException, even when a reservation exists: it proves no table identity.
    /// Absent means no reservation, fence or receipt was observed; a native attempt may already
    /// be registered, may have been cleaned up, or may publish after this read. It is never proof
    /// that retrying is safe. No status reserves or fences future work.
    /// </summary>
    public IcebergMergeLookupResult LookupMergeOperation(IReadOnlyList<string> identifier,
        Guid operationId, string expectedTableUuid)
    {
        var (ns, name) = WritableName(identifier);
        if (operationId == Guid.Empty || !Guid.TryParse(expectedTableUuid, out var tableId) || tableId == Guid.Empty)
            throw new ArgumentException("A valid recorded table UUID and operation ID are required.");
        string uuid = tableId.ToString("D");
        using var db = Open(write: false, create: false);
        // A deferred read transaction works on a read-only connection and pins all catalog
        // evidence while reading the one immutable metadata object named by that snapshot.
        using var tx = db.BeginTransaction(deferred: true);
        try
        {
            var bytes = ReadMergeRecoveryMetadata(db, tx, ns, name, tableId);
            if (VerifiedMergeRecoveryReceipt(db, tx, ns, name, operationId, tableId, bytes) is { } receipt)
                return new(operationId, uuid, "committed", receipt);
            if (IsMergeFenced(db, tx, ns, name, uuid, operationId))
                return new(operationId, uuid, "fenced");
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
            if (IsMergeReserved(db, tx, ns, name, uuid, operationId))
                return new(operationId, uuid, "reserved");
            // Registration alone is not a durable pre-submission reservation. Match fencing's
            // identity guard, while permitting an exact registration alongside unrelated ones.
            _ = HasMergeRegistration(db, tx, ns, name, tableId, operationId);
            return new(operationId, uuid, "absent");
        }
        catch (Exception error) when (error is IcebergConflictException or KeyNotFoundException)
        {
            return new(operationId, uuid, "conflict");
        }
    }
}
