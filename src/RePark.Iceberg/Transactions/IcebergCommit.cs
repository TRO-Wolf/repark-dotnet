namespace RePark.Iceberg;

public sealed class IcebergConflictException(string message) : InvalidOperationException(message);

public sealed class IcebergCommitUnknownException(Guid operationId, Exception cause)
    : IOException($"Iceberg commit outcome unknown for {operationId:D}. Reconcile before retrying.", cause)
{
    public Guid OperationId { get; } = operationId;
}

public enum IcebergWriteMode { Create, Append, Overwrite, CreateEmpty, OverwritePartitions }

public sealed record IcebergWriteReceipt(string TableUuid, long? SnapshotId, Guid OperationId, long Rows, bool Replayed, bool Unchanged = false,
    int InputFiles = 0, int OutputFiles = 0, string Kind = "data", string? ContextSha256 = null,
    long Inserted = 0, long Updated = 0, long Deleted = 0, long UnchangedRows = 0);

internal sealed record IcebergPublishRequest(string Namespace, string Name, Guid OperationId,
    string Fingerprint, string? BaseLocation, string Location, string TableUuid, long? SnapshotId, long Rows, string Kind = "data", bool Unchanged = false,
    int InputFiles = 0, int OutputFiles = 0, string? ContextSha256 = null,
    long Inserted = 0, long Updated = 0, long Deleted = 0, long UnchangedRows = 0, Guid? EpochAttemptId = null,
    string? OperationFamily = null, IReadOnlyCollection<long>? ExpiredSnapshotIds = null);
