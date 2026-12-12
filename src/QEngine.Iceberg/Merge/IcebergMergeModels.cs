using System.Text.Json;

namespace QEngine.Iceberg;

public sealed record IcebergMergeOptions
{
    public long MaxStageBytes { get; init; } = 128L << 20;
    public long MaxInputBytes { get; init; } = 128L << 20;
    public long MaxDecodedBytes { get; init; } = 128L << 20;
    public long MaxMemoryBytes { get; init; } = 64L << 20;
    public long MaxSpillBytes { get; init; } = 256L << 20;
    public long MaxRows { get; init; } = 1_000_000;
    public int BatchRows { get; init; } = 8192;
    public int MaxInputFiles { get; init; } = 10_000;

    public void Validate()
    {
        if (MaxStageBytes <= 0 || MaxInputBytes <= 0 || MaxDecodedBytes <= 0 || MaxMemoryBytes <= 0 ||
            MaxSpillBytes <= 0 || MaxRows <= 0 || BatchRows <= 0 || MaxInputFiles <= 0)
            throw new ArgumentOutOfRangeException(nameof(IcebergMergeOptions), "Merge resource limits must be positive.");
    }
}

public sealed record IcebergMergeRequest(IReadOnlyList<string> Identifier, Guid OperationId,
    string? ExpectedTableUuid, long ExpectedSnapshotId, IReadOnlyList<string> Keys,
    IReadOnlyList<string>? StampColumns = null, JsonElement? DeleteMissingIn = null, IcebergMergeOptions? Options = null);

public sealed record IcebergMergeCounts(long Inserted, long Updated, long Deleted, long Unchanged)
{
    public bool IsUnchanged => Inserted == 0 && Updated == 0 && Deleted == 0;
    public long OutputRows => checked(Inserted + Updated + Unchanged);
}

public sealed record IcebergMergeStagedData(IReadOnlyList<IcebergDataFile> Files, IcebergMergeCounts Counts);
public sealed record IcebergMergeReceipt(IcebergWriteReceipt Write, long Inserted, long Updated, long Deleted, long Unchanged);
