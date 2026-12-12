namespace QEngine.Iceberg;

/// <summary>Unassigned values may be null only where Iceberg v2 inheritance permits them.</summary>
public sealed record IcebergManifestWriteEntry(
    IcebergEntryStatus Status,
    long? SnapshotId,
    long? SequenceNumber,
    long? FileSequenceNumber,
    IcebergDataFile DataFile);

public sealed record IcebergManifestWriteOptions
{
    /// <summary>Avro OCF codec: null or deflate. Java's gzip option also uses deflate on disk.</summary>
    public string Codec { get; init; } = "deflate";
    public int TargetBlockBytes { get; init; } = 64 * 1024;
    public IcebergManifestReadOptions Limits { get; init; } = new();

    internal void Validate()
    {
        ArgumentNullException.ThrowIfNull(Limits);
        Limits.Validate();
        if (Codec is not ("null" or "deflate")) throw new NotSupportedException($"Unsupported Avro codec '{Codec}'.");
        if (TargetBlockBytes <= 0 || TargetBlockBytes > Limits.MaxDecompressedBlockBytes)
            throw new ArgumentOutOfRangeException(nameof(TargetBlockBytes));
    }
}
