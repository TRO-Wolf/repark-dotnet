namespace QEngine.Iceberg;

public enum IcebergManifestContent { Data = 0, Deletes = 1 }
public enum IcebergEntryStatus { Existing = 0, Added = 1, Deleted = 2 }
public enum IcebergFileContent { Data = 0, PositionDeletes = 1, EqualityDeletes = 2 }

/// <summary>A manifest's immutable identity and inheritance values from a snapshot's manifest list.</summary>
public sealed record IcebergManifest(
    string ManifestPath,
    long ManifestLength,
    int PartitionSpecId,
    IcebergManifestContent Content,
    long SequenceNumber,
    long MinSequenceNumber,
    long AddedSnapshotId)
{
    public int? AddedFilesCount { get; init; }
    public int? ExistingFilesCount { get; init; }
    public int? DeletedFilesCount { get; init; }
    public long? AddedRowsCount { get; init; }
    public long? ExistingRowsCount { get; init; }
    public long? DeletedRowsCount { get; init; }
    public IReadOnlyList<IcebergPartitionSummary>? Partitions { get; init; }
    public long? FirstRowId { get; init; }
}

public sealed record IcebergPartitionSummary(bool ContainsNull, bool? ContainsNaN, byte[]? LowerBound, byte[]? UpperBound);

/// <summary>Resolved manifest entry. Sequences are data age and physical file age, respectively.</summary>
public sealed record IcebergManifestEntry(
    IcebergEntryStatus Status,
    long SnapshotId,
    long SequenceNumber,
    long FileSequenceNumber,
    IcebergDataFile DataFile,
    long? FirstRowId = null)
{
    public bool IsLive => Status != IcebergEntryStatus.Deleted;
}

/// <summary>File metadata only; constructing this descriptor does not open the data or delete file.</summary>
public sealed record IcebergDataFile
{
    public required IcebergFileContent Content { get; init; }
    public required string FilePath { get; init; }
    public required string FileFormat { get; init; }
    /// <summary>Partition values keyed by the writer's durable partition field IDs.</summary>
    public required IReadOnlyDictionary<int, object?> Partition { get; init; }
    public IReadOnlyDictionary<int, string> PartitionFieldNames { get; init; } = new Dictionary<int, string>().AsReadOnly();
    public required long RecordCount { get; init; }
    public required long FileSizeInBytes { get; init; }
    public IReadOnlyDictionary<int, long>? ColumnSizes { get; init; }
    public IReadOnlyDictionary<int, long>? ValueCounts { get; init; }
    public IReadOnlyDictionary<int, long>? NullValueCounts { get; init; }
    public IReadOnlyDictionary<int, long>? NaNValueCounts { get; init; }
    public IReadOnlyDictionary<int, byte[]>? LowerBounds { get; init; }
    public IReadOnlyDictionary<int, byte[]>? UpperBounds { get; init; }
    public IReadOnlyList<long>? SplitOffsets { get; init; }
    public IReadOnlyList<int>? EqualityIds { get; init; }
    public int? SortOrderId { get; init; }
    public string? ReferencedDataFile { get; init; }
    public long? FirstRowId { get; init; }
    public long? ContentOffset { get; init; }
    public long? ContentSizeInBytes { get; init; }
    public bool IsDeletionVector => Content == IcebergFileContent.PositionDeletes &&
        ContentOffset.HasValue && ContentSizeInBytes.HasValue;
}

/// <summary>Hard bounds apply independently to each container, before allocation or decompression.</summary>
public sealed record IcebergManifestReadOptions
{
    public long MaxContainerBytes { get; init; } = 512L * 1024 * 1024;
    public int MaxHeaderBytes { get; init; } = 2 * 1024 * 1024;
    public int MaxBlockBytes { get; init; } = 16 * 1024 * 1024;
    public int MaxDecompressedBlockBytes { get; init; } = 32 * 1024 * 1024;
    public int MaxValueBytes { get; init; } = 4 * 1024 * 1024;
    public int MaxCollectionItems { get; init; } = 1_000_000;
    public int MaxBlockRecords { get; init; } = 100_000;
    public long MaxRecords { get; init; } = 1_000_000;
    public int MaxSchemaDepth { get; init; } = 64;

    internal void Validate()
    {
        if (MaxContainerBytes <= 0 || MaxHeaderBytes <= 0 || MaxBlockBytes <= 0 ||
            MaxDecompressedBlockBytes <= 0 || MaxValueBytes <= 0 || MaxCollectionItems <= 0 ||
            MaxBlockRecords <= 0 || MaxRecords <= 0 || MaxSchemaDepth is <= 0 or > 256)
            throw new ArgumentOutOfRangeException(nameof(IcebergManifestReadOptions), "Manifest limits must be positive; schema depth must be at most 256.");
    }
}
