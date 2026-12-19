using System.Text.Json.Serialization;

namespace QEngine.Iceberg;

/// <summary>Serializable nonsecret connection hints. Trusted environment policy can only be narrowed.</summary>
public sealed record IcebergRemoteReadSettings
{
    public required string Uri { get; init; }
    public string? GlueCatalogId { get; init; }
    public bool GlueUseRest { get; init; }
    public string? S3TableBucketArn { get; init; }
    public bool RequestVendedCredentials { get; init; }
    public string? Warehouse { get; init; }
    public required IcebergRemoteStorage Storage { get; init; }
}

[JsonPolymorphic(TypeDiscriminatorPropertyName = "kind")]
[JsonDerivedType(typeof(IcebergRemoteLocalStorage), "local")]
[JsonDerivedType(typeof(IcebergRemoteS3Storage), "s3")]
public abstract record IcebergRemoteStorage;

public sealed record IcebergRemoteLocalStorage : IcebergRemoteStorage
{
    public required string Warehouse { get; init; }
    public string? LogicalPrefix { get; init; }
}

public sealed record IcebergRemoteS3Storage : IcebergRemoteStorage
{
    public required string Endpoint { get; init; }
    public required string Region { get; init; }
    public required string[] AllowedLocations { get; init; }
    public required string ScratchDirectory { get; init; }
    public string? LogicalPrefix { get; init; }
    public string? StoragePrefix { get; init; }
    public long MaxScratchBytes { get; init; } = 64L << 20;
    public long MaxStagedObjectBytes { get; init; } = 64L << 20;
    public int MaxInMemoryObjectBytes { get; init; } = 16 << 20;
    public int MaxRangeBytes { get; init; } = 1 << 20;
    public int MaxConcurrentRequests { get; init; } = 4;
    public int MaxStagedFiles { get; init; } = 64;
    public bool ForcePathStyle { get; init; }
    public string? SseType { get; init; }
    public string? SseKmsKeyId { get; init; }
    public bool SseBucketKeyEnabled { get; init; } = true;
    public long? MultipartThresholdBytes { get; init; }
    public int? MultipartPartBytes { get; init; }
}
