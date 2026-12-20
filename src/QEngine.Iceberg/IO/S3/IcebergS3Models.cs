namespace QEngine.Iceberg;

public interface IIcebergS3CredentialProvider
{
    /// <summary>Return currently valid IAM credentials; applications may refresh role/session credentials here.</summary>
    ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default);

    /// <summary>Invalidate cached credentials after an ExpiredToken rejection so the next GetCredentialsAsync refreshes.</summary>
    ValueTask InvalidateAsync(CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
}

/// <summary>Credentials have a redacted string representation and are never included in storage errors.</summary>
public sealed class IcebergS3Credentials(string accessKeyId, string secretAccessKey, string? sessionToken = null, DateTimeOffset? expiresAt = null)
{
    public string AccessKeyId { get; } = accessKeyId;
    public string SecretAccessKey { get; } = secretAccessKey;
    public string? SessionToken { get; } = sessionToken;
    public DateTimeOffset? ExpiresAt { get; } = expiresAt;
    public override string ToString() => "IcebergS3Credentials [redacted]";
}

/// <summary>An exact bucket and ordinal key prefix. Nonempty prefixes must end with '/'.</summary>
public sealed record IcebergS3LocationGrant(string Bucket, string KeyPrefix);
public sealed record IcebergS3ObjectIdentity(string Location, long Length, string ETag, string? VersionId);

public sealed record IcebergS3ReadOptions(string ScratchDirectory)
{
    public int MaxInMemoryObjectBytes { get; init; } = 64 * 1024 * 1024;
    public int MaxRangeBytes { get; init; } = 8 * 1024 * 1024;
    /// <summary>Maximum simultaneous S3 requests and projected staging workers, from 1 through 32.</summary>
    public int MaxConcurrentRequests { get; init; } = 4;
    public long MaxStagedObjectBytes { get; init; } = 16L * 1024 * 1024 * 1024;
    public long MaxScratchBytes { get; init; } = 4L * 1024 * 1024 * 1024;
    public int MaxStagedFiles { get; init; } = 512;
    public int MaxRetries { get; init; } = 4;
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromMilliseconds(100);
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public long MultipartThresholdBytes { get; init; } = 64L * 1024 * 1024;
    public int MultipartPartBytes { get; init; } = 8 * 1024 * 1024;
    public bool ForcePathStyle { get; init; }
    public string? SseType { get; init; }
    public string? SseKmsKeyId { get; init; }
    public bool SseBucketKeyEnabled { get; init; } = true;
    public TimeProvider Clock { get; init; } = TimeProvider.System;
    internal IcebergRemoteCache? RemoteCache { get; init; }
    internal string? PrincipalScopeHash { get; init; }
    internal Action? OnAuthFailure { get; init; }
}

public sealed class IcebergS3StagedFile : IDisposable, IAsyncDisposable
{
    private readonly Action cleanup;
    private int disposed;
    public string Path { get; }
    public IcebergS3ObjectIdentity Identity { get; }
    internal IcebergS3StagedFile(string path, IcebergS3ObjectIdentity identity, Action cleanup) =>
        (Path, Identity, this.cleanup) = (path, identity, cleanup);
    public void Dispose()
    {
        if (Interlocked.CompareExchange(ref disposed, 1, 0) != 0) return;
        try { cleanup(); }
        catch { Volatile.Write(ref disposed, 0); throw; }
    }
    public ValueTask DisposeAsync() { Dispose(); return ValueTask.CompletedTask; }
}
