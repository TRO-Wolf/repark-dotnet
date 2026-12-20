namespace QEngine.Iceberg;

public sealed record IcebergRestSigV4Options(
    string Region,
    string Service,
    IIcebergS3CredentialProvider Credentials,
    TimeProvider? Clock = null);

/// <summary>Local transport and admission policy. Server properties never replace this policy or FileIO.</summary>
public sealed record IcebergRestCatalogOptions
{
    public IReadOnlyDictionary<string, string>? Properties { get; init; }
    public Func<CancellationToken, ValueTask<string?>>? BearerTokenProvider { get; init; }
    public IcebergRestSigV4Options? SigV4 { get; init; }
    public bool RequestVendedCredentials { get; init; }
    public bool AllowImplicitWriteEndpoints { get; init; }
    public int MaxResponseBytes { get; init; } = IcebergTableMetadata.MaxJsonBytes + 64 * 1024;
    public int MaxItemsPerPage { get; init; } = 10_000;
    public int MaxPages { get; init; } = 10_000;
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public int MaxRetries { get; init; } = 4;
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromMilliseconds(100);
    public TimeProvider Clock { get; init; } = TimeProvider.System;
    internal IcebergRemoteCache? RemoteCache { get; init; }
    internal string? PrincipalScopeHash { get; init; }
}

public sealed record IcebergRestTableIdentifier(IReadOnlyList<string> Namespace, string Name);
public sealed record IcebergRestPage<T>(IReadOnlyList<T> Items, string? NextPageToken);

public sealed record IcebergRestNamespace(
    IReadOnlyList<string> Namespace,
    IReadOnlyDictionary<string, string> Properties);

public sealed record IcebergRestNamespaceUpdateResult(
    IReadOnlyList<string> Updated,
    IReadOnlyList<string> Removed,
    IReadOnlyList<string> Missing);

public sealed record IcebergVendedCredentials(
    IcebergS3Credentials Credentials,
    string? Region,
    Uri? S3Endpoint,
    IReadOnlyList<string> Prefixes,
    IReadOnlyDictionary<string, string> Config);

public sealed record IcebergRestLoadedTable(
    IcebergTable Table,
    IcebergVendedCredentials? VendedCredentials,
    IReadOnlyDictionary<string, string> Config);

public sealed class IcebergVendedTableHandle(
    IcebergTable table,
    IcebergS3FileIO storage,
    IcebergVendedCredentials vendedCredentials,
    IReadOnlyDictionary<string, string> config) : IDisposable
{
    public IcebergTable Table { get; } = table;
    public IcebergS3FileIO Storage { get; } = storage;
    public IcebergVendedCredentials VendedCredentials { get; } = vendedCredentials;
    public IReadOnlyDictionary<string, string> Config { get; } = config;
    public void Dispose() => Storage.Dispose();
}

internal sealed class IcebergManagedTableHandle(
    IcebergTable table,
    IcebergS3FileIO storage,
    IcebergVendedCredentials? vendedCredentials,
    IReadOnlyDictionary<string, string> config) : IDisposable
{
    public IcebergTable Table { get; } = table;
    public IcebergS3FileIO Storage { get; } = storage;
    public IcebergVendedCredentials? VendedCredentials { get; } = vendedCredentials;
    public IReadOnlyDictionary<string, string> Config { get; } = config;
    public void Dispose() => Storage.Dispose();
}
