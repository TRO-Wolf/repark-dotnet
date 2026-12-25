using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

/// <summary>
/// AWS S3 Tables Iceberg REST catalog using SigV4 (service 's3tables'), Table Bucket ARN warehousing,
/// and table-scoped vended S3 credentials. Supports Iceberg v2 and v3 tables.
/// </summary>
public sealed class IcebergS3TablesCatalog : IDisposable
{
    private readonly IcebergRestCatalog rest;
    private readonly IcebergS3TablesOptions options;
    private readonly Uri restEndpoint;
    private bool disposed;

    public S3TableBucketArn TableBucket { get; }
    public string Region => options.Region;
    public Uri RestEndpoint => restEndpoint;
    public IReadOnlyDictionary<string, string> Properties => rest.Properties;
    public IReadOnlySet<string> Endpoints => rest.Endpoints;

    private IcebergS3TablesCatalog(IcebergRestCatalog rest, S3TableBucketArn bucket, Uri restEndpoint, IcebergS3TablesOptions options) =>
        (this.rest, TableBucket, this.restEndpoint, this.options) = (rest, bucket, restEndpoint, options);

    public static async ValueTask<IcebergS3TablesCatalog> CreateAsync(IIcebergS3CredentialProvider credentials,
        IcebergS3TablesOptions options, IIcebergFileIO? files = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(credentials);
        ArgumentNullException.ThrowIfNull(options);
        var bucket = options.ValidateAndParseArn();
        var endpoint = options.ResolveEndpoint(options.RestEndpoint, "/iceberg/", bucket);
        var rest = await IcebergRestCatalog.CreateAsync(endpoint, files, BuildRestOptions(credentials, options, bucket), cancellationToken).ConfigureAwait(false);
        return new(rest, bucket, endpoint, options);
    }

    public static async ValueTask<IcebergS3TablesCatalog> ConnectAsync(HttpClient http, IIcebergS3CredentialProvider credentials,
        IcebergS3TablesOptions options, IIcebergFileIO? files = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(http);
        ArgumentNullException.ThrowIfNull(credentials);
        ArgumentNullException.ThrowIfNull(options);
        var bucket = options.ValidateAndParseArn();
        var endpoint = options.ResolveEndpoint(options.RestEndpoint, "/iceberg/", bucket);
        var rest = await IcebergRestCatalog.ConnectAsync(http, endpoint, files, BuildRestOptions(credentials, options, bucket), cancellationToken).ConfigureAwait(false);
        return new(rest, bucket, endpoint, options);
    }

    private static IcebergRestCatalogOptions BuildRestOptions(IIcebergS3CredentialProvider credentials,
        IcebergS3TablesOptions options, S3TableBucketArn bucket) => new()
    {
        Properties = new Dictionary<string, string> { ["warehouse"] = bucket.Arn },
        SigV4 = new(options.Region, "s3tables", credentials, options.Clock),
        RequestVendedCredentials = options.RequestVendedCredentials,
        AllowImplicitWriteEndpoints = options.AllowImplicitWriteEndpoints,
        MaxResponseBytes = options.MaxResponseBytes,
        MaxPages = options.MaxPages,
        MaxRetries = options.MaxRetries,
        RetryDelay = options.RetryDelay,
        RequestTimeout = options.RequestTimeout,
        Clock = options.Clock,
        RemoteCache = options.RemoteCache,
        PrincipalScopeHash = options.PrincipalScopeHash
    };

    public IAsyncEnumerable<IReadOnlyList<string>> ListNamespacesAsync(IReadOnlyList<string>? parent = null,
        int? pageSize = null, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.ListNamespacesAsync(parent, pageSize, cancellationToken);
    }

    public ValueTask<IcebergRestNamespace> CreateNamespaceAsync(IReadOnlyList<string> ns,
        IReadOnlyDictionary<string, string>? properties = null, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.CreateNamespaceAsync(ns, properties, cancellationToken);
    }

    public ValueTask<IcebergRestNamespace> LoadNamespaceMetadataAsync(IReadOnlyList<string> ns,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.LoadNamespaceMetadataAsync(ns, cancellationToken);
    }

    public ValueTask<bool> NamespaceExistsAsync(IReadOnlyList<string> ns, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.NamespaceExistsAsync(ns, cancellationToken);
    }

    public ValueTask<IcebergRestNamespaceUpdateResult> UpdateNamespacePropertiesAsync(IReadOnlyList<string> ns,
        IReadOnlyList<string>? removals = null, IReadOnlyDictionary<string, string>? updates = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.UpdateNamespacePropertiesAsync(ns, removals, updates, cancellationToken);
    }

    public Task DropNamespaceAsync(IReadOnlyList<string> ns, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.DropNamespaceAsync(ns, cancellationToken);
    }

    public IAsyncEnumerable<IcebergRestTableIdentifier> ListTablesAsync(IReadOnlyList<string> tableNamespace,
        int? pageSize = null, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.ListTablesAsync(tableNamespace, pageSize, cancellationToken);
    }

    public ValueTask<bool> TableExistsAsync(IReadOnlyList<string> identifier, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.TableExistsAsync(identifier, cancellationToken);
    }

    public ValueTask<IcebergTable> LoadTableAsync(IReadOnlyList<string> identifier, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.LoadTableAsync(identifier, cancellationToken);
    }

    public ValueTask<IcebergRestLoadedTable> LoadTableWithConfigAsync(IReadOnlyList<string> identifier,
        IIcebergFileIO? fileIO = null, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.LoadTableWithConfigAsync(identifier, fileIO, cancellationToken);
    }

    public ValueTask<IcebergVendedTableHandle> LoadTableWithVendedStorageAsync(IReadOnlyList<string> identifier,
        IcebergS3ReadOptions s3Options, Uri? fallbackS3Endpoint = null,
        Func<Uri, string, IReadOnlyList<IcebergS3LocationGrant>, IIcebergS3CredentialProvider, IcebergS3ReadOptions, IcebergS3FileIO>? s3Factory = null,
        TimeSpan? refreshMargin = null, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        Uri pinnedOrigin = fallbackS3Endpoint
            ?? new Uri($"https://{(options.UseFips ? "s3-fips" : "s3")}.{options.Region}.{TableBucket.DomainSuffix}/");
        return rest.LoadTableWithVendedStorageCoreAsync(identifier, s3Options, options.Region, fallbackS3Endpoint,
            s3Factory, refreshMargin, trustedS3Origin: pinnedOrigin, pinRegion: true, cancellationToken);
    }

    internal ValueTask<IcebergManagedTableHandle> LoadTableWithManagedStorageAsync(IReadOnlyList<string> identifier,
        IcebergS3ReadOptions s3Options, Uri? fallbackS3Endpoint, IIcebergS3CredentialProvider? ambientS3Credentials,
        Func<Uri, string, IReadOnlyList<IcebergS3LocationGrant>, IIcebergS3CredentialProvider, IcebergS3ReadOptions, IcebergS3FileIO>? s3Factory = null,
        TimeSpan? refreshMargin = null, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        Uri pinnedOrigin = fallbackS3Endpoint
            ?? new Uri($"https://{(options.UseFips ? "s3-fips" : "s3")}.{options.Region}.{TableBucket.DomainSuffix}/");
        return rest.LoadTableWithManagedStorageCoreAsync(identifier, s3Options, options.Region, fallbackS3Endpoint,
            s3Factory, refreshMargin, trustedS3Origin: pinnedOrigin, pinRegion: true, ambientS3Credentials, cancellationToken);
    }

    public ValueTask<IcebergRestLoadedTable> CreateTableAsync(IReadOnlyList<string> identifier, IcebergSchema schema,
        IcebergPartitionSpec? partitionSpec = null, IcebergSortOrder? sortOrder = null,
        string? location = null, IReadOnlyDictionary<string, string>? properties = null,
        bool stageCreate = false, IIcebergFileIO? fileIO = null, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.CreateTableAsync(identifier, schema, partitionSpec, sortOrder, location, properties, stageCreate, fileIO, cancellationToken);
    }

    public ValueTask<IcebergTableMetadata> CommitUpdatesAsync(IReadOnlyList<string> identifier,
        JsonArray requirements, JsonArray updates, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.CommitUpdatesAsync(identifier, requirements, updates, cancellationToken);
    }

    public Task DropTableAsync(IReadOnlyList<string> identifier, bool purgeRequested = true,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.DropTableAsync(identifier, purgeRequested, cancellationToken);
    }

    public Task RenameTableAsync(IReadOnlyList<string> source, IReadOnlyList<string> destination,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.RenameTableAsync(source, destination, cancellationToken);
    }

    public Task CommitTransactionAsync(IReadOnlyList<(IReadOnlyList<string> Identifier, JsonArray Requirements, JsonArray Updates)> tableChanges,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        return rest.CommitTransactionAsync(tableChanges, cancellationToken);
    }

    public void Dispose()
    {
        if (disposed) return;
        disposed = true;
        rest.Dispose();
    }
}
