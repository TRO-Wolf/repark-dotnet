using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace QEngine.Iceberg;

/// <summary>Native host configuration. Secrets and authorization policy come only from the process environment.</summary>
public static class IcebergRemoteReadFactory
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
        AllowOutOfOrderMetadataProperties = true,
        RespectNullableAnnotations = true,
        MaxDepth = 16
    };
    public static IcebergRemoteReadSettings Parse(JsonElement value) => value.Deserialize<IcebergRemoteReadSettings>(JsonOptions)
        ?? throw new ArgumentException("Missing remote Iceberg configuration.");

    public static IcebergRemoteReadContext Open(IcebergRemoteReadSettings settings) => Open(settings, remoteCache: null);

    public static IcebergRemoteReadContext Open(IcebergRemoteReadSettings settings, IcebergRemoteCache? remoteCache)
    {
        ArgumentNullException.ThrowIfNull(settings);
        var catalogUri = Endpoint(settings.Uri);
        RequireCatalog(settings, catalogUri);
        string principalScope = ComputePrincipalScopeHash();
        if (settings.Storage is IcebergRemoteLocalStorage local)
        {
            void Policy() { RequireCatalog(settings, catalogUri); RequireLocal(local); }
            Policy();
            var files = new IcebergLocalFileIO(local.Warehouse, local.LogicalPrefix);
            return new(settings, catalogUri, new CheckedFiles(files, Policy), null, null, remoteCache, principalScope, Policy);
        }
        if (settings.Storage is not IcebergRemoteS3Storage s3) throw new NotSupportedException("Unknown remote Iceberg storage profile.");
        var s3Uri = Endpoint(s3.Endpoint);
        bool vendedCapable = settings.S3TableBucketArn is not null ||
            (settings.RequestVendedCredentials && !(settings.GlueCatalogId is not null && !settings.GlueUseRest));
        bool managedOnlyVended = vendedCapable && (s3.AllowedLocations is null || s3.AllowedLocations.Length == 0);
        void StoragePolicy()
        {
            RequireCatalog(settings, catalogUri);
            RequireOrigin(s3Uri, "QENGINE_ICEBERG_S3_ORIGIN");
            RequireS3Policy(s3, allowEmptyLocations: vendedCapable);
        }
        StoragePolicy();
        if (managedOnlyVended)
            return new(settings, catalogUri, new CheckedFiles(new ManagedOnlyS3FileIO(), StoragePolicy), null, null, remoteCache, principalScope, StoragePolicy);
        string directory = Path.Combine(Path.GetFullPath(s3.ScratchDirectory), "read-" + Guid.NewGuid().ToString("N"));
        // Keep the configured parent available to hosts; metadata-only reads never create a
        // disposable child. S3 creates that private child only if Parquet staging is requested.
        Directory.CreateDirectory(Path.GetDirectoryName(directory)!);
        IcebergS3FileIO? remote = null;
        try
        {
            remote = IcebergS3FileIO.Create(s3Uri, s3.Region, (s3.AllowedLocations ?? []).Select(Grant).ToArray(),
                new EnvironmentCredentials(s3Uri, StoragePolicy), new(directory)
                {
                    MaxScratchBytes = s3.MaxScratchBytes, MaxStagedObjectBytes = s3.MaxStagedObjectBytes,
                    MaxInMemoryObjectBytes = s3.MaxInMemoryObjectBytes, MaxRangeBytes = s3.MaxRangeBytes,
                    MaxStagedFiles = s3.MaxStagedFiles, MaxConcurrentRequests = s3.MaxConcurrentRequests,
                    ForcePathStyle = s3.ForcePathStyle, SseType = s3.SseType,
                    SseKmsKeyId = s3.SseKmsKeyId, SseBucketKeyEnabled = s3.SseBucketKeyEnabled,
                    MultipartThresholdBytes = s3.MultipartThresholdBytes ?? 64L * 1024 * 1024,
                    MultipartPartBytes = s3.MultipartPartBytes ?? 16 * 1024 * 1024,
                    RemoteCache = remoteCache,
                    PrincipalScopeHash = principalScope
                });
            IIcebergFileIO files = remote;
            if ((s3.LogicalPrefix is null) != (s3.StoragePrefix is null)) throw new ArgumentException("Provide both logical and storage relocation prefixes.");
            if (s3.LogicalPrefix is not null) files = new IcebergMappedFileIO(files, s3.LogicalPrefix, s3.StoragePrefix!);
            return new(settings, catalogUri, new CheckedFiles(files, StoragePolicy), remote, directory, remoteCache, principalScope, StoragePolicy);
        }
        catch { remote?.Dispose(); if (Directory.Exists(directory)) Directory.Delete(directory); throw; }
    }

    internal static string ComputePrincipalScopeHash() => IcebergRemoteCache.ScopeHash(
        Environment.GetEnvironmentVariable("AWS_ACCESS_KEY_ID"),
        Environment.GetEnvironmentVariable("AWS_SESSION_TOKEN"),
        Environment.GetEnvironmentVariable("AWS_PROFILE"),
        Environment.GetEnvironmentVariable("AWS_DEFAULT_PROFILE"),
        Environment.GetEnvironmentVariable("AWS_ROLE_ARN"),
        Environment.GetEnvironmentVariable("QENGINE_ICEBERG_REST_TOKEN"));

    internal static void RequireCatalog(IcebergRemoteReadSettings settings, Uri uri)
    {
        if (settings.GlueCatalogId is not null && settings.S3TableBucketArn is not null)
            throw new ArgumentException("Configure either GlueCatalogId or S3TableBucketArn, not both.");
        if (settings.S3TableBucketArn is not null)
        {
            RequireOrigin(uri, "QENGINE_ICEBERG_S3TABLES_ORIGIN");
            var parsed = S3TableBucketArn.Parse(settings.S3TableBucketArn);
            if (!IsTrustedS3TableBucketArn(settings.S3TableBucketArn) ||
                settings.Storage is not IcebergRemoteS3Storage s3 || s3.Region != parsed.Region)
                throw new UnauthorizedAccessException("S3 Tables requires a trusted table bucket ARN and matching S3 region.");
            return;
        }
        if (settings.GlueCatalogId is null)
        {
            RequireOrigin(uri, "QENGINE_ICEBERG_REST_ORIGIN");
            return;
        }
        RequireOrigin(uri, "QENGINE_ICEBERG_GLUE_ORIGIN");
        if (!IsTrustedGlueCatalogId(settings.GlueCatalogId) ||
            settings.Storage is not IcebergRemoteS3Storage glueS3)
            throw new UnauthorizedAccessException("Glue requires a trusted account and S3 storage.");
        if (settings.Warehouse is not null)
            RequireAllowedS3Location(settings.Warehouse, glueS3);
    }

    internal static void RequireOrigin(Uri endpoint, string variable)
    {
        bool matched = false;
        if (Environment.GetEnvironmentVariable(variable) is { } single)
            matched = OriginMatches(endpoint, single);
        if (!matched && Environment.GetEnvironmentVariable(variable + "S") is { } plural)
        {
            foreach (string entry in ReadPolicyStringArray(plural, "Invalid trusted process origin list."))
            {
                if (OriginMatches(endpoint, entry)) { matched = true; break; }
            }
        }
        if (!matched)
            throw new UnauthorizedAccessException("Remote Iceberg endpoint is outside the trusted process origin policy.");
    }

    private static bool OriginMatches(Uri endpoint, string trusted) =>
        Uri.TryCreate(trusted, UriKind.Absolute, out var origin) && origin.AbsolutePath == "/" &&
        origin.UserInfo.Length == 0 && origin.Query.Length == 0 && origin.Fragment.Length == 0 &&
        (origin.Scheme == "https" || (origin.Scheme == "http" && origin.IsLoopback)) &&
        endpoint.Scheme == origin.Scheme && endpoint.IdnHost == origin.IdnHost && endpoint.Port == origin.Port;

    internal static bool IsTrustedS3TableBucketArn(string arn)
    {
        if (arn == Environment.GetEnvironmentVariable("QENGINE_ICEBERG_S3TABLES_BUCKET_ARN"))
            return true;
        if (Environment.GetEnvironmentVariable("QENGINE_ICEBERG_S3TABLES_BUCKET_ARNS") is { } plural)
            return ReadPolicyStringArray(plural, "Invalid trusted S3 Tables bucket ARN list.").Contains(arn, StringComparer.Ordinal);
        return false;
    }

    private static bool IsTrustedGlueCatalogId(string catalogId)
    {
        if (!IcebergGlueCatalog.IsValidCatalogId(catalogId))
            return false;
        if (catalogId == Environment.GetEnvironmentVariable("QENGINE_ICEBERG_GLUE_CATALOG_ID"))
            return true;
        if (Environment.GetEnvironmentVariable("QENGINE_ICEBERG_GLUE_CATALOG_IDS") is { } plural)
            return ReadPolicyStringArray(plural, "Invalid trusted Glue catalog ID list.").Contains(catalogId, StringComparer.Ordinal);
        return false;
    }

    private static string[] ReadPolicyStringArray(string serialized, string errorMessage)
    {
        if (serialized.Length > 64 * 1024)
            throw new UnauthorizedAccessException(errorMessage);
        string[] values;
        try { values = JsonSerializer.Deserialize<string[]>(serialized, JsonOptions) ?? []; }
        catch (JsonException) { throw new UnauthorizedAccessException(errorMessage); }
        if (values.Length > 64)
            throw new UnauthorizedAccessException(errorMessage);
        return values;
    }
    private static Uri Endpoint(string text)
    {
        if (!Uri.TryCreate(text, UriKind.Absolute, out var uri) || uri.UserInfo.Length != 0 || uri.Query.Length != 0 || uri.Fragment.Length != 0 ||
            (uri.Scheme != "https" && !(uri.Scheme == "http" && uri.IsLoopback))) throw new ArgumentException("Use an HTTPS remote Iceberg endpoint without embedded credentials; HTTP is allowed only on loopback.");
        return uri;
    }
    private static void RequireLocal(IcebergRemoteLocalStorage settings) =>
        RequireChildFromPolicy(settings.Warehouse, "QENGINE_ICEBERG_LOCAL_WAREHOUSE", "QENGINE_ICEBERG_LOCAL_WAREHOUSES");

    internal static void RequireCacheDirectory(string path) =>
        RequireChildFromPolicy(path, "QENGINE_ICEBERG_CACHE_ROOT", "QENGINE_ICEBERG_CACHE_ROOTS");

    internal static long ReadCacheMaxDiskBytesPolicy()
    {
        long cap = 4L << 30;
        if (Environment.GetEnvironmentVariable("QENGINE_ICEBERG_CACHE_MAX_BYTES") is { Length: > 0 } text)
        {
            if (!long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out cap) || cap <= 0)
                throw new UnauthorizedAccessException("Invalid trusted process cache disk quota.");
        }
        return cap;
    }

    private static void RequireChildFromPolicy(string path, string singularVar, string pluralVar)
    {
        if (!Path.IsPathFullyQualified(path))
            throw new UnauthorizedAccessException("Remote Iceberg local paths require trusted absolute process roots.");
        string? single = Environment.GetEnvironmentVariable(singularVar);
        if (single is not null && IsChildWithin(path, single))
            return;
        if (Environment.GetEnvironmentVariable(pluralVar) is { } plural)
        {
            foreach (string candidate in ReadPolicyStringArray(plural, "Invalid trusted process root list."))
            {
                if (!string.IsNullOrEmpty(candidate) && IsChildWithin(path, candidate))
                    return;
            }
        }
        if (single is null && Environment.GetEnvironmentVariable(pluralVar) is null)
            throw new UnauthorizedAccessException("Remote Iceberg local paths require trusted absolute process roots.");
        throw new UnauthorizedAccessException("Remote Iceberg local path is outside its trusted process root.");
    }

    private static bool IsChildWithin(string path, string trusted)
    {
        if (!Path.IsPathFullyQualified(trusted))
            return false;
        string root = Path.GetFullPath(trusted), target = Path.GetFullPath(path);
        string relative = Path.GetRelativePath(root, target);
        if (Path.IsPathRooted(relative) || relative == ".." || relative.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal))
            return false;
        IcebergLocalFileIO.RejectLinks(root);
        IcebergLocalFileIO.RejectLinks(target);
        return true;
    }
    private static IcebergS3LocationGrant[] ReadTrustedS3Grants(bool allowEmpty = false)
    {
        string? serialized = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS");
        if (serialized is null)
        {
            if (allowEmpty) return [];
            throw new UnauthorizedAccessException("S3 reads require trusted process location grants.");
        }
        if (serialized.Length > 64 * 1024) throw new UnauthorizedAccessException("S3 reads require trusted process location grants.");
        string[] trusted;
        try { trusted = JsonSerializer.Deserialize<string[]>(serialized, JsonOptions) ?? []; }
        catch (JsonException) { throw new UnauthorizedAccessException("Invalid trusted process S3 grants."); }
        if (trusted.Length > 256 || (!allowEmpty && trusted.Length == 0))
            throw new UnauthorizedAccessException("S3 reads require bounded explicit location grants.");
        return trusted.Select(Grant).ToArray();
    }

    public static bool IsNamespaceAuthorized(string targetNamespace, IEnumerable<string>? grantedNamespaces)
    {
        if (string.IsNullOrWhiteSpace(targetNamespace) || grantedNamespaces is null)
            return false;
        foreach (string grant in grantedNamespaces)
        {
            if (grant == "*" || string.Equals(grant, targetNamespace, StringComparison.Ordinal))
                return true;
        }
        return false;
    }

    public static void RequireRemoteCatalogWriteAllowed(IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces)
    {
        if (!string.Equals(Environment.GetEnvironmentVariable("QENGINE_ICEBERG_REMOTE_CATALOG_WRITE"), "1", StringComparison.Ordinal))
            throw new UnauthorizedAccessException("Remote Iceberg catalog writes require QENGINE_ICEBERG_REMOTE_CATALOG_WRITE=1.");
        if (identifier is null || identifier.Count < 2)
            throw new ArgumentException("Remote Iceberg table writes require a namespace and table name.", nameof(identifier));
        string ns = string.Join('.', identifier.SkipLast(1));
        if (!IsNamespaceAuthorized(ns, grantedNamespaces))
            throw new UnauthorizedAccessException($"Remote Iceberg namespace '{ns}' is not authorized in writeNamespaces.");
    }

    public static void RequireAllowedS3Location(string location, IcebergRemoteS3Storage? s3 = null)
    {
        if (string.IsNullOrWhiteSpace(location) || !location.StartsWith("s3://", StringComparison.Ordinal) ||
            location.IndexOfAny(['%', '\\', '?', '#', '@']) >= 0 || location.Any(char.IsControl))
            throw new UnauthorizedAccessException("Requested S3 location must be a canonical s3:// URI.");
        string normalized = location.EndsWith('/') ? location : location + "/";
        int pathStart = normalized.IndexOf('/', 5);
        if (pathStart <= 5 || normalized[(pathStart + 1)..].Split('/').Any(part => part is "." or ".."))
            throw new UnauthorizedAccessException("Requested S3 location is invalid.");
        var target = Grant(normalized);
        var allowed = ReadTrustedS3Grants();
        if (!allowed.Any(grant => grant.Bucket == target.Bucket && target.KeyPrefix.StartsWith(grant.KeyPrefix, StringComparison.Ordinal)))
            throw new UnauthorizedAccessException("Requested S3 location exceeds trusted process grants.");
        if (s3 is not null)
        {
            var configured = s3.AllowedLocations.Select(Grant).ToArray();
            if (!configured.Any(grant => grant.Bucket == target.Bucket && target.KeyPrefix.StartsWith(grant.KeyPrefix, StringComparison.Ordinal)))
                throw new UnauthorizedAccessException("Requested S3 location exceeds configured S3 storage grants.");
        }
    }

    private static void RequireS3Policy(IcebergRemoteS3Storage settings, bool allowEmptyLocations = false)
    {
        bool emptyRequested = settings.AllowedLocations is null || settings.AllowedLocations.Length == 0;
        if (emptyRequested)
        {
            if (!allowEmptyLocations)
                throw new UnauthorizedAccessException("S3 reads require bounded explicit location grants.");
        }
        else
        {
            if (settings.AllowedLocations!.Length > 256)
                throw new UnauthorizedAccessException("S3 reads require bounded explicit location grants.");
            var allowed = ReadTrustedS3Grants(allowEmpty: false);
            foreach (var requested in settings.AllowedLocations.Select(Grant))
                if (!allowed.Any(grant => grant.Bucket == requested.Bucket && requested.KeyPrefix.StartsWith(grant.KeyPrefix, StringComparison.Ordinal)))
                    throw new UnauthorizedAccessException("Requested S3 locations exceed trusted process grants.");
        }
        RequireChildFromPolicy(settings.ScratchDirectory, "QENGINE_ICEBERG_SCRATCH_ROOT", "QENGINE_ICEBERG_SCRATCH_ROOTS");
        long cap = 4L << 30;
        if (Environment.GetEnvironmentVariable("QENGINE_ICEBERG_SCRATCH_MAX_BYTES") is { } text &&
            (!long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out cap) || cap <= 0))
            throw new UnauthorizedAccessException("Invalid trusted process scratch quota.");
        if (settings.MaxScratchBytes <= 0 || settings.MaxScratchBytes > cap || settings.MaxStagedObjectBytes <= 0 || settings.MaxStagedObjectBytes > 16L << 30 ||
            settings.MaxInMemoryObjectBytes is <= 0 or > (16 << 20) || settings.MaxRangeBytes is <= 0 or > (8 << 20) ||
            settings.MaxConcurrentRequests is < 1 or > 32 || settings.MaxStagedFiles is <= 0 or > 4096)
            throw new UnauthorizedAccessException("Requested Iceberg staging or memory limits exceed trusted process policy.");
    }
    private static IcebergS3LocationGrant Grant(string text)
    {
        if (string.IsNullOrEmpty(text) || !text.StartsWith("s3://", StringComparison.Ordinal) ||
            !text.EndsWith('/') || text.IndexOfAny(['%', '\\', '?', '#', '@']) >= 0 || text.Any(char.IsControl))
            throw new UnauthorizedAccessException("Use canonical explicit S3 location prefixes ending with '/'.");
        var (bucket, key) = IcebergHttpHelper.ParseS3Location(text, allowEmptyKey: true);
        if (key.Length > 0 && !key.EndsWith('/')) key += "/";
        return new(bucket, key);
    }

    private static readonly AwsDefaultCredentialProvider SharedAwsChain = new();

    internal sealed class EnvironmentCredentials(Uri endpoint, Action policy, string origin = "QENGINE_ICEBERG_S3_ORIGIN") : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested(); policy(); RequireOrigin(endpoint, origin);
            string? access = Environment.GetEnvironmentVariable("AWS_ACCESS_KEY_ID"), secret = Environment.GetEnvironmentVariable("AWS_SECRET_ACCESS_KEY");
            if (!string.IsNullOrEmpty(access) || !string.IsNullOrEmpty(secret))
            {
                if (string.IsNullOrEmpty(access) || string.IsNullOrEmpty(secret))
                    throw new UnauthorizedAccessException("S3 reads require both AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.");
                DateTimeOffset? expires = null;
                if (Environment.GetEnvironmentVariable("AWS_CREDENTIAL_EXPIRATION") is { Length: > 0 } expiration)
                {
                    if (!DateTimeOffset.TryParse(expiration, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var parsed))
                        throw new UnauthorizedAccessException("Invalid process S3 credential expiration.");
                    expires = parsed;
                }
                string? sessionToken = Environment.GetEnvironmentVariable("AWS_SESSION_TOKEN");
                return ValueTask.FromResult(new IcebergS3Credentials(access, secret, string.IsNullOrEmpty(sessionToken) ? null : sessionToken, expires));
            }
            // Ambient AWS credentials (~/.aws, SSO, ECS, IMDS) are only sent to canonical AWS endpoints.
            if (!IsCanonicalAwsEndpoint(endpoint))
                throw new UnauthorizedAccessException("S3 reads require credentials in the process environment.");
            return SharedAwsChain.GetCredentialsAsync(cancellationToken);
        }

        public ValueTask InvalidateAsync(CancellationToken cancellationToken = default) =>
            SharedAwsChain.InvalidateAsync(cancellationToken);
    }

    internal static bool IsCanonicalAwsEndpoint(Uri endpoint)
    {
        if (endpoint.Scheme != Uri.UriSchemeHttps || !endpoint.IsDefaultPort || endpoint.IsLoopback)
            return false;
        string host = endpoint.DnsSafeHost;
        return host.EndsWith(".amazonaws.com", StringComparison.OrdinalIgnoreCase) ||
            host.EndsWith(".amazonaws.com.cn", StringComparison.OrdinalIgnoreCase) ||
            host.EndsWith(".api.aws", StringComparison.OrdinalIgnoreCase);
    }
    private sealed class ManagedOnlyS3FileIO : IIcebergFileIO, IIcebergLocationAccess
    {
        bool IIcebergLocationAccess.IsRemote => true;
        string IIcebergLocationAccess.ResolveLocation(string location) =>
            throw new UnauthorizedAccessException("S3 Tables requires per-table vended or managed *--table-s3 storage.");
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default) =>
            throw new UnauthorizedAccessException("S3 Tables requires per-table vended or managed *--table-s3 storage.");
    }
    internal sealed class CheckedFiles(IIcebergFileIO inner, Action policy)
        : IIcebergLocalReadSource, IIcebergRangeFileIO, IIcebergLocationAccess, IIcebergObjectListingFileIO, IIcebergCacheAwareFileIO
    {
        // Catalog-controlled metadata requires path-free failures even with a local storage grant.
        bool IIcebergLocationAccess.IsRemote => true;
        IcebergRemoteCache? IIcebergCacheAwareFileIO.RemoteCache => (inner as IIcebergCacheAwareFileIO)?.RemoteCache;
        string IIcebergCacheAwareFileIO.StorageScope => (inner as IIcebergCacheAwareFileIO)?.StorageScope ?? "";
        void IIcebergCacheAwareFileIO.AuthorizeLocation(string location)
        {
            policy();
            if (inner is IIcebergCacheAwareFileIO aware) aware.AuthorizeLocation(location);
        }
        string IIcebergLocationAccess.ResolveLocation(string location)
        { policy(); return IcebergLocationAccess.Require(inner).ResolveLocation(location); }
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default)
        { policy(); return inner.OpenReadAsync(location, cancellationToken); }
        public async ValueTask<byte[]> ReadByteRangeAsync(string location, long offset, int length, CancellationToken cancellationToken = default)
        {
            policy();
            if (inner is IIcebergRangeFileIO ranged)
                return await ranged.ReadByteRangeAsync(location, offset, length, cancellationToken).ConfigureAwait(false);
            await using var stream = await inner.OpenReadAsync(location, cancellationToken).ConfigureAwait(false);
            return await PuffinFile.ReadSliceAsync(stream, offset, length, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        public Task<IReadOnlyList<IcebergListedObject>> ListObjectsV2Async(string prefixLocation, int maxObjects, CancellationToken token)
        {
            policy();
            if (inner is IIcebergObjectListingFileIO listing)
                return listing.ListObjectsV2Async(prefixLocation, maxObjects, token);
            throw new NotSupportedException("Orphan file inventory requires local or S3 table storage.");
        }
        public IIcebergLocalReadSession CreateReadSession() { policy(); return new CheckedSession(IcebergReadSession.Create(inner), policy); }
    }
    private sealed class CheckedSession(IIcebergLocalReadSession inner, Action policy) : IIcebergRangeReadSession, IIcebergStreamReadSession, IIcebergReadTransferStatistics
    {
        public IcebergReadTransfer Transfer => inner is IIcebergReadTransferStatistics stats ? stats.Transfer : default;
        public string Resolve(string location, long expectedLength, CancellationToken cancellationToken = default)
        { policy(); return inner.Resolve(location, expectedLength, cancellationToken); }
        public IcebergLocalReadFile ResolveProjected(string location, long expectedLength,
            Func<string, CancellationToken, IcebergSparseReadPlan> planner, CancellationToken cancellationToken = default)
        {
            policy(); return inner is IIcebergRangeReadSession ranged ? ranged.ResolveProjected(location, expectedLength, planner, cancellationToken)
                : new(inner.Resolve(location, expectedLength, cancellationToken), null);
        }
        public bool TryOpenCachedStream(string location, long expectedLength, out Func<Stream> streamFactory, CancellationToken cancellationToken = default)
        {
            policy();
            if (inner is IIcebergStreamReadSession streamed)
                return streamed.TryOpenCachedStream(location, expectedLength, out streamFactory, cancellationToken);
            streamFactory = null!;
            return false;
        }
        public void Release(string location) => inner.Release(location);
        public void Dispose() => inner.Dispose();
    }
}

public sealed class IcebergRemoteReadContext : IDisposable
{
    private readonly IcebergRemoteReadSettings settings;
    private readonly Uri uri;
    private readonly IDisposable? owner;
    private readonly string? directory;
    private readonly IcebergRemoteCache? remoteCache;
    private readonly string principalScope;
    private readonly string catalogScope;
    private readonly Action? storagePolicy;
    private readonly List<IDisposable> ownedHandles = [];
    private readonly List<string> ownedDirectories = [];
    public IIcebergFileIO Files { get; }
    internal IcebergRemoteCache? RemoteCache => remoteCache;
    public IcebergS3FileIO WriteStorage => owner as IcebergS3FileIO ??
        throw new NotSupportedException("Remote publication requires S3 storage.");
    internal IcebergRemoteReadContext(IcebergRemoteReadSettings settings, Uri uri, IIcebergFileIO files, IDisposable? owner,
        string? directory, IcebergRemoteCache? remoteCache = null, string? principalScope = null, Action? storagePolicy = null)
    {
        this.settings = settings;
        this.uri = uri;
        Files = files;
        this.owner = owner;
        this.directory = directory;
        this.remoteCache = remoteCache;
        this.principalScope = principalScope ?? IcebergRemoteReadFactory.ComputePrincipalScopeHash();
        this.storagePolicy = storagePolicy;
        catalogScope = IcebergRemoteCache.ScopeHash(uri.AbsoluteUri, settings.Warehouse, settings.GlueCatalogId,
            settings.S3TableBucketArn, settings.GlueUseRest ? "glue-rest" : "direct");
    }
    public IcebergGlueCatalog OpenGlueCatalog()
    {
        if (settings.GlueCatalogId is not { } id || settings.Storage is not IcebergRemoteS3Storage s3)
            throw new NotSupportedException("Glue catalog operations require GlueCatalogId and S3 storage.");
        var credentials = new IcebergRemoteReadFactory.EnvironmentCredentials(uri,
            () => IcebergRemoteReadFactory.RequireCatalog(settings, uri), "QENGINE_ICEBERG_GLUE_ORIGIN");
        return IcebergGlueCatalog.Create(Files, credentials, new(s3.Region, id)
        {
            Endpoint = uri,
            AllowLoopbackEndpoint = uri.IsLoopback,
            RemoteCache = remoteCache,
            PrincipalScopeHash = principalScope
        });
    }

    public IcebergRemoteReadSettings Settings => settings;

    public IcebergS3TablesControlPlane OpenS3TablesControlPlane(string? tableBucketArn = null, Uri? controlEndpoint = null)
    {
        if (settings.Storage is not IcebergRemoteS3Storage s3)
            throw new NotSupportedException("S3 Tables control plane requires S3 storage.");
        string arn = tableBucketArn ?? settings.S3TableBucketArn
            ?? throw new ArgumentException("Missing S3 Tables bucket ARN.");
        var endpoint = controlEndpoint ?? DeriveS3TablesControlEndpoint(uri);
        void ControlPlanePolicy()
        {
            IcebergRemoteReadFactory.RequireCatalog(settings, uri);
            IcebergRemoteReadFactory.RequireOrigin(endpoint, "QENGINE_ICEBERG_S3TABLES_ORIGIN");
            var parsed = S3TableBucketArn.Parse(arn);
            if (!IcebergRemoteReadFactory.IsTrustedS3TableBucketArn(arn) ||
                (settings.S3TableBucketArn is not null && arn != settings.S3TableBucketArn) ||
                parsed.Region != s3.Region)
                throw new UnauthorizedAccessException("S3 Tables control plane requires a trusted table bucket ARN and matching S3 region.");
        }
        ControlPlanePolicy();
        var credentials = new IcebergRemoteReadFactory.EnvironmentCredentials(endpoint, ControlPlanePolicy, "QENGINE_ICEBERG_S3TABLES_ORIGIN");
        return IcebergS3TablesControlPlane.Create(credentials, new IcebergS3TablesOptions(s3.Region, arn)
        {
            ControlPlaneEndpoint = endpoint,
            AllowLoopbackEndpoint = endpoint.IsLoopback
        });
    }

    private static Uri DeriveS3TablesControlEndpoint(Uri uri)
    {
        string path = uri.AbsolutePath.TrimEnd('/');
        if (path.EndsWith("/iceberg", StringComparison.OrdinalIgnoreCase))
        {
            string trimmed = path[..^"/iceberg".Length];
            var builder = new UriBuilder(uri)
            {
                Path = string.IsNullOrEmpty(trimmed) ? "/" : trimmed + "/",
                Query = "",
                Fragment = ""
            };
            return builder.Uri;
        }
        return uri;
    }

    public ValueTask<IcebergS3TablesCatalog> ConnectS3TablesCatalogAsync(CancellationToken cancellationToken = default,
        bool allowImplicitWriteEndpoints = false)
    {
        if (settings.S3TableBucketArn is not { } arn || settings.Storage is not IcebergRemoteS3Storage s3)
            throw new NotSupportedException("S3 Tables requires S3TableBucketArn and S3 storage.");
        var credentials = new IcebergRemoteReadFactory.EnvironmentCredentials(uri,
            () => IcebergRemoteReadFactory.RequireCatalog(settings, uri), "QENGINE_ICEBERG_S3TABLES_ORIGIN");
        return IcebergS3TablesCatalog.CreateAsync(credentials, new(s3.Region, arn)
        {
            RestEndpoint = uri,
            AllowLoopbackEndpoint = uri.IsLoopback,
            RequestVendedCredentials = settings.RequestVendedCredentials,
            AllowImplicitWriteEndpoints = allowImplicitWriteEndpoints,
            RemoteCache = remoteCache,
            PrincipalScopeHash = principalScope
        }, Files, cancellationToken);
    }

    private static IcebergRemoteReadFactory.EnvironmentCredentials? CreateAmbientS3Credentials(Uri s3Endpoint)
    {
        if (string.Equals(Environment.GetEnvironmentVariable("QENGINE_ICEBERG_S3TABLES_REQUIRE_VENDED"), "1", StringComparison.Ordinal))
            return null;
        return new(s3Endpoint, () => IcebergRemoteReadFactory.RequireOrigin(s3Endpoint, "QENGINE_ICEBERG_S3_ORIGIN"),
            "QENGINE_ICEBERG_S3_ORIGIN");
    }

    private bool UsesVendedS3Storage(out IcebergRemoteS3Storage s3)
    {
        if (settings.Storage is IcebergRemoteS3Storage remoteS3 &&
            (settings.S3TableBucketArn is not null ||
             (settings.RequestVendedCredentials && !(settings.GlueCatalogId is not null && !settings.GlueUseRest))))
        {
            s3 = remoteS3;
            return true;
        }
        s3 = null!;
        return false;
    }

    private async ValueTask<IcebergManagedTableHandle> OpenVendedHandleAsync(IReadOnlyList<string> identifier,
        IcebergRemoteS3Storage s3, CancellationToken token)
    {
        Action? onAuthFailure = remoteCache is not null
            ? () => remoteCache.InvalidateVendedAccess(catalogScope, identifier, principalScope)
            : null;
        var opts = BuildVendedS3ReadOptions(s3, onAuthFailure);
        var endpoint = new Uri(s3.Endpoint);
        if (settings.S3TableBucketArn is not null)
        {
            var s3tables = await ConnectS3TablesCatalogAsync(token).ConfigureAwait(false);
            try
            {
                var handle = await s3tables.LoadTableWithManagedStorageAsync(identifier, opts,
                    fallbackS3Endpoint: endpoint, ambientS3Credentials: CreateAmbientS3Credentials(endpoint),
                    cancellationToken: token).ConfigureAwait(false);
                ownedHandles.Add(handle);
                ownedHandles.Add(s3tables);
                CacheVendedAccess(identifier, handle);
                return handle;
            }
            catch { s3tables.Dispose(); throw; }
        }
        var rest = await ConnectCatalogAsync(token).ConfigureAwait(false);
        try
        {
            var handle = await rest.LoadTableWithManagedStorageCoreAsync(identifier, opts,
                s3.Region, fallbackEndpoint: endpoint, s3Factory: null, refreshMargin: null, trustedS3Origin: endpoint,
                pinRegion: false, ambientS3TablesCredentials: null, cancellationToken: token).ConfigureAwait(false);
            ownedHandles.Add(handle);
            ownedHandles.Add(rest);
            CacheVendedAccess(identifier, handle);
            return handle;
        }
        catch { rest.Dispose(); throw; }
    }

    private void CacheVendedAccess(IReadOnlyList<string> identifier, IcebergManagedTableHandle handle)
    {
        if (remoteCache is not { IsEnabled: true } cache) return;
        var now = DateTimeOffset.UtcNow;
        DateTimeOffset expiresAt;
        if (handle.VendedCredentials is { } vc)
        {
            var maxExp = now.AddMinutes(44);
            expiresAt = vc.Credentials.ExpiresAt is { } exp
                ? (exp - TimeSpan.FromSeconds(60) < maxExp ? exp - TimeSpan.FromSeconds(60) : maxExp)
                : maxExp;
        }
        else
        {
            expiresAt = now.AddMinutes(5);
        }
        if (expiresAt > now)
        {
            cache.SetVendedAccess(catalogScope, identifier, principalScope,
                new(handle.Table.Metadata.TableUuid, handle.Table.Metadata.Location,
                    handle.VendedCredentials, handle.Config, expiresAt));
        }
    }

    private bool TryCreateCachedVendedStorage(IReadOnlyList<string> identifier, IcebergRemoteS3Storage s3,
        string expectedTableUuid, out IcebergS3FileIO storage)
    {
        storage = null!;
        if (remoteCache is not { IsEnabled: true } cache) return false;
        if (!cache.TryGetVendedAccess(catalogScope, identifier, principalScope, out var cached)) return false;
        if (!string.Equals(cached.TableUuid, expectedTableUuid, StringComparison.Ordinal) ||
            DateTimeOffset.UtcNow >= cached.ExpiresAt)
            return false;

        bool pinRegion = settings.S3TableBucketArn is not null;
        var endpoint = new Uri(s3.Endpoint);
        Action onAuthFailure = () => cache.InvalidateVendedAccess(catalogScope, identifier, principalScope);
        var baseOpts = BuildVendedS3ReadOptions(s3, onAuthFailure);

        if (cached.VendedCredentials is { } vc)
        {
            if (pinRegion && vc.Region is not null && vc.Region != s3.Region) return false;
            string activeRegion = vc.Region ?? s3.Region;
            Uri s3Endpoint = IcebergRestCatalog.ResolveTrustedS3Endpoint(vc.S3Endpoint, activeRegion, endpoint, endpoint);
            var grants = vc.Prefixes.Select(IcebergRestCatalog.ParseGrantPrefix).ToArray();
            if (grants.Length == 0 || grants.Any(g => g.KeyPrefix.Length == 0 && !IcebergRestCatalog.IsDedicatedS3TablesBucket(g.Bucket)))
                return false;
            var effectiveOpts = IcebergRestCatalog.ApplyConfigS3Options(baseOpts, vc.Config);
            var provider = new CachedVendedCredentialProvider(this, identifier.ToArray(), vc.Credentials,
                TimeSpan.FromSeconds(60), effectiveOpts.Clock, cached.TableUuid, cached.TableLocation,
                activeRegion, endpoint, endpoint, pinRegion, onAuthFailure);
            try
            {
                storage = IcebergS3FileIO.Create(s3Endpoint, activeRegion, grants, provider, effectiveOpts);
                storage.AttachDisposable(provider);
                ownedHandles.Add(storage);
                return true;
            }
            catch { provider.Dispose(); throw; }
        }

        if (pinRegion && CreateAmbientS3Credentials(endpoint) is { } ambient)
        {
            var tableGrant = IcebergRestCatalog.ParseGrantPrefix(cached.TableLocation);
            if (!IcebergRestCatalog.IsDedicatedS3TablesBucket(tableGrant.Bucket)) return false;
            Uri s3Endpoint = IcebergRestCatalog.ResolveTrustedS3Endpoint(null, s3.Region, endpoint, endpoint);
            var effectiveOpts = IcebergRestCatalog.ApplyConfigS3Options(baseOpts, cached.Config);
            storage = IcebergS3FileIO.Create(s3Endpoint, s3.Region, [tableGrant], ambient, effectiveOpts);
            ownedHandles.Add(storage);
            return true;
        }
        return false;
    }

    private IIcebergFileIO WrapChecked(IIcebergFileIO inner) =>
        storagePolicy is not null ? new IcebergRemoteReadFactory.CheckedFiles(inner, storagePolicy) : inner;

    public async ValueTask<(IcebergTable Table, IcebergS3FileIO Storage)> LoadTableWithWriteStorageAsync(
        IReadOnlyList<string> identifier, CancellationToken token)
    {
        if (UsesVendedS3Storage(out var vendedS3))
        {
            var handle = await OpenVendedHandleAsync(identifier, vendedS3, token).ConfigureAwait(false);
            return (handle.Table, handle.Storage);
        }
        var table = await LoadTableAsync(identifier, token).ConfigureAwait(false);
        return (table, WriteStorage);
    }

    public async ValueTask<IcebergTable> LoadTableAsync(IReadOnlyList<string> identifier, CancellationToken token)
    {
        if (remoteCache is { IsEnabled: true } headCache && headCache.Options.CatalogHeadTtlSeconds > 0 &&
            headCache.TryGetTableHead(catalogScope, identifier, principalScope, out var cachedHead))
        {
            var cachedPin = new IcebergScanPin(cachedHead.MetadataLocation, cachedHead.MetadataSha256,
                cachedHead.TableUuid, cachedHead.SnapshotId, cachedHead.SchemaId);
            return await ReopenPinnedTableAsync(cachedPin, identifier, token).ConfigureAwait(false);
        }
        IcebergTable loaded;
        if (UsesVendedS3Storage(out var vendedS3))
        {
            var handle = await OpenVendedHandleAsync(identifier, vendedS3, token).ConfigureAwait(false);
            loaded = handle.Table;
        }
        else if (settings.S3TableBucketArn is not null)
        {
            using var s3tables = await ConnectS3TablesCatalogAsync(token).ConfigureAwait(false);
            loaded = await s3tables.LoadTableAsync(identifier, token).ConfigureAwait(false);
        }
        else if (settings.GlueCatalogId is not null && !settings.GlueUseRest)
        {
            using var glue = OpenGlueCatalog();
            loaded = await glue.LoadTableAsync(identifier, token).ConfigureAwait(false);
        }
        else
        {
            using var rest = await ConnectCatalogAsync(token).ConfigureAwait(false);
            loaded = await rest.LoadTableAsync(identifier, token).ConfigureAwait(false);
        }
        if (remoteCache is { IsEnabled: true } storeHeadCache && storeHeadCache.Options.CatalogHeadTtlSeconds > 0)
        {
            var pin = IcebergScanPin.Create(loaded);
            storeHeadCache.SetTableHead(catalogScope, identifier, principalScope,
                new(pin.MetadataLocation, pin.MetadataSha256, pin.TableUuid, pin.SnapshotId, pin.SchemaId,
                    DateTimeOffset.UtcNow.AddSeconds(storeHeadCache.Options.CatalogHeadTtlSeconds)));
        }
        return loaded;
    }

    public async ValueTask<IcebergTable> ReopenPinnedTableAsync(IcebergScanPin pin, IReadOnlyList<string>? identifier = null,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(pin);
        if (UsesVendedS3Storage(out var vendedS3))
        {
            if (identifier is null || identifier.Count < 2)
                throw new ArgumentException("Vended credential scans require a remote table identifier.", nameof(identifier));
            if (TryCreateCachedVendedStorage(identifier, vendedS3, pin.TableUuid, out var cachedStorage))
            {
                IIcebergFileIO cachedFiles = vendedS3.LogicalPrefix is not null
                    ? new IcebergMappedFileIO(cachedStorage, vendedS3.LogicalPrefix, vendedS3.StoragePrefix!)
                    : cachedStorage;
                return await pin.ReopenAsync(WrapChecked(cachedFiles), token).ConfigureAwait(false);
            }
            var handle = await OpenVendedHandleAsync(identifier, vendedS3, token).ConfigureAwait(false);
            if (!string.Equals(handle.Table.Metadata.TableUuid, pin.TableUuid, StringComparison.Ordinal))
                throw new InvalidDataException("Iceberg scan pin does not match the vended table UUID.");
            if (vendedS3.LogicalPrefix is null &&
                string.Equals(handle.Table.MetadataLocation, pin.MetadataLocation, StringComparison.Ordinal) &&
                string.Equals(handle.Table.MetadataSha256, pin.MetadataSha256, StringComparison.OrdinalIgnoreCase))
            {
                pin.VerifyTable(handle.Table);
                return handle.Table;
            }
            IIcebergFileIO storage = vendedS3.LogicalPrefix is not null
                ? new IcebergMappedFileIO(handle.Storage, vendedS3.LogicalPrefix, vendedS3.StoragePrefix!)
                : handle.Storage;
            return await pin.ReopenAsync(storage, token).ConfigureAwait(false);
        }
        return await pin.ReopenAsync(Files, token).ConfigureAwait(false);
    }

    public async ValueTask<(IcebergTableMetadata Metadata, string MetadataLocation)> CreateRemoteTableAsync(
        IcebergRestCatalog rest, IReadOnlyList<string> identifier, IcebergSchema schema, string? location,
        IReadOnlyDictionary<string, string>? properties, bool stageCreate, CancellationToken token,
        IcebergPartitionSpec? partitionSpec = null)
    {
        ArgumentNullException.ThrowIfNull(rest);
        if (UsesVendedS3Storage(out var vendedS3))
        {
            var endpoint = new Uri(vendedS3.Endpoint);
            bool isS3Tables = settings.S3TableBucketArn is not null;
            return await rest.CreateTableForRemoteAsync(identifier, schema, location, properties, stageCreate,
                BuildVendedS3ReadOptions(vendedS3), vendedS3.Region, endpoint, endpoint,
                pinRegion: isS3Tables, token, partitionSpec,
                ambientS3TablesCredentials: isS3Tables ? CreateAmbientS3Credentials(endpoint) : null).ConfigureAwait(false);
        }
        var created = await rest.CreateTableAsync(identifier, schema, partitionSpec: partitionSpec, location: location, properties: properties,
            stageCreate: stageCreate, cancellationToken: token).ConfigureAwait(false);
        return (created.Table.Metadata, created.Table.MetadataLocation);
    }

    private IcebergS3ReadOptions BuildVendedS3ReadOptions(IcebergRemoteS3Storage s3, Action? onAuthFailure = null)
    {
        string dir = Path.Combine(Path.GetFullPath(s3.ScratchDirectory), "vended-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Path.GetDirectoryName(dir)!);
        ownedDirectories.Add(dir);
        return new(dir)
        {
            MaxScratchBytes = s3.MaxScratchBytes,
            MaxStagedObjectBytes = s3.MaxStagedObjectBytes,
            MaxInMemoryObjectBytes = s3.MaxInMemoryObjectBytes,
            MaxRangeBytes = s3.MaxRangeBytes,
            MaxConcurrentRequests = s3.MaxConcurrentRequests,
            MaxStagedFiles = s3.MaxStagedFiles,
            ForcePathStyle = s3.ForcePathStyle,
            SseType = s3.SseType,
            SseKmsKeyId = s3.SseKmsKeyId,
            SseBucketKeyEnabled = s3.SseBucketKeyEnabled,
            MultipartThresholdBytes = s3.MultipartThresholdBytes ?? 64L * 1024 * 1024,
            MultipartPartBytes = s3.MultipartPartBytes ?? 16 * 1024 * 1024,
            RemoteCache = remoteCache,
            PrincipalScopeHash = principalScope,
            OnAuthFailure = onAuthFailure
        };
    }

    public ValueTask<IcebergRestCatalog> ConnectCatalogAsync(CancellationToken cancellationToken = default,
        bool allowImplicitWriteEndpoints = false)
    {
        if (settings.S3TableBucketArn is { } arn && settings.Storage is IcebergRemoteS3Storage s3t)
        {
            var credentials = new IcebergRemoteReadFactory.EnvironmentCredentials(uri,
                () => IcebergRemoteReadFactory.RequireCatalog(settings, uri), "QENGINE_ICEBERG_S3TABLES_ORIGIN");
            return IcebergRestCatalog.CreateAsync(uri, Files, new()
            {
                Properties = new Dictionary<string, string> { ["warehouse"] = arn },
                SigV4 = new(s3t.Region, "s3tables", credentials),
                RequestVendedCredentials = settings.RequestVendedCredentials,
                AllowImplicitWriteEndpoints = allowImplicitWriteEndpoints,
                RemoteCache = remoteCache,
                PrincipalScopeHash = principalScope
            }, cancellationToken);
        }
        if (settings.GlueCatalogId is { } id)
        {
            if (!settings.GlueUseRest || settings.Storage is not IcebergRemoteS3Storage s3)
                throw new NotSupportedException("Glue native RPC uses OpenGlueCatalog; set GlueUseRest for the Glue Iceberg REST endpoint.");
            var credentials = new IcebergRemoteReadFactory.EnvironmentCredentials(uri,
                () => IcebergRemoteReadFactory.RequireCatalog(settings, uri), "QENGINE_ICEBERG_GLUE_ORIGIN");
            return IcebergGlueCatalog.CreateRestAsync(Files, credentials, new(s3.Region, id)
                { Endpoint = uri, AllowLoopbackEndpoint = uri.IsLoopback, RemoteCache = remoteCache, PrincipalScopeHash = principalScope },
                requestVendedCredentials: settings.RequestVendedCredentials, cancellationToken: cancellationToken,
                allowImplicitWriteEndpoints: allowImplicitWriteEndpoints);
        }
        return IcebergRestCatalog.CreateAsync(uri, Files, new()
        {
            Properties = settings.Warehouse is null ? null : new Dictionary<string, string> { ["warehouse"] = settings.Warehouse },
            RequestVendedCredentials = settings.RequestVendedCredentials,
            AllowImplicitWriteEndpoints = allowImplicitWriteEndpoints,
            RemoteCache = remoteCache,
            PrincipalScopeHash = principalScope,
            BearerTokenProvider = token =>
            {
                token.ThrowIfCancellationRequested();
                IcebergRemoteReadFactory.RequireOrigin(uri, "QENGINE_ICEBERG_REST_ORIGIN");
                return ValueTask.FromResult(Environment.GetEnvironmentVariable("QENGINE_ICEBERG_REST_TOKEN"));
            }
        }, cancellationToken);
    }

    private sealed class CachedVendedCredentialProvider(
        IcebergRemoteReadContext owner, string[] identifier, IcebergS3Credentials initial,
        TimeSpan refreshMargin, TimeProvider clock, string expectedTableUuid, string expectedLocation,
        string expectedRegion, Uri fallbackEndpoint, Uri trustedS3Origin, bool pinRegion, Action onInvalidate)
        : IIcebergS3CredentialProvider, IDisposable
    {
        private readonly SemaphoreSlim gate = new(1, 1);
        private IcebergS3Credentials current = initial;
        private int invalidated;
        private int disposed;

        public async ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed) != 0, this);
            var now = clock.GetUtcNow();
            var snapshot = Volatile.Read(ref current);
            if (Volatile.Read(ref invalidated) == 0 && (snapshot.ExpiresAt is null || snapshot.ExpiresAt.Value - refreshMargin > now))
                return snapshot;
            await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed) != 0, this);
                now = clock.GetUtcNow();
                snapshot = Volatile.Read(ref current);
                if (Volatile.Read(ref invalidated) == 0 && (snapshot.ExpiresAt is null || snapshot.ExpiresAt.Value - refreshMargin > now))
                    return snapshot;
                using var rest = await owner.ConnectCatalogAsync(cancellationToken).ConfigureAwait(false);
                var reloaded = await rest.FetchVendedCredentialsAsync(identifier, expectedTableUuid,
                    expectedLocation, expectedRegion, fallbackEndpoint, trustedS3Origin, pinRegion, cancellationToken).ConfigureAwait(false);
                Volatile.Write(ref current, reloaded.Credentials);
                Volatile.Write(ref invalidated, 0);
                return reloaded.Credentials;
            }
            finally { gate.Release(); }
        }

        public ValueTask InvalidateAsync(CancellationToken cancellationToken = default)
        {
            onInvalidate();
            Volatile.Write(ref invalidated, 1);
            return ValueTask.CompletedTask;
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref disposed, 1) != 0) return;
            gate.Dispose();
        }
    }
    public void Dispose()
    {
        for (int i = ownedHandles.Count - 1; i >= 0; i--) ownedHandles[i].Dispose();
        ownedHandles.Clear();
        owner?.Dispose();
        if (directory is not null && Directory.Exists(directory)) Directory.Delete(directory);
        foreach (string dir in ownedDirectories)
            if (Directory.Exists(dir)) Directory.Delete(dir);
        ownedDirectories.Clear();
    }
}
