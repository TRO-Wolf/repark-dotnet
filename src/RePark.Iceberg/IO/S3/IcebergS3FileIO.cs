using System.Net;
using System.Net.Http.Headers;
using System.Text.RegularExpressions;

namespace QEngine.Iceberg;

/// <summary>Explicitly granted, SigV4-authenticated S3 object reads, writes and fenced ranges.</summary>
public sealed partial class IcebergS3FileIO : IIcebergRangeFileIO, IIcebergLocationAccess, IIcebergCacheAwareFileIO, IDisposable
{
    private readonly HttpClient http;
    private readonly Uri endpoint;
    private readonly string region;
    private readonly IcebergS3LocationGrant[] grants;
    private readonly IIcebergS3CredentialProvider credentials;
    private readonly IcebergS3ReadOptions options;
    private readonly string storageScope;
    private readonly bool ownsHttp;
    private readonly SemaphoreSlim requests;
    private readonly CancellationTokenSource lifetime = new();
    private readonly string scratch;
    private IDisposable? ownedResource;
    private long scratchBytes;
    private int stagedFiles;
    private long getRequests, fetchedBytes;
    public IcebergReadTransfer Transfer => new(0, Interlocked.Read(ref fetchedBytes), Interlocked.Read(ref getRequests));
    private int disposed;
    private int refCount = 1;
    private bool IsDisposed => Volatile.Read(ref disposed) != 0;
    public long ReservedScratchBytes => Interlocked.Read(ref scratchBytes);
    internal int MaxConcurrentRequests => options.MaxConcurrentRequests;
    internal IcebergRemoteCache? RemoteCache => options.RemoteCache;
    internal string StorageScope => storageScope;
    IcebergRemoteCache? IIcebergCacheAwareFileIO.RemoteCache => options.RemoteCache;
    string IIcebergCacheAwareFileIO.StorageScope => storageScope;
    void IIcebergCacheAwareFileIO.AuthorizeLocation(string location) => _ = ParseAndAuthorizeLocation(location);
    bool IIcebergLocationAccess.IsRemote => true;
    string IIcebergLocationAccess.ResolveLocation(string location) => Target(location).AbsoluteUri;

    /// <summary>
    /// The caller-owned HttpClient handler MUST disable redirects, cookies, automatic decompression
    /// and implicit/default credentials. Use Create for a transport enforcing this contract.
    /// </summary>
    public IcebergS3FileIO(HttpClient http, Uri endpoint, string region, IReadOnlyList<IcebergS3LocationGrant> grants,
        IIcebergS3CredentialProvider credentials, IcebergS3ReadOptions options) : this(http, endpoint, region, grants, credentials, options, false) { }

    private IcebergS3FileIO(HttpClient http, Uri endpoint, string region, IReadOnlyList<IcebergS3LocationGrant> grants,
        IIcebergS3CredentialProvider credentials, IcebergS3ReadOptions options, bool ownsHttp)
    {
        ArgumentNullException.ThrowIfNull(http); ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(grants); ArgumentNullException.ThrowIfNull(credentials); ArgumentNullException.ThrowIfNull(options);
        if (!endpoint.IsAbsoluteUri || endpoint.AbsolutePath != "/" || endpoint.Query.Length > 0 || endpoint.Fragment.Length > 0 || endpoint.UserInfo.Length > 0 ||
            (endpoint.Scheme != "https" && !(endpoint.Scheme == "http" && endpoint.IsLoopback))) throw new ArgumentException("Use an HTTPS S3 endpoint origin; HTTP is allowed only on loopback.");
        if (!Regex.IsMatch(region, "^[a-z0-9-]+$", RegexOptions.CultureInvariant)) throw new ArgumentException("Invalid S3 region.");
        if (http.DefaultRequestHeaders.Any()) throw new ArgumentException("S3 HttpClient default headers must be empty; authentication is scoped per request.");
        if (grants.Count == 0) throw new ArgumentException("At least one explicit S3 location grant is required.");
        foreach (var grant in grants)
        {
            ValidateBucket(grant.Bucket);
            if (grant.KeyPrefix.Length > 0 && !grant.KeyPrefix.EndsWith('/')) throw new ArgumentException("S3 grant prefixes must end with '/'.");
            ValidateKey(grant.KeyPrefix, allowEmpty: true);
        }
        int minPartBytes = endpoint.IsLoopback ? 1024 : 5 * 1024 * 1024;
        if (options.MaxInMemoryObjectBytes <= 0 || options.MaxRangeBytes <= 0 || options.MaxRangeBytes > 64 * 1024 * 1024 || options.MaxConcurrentRequests is < 1 or > 32 ||
            options.MaxStagedObjectBytes < 0 || options.MaxScratchBytes < 0 || options.MaxStagedFiles <= 0 || options.MaxRetries is < 0 or > 10 || options.RetryDelay < TimeSpan.Zero ||
            options.RetryDelay > TimeSpan.FromSeconds(5) || options.RequestTimeout <= TimeSpan.Zero || options.RequestTimeout > TimeSpan.FromMinutes(5) ||
            options.MultipartThresholdBytes < 1024 || options.MultipartPartBytes < minPartBytes || options.MultipartPartBytes > 64 * 1024 * 1024)
            throw new ArgumentOutOfRangeException(nameof(options));
        if (options.SseType is not null && options.SseType is not ("AES256" or "aws:kms" or "aws:kms:dsse"))
            throw new ArgumentException("SseType must be AES256, aws:kms, or aws:kms:dsse.", nameof(options));
        if (options.SseKmsKeyId is not null)
        {
            if (options.SseType is null || !options.SseType.StartsWith("aws:kms", StringComparison.Ordinal))
                throw new ArgumentException("SseKmsKeyId requires aws:kms or aws:kms:dsse SseType.", nameof(options));
            if (string.IsNullOrWhiteSpace(options.SseKmsKeyId) || options.SseKmsKeyId.Length > 2048 || options.SseKmsKeyId.Any(char.IsControl))
                throw new ArgumentException("Invalid SseKmsKeyId.", nameof(options));
        }
        ArgumentNullException.ThrowIfNull(options.Clock);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.ScratchDirectory);
        scratch = Path.GetFullPath(options.ScratchDirectory);
        IcebergLocalFileIO.RejectLinks(scratch);
        this.http = http; this.endpoint = endpoint; this.region = region; this.credentials = credentials;
        this.grants = grants.ToArray(); this.options = options; this.ownsHttp = ownsHttp;
        storageScope = IcebergRemoteCache.ScopeHash(endpoint.AbsoluteUri, region, options.PrincipalScopeHash ?? "");
        requests = new(options.MaxConcurrentRequests);
    }

    public static IcebergS3FileIO Create(Uri endpoint, string region, IReadOnlyList<IcebergS3LocationGrant> grants,
        IIcebergS3CredentialProvider credentials, IcebergS3ReadOptions options)
    {
        var http = IcebergHttpHelper.CreatePooledClient();
        try { return new(http, endpoint, region, grants, credentials, options, true); }
        catch { http.Dispose(); throw; }
    }

    public async ValueTask<IcebergS3ObjectIdentity> InspectAsync(string location, CancellationToken cancellationToken = default)
    {
        Uri target = Target(location);
        if (options.RemoteCache is { IsEnabled: true } cache && cache.TryGetObjectIdentity(storageScope, location, out var cachedIdentity))
            return cachedIdentity;
        var identity = await ExecuteAsync(() => new(HttpMethod.Head, target), async (response, diag, token) =>
        {
            RequireStatus(response, HttpStatusCode.OK, diag);
            long length = response.Content.Headers.ContentLength ?? throw new InvalidDataException("S3 HEAD response has no object length.");
            if (length < 0) throw new InvalidDataException("S3 returned an invalid object length.");
            string etag = StrongETag(response);
            string? version = Header(response, "x-amz-version-id");
            if (version is not null) ValidateVersion(version);
            await Task.CompletedTask.ConfigureAwait(false);
            return new IcebergS3ObjectIdentity(location, length, etag, version);
        }, cancellationToken).ConfigureAwait(false);
        if (options.RemoteCache is { IsEnabled: true } storeCache)
            storeCache.SetObjectIdentity(storageScope, location, identity);
        return identity;
    }

    public async ValueTask<byte[]> ReadRangeAsync(IcebergS3ObjectIdentity identity, long offset, int length,
        CancellationToken cancellationToken = default)
    {
        ValidateIdentity(identity);
        if (offset < 0 || length < 0 || length > options.MaxRangeBytes || offset > identity.Length || length > identity.Length - offset)
            throw new ArgumentOutOfRangeException(nameof(length), "S3 range is outside the pinned object or its admission limit.");
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        if (length == 0) return [];
        string? queryVersion = ShouldIncludeVersionIdQuery(identity.Location, identity.VersionId) ? identity.VersionId : null;
        Uri target = Target(identity.Location, queryVersion);
        string? rangeCacheKey = options.RemoteCache is { IsEnabled: true }
            ? $"s3rng:{storageScope}|{identity.Location}|{identity.Length}|{identity.ETag}|{identity.VersionId ?? ""}|{offset}|{length}"
            : null;
        if (rangeCacheKey is not null && options.RemoteCache!.TryGetBytes(rangeCacheKey, out var cachedRange))
        {
            if (cachedRange.Length == length)
                return cachedRange;
            options.RemoteCache.EvictCorruptBytes(rangeCacheKey);
        }
        byte[] result = await ExecuteAsync(() =>
        {
            var request = new HttpRequestMessage(HttpMethod.Get, target);
            request.Headers.Range = new RangeHeaderValue(offset, offset + length - 1);
            request.Headers.IfMatch.Add(EntityTagHeaderValue.Parse(identity.ETag));
            return request;
        }, async (response, diag, token) =>
        {
            if (response.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.NotFound)
                options.RemoteCache?.EvictObjectIdentity(storageScope, identity.Location);
            RequireStatus(response, HttpStatusCode.PartialContent, diag);
            var range = response.Content.Headers.ContentRange;
            if (range?.Unit != "bytes" || range.From != offset || range.To != offset + length - 1 || range.Length != identity.Length ||
                response.Content.Headers.ContentLength != length || response.Content.Headers.ContentEncoding.Count != 0 ||
                StrongETag(response) != identity.ETag || Header(response, "x-amz-version-id") != identity.VersionId)
                throw new InvalidDataException("S3 range response does not match the pinned object and exact requested interval.");
            byte[] bytes = new byte[length];
            await using var body = await response.Content.ReadAsStreamAsync(token).ConfigureAwait(false);
            int read = 0;
            while (read < length)
            {
                int count = await body.ReadAsync(bytes.AsMemory(read), token).ConfigureAwait(false);
                if (count == 0) throw new EndOfStreamException("S3 range response was truncated.");
                read += count;
                Interlocked.Add(ref fetchedBytes, count);
                options.RemoteCache?.RecordS3Bytes(count);
            }
            byte[] extra = new byte[1];
            int excess = await body.ReadAsync(extra, token).ConfigureAwait(false);
            Interlocked.Add(ref fetchedBytes, excess);
            options.RemoteCache?.RecordS3Bytes(excess);
            if (excess != 0) throw new InvalidDataException("S3 range response exceeded its declared interval.");
            return bytes;
        }, cancellationToken).ConfigureAwait(false);
        if (rangeCacheKey is not null)
            options.RemoteCache!.SetBytes(rangeCacheKey, result, persistToDisk: true);
        return result;
    }

    internal async ValueTask<byte[]> ReadUncachedRangeAsync(IcebergS3ObjectIdentity identity, long offset, int length,
        CancellationToken cancellationToken = default)
    {
        ValidateIdentity(identity);
        if (offset < 0 || length < 0 || offset > identity.Length || length > identity.Length - offset)
            throw new ArgumentOutOfRangeException(nameof(length), "S3 range is outside the pinned object.");
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        if (length == 0) return [];
        if (length <= options.MaxRangeBytes)
            return await FetchExactRangeFromWireAsync(identity, offset, length, cancellationToken).ConfigureAwait(false);
        byte[] result = new byte[length];
        int copied = 0;
        while (copied < length)
        {
            int chunk = Math.Min(options.MaxRangeBytes, length - copied);
            byte[] slice = await FetchExactRangeFromWireAsync(identity, offset + copied, chunk, cancellationToken).ConfigureAwait(false);
            slice.CopyTo(result, copied);
            copied += chunk;
        }
        return result;
    }

    private ValueTask<byte[]> FetchExactRangeFromWireAsync(IcebergS3ObjectIdentity identity, long offset, int length,
        CancellationToken cancellationToken)
    {
        string? queryVersion = ShouldIncludeVersionIdQuery(identity.Location, identity.VersionId) ? identity.VersionId : null;
        Uri target = Target(identity.Location, queryVersion);
        return ExecuteAsync(() =>
        {
            var request = new HttpRequestMessage(HttpMethod.Get, target);
            request.Headers.Range = new RangeHeaderValue(offset, offset + length - 1);
            request.Headers.IfMatch.Add(EntityTagHeaderValue.Parse(identity.ETag));
            return request;
        }, async (response, diag, token) =>
        {
            if (response.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.NotFound)
                options.RemoteCache?.EvictObjectIdentity(storageScope, identity.Location);
            RequireStatus(response, HttpStatusCode.PartialContent, diag);
            var range = response.Content.Headers.ContentRange;
            if (range?.Unit != "bytes" || range.From != offset || range.To != offset + length - 1 || range.Length != identity.Length ||
                response.Content.Headers.ContentLength != length || response.Content.Headers.ContentEncoding.Count != 0 ||
                StrongETag(response) != identity.ETag || Header(response, "x-amz-version-id") != identity.VersionId)
                throw new InvalidDataException("S3 range response does not match the pinned object and exact requested interval.");
            byte[] bytes = new byte[length];
            await using var body = await response.Content.ReadAsStreamAsync(token).ConfigureAwait(false);
            int read = 0;
            while (read < length)
            {
                int count = await body.ReadAsync(bytes.AsMemory(read), token).ConfigureAwait(false);
                if (count == 0) throw new EndOfStreamException("S3 range response was truncated.");
                read += count;
                Interlocked.Add(ref fetchedBytes, count);
                options.RemoteCache?.RecordS3Bytes(count);
            }
            byte[] extra = new byte[1];
            int excess = await body.ReadAsync(extra, token).ConfigureAwait(false);
            Interlocked.Add(ref fetchedBytes, excess);
            options.RemoteCache?.RecordS3Bytes(excess);
            if (excess != 0) throw new InvalidDataException("S3 range response exceeded its declared interval.");
            return bytes;
        }, cancellationToken);
    }

    public async ValueTask<byte[]> ReadByteRangeAsync(string location, long offset, int length,
        CancellationToken cancellationToken = default)
    {
        if (offset < 0 || length < 0)
            throw new ArgumentOutOfRangeException(nameof(length), "S3 byte range offset and length must be non-negative.");
        if (length == 0) return [];
        var identity = await InspectAsync(location, cancellationToken).ConfigureAwait(false);
        if (offset > identity.Length || length > identity.Length - offset)
            throw new ArgumentOutOfRangeException(nameof(length), "S3 byte range is outside the pinned object.");
        if (length <= options.MaxRangeBytes)
            return await ReadRangeAsync(identity, offset, length, cancellationToken).ConfigureAwait(false);
        byte[] result = new byte[length];
        int copied = 0;
        while (copied < length)
        {
            int chunk = Math.Min(options.MaxRangeBytes, length - copied);
            byte[] slice = await ReadRangeAsync(identity, offset + copied, chunk, cancellationToken).ConfigureAwait(false);
            slice.CopyTo(result, copied);
            copied += chunk;
        }
        return result;
    }

    public async ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default)
    {
        var identity = await InspectAsync(location, cancellationToken).ConfigureAwait(false);
        if (identity.Length > options.MaxInMemoryObjectBytes || identity.Length > int.MaxValue)
            throw new InvalidDataException("S3 metadata object exceeds its in-memory admission limit; use bounded staging for data files.");
        string? objKey = options.RemoteCache is { IsEnabled: true }
            ? $"s3obj:{storageScope}|{identity.Location}|{identity.Length}|{identity.ETag}|{identity.VersionId ?? ""}"
            : null;
        if (objKey is not null && options.RemoteCache!.TryGetBytes(objKey, out var cachedBody))
        {
            if (cachedBody.Length == identity.Length)
                return new MemoryStream(cachedBody, writable: false);
            options.RemoteCache.EvictCorruptBytes(objKey);
        }
        byte[] body = new byte[(int)identity.Length];
        for (long offset = 0; offset < identity.Length;)
        {
            int length = (int)Math.Min(options.MaxRangeBytes, identity.Length - offset);
            byte[] bytes = await ReadRangeAsync(identity, offset, length, cancellationToken).ConfigureAwait(false);
            bytes.CopyTo(body, (int)offset);
            offset += length;
        }
        if (objKey is not null)
            options.RemoteCache!.SetBytes(objKey, body, persistToDisk: true);
        return new MemoryStream(body, writable: false);
    }

    public async ValueTask<IcebergS3StagedFile> StageAsync(IcebergS3ObjectIdentity identity, CancellationToken cancellationToken = default)
    {
        ValidateIdentity(identity);
        cancellationToken.ThrowIfCancellationRequested();
        EnterOperation();
        try
        {
            if (identity.Length > options.MaxStagedObjectBytes) throw new InvalidDataException("S3 object exceeds its staging admission limit.");
            ReserveScratch(identity.Length);
            string path = Path.Combine(scratch, "iceberg-s3-" + Guid.NewGuid().ToString("N") + ".parquet");
            try
            {
                EnsureScratchDirectory();
                await using (var output = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, 64 * 1024, FileOptions.Asynchronous))
                {
                    for (long offset = 0; offset < identity.Length;)
                    {
                        int length = (int)Math.Min(options.MaxRangeBytes, identity.Length - offset);
                        byte[] bytes = await ReadRangeAsync(identity, offset, length, cancellationToken).ConfigureAwait(false);
                        await output.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
                        offset += length;
                    }
                    if (output.Length != identity.Length) throw new InvalidDataException("S3 staged file length differs from its pin.");
                }
                cancellationToken.ThrowIfCancellationRequested();
                lifetime.Token.ThrowIfCancellationRequested();
                return new(path, identity, () => { File.Delete(path); ReleaseScratch(identity.Length); });
            }
            catch
            {
                File.Delete(path);
                ReleaseScratch(identity.Length);
                throw;
            }
        }
        finally { ExitOperation(); }
    }

    private async ValueTask<T> ExecuteAsync<T>(Func<HttpRequestMessage> create, Func<HttpResponseMessage, HttpErrorDiagnostics, CancellationToken, Task<T>> read, CancellationToken token)
    {
        EnterOperation();
        try
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, lifetime.Token);
            await requests.WaitAsync(linked.Token).ConfigureAwait(false);
            try
            {
                bool authRefreshed = false;
                for (int attempt = 0; ; attempt++)
                {
                    linked.Token.ThrowIfCancellationRequested();
                    using var timeout = CancellationTokenSource.CreateLinkedTokenSource(linked.Token);
                    timeout.CancelAfter(options.RequestTimeout);
                    TimeSpan? retryDelay = null;
                    try
                    {
                        if (http.DefaultRequestHeaders.Any()) throw new InvalidOperationException("S3 HttpClient default headers must remain empty.");
                        using var request = create();
                        var current = await credentials.GetCredentialsAsync(timeout.Token).ConfigureAwait(false);
                        IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow());
                        if (request.Method == HttpMethod.Head) options.RemoteCache?.RecordS3Head();
                        else if (request.Method == HttpMethod.Get)
                        {
                            Interlocked.Increment(ref getRequests);
                            options.RemoteCache?.RecordS3GetRequest();
                        }
                        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token).ConfigureAwait(false);
                        if (response.RequestMessage?.RequestUri is Uri final && final != request.RequestUri)
                            throw new InvalidDataException("Injected S3 HTTP handler followed a redirect; disable automatic redirects.");
                        if ((int)response.StatusCode is >= 300 and < 400)
                        {
                            string? redirectRegion = IcebergHttpHelper.TryReadBucketRegion(response);
                            throw new InvalidDataException(redirectRegion is not null
                                ? $"S3 redirects are forbidden (HTTP {(int)response.StatusCode}, BucketRegion={redirectRegion})."
                                : "S3 redirects are forbidden.");
                        }
                        var diag = response.IsSuccessStatusCode
                            ? default
                            : await IcebergHttpHelper.InspectErrorAsync(response, timeout.Token).ConfigureAwait(false);
                        bool headExpiredCandidate = request.Method == HttpMethod.Head &&
                            response.StatusCode == HttpStatusCode.BadRequest &&
                            diag.ErrorCode is null && diag.BucketRegion is null;
                        if (!authRefreshed && (diag.IsExpiredToken || headExpiredCandidate))
                        {
                            authRefreshed = true;
                            options.OnAuthFailure?.Invoke();
                            await credentials.InvalidateAsync(linked.Token).ConfigureAwait(false);
                            attempt--;
                            continue;
                        }
                        if (response.StatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
                            options.OnAuthFailure?.Invoke();
                        if (IsTransient(response.StatusCode))
                        {
                            if (attempt < options.MaxRetries)
                            {
                                retryDelay = IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(10), response);
                            }
                            throw new HttpRequestException($"S3 transient read failure (HTTP {(int)response.StatusCode}{diag.FormatDetails()}).", null, response.StatusCode);
                        }
                        return await read(response, diag, timeout.Token).ConfigureAwait(false);
                    }
                    catch (Exception error) when (attempt < options.MaxRetries && !linked.IsCancellationRequested &&
                        (error is IOException && error is not InvalidDataException || error is HttpRequestException httpError && (httpError.StatusCode is null || IsTransient(httpError.StatusCode.Value)) || error is OperationCanceledException))
                    {
                        var delay = retryDelay ?? IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(10));
                        await Task.Delay(delay, options.Clock, linked.Token).ConfigureAwait(false);
                    }
                }
            }
            finally { requests.Release(); }
        }
        finally { ExitOperation(); }
    }

    private bool ShouldUsePathStyle(string bucket)
    {
        if (endpoint.IsLoopback || endpoint.HostNameType is UriHostNameType.IPv4 or UriHostNameType.IPv6)
            return true;
        if (IcebergRestCatalog.IsDedicatedS3TablesBucket(bucket))
            return false;
        return options.ForcePathStyle || (endpoint.Scheme == Uri.UriSchemeHttps && bucket.Contains('.'));
    }

    private static bool ShouldIncludeVersionIdQuery(string location, string? versionId) =>
        versionId is not null &&
        !string.Equals(versionId, "null", StringComparison.Ordinal) &&
        !IcebergRestCatalog.IsDedicatedS3TablesLocation(location);

    private (string Bucket, string Key) ParseAndAuthorizeLocation(string location)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        var (bucket, key) = IcebergHttpHelper.ParseS3Location(location, allowEmptyKey: false);
        if (!grants.Any(grant => grant.Bucket == bucket && key.StartsWith(grant.KeyPrefix, StringComparison.Ordinal)))
            throw new UnauthorizedAccessException("S3 location is outside the explicit bucket and prefix grants.");
        return (bucket, key);
    }

    private Uri BuildBucketUri(string bucket, string relativePathAndQuery)
    {
        if (ShouldUsePathStyle(bucket))
        {
            string path = "/" + bucket + relativePathAndQuery;
            var target = new Uri(endpoint, path);
            if (target.Scheme != endpoint.Scheme || target.Authority != endpoint.Authority)
                throw new UnauthorizedAccessException("S3 request escaped its authorized endpoint.");
            return target;
        }
        var hostBuilder = new UriBuilder(endpoint) { Host = bucket + "." + endpoint.IdnHost, Path = "/", Query = "", Fragment = "" };
        var vhostOrigin = hostBuilder.Uri;
        var vhostTarget = new Uri(vhostOrigin, relativePathAndQuery);
        if (vhostTarget.Scheme != endpoint.Scheme ||
            !string.Equals(vhostTarget.IdnHost, bucket + "." + endpoint.IdnHost, StringComparison.OrdinalIgnoreCase) ||
            vhostTarget.Port != endpoint.Port)
            throw new UnauthorizedAccessException("S3 request escaped its authorized virtual-hosted endpoint.");
        return vhostTarget;
    }

    private Uri Target(string location, string? version = null)
    {
        var (bucket, key) = ParseAndAuthorizeLocation(location);
        string escapedPath = "/" + string.Join('/', key.Split('/').Select(Uri.EscapeDataString));
        if (version is not null) { ValidateVersion(version); escapedPath += "?versionId=" + Uri.EscapeDataString(version); }
        return BuildBucketUri(bucket, escapedPath);
    }

    private void ValidateIdentity(IcebergS3ObjectIdentity identity)
    {
        ArgumentNullException.ThrowIfNull(identity);
        _ = Target(identity.Location, identity.VersionId);
        if (identity.Length < 0 || !EntityTagHeaderValue.TryParse(identity.ETag, out var tag) || tag.IsWeak || tag.Tag == "*")
            throw new ArgumentException("A pinned S3 object requires a nonnegative length and a strong ETag.");
    }
    private void ReserveScratch(long length)
    {
        if (Interlocked.Increment(ref stagedFiles) > options.MaxStagedFiles)
        {
            Interlocked.Decrement(ref stagedFiles);
            throw new InvalidDataException("S3 staging exceeded its file count quota.");
        }
        try
        {
            while (true)
            {
                long current = Interlocked.Read(ref scratchBytes);
                if (length > options.MaxScratchBytes - current) throw new InvalidDataException("S3 staging exceeded the total scratch quota.");
                if (Interlocked.CompareExchange(ref scratchBytes, current + length, current) == current) return;
            }
        }
        catch { Interlocked.Decrement(ref stagedFiles); throw; }
    }
    private void ReleaseScratch(long length) { Interlocked.Add(ref scratchBytes, -length); Interlocked.Decrement(ref stagedFiles); }
    private void EnsureScratchDirectory()
    {
        IcebergLocalFileIO.RejectLinks(scratch);
        if (OperatingSystem.IsWindows()) Directory.CreateDirectory(scratch);
        else Directory.CreateDirectory(scratch, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        IcebergLocalFileIO.RejectLinks(scratch);
    }
    private static void ValidateBucket(string bucket)
    {
        if (!IcebergHttpHelper.IsValidBucketName(bucket))
            throw new ArgumentException("S3 buckets must use canonical DNS-compatible names.");
    }
    private static void ValidateKey(string key, bool allowEmpty) => IcebergHttpHelper.ValidateS3Key(key, allowEmpty);
    private static void ValidateVersion(string version)
    {
        if (version.Length == 0 || version.Length > 1024 || version.Any(char.IsControl)) throw new InvalidDataException("Invalid S3 version ID.");
    }
    private static string StrongETag(HttpResponseMessage response)
    {
        var tag = response.Headers.ETag;
        if (tag is null || tag.IsWeak || tag.Tag == "*") throw new InvalidDataException("S3 response has no strong ETag.");
        return tag.ToString();
    }
    private static string? Header(HttpResponseMessage response, string name)
    {
        if (!response.Headers.TryGetValues(name, out var values)) return null;
        string[] all = values.ToArray();
        if (all.Length != 1) throw new InvalidDataException("S3 response contains duplicate identity headers.");
        return all[0];
    }
    private static bool IsTransient(HttpStatusCode status) => (int)status is 408 or 429 or 500 or 502 or 503 or 504;
    private static void RequireStatus(HttpResponseMessage response, HttpStatusCode expected, HttpErrorDiagnostics diag = default)
    {
        if (response.StatusCode == HttpStatusCode.NotFound) throw new KeyNotFoundException("S3 object or pinned version does not exist.");
        if ((int)response.StatusCode is 401 or 403)
            throw new UnauthorizedAccessException(diag.ErrorCode is not null
                ? $"S3 denied this object read (Code={diag.ErrorCode})."
                : "S3 denied this object read.");
        if (response.StatusCode == HttpStatusCode.PreconditionFailed) throw new InvalidDataException("S3 object changed after it was pinned.");
        if (response.StatusCode != expected)
        {
            string method = response.RequestMessage?.Method.Method ?? "HTTP";
            throw new InvalidDataException($"S3 {method} response has an unexpected status (HTTP {(int)response.StatusCode}{diag.FormatDetails()}) for the requested read.");
        }
    }
    private void EnterOperation()
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        while (true)
        {
            int count = Volatile.Read(ref refCount);
            if (count == 0) throw new ObjectDisposedException(nameof(IcebergS3FileIO));
            if (Interlocked.CompareExchange(ref refCount, count + 1, count) == count) break;
        }
        if (IsDisposed)
        {
            ExitOperation();
            throw new ObjectDisposedException(nameof(IcebergS3FileIO));
        }
    }

    internal void AttachDisposable(IDisposable resource) => ownedResource = resource;

    private void ExitOperation()
    {
        if (Interlocked.Decrement(ref refCount) == 0)
        {
            ownedResource?.Dispose();
            lifetime.Dispose();
            requests.Dispose();
            if (ownsHttp) http.Dispose();
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0) return;
        try { lifetime.Cancel(); }
        catch (ObjectDisposedException) { }
        ExitOperation();
    }
}
