using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

/// <summary>
/// AWS S3 Tables Control Plane API client (SigV4 's3tables') for table buckets, namespaces,
/// table metadata location CAS updates (versionToken), and maintenance job status inspection.
/// </summary>
public sealed class IcebergS3TablesControlPlane : IDisposable
{
    private readonly HttpClient http;
    private readonly IIcebergS3CredentialProvider credentials;
    private readonly IcebergS3TablesOptions options;
    private readonly bool ownsHttp;
    private bool disposed;

    public S3TableBucketArn TableBucket { get; }
    public Uri Endpoint { get; }
    public string Region => options.Region;

    private IcebergS3TablesControlPlane(HttpClient http, IIcebergS3CredentialProvider credentials,
        IcebergS3TablesOptions options, bool ownsHttp)
    {
        ArgumentNullException.ThrowIfNull(http);
        ArgumentNullException.ThrowIfNull(credentials);
        ArgumentNullException.ThrowIfNull(options);
        if (http.DefaultRequestHeaders.Authorization is not null ||
            http.DefaultRequestHeaders.Any(h => h.Key.Equals("Cookie", StringComparison.OrdinalIgnoreCase) ||
                h.Key.StartsWith("x-amz-", StringComparison.OrdinalIgnoreCase)))
            throw new ArgumentException("Use the scoped AWS credential provider without default signing headers.", nameof(http));
        TableBucket = options.ValidateAndParseArn();
        Endpoint = options.ResolveEndpoint(options.ControlPlaneEndpoint, "/", TableBucket);
        this.http = http;
        this.credentials = credentials;
        this.options = options;
        this.ownsHttp = ownsHttp;
    }

    public static IcebergS3TablesControlPlane Create(IIcebergS3CredentialProvider credentials, IcebergS3TablesOptions options)
    {
        var http = IcebergHttpHelper.CreatePooledClient();
        try { return new(http, credentials, options, true); }
        catch { http.Dispose(); throw; }
    }

    public static IcebergS3TablesControlPlane Connect(HttpClient http, IIcebergS3CredentialProvider credentials, IcebergS3TablesOptions options) =>
        new(http, credentials, options, false);

    public async IAsyncEnumerable<S3TableBucketSummary> ListTableBucketsAsync(string? prefix = null, int? maxBuckets = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (maxBuckets is < 1 or > 1000) throw new ArgumentOutOfRangeException(nameof(maxBuckets));
        string? token = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (int page = 0; ; page++)
        {
            if (page >= options.MaxPages) throw new InvalidDataException("S3 Tables bucket pagination exceeded its limit.");
            var query = new List<KeyValuePair<string, string>>();
            if (!string.IsNullOrEmpty(prefix)) query.Add(new("prefix", prefix));
            if (maxBuckets.HasValue) query.Add(new("maxBuckets", maxBuckets.Value.ToString(CultureInfo.InvariantCulture)));
            if (token is not null) query.Add(new("continuationToken", token));
            using var json = await SendJsonAsync(HttpMethod.Get, "buckets", query, null, retryable: true, cancellationToken).ConfigureAwait(false);
            if (json.RootElement.TryGetProperty("tableBuckets", out var arr) && arr.ValueKind == JsonValueKind.Array)
                foreach (var item in arr.EnumerateArray())
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    yield return ParseBucket(item);
                }
            token = OptionalString(json.RootElement, "continuationToken");
            if (token is null) break;
            if (!seen.Add(token)) throw new InvalidDataException("S3 Tables bucket pagination repeated a token.");
        }
    }

    public async ValueTask<S3TableBucketSummary> GetTableBucketAsync(string? tableBucketArn = null, CancellationToken cancellationToken = default)
    {
        string arn = ResolvePinnedBucketArn(tableBucketArn);
        using var json = await SendJsonAsync(HttpMethod.Get, $"buckets/{Uri.EscapeDataString(arn)}", [], null, retryable: true, cancellationToken).ConfigureAwait(false);
        return ParseBucket(json.RootElement);
    }

    public async ValueTask<string> CreateTableBucketAsync(string name, CancellationToken cancellationToken = default)
    {
        ValidateBucketName(name);
        var body = JsonSerializer.SerializeToUtf8Bytes(new { name });
        using var json = await SendJsonAsync(HttpMethod.Put, "buckets", [], body, retryable: false, cancellationToken).ConfigureAwait(false);
        return RequiredString(json.RootElement, "arn");
    }

    public async Task DeleteTableBucketAsync(string? tableBucketArn = null, CancellationToken cancellationToken = default)
    {
        string arn = ResolvePinnedBucketArn(tableBucketArn);
        await SendEmptyAsync(HttpMethod.Delete, $"buckets/{Uri.EscapeDataString(arn)}", [], null, cancellationToken).ConfigureAwait(false);
    }

    private string ResolvePinnedBucketArn(string? tableBucketArn)
    {
        if (tableBucketArn is null) return TableBucket.Arn;
        var parsed = S3TableBucketArn.Parse(tableBucketArn);
        if (!string.Equals(parsed.Arn, TableBucket.Arn, StringComparison.Ordinal))
            throw new UnauthorizedAccessException("Table bucket ARN does not match the authorized S3 Tables bucket.");
        return TableBucket.Arn;
    }

    public async IAsyncEnumerable<S3TablesNamespaceSummary> ListNamespacesAsync(string? prefix = null, int? maxNamespaces = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (maxNamespaces is < 1 or > 1000) throw new ArgumentOutOfRangeException(nameof(maxNamespaces));
        string? token = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        string bucketPath = $"namespaces/{Uri.EscapeDataString(TableBucket.Arn)}";
        for (int page = 0; ; page++)
        {
            if (page >= options.MaxPages) throw new InvalidDataException("S3 Tables namespace pagination exceeded its limit.");
            var query = new List<KeyValuePair<string, string>>();
            if (!string.IsNullOrEmpty(prefix)) query.Add(new("prefix", prefix));
            if (maxNamespaces.HasValue) query.Add(new("maxNamespaces", maxNamespaces.Value.ToString(CultureInfo.InvariantCulture)));
            if (token is not null) query.Add(new("continuationToken", token));
            using var json = await SendJsonAsync(HttpMethod.Get, bucketPath, query, null, retryable: true, cancellationToken).ConfigureAwait(false);
            if (json.RootElement.TryGetProperty("namespaces", out var arr) && arr.ValueKind == JsonValueKind.Array)
                foreach (var item in arr.EnumerateArray())
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    yield return new(ReadNamespaceArray(item), OptionalString(item, "ownerAccountId"), OptionalTimestamp(item, "createdAt"));
                }
            token = OptionalString(json.RootElement, "continuationToken");
            if (token is null) break;
            if (!seen.Add(token)) throw new InvalidDataException("S3 Tables namespace pagination repeated a token.");
        }
    }

    public async ValueTask<IReadOnlyList<string>> CreateNamespaceAsync(IReadOnlyList<string> ns, CancellationToken cancellationToken = default)
    {
        ValidateNamespace(ns);
        var body = JsonSerializer.SerializeToUtf8Bytes(new { @namespace = ns });
        using var json = await SendJsonAsync(HttpMethod.Put, $"namespaces/{Uri.EscapeDataString(TableBucket.Arn)}", [], body, retryable: false, cancellationToken).ConfigureAwait(false);
        return ReadNamespaceArray(json.RootElement);
    }

    public async Task DeleteNamespaceAsync(string ns, CancellationToken cancellationToken = default)
    {
        ValidateName(ns, nameof(ns));
        await SendEmptyAsync(HttpMethod.Delete, $"namespaces/{Uri.EscapeDataString(TableBucket.Arn)}/{Uri.EscapeDataString(ns)}", [], null, cancellationToken).ConfigureAwait(false);
    }

    public async IAsyncEnumerable<S3TablesTableSummary> ListTablesAsync(string? ns = null, string? prefix = null, int? maxTables = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (maxTables is < 1 or > 1000) throw new ArgumentOutOfRangeException(nameof(maxTables));
        string? token = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        string path = $"tables/{Uri.EscapeDataString(TableBucket.Arn)}";
        for (int page = 0; ; page++)
        {
            if (page >= options.MaxPages) throw new InvalidDataException("S3 Tables table pagination exceeded its limit.");
            var query = new List<KeyValuePair<string, string>>();
            if (!string.IsNullOrEmpty(ns)) { ValidateName(ns, nameof(ns)); query.Add(new("namespace", ns)); }
            if (!string.IsNullOrEmpty(prefix)) query.Add(new("prefix", prefix));
            if (maxTables.HasValue) query.Add(new("maxTables", maxTables.Value.ToString(CultureInfo.InvariantCulture)));
            if (token is not null) query.Add(new("continuationToken", token));
            using var json = await SendJsonAsync(HttpMethod.Get, path, query, null, retryable: true, cancellationToken).ConfigureAwait(false);
            if (json.RootElement.TryGetProperty("tables", out var arr) && arr.ValueKind == JsonValueKind.Array)
                foreach (var item in arr.EnumerateArray())
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    yield return new(
                        ReadNamespaceArray(item),
                        RequiredString(item, "name"),
                        RequiredString(item, "tableARN"),
                        OptionalString(item, "type"),
                        OptionalTimestamp(item, "createdAt"),
                        OptionalTimestamp(item, "modifiedAt"));
                }
            token = OptionalString(json.RootElement, "continuationToken");
            if (token is null) break;
            if (!seen.Add(token)) throw new InvalidDataException("S3 Tables table pagination repeated a token.");
        }
    }

    public async ValueTask<S3TablesTableMetadataLocation> GetTableMetadataLocationAsync(string ns, string tableName,
        CancellationToken cancellationToken = default)
    {
        ValidateName(ns, nameof(ns));
        ValidateName(tableName, nameof(tableName));
        string path = $"tables/{Uri.EscapeDataString(TableBucket.Arn)}/{Uri.EscapeDataString(ns)}/{Uri.EscapeDataString(tableName)}/metadata-location";
        using var json = await SendJsonAsync(HttpMethod.Get, path, [], null, retryable: true, cancellationToken).ConfigureAwait(false);
        return new(
            RequiredString(json.RootElement, "versionToken"),
            OptionalString(json.RootElement, "metadataLocation"),
            OptionalString(json.RootElement, "warehouseLocation"));
    }

    public async ValueTask<S3TablesTableMetadataLocation> UpdateTableMetadataLocationAsync(string ns, string tableName,
        string versionToken, string metadataLocation, CancellationToken cancellationToken = default)
    {
        ValidateName(ns, nameof(ns));
        ValidateName(tableName, nameof(tableName));
        ArgumentException.ThrowIfNullOrWhiteSpace(versionToken);
        ArgumentException.ThrowIfNullOrWhiteSpace(metadataLocation);
        string path = $"tables/{Uri.EscapeDataString(TableBucket.Arn)}/{Uri.EscapeDataString(ns)}/{Uri.EscapeDataString(tableName)}/metadata-location";
        var body = JsonSerializer.SerializeToUtf8Bytes(new { versionToken, metadataLocation });
        using var json = await SendJsonAsync(HttpMethod.Put, path, [], body, retryable: false, cancellationToken).ConfigureAwait(false);
        return new(
            RequiredString(json.RootElement, "versionToken"),
            RequiredString(json.RootElement, "metadataLocation"),
            OptionalString(json.RootElement, "warehouseLocation"));
    }

    public async Task DeleteTableAsync(string ns, string tableName, string? versionToken = null, CancellationToken cancellationToken = default)
    {
        ValidateName(ns, nameof(ns));
        ValidateName(tableName, nameof(tableName));
        string path = $"tables/{Uri.EscapeDataString(TableBucket.Arn)}/{Uri.EscapeDataString(ns)}/{Uri.EscapeDataString(tableName)}";
        var query = versionToken is null ? Array.Empty<KeyValuePair<string, string>>() : [new KeyValuePair<string, string>("versionToken", versionToken)];
        await SendEmptyAsync(HttpMethod.Delete, path, query, null, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<IReadOnlyList<S3TablesMaintenanceJobStatus>> GetTableMaintenanceJobStatusAsync(string ns, string tableName,
        CancellationToken cancellationToken = default)
    {
        ValidateName(ns, nameof(ns));
        ValidateName(tableName, nameof(tableName));
        string path = $"tables/{Uri.EscapeDataString(TableBucket.Arn)}/{Uri.EscapeDataString(ns)}/{Uri.EscapeDataString(tableName)}/maintenance-job-status";
        using var json = await SendJsonAsync(HttpMethod.Get, path, [], null, retryable: true, cancellationToken).ConfigureAwait(false);
        var result = new List<S3TablesMaintenanceJobStatus>();
        if (json.RootElement.TryGetProperty("status", out var map) && map.ValueKind == JsonValueKind.Object)
        {
            foreach (var prop in map.EnumerateObject())
            {
                if (prop.Value.ValueKind != JsonValueKind.Object) continue;
                result.Add(new(prop.Name, RequiredString(prop.Value, "status"),
                    OptionalTimestamp(prop.Value, "lastRunTimestamp"), OptionalString(prop.Value, "failureMessage")));
            }
        }
        return result;
    }

    public async ValueTask<S3TablesTableDetails> GetTableAsync(string ns, string tableName, CancellationToken cancellationToken = default)
    {
        ValidateName(ns, nameof(ns));
        ValidateName(tableName, nameof(tableName));
        var query = new List<KeyValuePair<string, string>>
        {
            new("tableBucketARN", TableBucket.Arn),
            new("namespace", ns),
            new("name", tableName)
        };
        using var json = await SendJsonAsync(HttpMethod.Get, "get-table", query, null, retryable: true, cancellationToken).ConfigureAwait(false);
        var root = json.RootElement;
        return new(
            RequiredString(root, "name"),
            ReadNamespaceArray(root),
            RequiredString(root, "tableARN"),
            OptionalString(root, "versionToken"),
            OptionalString(root, "metadataLocation"),
            OptionalString(root, "warehouseLocation"),
            OptionalString(root, "format"),
            OptionalTimestamp(root, "createdAt"),
            OptionalTimestamp(root, "modifiedAt"));
    }

    public async Task RenameTableAsync(string ns, string tableName, string? newNamespaceName = null, string? newName = null,
        string? versionToken = null, CancellationToken cancellationToken = default)
    {
        ValidateName(ns, nameof(ns));
        ValidateName(tableName, nameof(tableName));
        if (string.IsNullOrEmpty(newNamespaceName) && string.IsNullOrEmpty(newName))
            throw new ArgumentException("RenameTable requires newNamespaceName and/or newName.");
        var payload = new JsonObject();
        if (!string.IsNullOrEmpty(newNamespaceName)) { ValidateName(newNamespaceName, nameof(newNamespaceName)); payload["newNamespaceName"] = newNamespaceName; }
        if (!string.IsNullOrEmpty(newName)) { ValidateName(newName, nameof(newName)); payload["newName"] = newName; }
        if (!string.IsNullOrEmpty(versionToken)) payload["versionToken"] = versionToken;
        string path = $"tables/{Uri.EscapeDataString(TableBucket.Arn)}/{Uri.EscapeDataString(ns)}/{Uri.EscapeDataString(tableName)}/rename";
        await SendEmptyAsync(HttpMethod.Put, path, [], JsonSerializer.SerializeToUtf8Bytes(payload), cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<S3TablesMaintenanceConfiguration> GetTableMaintenanceConfigurationAsync(string ns, string tableName,
        CancellationToken cancellationToken = default)
    {
        ValidateName(ns, nameof(ns));
        ValidateName(tableName, nameof(tableName));
        string path = $"tables/{Uri.EscapeDataString(TableBucket.Arn)}/{Uri.EscapeDataString(ns)}/{Uri.EscapeDataString(tableName)}/maintenance";
        using var json = await SendJsonAsync(HttpMethod.Get, path, [], null, retryable: true, cancellationToken).ConfigureAwait(false);
        var root = json.RootElement;
        string arn = OptionalString(root, "tableARN") ?? TableBucket.Arn;
        string cfg = root.TryGetProperty("configuration", out var cfgEl) ? cfgEl.GetRawText() : "{}";
        return new(arn, cfg);
    }

    public async Task PutTableMaintenanceConfigurationAsync(string ns, string tableName, string maintenanceType,
        JsonObject value, CancellationToken cancellationToken = default)
    {
        ValidateName(ns, nameof(ns));
        ValidateName(tableName, nameof(tableName));
        ArgumentException.ThrowIfNullOrWhiteSpace(maintenanceType);
        ArgumentNullException.ThrowIfNull(value);
        if (maintenanceType is not ("icebergCompaction" or "icebergSnapshotManagement"))
            throw new ArgumentException("Unsupported S3 Tables table maintenance type.", nameof(maintenanceType));
        string path = $"tables/{Uri.EscapeDataString(TableBucket.Arn)}/{Uri.EscapeDataString(ns)}/{Uri.EscapeDataString(tableName)}/maintenance/{Uri.EscapeDataString(maintenanceType)}";
        var body = JsonSerializer.SerializeToUtf8Bytes(new JsonObject { ["value"] = value.DeepClone() });
        await SendEmptyAsync(HttpMethod.Put, path, [], body, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<S3TablesMaintenanceConfiguration> GetTableBucketMaintenanceConfigurationAsync(
        string? tableBucketArn = null, CancellationToken cancellationToken = default)
    {
        string arn = ResolvePinnedBucketArn(tableBucketArn);
        string path = $"buckets/{Uri.EscapeDataString(arn)}/maintenance";
        using var json = await SendJsonAsync(HttpMethod.Get, path, [], null, retryable: true, cancellationToken).ConfigureAwait(false);
        var root = json.RootElement;
        string cfg = root.TryGetProperty("configuration", out var cfgEl) ? cfgEl.GetRawText() : "{}";
        return new(OptionalString(root, "tableBucketARN") ?? arn, cfg);
    }

    public async Task PutTableBucketMaintenanceConfigurationAsync(string maintenanceType, JsonObject value,
        string? tableBucketArn = null, CancellationToken cancellationToken = default)
    {
        string arn = ResolvePinnedBucketArn(tableBucketArn);
        ArgumentException.ThrowIfNullOrWhiteSpace(maintenanceType);
        ArgumentNullException.ThrowIfNull(value);
        if (maintenanceType != "icebergUnreferencedFileRemoval")
            throw new ArgumentException("Unsupported S3 Tables bucket maintenance type.", nameof(maintenanceType));
        string path = $"buckets/{Uri.EscapeDataString(arn)}/maintenance/{Uri.EscapeDataString(maintenanceType)}";
        var body = JsonSerializer.SerializeToUtf8Bytes(new JsonObject { ["value"] = value.DeepClone() });
        await SendEmptyAsync(HttpMethod.Put, path, [], body, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<S3TablesBucketEncryption> GetTableBucketEncryptionAsync(
        string? tableBucketArn = null, CancellationToken cancellationToken = default)
    {
        string arn = ResolvePinnedBucketArn(tableBucketArn);
        string path = $"buckets/{Uri.EscapeDataString(arn)}/encryption";
        using var json = await SendJsonAsync(HttpMethod.Get, path, [], null, retryable: true, cancellationToken).ConfigureAwait(false);
        var cfg = json.RootElement.TryGetProperty("encryptionConfiguration", out var enc) && enc.ValueKind == JsonValueKind.Object
            ? enc : json.RootElement;
        return new(RequiredString(cfg, "sseAlgorithm"), OptionalString(cfg, "kmsKeyArn"));
    }

    public async Task PutTableBucketEncryptionAsync(string sseAlgorithm, string? kmsKeyArn = null,
        string? tableBucketArn = null, CancellationToken cancellationToken = default)
    {
        string arn = ResolvePinnedBucketArn(tableBucketArn);
        if (sseAlgorithm is not ("AES256" or "aws:kms"))
            throw new ArgumentException("S3 Tables encryption sseAlgorithm must be AES256 or aws:kms.", nameof(sseAlgorithm));
        if (sseAlgorithm == "aws:kms" && string.IsNullOrWhiteSpace(kmsKeyArn))
            throw new ArgumentException("kmsKeyArn is required when sseAlgorithm is aws:kms.", nameof(kmsKeyArn));
        if (sseAlgorithm == "AES256" && !string.IsNullOrWhiteSpace(kmsKeyArn))
            throw new ArgumentException("kmsKeyArn cannot be specified with AES256.", nameof(kmsKeyArn));
        var encCfg = new JsonObject { ["sseAlgorithm"] = sseAlgorithm };
        if (!string.IsNullOrWhiteSpace(kmsKeyArn)) encCfg["kmsKeyArn"] = kmsKeyArn.Trim();
        string path = $"buckets/{Uri.EscapeDataString(arn)}/encryption";
        var body = JsonSerializer.SerializeToUtf8Bytes(new JsonObject { ["encryptionConfiguration"] = encCfg });
        await SendEmptyAsync(HttpMethod.Put, path, [], body, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<JsonDocument> SendJsonAsync(HttpMethod method, string path,
        IReadOnlyList<KeyValuePair<string, string>> query, byte[]? body, bool retryable, CancellationToken token)
    {
        var doc = await SendCoreAsync(method, path, query, body, expectJson: true, retryable, token).ConfigureAwait(false);
        return doc!;
    }

    private async Task SendEmptyAsync(HttpMethod method, string path,
        IReadOnlyList<KeyValuePair<string, string>> query, byte[]? body, CancellationToken token) =>
        _ = await SendCoreAsync(method, path, query, body, expectJson: false, retryable: false, token).ConfigureAwait(false);

    private async ValueTask<JsonDocument?> SendCoreAsync(HttpMethod method, string path,
        IReadOnlyList<KeyValuePair<string, string>> query, byte[]? body, bool expectJson, bool retryable, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        token.ThrowIfCancellationRequested();
        string suffix = query.Count == 0 ? "" : "?" + string.Join('&', query.Select(p => Uri.EscapeDataString(p.Key) + "=" + Uri.EscapeDataString(p.Value)));
        var target = new Uri(Endpoint, path + suffix);
        if (target.Scheme != Endpoint.Scheme || target.Authority != Endpoint.Authority)
            throw new UnauthorizedAccessException("S3 Tables request escaped its authorized origin.");
        string? payloadHash = body is null ? null : Convert.ToHexStringLower(SHA256.HashData(body));
        int maxAttempts = retryable ? options.MaxRetries + 1 : 1;
        bool authRefreshed = false;
        for (int attempt = 0; ; attempt++)
        {
            token.ThrowIfCancellationRequested();
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
            deadline.CancelAfter(options.RequestTimeout);
            var ct = deadline.Token;
            TimeSpan? retryDelay = null;
            try
            {
                using var request = new HttpRequestMessage(method, target);
                if (body is not null)
                {
                    request.Content = new ByteArrayContent(body);
                    request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
                }
                var creds = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
                IcebergS3Signer.Sign(request, Region, creds, options.Clock.GetUtcNow(), service: "s3tables", payloadSha256: payloadHash);
                using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
                if (response.RequestMessage?.RequestUri != target || (int)response.StatusCode is >= 300 and < 400)
                    throw new UnauthorizedAccessException("S3 Tables redirects are forbidden.");
                int code = (int)response.StatusCode;
                if (!authRefreshed && await IcebergHttpHelper.IsExpiredTokenResponseAsync(response, ct).ConfigureAwait(false))
                {
                    authRefreshed = true;
                    await credentials.InvalidateAsync(token).ConfigureAwait(false);
                    attempt--;
                    continue;
                }
                if (retryable && attempt + 1 < maxAttempts && code is 408 or 429 or 500 or 502 or 503 or 504)
                {
                    retryDelay = IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(10), response);
                    throw new HttpRequestException("S3 Tables transient error.", null, response.StatusCode);
                }
                if (code == 409) throw new IcebergConflictException("S3 Tables optimistic lock or resource conflict.");
                if (code == 404) throw new KeyNotFoundException("Requested S3 Tables resource does not exist.");
                if (code is 401 or 403) throw new UnauthorizedAccessException("S3 Tables denied this request.");
                if (!expectJson)
                {
                    if (response.StatusCode is HttpStatusCode.OK or HttpStatusCode.NoContent) return null;
                    throw new HttpRequestException($"S3 Tables request failed with HTTP {code}.", null, response.StatusCode);
                }
                if (response.StatusCode != HttpStatusCode.OK)
                    throw new HttpRequestException($"S3 Tables request failed with HTTP {code}.", null, response.StatusCode);
                if (response.Content.Headers.ContentLength is { } len && len > options.MaxResponseBytes)
                    throw new InvalidDataException("S3 Tables response exceeds its byte limit.");
                await using var stream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
                using var ms = new MemoryStream();
                byte[] buf = new byte[8192];
                while (true)
                {
                    int read = await stream.ReadAsync(buf, ct).ConfigureAwait(false);
                    if (read == 0) break;
                    if (read > options.MaxResponseBytes - ms.Length) throw new InvalidDataException("S3 Tables response exceeds its byte limit.");
                    ms.Write(buf, 0, read);
                }
                JsonDocument doc;
                try { doc = JsonDocument.Parse(ms.GetBuffer().AsMemory(0, (int)ms.Length), new() { MaxDepth = 32 }); }
                catch (JsonException e) { throw new InvalidDataException("Invalid S3 Tables JSON response.", e); }
                try { MetadataJson.ValidateTree(doc.RootElement); return doc; }
                catch { doc.Dispose(); throw; }
            }
            catch (Exception ex) when (retryable && attempt + 1 < maxAttempts && !token.IsCancellationRequested &&
                (ex is IOException && ex is not InvalidDataException ||
                 ex is HttpRequestException httpEx && (httpEx.StatusCode is null || (int)httpEx.StatusCode.Value is 408 or 429 or 500 or 502 or 503 or 504) ||
                 ex is OperationCanceledException))
            {
                var delay = retryDelay ?? IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(10));
                await Task.Delay(delay, options.Clock, token).ConfigureAwait(false);
            }
        }
    }

    private static S3TableBucketSummary ParseBucket(JsonElement el) => new(
        RequiredString(el, "arn"), RequiredString(el, "name"),
        OptionalString(el, "ownerAccountId") ?? "", OptionalTimestamp(el, "createdAt"));

    private static IReadOnlyList<string> ReadNamespaceArray(JsonElement el)
    {
        if (!el.TryGetProperty("namespace", out var arr) || arr.ValueKind != JsonValueKind.Array)
            throw new InvalidDataException("S3 Tables response is missing namespace array.");
        var items = new List<string>();
        foreach (var part in arr.EnumerateArray())
        {
            if (part.ValueKind != JsonValueKind.String || string.IsNullOrEmpty(part.GetString()))
                throw new InvalidDataException("Invalid namespace segment in S3 Tables response.");
            items.Add(part.GetString()!);
        }
        return items;
    }

    private static string RequiredString(JsonElement el, string name) =>
        el.TryGetProperty(name, out var prop) && prop.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(prop.GetString())
            ? prop.GetString()! : throw new InvalidDataException($"S3 Tables response is missing '{name}'.");

    private static string? OptionalString(JsonElement el, string name) =>
        el.TryGetProperty(name, out var prop) && prop.ValueKind == JsonValueKind.String && !string.IsNullOrEmpty(prop.GetString())
            ? prop.GetString() : null;

    private static DateTimeOffset? OptionalTimestamp(JsonElement el, string name)
    {
        if (!el.TryGetProperty(name, out var prop)) return null;
        if (prop.ValueKind == JsonValueKind.String && DateTimeOffset.TryParse(prop.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var parsed))
            return parsed;
        if (prop.ValueKind == JsonValueKind.Number && prop.TryGetDouble(out double secs))
            return DateTimeOffset.FromUnixTimeMilliseconds((long)(secs * 1000.0));
        return null;
    }

    private static void ValidateBucketName(string name)
    {
        if (string.IsNullOrEmpty(name) || name.Length is < 3 or > 63 ||
            !char.IsAsciiLetterLower(name[0]) && !char.IsAsciiDigit(name[0]) ||
            !char.IsAsciiLetterLower(name[^1]) && !char.IsAsciiDigit(name[^1]) ||
            name.Any(c => !(c is >= 'a' and <= 'z' or >= '0' and <= '9' or '-')))
            throw new ArgumentException("Invalid S3 table bucket name.", nameof(name));
    }

    private static void ValidateNamespace(IReadOnlyList<string> ns)
    {
        ArgumentNullException.ThrowIfNull(ns);
        if (ns.Count != 1) throw new ArgumentException("S3 Tables requires a single-level namespace.", nameof(ns));
        ValidateName(ns[0], nameof(ns));
    }

    private static void ValidateName(string name, string paramName)
    {
        if (string.IsNullOrEmpty(name) || name.Length > 255 ||
            !(name[0] is >= 'a' and <= 'z' or >= '0' and <= '9') ||
            !(name[^1] is >= 'a' and <= 'z' or >= '0' and <= '9') ||
            name.Any(c => !(c is >= 'a' and <= 'z' or >= '0' and <= '9' or '_')))
            throw new ArgumentException("S3 Tables namespace and table names must match [a-z0-9]([a-z0-9_]{0,253}[a-z0-9])?.", paramName);
    }

    public void Dispose()
    {
        if (disposed) return;
        disposed = true;
        if (ownsHttp) http.Dispose();
    }
}
