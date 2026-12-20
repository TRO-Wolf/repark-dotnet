using System.Collections.Frozen;
using System.Net;
using System.Net.Http.Headers;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using static QEngine.Iceberg.MetadataJson;

namespace QEngine.Iceberg;

/// <summary>
/// Bounded REST catalog. Requests and credentials stay on the configured catalog origin.
/// Callers supply independently authorized FileIO or explicitly opt into table-scoped vended S3 credentials.
/// </summary>
public sealed partial class IcebergRestCatalog : IDisposable
{
    private const string NamespacesEndpoint = "GET /v1/{prefix}/namespaces";
    private const string CreateNamespaceEndpoint = "POST /v1/{prefix}/namespaces";
    private const string LoadNamespaceEndpoint = "GET /v1/{prefix}/namespaces/{namespace}";
    private const string NamespaceExistsEndpoint = "HEAD /v1/{prefix}/namespaces/{namespace}";
    private const string DropNamespaceEndpoint = "DELETE /v1/{prefix}/namespaces/{namespace}";
    private const string UpdateNamespaceEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/properties";
    private const string TablesEndpoint = "GET /v1/{prefix}/namespaces/{namespace}/tables";
    private const string CreateTableEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/tables";
    private const string LoadEndpoint = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}";
    private const string TableExistsEndpoint = "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}";
    private const string DropTableEndpoint = "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}";
    private const string RenameTableEndpoint = "POST /v1/{prefix}/tables/rename";
    private const string RegisterTableEndpoint = "POST /v1/{prefix}/namespaces/{namespace}/register";
    private const string CommitTransactionEndpoint = "POST /v1/{prefix}/transactions/commit";

    private static readonly string[] BaselineReadEndpoints =
    [
        NamespacesEndpoint, LoadNamespaceEndpoint, NamespaceExistsEndpoint,
        TablesEndpoint, LoadEndpoint, TableExistsEndpoint
    ];

    private static readonly string[] ImplicitWriteEndpoints =
    [
        CreateNamespaceEndpoint, DropNamespaceEndpoint, UpdateNamespaceEndpoint,
        CreateTableEndpoint, CommitEndpoint, DropTableEndpoint,
        RenameTableEndpoint, RegisterTableEndpoint, CommitTransactionEndpoint
    ];

    private readonly HttpClient http;
    private readonly IIcebergFileIO? files;
    private readonly IcebergRestCatalogOptions options;
    private readonly bool ownsHttp;
    private string prefix = "";
    private int disposed;
    private int refCount = 1;
    private bool IsDisposed => Volatile.Read(ref disposed) != 0;
    public Uri Endpoint { get; }
    public IReadOnlyDictionary<string, string> Properties { get; private set; } = FrozenDictionary<string, string>.Empty;
    public IReadOnlySet<string> Endpoints { get; private set; } = FrozenSet<string>.Empty;

    private IcebergRestCatalog(HttpClient http, Uri endpoint, IIcebergFileIO? files, IcebergRestCatalogOptions options, bool ownsHttp)
    {
        ArgumentNullException.ThrowIfNull(http);
        ArgumentNullException.ThrowIfNull(endpoint);
        if (files is null && !options.RequestVendedCredentials) ArgumentNullException.ThrowIfNull(files);
        if (!endpoint.IsAbsoluteUri || endpoint.UserInfo.Length != 0 || endpoint.Query.Length != 0 || endpoint.Fragment.Length != 0 ||
            (endpoint.Scheme != Uri.UriSchemeHttps && !(endpoint.Scheme == Uri.UriSchemeHttp && endpoint.IsLoopback)))
            throw new ArgumentException("Use an absolute HTTPS catalog URI without credentials, query or fragment; HTTP is supported only on loopback.", nameof(endpoint));
        if (options.MaxResponseBytes <= 0 || options.MaxResponseBytes > IcebergTableMetadata.MaxJsonBytes + 1024 * 1024 ||
            options.MaxItemsPerPage <= 0 || options.MaxPages <= 0 ||
            options.RequestTimeout <= TimeSpan.Zero || options.RequestTimeout > TimeSpan.FromMinutes(10) ||
            options.MaxRetries is < 0 or > 10 || options.RetryDelay < TimeSpan.Zero || options.RetryDelay > TimeSpan.FromSeconds(5) ||
            options.Clock is null)
            throw new ArgumentOutOfRangeException(nameof(options));
        if (options.BearerTokenProvider is not null && options.SigV4 is not null)
            throw new ArgumentException("Configure either BearerTokenProvider or SigV4, not both.", nameof(options));
        if (options.SigV4 is { } sig)
        {
            ArgumentNullException.ThrowIfNull(sig.Credentials);
            if (string.IsNullOrEmpty(sig.Region) || !Regex.IsMatch(sig.Region, @"^[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+$", RegexOptions.CultureInvariant))
                throw new ArgumentException("Invalid AWS signing region.", nameof(options));
            if (sig.Service is not ("s3" or "glue" or "s3tables"))
                throw new ArgumentException("Unsupported AWS signing service.", nameof(options));
        }
        if (http.DefaultRequestHeaders.Authorization is not null ||
            http.DefaultRequestHeaders.Any(h => h.Key.Equals("Cookie", StringComparison.OrdinalIgnoreCase) ||
                h.Key.StartsWith("x-amz-", StringComparison.OrdinalIgnoreCase)))
            throw new ArgumentException("Use the scoped auth provider instead of HttpClient default authorization.", nameof(http));
        this.http = http;
        Endpoint = new Uri(endpoint.AbsoluteUri.TrimEnd('/') + "/");
        this.files = files;
        this.options = options;
        this.ownsHttp = ownsHttp;
    }

    public static async ValueTask<IcebergRestCatalog> CreateAsync(Uri endpoint, IIcebergFileIO? files,
        IcebergRestCatalogOptions? options = null, CancellationToken cancellationToken = default)
    {
        var http = IcebergHttpHelper.CreatePooledClient();
        try { return await ConnectCoreAsync(http, endpoint, files, options ?? new(), true, cancellationToken).ConfigureAwait(false); }
        catch { http.Dispose(); throw; }
    }

    public static ValueTask<IcebergRestCatalog> ConnectAsync(HttpClient http, Uri endpoint, IIcebergFileIO? files,
        IcebergRestCatalogOptions? options = null, CancellationToken cancellationToken = default) =>
        ConnectCoreAsync(http, endpoint, files, options ?? new(), false, cancellationToken);

    private static async ValueTask<IcebergRestCatalog> ConnectCoreAsync(HttpClient http, Uri endpoint, IIcebergFileIO? files,
        IcebergRestCatalogOptions options, bool ownsHttp, CancellationToken token)
    {
        var catalog = new IcebergRestCatalog(http, endpoint, files, options, ownsHttp);
        var client = new Dictionary<string, string>(options.Properties ?? FrozenDictionary<string, string>.Empty, StringComparer.Ordinal);
        ValidateProperties(client);
        var query = new List<KeyValuePair<string, string>>();
        string? warehouse = client.TryGetValue("warehouse", out string? w) ? w : null;
        if (warehouse is not null) query.Add(new("warehouse", warehouse));
        string principalScope = options.PrincipalScopeHash ?? "";
        var cache = options.RemoteCache is { IsEnabled: true } enabledCache ? enabledCache : null;
        JsonDocument response;
        if (cache is not null && cache.TryGetRestConfig(catalog.Endpoint.AbsoluteUri, warehouse, principalScope, out byte[] cachedConfig))
        {
            response = JsonDocument.Parse(cachedConfig, new() { MaxDepth = IcebergTableMetadata.MaxJsonDepth + 4 });
        }
        else
        {
            response = await catalog.GetAsync("v1/config", query, token).ConfigureAwait(false);
            if (cache is not null)
                cache.SetRestConfig(catalog.Endpoint.AbsoluteUri, warehouse, principalScope,
                    JsonSerializer.SerializeToUtf8Bytes(response.RootElement));
        }
        using (response)
        {
            var root = response.RootElement;
            var merged = new Dictionary<string, string>(StringMap(Optional(root, "defaults")), StringComparer.Ordinal);
            foreach (var pair in client) merged[pair.Key] = pair.Value;
            foreach (var pair in StringMap(Optional(root, "overrides"))) merged[pair.Key] = pair.Value;
            ValidateProperties(merged);
            if (merged.TryGetValue("uri", out string? configured) &&
                (!Uri.TryCreate(configured, UriKind.Absolute, out var configuredUri) || new Uri(configuredUri.AbsoluteUri.TrimEnd('/') + "/") != catalog.Endpoint))
                throw new NotSupportedException("REST configuration cannot replace the authorized catalog URI.");
            if (merged.TryGetValue("prefix", out string? configuredPrefix) && configuredPrefix.Length > 0)
            {
                string[] segments = configuredPrefix.Split('/');
                catalog.prefix = string.Join('/', segments.Select(NormalizeConfiguredPrefixSegment)) + "/";
            }
            catalog.Properties = merged.ToFrozenDictionary(StringComparer.Ordinal);
            var advertised = Optional(root, "endpoints");
            IEnumerable<string> endpoints = advertised.HasValue
                ? Array(advertised.Value, String)
                : options.AllowImplicitWriteEndpoints ? BaselineReadEndpoints.Concat(ImplicitWriteEndpoints) : BaselineReadEndpoints;
            catalog.Endpoints = endpoints.ToFrozenSet(StringComparer.Ordinal);
        }
        return catalog;
    }

    public async ValueTask<IcebergTable> LoadTableAsync(IReadOnlyList<string> identifier, CancellationToken cancellationToken = default)
    {
        var loaded = await LoadTableWithConfigAsync(identifier, fileIO: null, cancellationToken: cancellationToken).ConfigureAwait(false);
        return loaded.Table;
    }

    public async ValueTask<IcebergRestPage<IReadOnlyList<string>>> ListNamespacesPageAsync(IReadOnlyList<string>? parent = null,
        string? pageToken = null, int? pageSize = null, CancellationToken cancellationToken = default)
    {
        RequireEndpoint(NamespacesEndpoint);
        var query = PageQuery(pageToken, pageSize);
        if (parent is { Count: > 0 }) query.Add(new("parent", NamespaceText(parent)));
        using var response = await GetAsync($"v1/{prefix}namespaces", query, cancellationToken).ConfigureAwait(false);
        var items = Array(response.RootElement, "namespaces", Namespace, required: true);
        ValidatePage(items.Count);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var item in items)
        {
            if (item.Count != (parent?.Count ?? 0) + 1 || (parent is not null && !item.Take(parent.Count).SequenceEqual(parent)) ||
                !seen.Add(NamespaceText(item))) throw new InvalidDataException("REST namespace page contains duplicate or incorrectly scoped identifiers.");
        }
        return new(items, NextToken(response.RootElement));
    }

    public async ValueTask<IcebergRestPage<IcebergRestTableIdentifier>> ListTablesPageAsync(IReadOnlyList<string> tableNamespace,
        string? pageToken = null, int? pageSize = null, CancellationToken cancellationToken = default)
    {
        RequireEndpoint(TablesEndpoint);
        string ns = EncodeNamespace(tableNamespace);
        using var response = await GetAsync($"v1/{prefix}namespaces/{ns}/tables", PageQuery(pageToken, pageSize), cancellationToken).ConfigureAwait(false);
        var items = Array(response.RootElement, "identifiers", value =>
        {
            var parts = Namespace(Required(value, "namespace"));
            string name = Text(value, "name");
            ValidateSegment(name);
            return new IcebergRestTableIdentifier(parts, name);
        }, required: true);
        ValidatePage(items.Count);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var item in items)
            if (!item.Namespace.SequenceEqual(tableNamespace) || !seen.Add(item.Name))
                throw new InvalidDataException("REST table page contains duplicate or incorrectly scoped identifiers.");
        return new(items, NextToken(response.RootElement));
    }

    public async IAsyncEnumerable<IReadOnlyList<string>> ListNamespacesAsync(IReadOnlyList<string>? parent = null,
        int? pageSize = null, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        string? next = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (int page = 0; ; page++)
        {
            if (page >= options.MaxPages) throw new InvalidDataException("REST namespace pagination exceeded its limit or repeated a token.");
            var result = await ListNamespacesPageAsync(parent, next, pageSize, cancellationToken).ConfigureAwait(false);
            foreach (var item in result.Items) { cancellationToken.ThrowIfCancellationRequested(); yield return item; }
            next = result.NextPageToken;
            if (string.IsNullOrEmpty(next)) break;
            if (!seen.Add(next)) throw new InvalidDataException("REST namespace pagination exceeded its limit or repeated a token.");
        }
    }

    public async IAsyncEnumerable<IcebergRestTableIdentifier> ListTablesAsync(IReadOnlyList<string> tableNamespace,
        int? pageSize = null, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        string? next = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (int page = 0; ; page++)
        {
            if (page >= options.MaxPages) throw new InvalidDataException("REST table pagination exceeded its limit or repeated a token.");
            var result = await ListTablesPageAsync(tableNamespace, next, pageSize, cancellationToken).ConfigureAwait(false);
            foreach (var item in result.Items) { cancellationToken.ThrowIfCancellationRequested(); yield return item; }
            next = result.NextPageToken;
            if (string.IsNullOrEmpty(next)) break;
            if (!seen.Add(next)) throw new InvalidDataException("REST table pagination exceeded its limit or repeated a token.");
        }
    }

    private ValueTask<JsonDocument> GetAsync(string path, IReadOnlyList<KeyValuePair<string, string>> query,
        CancellationToken token, IReadOnlyDictionary<string, string>? extraHeaders = null, bool allowDisposedRef = false) =>
        SendJsonAsync(HttpMethod.Get, path, query, null, extraHeaders, token, allowDisposedRef);

    private ValueTask<JsonDocument> PostAsync(string path, IReadOnlyList<KeyValuePair<string, string>> query,
        byte[] bodyBytes, CancellationToken token, IReadOnlyDictionary<string, string>? extraHeaders = null) =>
        SendJsonAsync(HttpMethod.Post, path, query, bodyBytes, extraHeaders, token, allowDisposedRef: false);

    private async ValueTask<JsonDocument> SendJsonAsync(HttpMethod method, string path,
        IReadOnlyList<KeyValuePair<string, string>> query, byte[]? bodyBytes,
        IReadOnlyDictionary<string, string>? extraHeaders, CancellationToken token, bool allowDisposedRef = false)
    {
        var (_, doc) = await SendCoreAsync(method, path, query, bodyBytes, extraHeaders, expectJson: true, allowNotFound: false, token, allowDisposedRef).ConfigureAwait(false);
        return doc!;
    }

    private async ValueTask<(HttpStatusCode Status, JsonDocument? Document)> SendCoreAsync(
        HttpMethod method, string path, IReadOnlyList<KeyValuePair<string, string>> query,
        byte[]? bodyBytes, IReadOnlyDictionary<string, string>? extraHeaders,
        bool expectJson, bool allowNotFound, CancellationToken token, bool allowDisposedRef = false)
    {
        if (allowDisposedRef)
            ObjectDisposedException.ThrowIf(Volatile.Read(ref refCount) <= 0, this);
        else
            ObjectDisposedException.ThrowIf(IsDisposed, this);
        token.ThrowIfCancellationRequested();
        string suffix = query.Count == 0 ? "" : "?" + string.Join('&', query.Select(pair => Uri.EscapeDataString(pair.Key) + "=" + Uri.EscapeDataString(pair.Value)));
        var target = new Uri(Endpoint, path + suffix);
        if (target.Scheme != Endpoint.Scheme || target.Authority != Endpoint.Authority || !target.AbsolutePath.StartsWith(Endpoint.AbsolutePath, StringComparison.Ordinal))
            throw new UnauthorizedAccessException("REST request is outside the configured catalog scope.");
        if (http.DefaultRequestHeaders.Authorization is not null)
            throw new InvalidOperationException("HttpClient default authorization is not allowed.");
        bool retryableMethod = method == HttpMethod.Get || method == HttpMethod.Head;
        int maxAttempts = retryableMethod ? options.MaxRetries + 1 : 1;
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
                if (bodyBytes is not null)
                {
                    request.Content = new ByteArrayContent(bodyBytes);
                    request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
                }
                request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
                if (extraHeaders is not null)
                    foreach (var pair in extraHeaders) request.Headers.TryAddWithoutValidation(pair.Key, pair.Value);
                await ApplyAuthAsync(request, bodyBytes, ct).ConfigureAwait(false);
                options.RemoteCache?.RecordCatalogRequest();
                using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
                if (response.RequestMessage?.RequestUri is Uri final && final != target)
                    throw new InvalidDataException("The injected HTTP handler followed a redirect; disable automatic redirects.");
                int status = (int)response.StatusCode;
                if (status is >= 300 and < 400) throw new InvalidDataException("REST catalog redirects are not allowed.");
                var diag = response.IsSuccessStatusCode
                    ? default
                    : await IcebergHttpHelper.InspectErrorAsync(response, ct).ConfigureAwait(false);
                if (!authRefreshed && options.SigV4 is not null && diag.IsExpiredToken)
                {
                    authRefreshed = true;
                    await options.SigV4.Credentials.InvalidateAsync(token).ConfigureAwait(false);
                    attempt--;
                    continue;
                }
                if (retryableMethod && attempt + 1 < maxAttempts && IsTransient(response.StatusCode))
                {
                    retryDelay = IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(10), response);
                    throw new HttpRequestException($"REST catalog transient error (HTTP {status}{diag.FormatDetails()}).", null, response.StatusCode);
                }
                if (status == 409 && method != HttpMethod.Get && method != HttpMethod.Head)
                    throw new IcebergConflictException("REST commit preconditions failed.");
                if (response.StatusCode == HttpStatusCode.NotFound)
                {
                    if (allowNotFound) return (HttpStatusCode.NotFound, null);
                    throw new KeyNotFoundException("The requested REST catalog object does not exist.");
                }
                if (status is 401 or 403 or 419)
                {
                    if (options.RemoteCache is { IsEnabled: true } authCache)
                    {
                        string? wh = options.Properties is not null && options.Properties.TryGetValue("warehouse", out var wv) ? wv : null;
                        authCache.InvalidateRestConfig(Endpoint.AbsoluteUri, wh, options.PrincipalScopeHash ?? "");
                    }
                    throw new UnauthorizedAccessException(diag.ErrorCode is not null ? $"The REST catalog denied this request (Code={diag.ErrorCode})." : "The REST catalog denied this request.");
                }
                if (!expectJson)
                {
                    if (response.StatusCode is HttpStatusCode.OK or HttpStatusCode.NoContent) return (response.StatusCode, null);
                    throw new HttpRequestException($"REST catalog {method.Method} request failed (HTTP {status}{diag.FormatDetails()}).", null, response.StatusCode);
                }
                if (response.StatusCode != HttpStatusCode.OK)
                    throw new HttpRequestException($"REST catalog {method.Method} request failed (HTTP {status}{diag.FormatDetails()}).", null, response.StatusCode);
                string? media = response.Content.Headers.ContentType?.MediaType;
                if (media is not null && media != "application/json" && !media.EndsWith("+json", StringComparison.OrdinalIgnoreCase))
                    throw new InvalidDataException("REST catalog response is not JSON.");
                long? advertised = response.Content.Headers.ContentLength;
                if (advertised > options.MaxResponseBytes) throw new InvalidDataException("REST response exceeds its byte limit.");
                await using var stream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
                using var body = new MemoryStream();
                byte[] buffer = new byte[16 * 1024];
                while (true)
                {
                    int length = await stream.ReadAsync(buffer, ct).ConfigureAwait(false);
                    if (length == 0) break;
                    if (body.Length + length > options.MaxResponseBytes) throw new InvalidDataException("REST response exceeds its byte limit.");
                    body.Write(buffer, 0, length);
                }
                if (advertised.HasValue && body.Length != advertised.Value) throw new InvalidDataException("REST response length differs from Content-Length.");
                JsonDocument document;
                try { document = JsonDocument.Parse(body.GetBuffer().AsMemory(0, (int)body.Length), new() { MaxDepth = IcebergTableMetadata.MaxJsonDepth + 4 }); }
                catch (JsonException e) { throw new InvalidDataException("REST response contains invalid JSON.", e); }
                try { Object(document.RootElement); ValidateTree(document.RootElement); return (response.StatusCode, document); }
                catch { document.Dispose(); throw; }
            }
            catch (Exception error) when (retryableMethod && attempt + 1 < maxAttempts && !token.IsCancellationRequested &&
                (error is IOException && error is not InvalidDataException ||
                 error is HttpRequestException httpError && (httpError.StatusCode is null || IsTransient(httpError.StatusCode.Value)) ||
                 error is OperationCanceledException))
            {
                var delay = retryDelay ?? IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(10));
                await Task.Delay(delay, options.Clock, token).ConfigureAwait(false);
            }
        }
    }

    private async ValueTask ApplyAuthAsync(HttpRequestMessage request, byte[]? bodyBytes, CancellationToken token)
    {
        if (options.SigV4 is { } sig)
        {
            var creds = await sig.Credentials.GetCredentialsAsync(token).ConfigureAwait(false);
            string? payloadHash = bodyBytes is null ? null : Convert.ToHexStringLower(SHA256.HashData(bodyBytes));
            IcebergS3Signer.Sign(request, sig.Region, creds, (sig.Clock ?? options.Clock).GetUtcNow(), sig.Service, payloadHash);
            return;
        }
        if (options.BearerTokenProvider is not null)
        {
            string? bearer = await options.BearerTokenProvider(token).ConfigureAwait(false);
            if (bearer is not null)
            {
                if (bearer.Length == 0 || bearer.Length > 8192 || bearer.Any(char.IsWhiteSpace) || bearer.Any(char.IsControl))
                    throw new InvalidOperationException("The token provider returned an invalid bearer credential.");
                request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", bearer);
            }
        }
    }

    private static bool IsTransient(HttpStatusCode status) => (int)status is 408 or 429 or 500 or 502 or 503 or 504;

    private static void ValidateProperties(IReadOnlyDictionary<string, string> properties)
    {
        foreach (var pair in properties)
            if (string.IsNullOrWhiteSpace(pair.Key) || pair.Value is null || pair.Key.Any(char.IsControl) || pair.Value.Any(char.IsControl))
                throw new InvalidDataException("REST configuration contains an invalid property.");
        if (properties.Keys.Any(key => key is "token" or "credential" || key.StartsWith("header.", StringComparison.OrdinalIgnoreCase)))
            throw new NotSupportedException("Configure catalog authentication through the scoped token provider.");
    }
    private void RequireEndpoint(string endpoint, bool allowDisposedRef = false)
    {
        if (allowDisposedRef)
            ObjectDisposedException.ThrowIf(Volatile.Read(ref refCount) <= 0, this);
        else
            ObjectDisposedException.ThrowIf(IsDisposed, this);
        if (!Endpoints.Contains(endpoint)) throw new NotSupportedException($"The REST catalog does not advertise '{endpoint}'.");
    }
    private static void ValidateSegment(string segment)
    {
        if (string.IsNullOrWhiteSpace(segment) || segment is "." or ".." || segment.Any(char.IsControl) || segment.Contains('\\'))
            throw new ArgumentException("REST identifier segments must be nonempty names without controls, backslashes or dot segments.");
    }
    private static string NormalizeConfiguredPrefixSegment(string segment)
    {
        ValidateSegment(segment);
        var sb = new StringBuilder(segment.Length);
        for (int i = 0; i < segment.Length;)
        {
            char c = segment[i];
            if (c == '%')
            {
                if (i + 2 >= segment.Length || !char.IsAsciiHexDigit(segment[i + 1]) || !char.IsAsciiHexDigit(segment[i + 2]))
                    throw new ArgumentException("REST prefix contains a malformed percent-encoding.");
                int decodedByte = (HexDigit(segment[i + 1]) << 4) | HexDigit(segment[i + 2]);
                if (decodedByte < 0x20 || decodedByte == 0x7F || decodedByte == '\\')
                    throw new ArgumentException("REST prefix contains unsafe percent-encoded characters.");
                sb.Append('%');
                sb.Append(char.ToUpperInvariant(segment[i + 1]));
                sb.Append(char.ToUpperInvariant(segment[i + 2]));
                i += 3;
            }
            else if (char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.' or '~')
            {
                sb.Append(c);
                i++;
            }
            else if (char.IsHighSurrogate(c) && i + 1 < segment.Length && char.IsLowSurrogate(segment[i + 1]))
            {
                sb.Append(Uri.EscapeDataString(segment.Substring(i, 2)));
                i += 2;
            }
            else
            {
                sb.Append(Uri.EscapeDataString(c.ToString()));
                i++;
            }
        }
        string decoded = Uri.UnescapeDataString(segment);
        if (string.IsNullOrWhiteSpace(decoded) || decoded.Any(char.IsControl) || decoded.Contains('\\') ||
            decoded.Split('/').Any(part => part is "." or ".."))
            throw new ArgumentException("REST prefix contains unsafe or traversal segments.");
        return sb.ToString();
    }
    private static int HexDigit(char c) => c switch
    {
        >= '0' and <= '9' => c - '0',
        >= 'a' and <= 'f' => c - 'a' + 10,
        >= 'A' and <= 'F' => c - 'A' + 10,
        _ => throw new ArgumentException("Invalid hexadecimal digit.")
    };
    private static string NamespaceText(IReadOnlyList<string> parts)
    {
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0) throw new ArgumentException("A namespace must contain at least one segment.");
        foreach (string part in parts) ValidateSegment(part);
        return string.Join('\u001f', parts);
    }
    private static string EncodeNamespace(IReadOnlyList<string> parts) => Uri.EscapeDataString(NamespaceText(parts));
    private static IReadOnlyList<string> Namespace(JsonElement value)
    {
        var parts = Array(value, String);
        _ = NamespaceText(parts);
        return parts;
    }
    private List<KeyValuePair<string, string>> PageQuery(string? token, int? size)
    {
        var query = new List<KeyValuePair<string, string>>();
        if (!string.IsNullOrEmpty(token)) { ValidateToken(token); query.Add(new("pageToken", token)); }
        if (size.HasValue)
        {
            if (size <= 0 || size > options.MaxItemsPerPage) throw new ArgumentOutOfRangeException(nameof(size));
            query.Add(new("pageSize", size.Value.ToString(System.Globalization.CultureInfo.InvariantCulture)));
        }
        return query;
    }
    private static string? NextToken(JsonElement root)
    {
        var value = Optional(root, "next-page-token");
        if (!value.HasValue) return null;
        string token = String(value.Value);
        if (token.Length == 0) return null;
        ValidateToken(token);
        return token;
    }
    private static void ValidateToken(string token)
    {
        if (token.Length > 8192 || token.Any(char.IsControl)) throw new InvalidDataException("REST page token is invalid.");
    }
    private void ValidatePage(int count)
    {
        if (count > options.MaxItemsPerPage) throw new InvalidDataException("REST page exceeds its item limit.");
    }
    internal void AddRef()
    {
        while (true)
        {
            int count = Volatile.Read(ref refCount);
            if (count <= 0) throw new ObjectDisposedException(nameof(IcebergRestCatalog));
            if (Interlocked.CompareExchange(ref refCount, count + 1, count) == count) return;
        }
    }
    internal void ReleaseRef()
    {
        if (Interlocked.Decrement(ref refCount) == 0 && ownsHttp)
            http.Dispose();
    }
    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0) return;
        ReleaseRef();
    }
}
