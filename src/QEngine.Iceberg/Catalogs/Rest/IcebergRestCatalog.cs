using System.Collections.Frozen;
using System.Net;
using System.Net.Http.Headers;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using static QEngine.Iceberg.MetadataJson;

namespace QEngine.Iceberg;

/// <summary>
/// Bounded REST catalog. Requests and credentials stay on the configured catalog origin.
/// The caller supplies independently authorized FileIO; catalog credentials are never forwarded to it.
/// </summary>
public sealed partial class IcebergRestCatalog : IDisposable
{
    private const string NamespacesEndpoint = "GET /v1/{prefix}/namespaces";
    private const string TablesEndpoint = "GET /v1/{prefix}/namespaces/{namespace}/tables";
    private const string LoadEndpoint = "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}";
    private static readonly string[] BaselineEndpoints = [NamespacesEndpoint, TablesEndpoint, LoadEndpoint];
    private readonly HttpClient http;
    private readonly IIcebergFileIO files;
    private readonly IcebergRestCatalogOptions options;
    private readonly bool ownsHttp;
    private string prefix = "";
    private bool disposed;
    public Uri Endpoint { get; }
    public IReadOnlyDictionary<string, string> Properties { get; private set; } = FrozenDictionary<string, string>.Empty;
    public IReadOnlySet<string> Endpoints { get; private set; } = FrozenSet<string>.Empty;

    private IcebergRestCatalog(HttpClient http, Uri endpoint, IIcebergFileIO files, IcebergRestCatalogOptions options, bool ownsHttp)
    {
        ArgumentNullException.ThrowIfNull(http);
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(files);
        if (!endpoint.IsAbsoluteUri || endpoint.UserInfo.Length != 0 || endpoint.Query.Length != 0 || endpoint.Fragment.Length != 0 ||
            (endpoint.Scheme != Uri.UriSchemeHttps && !(endpoint.Scheme == Uri.UriSchemeHttp && endpoint.IsLoopback)))
            throw new ArgumentException("Use an absolute HTTPS catalog URI without credentials, query or fragment; HTTP is supported only on loopback.", nameof(endpoint));
        if (options.MaxResponseBytes <= 0 || options.MaxResponseBytes > IcebergTableMetadata.MaxJsonBytes + 1024 * 1024 ||
            options.MaxItemsPerPage <= 0 || options.MaxPages <= 0)
            throw new ArgumentOutOfRangeException(nameof(options));
        if (http.DefaultRequestHeaders.Authorization is not null)
            throw new ArgumentException("Use the scoped token provider instead of HttpClient default authorization.", nameof(http));
        this.http = http;
        Endpoint = new Uri(endpoint.AbsoluteUri.TrimEnd('/') + "/");
        this.files = files;
        this.options = options;
        this.ownsHttp = ownsHttp;
    }

    /// <summary>Create an owned HTTP transport with redirects and cookies disabled.</summary>
    public static async ValueTask<IcebergRestCatalog> CreateAsync(Uri endpoint, IIcebergFileIO files,
        IcebergRestCatalogOptions? options = null, CancellationToken cancellationToken = default)
    {
        var http = new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false, UseCookies = false });
        try { return await ConnectCoreAsync(http, endpoint, files, options ?? new(), true, cancellationToken).ConfigureAwait(false); }
        catch { http.Dispose(); throw; }
    }

    /// <summary>
    /// Connect using caller-owned HTTP and FileIO. The injected handler MUST disable automatic redirects,
    /// cookies and implicit/default credentials. It must not forward request credentials to another origin.
    /// This contract cannot be inspected through HttpClient; use CreateAsync for an enforced transport.
    /// </summary>
    public static ValueTask<IcebergRestCatalog> ConnectAsync(HttpClient http, Uri endpoint, IIcebergFileIO files,
        IcebergRestCatalogOptions? options = null, CancellationToken cancellationToken = default) =>
        ConnectCoreAsync(http, endpoint, files, options ?? new(), false, cancellationToken);

    private static async ValueTask<IcebergRestCatalog> ConnectCoreAsync(HttpClient http, Uri endpoint, IIcebergFileIO files,
        IcebergRestCatalogOptions options, bool ownsHttp, CancellationToken token)
    {
        var catalog = new IcebergRestCatalog(http, endpoint, files, options, ownsHttp);
        var client = new Dictionary<string, string>(options.Properties ?? FrozenDictionary<string, string>.Empty, StringComparer.Ordinal);
        ValidateProperties(client);
        var query = new List<KeyValuePair<string, string>>();
        if (client.TryGetValue("warehouse", out string? warehouse)) query.Add(new("warehouse", warehouse));
        using var response = await catalog.GetAsync("v1/config", query, token).ConfigureAwait(false);
        var root = response.RootElement;
        var merged = new Dictionary<string, string>(StringMap(Required(root, "defaults")), StringComparer.Ordinal);
        foreach (var pair in client) merged[pair.Key] = pair.Value;
        foreach (var pair in StringMap(Required(root, "overrides"))) merged[pair.Key] = pair.Value;
        ValidateProperties(merged);
        if (merged.TryGetValue("uri", out string? configured) &&
            (!Uri.TryCreate(configured, UriKind.Absolute, out var configuredUri) || new Uri(configuredUri.AbsoluteUri.TrimEnd('/') + "/") != catalog.Endpoint))
            throw new NotSupportedException("REST configuration cannot replace the authorized catalog URI.");
        if (merged.TryGetValue("prefix", out string? configuredPrefix) && configuredPrefix.Length > 0)
        {
            string[] segments = configuredPrefix.Split('/');
            foreach (string segment in segments) ValidateSegment(segment);
            catalog.prefix = string.Join('/', segments.Select(Uri.EscapeDataString)) + "/";
        }
        catalog.Properties = merged.ToFrozenDictionary(StringComparer.Ordinal);
        var advertised = Optional(root, "endpoints");
        catalog.Endpoints = (advertised.HasValue ? Array(advertised.Value, String) : BaselineEndpoints)
            .ToFrozenSet(StringComparer.Ordinal);
        return catalog;
    }

    public async ValueTask<IcebergTable> LoadTableAsync(IReadOnlyList<string> identifier, CancellationToken cancellationToken = default)
    {
        RequireEndpoint(LoadEndpoint);
        ArgumentNullException.ThrowIfNull(identifier);
        if (identifier.Count < 2) throw new ArgumentException("Provide namespace segments followed by a table name.", nameof(identifier));
        string ns = EncodeNamespace(identifier.Take(identifier.Count - 1).ToArray());
        ValidateSegment(identifier[^1]);
        using var response = await GetAsync($"v1/{prefix}namespaces/{ns}/tables/{Uri.EscapeDataString(identifier[^1])}", [], cancellationToken).ConfigureAwait(false);
        var root = response.RootElement;
        string location = Text(root, "metadata-location");
        var inline = Required(root, "metadata");
        // Validate before any FileIO access, including required format features and duplicate properties.
        _ = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(inline.GetRawText()));
        var table = await IcebergTable.LoadAsync(files, location, cancellationToken: cancellationToken).ConfigureAwait(false);
        if (!JsonElement.DeepEquals(inline, table.Metadata.RawJson))
            throw new InvalidDataException("REST response metadata differs from the immutable metadata object.");
        return table;
    }

    public async ValueTask<IcebergRestPage<IReadOnlyList<string>>> ListNamespacesPageAsync(IReadOnlyList<string>? parent = null,
        string? pageToken = "", int? pageSize = null, CancellationToken cancellationToken = default)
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
        string? pageToken = "", int? pageSize = null, CancellationToken cancellationToken = default)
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
        string? next = "";
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (int page = 0; next is not null; page++)
        {
            if (page >= options.MaxPages || !seen.Add(next)) throw new InvalidDataException("REST namespace pagination exceeded its limit or repeated a token.");
            var result = await ListNamespacesPageAsync(parent, next, pageSize, cancellationToken).ConfigureAwait(false);
            foreach (var item in result.Items) { cancellationToken.ThrowIfCancellationRequested(); yield return item; }
            next = result.NextPageToken;
        }
    }

    public async IAsyncEnumerable<IcebergRestTableIdentifier> ListTablesAsync(IReadOnlyList<string> tableNamespace,
        int? pageSize = null, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        string? next = "";
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (int page = 0; next is not null; page++)
        {
            if (page >= options.MaxPages || !seen.Add(next)) throw new InvalidDataException("REST table pagination exceeded its limit or repeated a token.");
            var result = await ListTablesPageAsync(tableNamespace, next, pageSize, cancellationToken).ConfigureAwait(false);
            foreach (var item in result.Items) { cancellationToken.ThrowIfCancellationRequested(); yield return item; }
            next = result.NextPageToken;
        }
    }

    private ValueTask<JsonDocument> GetAsync(string path, IReadOnlyList<KeyValuePair<string, string>> query, CancellationToken token) =>
        SendAsync(path, query, null, token);

    private async ValueTask<JsonDocument> SendAsync(string path, IReadOnlyList<KeyValuePair<string, string>> query, byte[]? bodyBytes, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        token.ThrowIfCancellationRequested();
        string suffix = query.Count == 0 ? "" : "?" + string.Join('&', query.Select(pair => Uri.EscapeDataString(pair.Key) + "=" + Uri.EscapeDataString(pair.Value)));
        var target = new Uri(Endpoint, path + suffix);
        if (target.Scheme != Endpoint.Scheme || target.Authority != Endpoint.Authority || !target.AbsolutePath.StartsWith(Endpoint.AbsolutePath, StringComparison.Ordinal))
            throw new UnauthorizedAccessException("REST request is outside the configured catalog scope.");
        if (http.DefaultRequestHeaders.Authorization is not null) throw new InvalidOperationException("HttpClient default authorization is not allowed.");
        using var request = new HttpRequestMessage(bodyBytes is null ? HttpMethod.Get : HttpMethod.Post, target);
        if (bodyBytes is not null)
        {
            request.Content = new ByteArrayContent(bodyBytes);
            request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        }
        request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue("application/json"));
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
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token).ConfigureAwait(false);
        if (response.RequestMessage?.RequestUri is Uri final && final != target)
            throw new InvalidDataException("The injected HTTP handler followed a redirect; disable automatic redirects.");
        int status = (int)response.StatusCode;
        if (status == 409 && bodyBytes is not null) throw new IcebergConflictException("REST commit preconditions failed.");
        if (status is >= 300 and < 400) throw new InvalidDataException("REST catalog redirects are not allowed.");
        if (response.StatusCode == HttpStatusCode.NotFound) throw new KeyNotFoundException("The requested REST catalog object does not exist.");
        if (status is 401 or 403 or 419) throw new UnauthorizedAccessException("The REST catalog denied this request.");
        if (response.StatusCode != HttpStatusCode.OK) throw new HttpRequestException("REST catalog request failed.", null, response.StatusCode);
        string? media = response.Content.Headers.ContentType?.MediaType;
        if (media is not null && media != "application/json" && !media.EndsWith("+json", StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException("REST catalog response is not JSON.");
        long? advertised = response.Content.Headers.ContentLength;
        if (advertised > options.MaxResponseBytes) throw new InvalidDataException("REST response exceeds its byte limit.");
        await using var stream = await response.Content.ReadAsStreamAsync(token).ConfigureAwait(false);
        using var body = new MemoryStream();
        byte[] buffer = new byte[16 * 1024];
        while (true)
        {
            int length = await stream.ReadAsync(buffer, token).ConfigureAwait(false);
            if (length == 0) break;
            if (body.Length + length > options.MaxResponseBytes) throw new InvalidDataException("REST response exceeds its byte limit.");
            body.Write(buffer, 0, length);
        }
        if (advertised.HasValue && body.Length != advertised.Value) throw new InvalidDataException("REST response length differs from Content-Length.");
        JsonDocument document;
        try { document = JsonDocument.Parse(body.GetBuffer().AsMemory(0, (int)body.Length), new() { MaxDepth = IcebergTableMetadata.MaxJsonDepth + 4 }); }
        catch (JsonException e) { throw new InvalidDataException("REST response contains invalid JSON.", e); }
        try { Object(document.RootElement); ValidateTree(document.RootElement); return document; }
        catch { document.Dispose(); throw; }
    }

    private static void ValidateProperties(IReadOnlyDictionary<string, string> properties)
    {
        foreach (var pair in properties)
            if (string.IsNullOrWhiteSpace(pair.Key) || pair.Value is null || pair.Key.Any(char.IsControl) || pair.Value.Any(char.IsControl))
                throw new InvalidDataException("REST configuration contains an invalid property.");
        if (properties.Keys.Any(key => key is "token" or "credential" || key.StartsWith("header.", StringComparison.OrdinalIgnoreCase)))
            throw new NotSupportedException("Configure catalog authentication through the scoped token provider.");
    }
    private void RequireEndpoint(string endpoint)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        if (!Endpoints.Contains(endpoint)) throw new NotSupportedException("The REST catalog does not advertise the requested read endpoint.");
    }
    private static void ValidateSegment(string segment)
    {
        if (string.IsNullOrWhiteSpace(segment) || segment is "." or ".." || segment.Any(char.IsControl) || segment.Contains('\\'))
            throw new ArgumentException("REST identifier segments must be nonempty names without controls, backslashes or dot segments.");
    }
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
        if (token is not null) { ValidateToken(token); query.Add(new("pageToken", token)); }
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
    public void Dispose()
    {
        disposed = true;
        if (ownsHttp) http.Dispose();
    }
}
