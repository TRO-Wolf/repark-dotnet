using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace QEngine.Iceberg;

public sealed record IcebergGlueCatalogOptions(string Region, string CatalogId)
{
    public Uri? Endpoint { get; init; }
    /// <summary>Explicit test-only admission for loopback HTTP/HTTPS endpoints.</summary>
    public bool AllowLoopbackEndpoint { get; init; }
    public int MaxResponseBytes { get; init; } = 1024 * 1024;
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeProvider Clock { get; init; } = TimeProvider.System;
}

/// <summary>
/// Read-only Glue GetTable loading with explicit account, region, credentials and independent FileIO grants.
/// No ambient/default credentials, redirects, resource-link traversal or catalog writes are supported.
/// </summary>
public sealed class IcebergGlueCatalog : IDisposable
{
    private readonly HttpClient http;
    private readonly IIcebergFileIO files;
    private readonly IIcebergS3CredentialProvider credentials;
    private readonly IcebergGlueCatalogOptions options;
    private readonly bool ownsHttp;
    private bool disposed;
    public Uri Endpoint { get; }
    public string Region => options.Region;
    public string CatalogId => options.CatalogId;

    private IcebergGlueCatalog(HttpClient http, IIcebergFileIO files, IIcebergS3CredentialProvider credentials,
        IcebergGlueCatalogOptions options, bool ownsHttp)
    {
        ArgumentNullException.ThrowIfNull(http); ArgumentNullException.ThrowIfNull(files);
        ArgumentNullException.ThrowIfNull(credentials); ArgumentNullException.ThrowIfNull(options);
        if (options.Region is null || !Regex.IsMatch(options.Region, @"^[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+$", RegexOptions.CultureInvariant) ||
            options.CatalogId is not { Length: 12 } || options.CatalogId.Any(c => !char.IsAsciiDigit(c)))
            throw new ArgumentException("Glue requires an explicit AWS region and 12-digit account catalog ID.", nameof(options));
        if (options.MaxResponseBytes <= 0 || options.MaxResponseBytes > 16 * 1024 * 1024 ||
            options.RequestTimeout <= TimeSpan.Zero || options.RequestTimeout > TimeSpan.FromMinutes(10) || options.Clock is null)
            throw new ArgumentOutOfRangeException(nameof(options));
        string suffix = options.Region.StartsWith("cn-", StringComparison.Ordinal) ? "amazonaws.com.cn" : "amazonaws.com";
        var endpoint = options.Endpoint ?? new Uri($"https://glue.{options.Region}.{suffix}/");
        if (!endpoint.IsAbsoluteUri || endpoint.UserInfo.Length != 0 || endpoint.Query.Length != 0 || endpoint.Fragment.Length != 0 || endpoint.AbsolutePath != "/")
            throw new ArgumentException("Glue requires a trusted origin root without credentials, path, query or fragment.", nameof(options));
        bool local = options.AllowLoopbackEndpoint && endpoint.IsLoopback && endpoint.Scheme is "http" or "https";
        var hosts = new[] { $"glue.{options.Region}.{suffix}", $"glue-fips.{options.Region}.{suffix}", $"glue.{options.Region}.api.aws", $"glue-fips.{options.Region}.api.aws" };
        if (!local && (endpoint.Scheme != "https" || !endpoint.IsDefaultPort || !hosts.Contains(endpoint.DnsSafeHost, StringComparer.Ordinal)))
            throw new ArgumentException("Glue endpoint must match the configured AWS region; loopback requires explicit test admission.", nameof(options));
        if (http.DefaultRequestHeaders.Any(header => header.Key.Equals("Authorization", StringComparison.OrdinalIgnoreCase) ||
            header.Key.Equals("Cookie", StringComparison.OrdinalIgnoreCase) || header.Key.StartsWith("x-amz-", StringComparison.OrdinalIgnoreCase)))
            throw new ArgumentException("Use the scoped AWS credential provider without default signing headers or cookies.", nameof(http));
        this.http = http; this.files = files; this.credentials = credentials; this.options = options; this.ownsHttp = ownsHttp;
        Endpoint = endpoint;
    }

    /// <summary>Create an owned HTTP transport with automatic redirects and cookies disabled.</summary>
    public static IcebergGlueCatalog Create(IIcebergFileIO files, IIcebergS3CredentialProvider credentials, IcebergGlueCatalogOptions options)
    {
        var http = new HttpClient(new SocketsHttpHandler { AllowAutoRedirect = false, UseCookies = false });
        try { return new(http, files, credentials, options, true); }
        catch { http.Dispose(); throw; }
    }

    /// <summary>The caller-owned transport must disable redirects, cookies and implicit credentials.</summary>
    public static IcebergGlueCatalog Connect(HttpClient http, IIcebergFileIO files, IIcebergS3CredentialProvider credentials,
        IcebergGlueCatalogOptions options) => new(http, files, credentials, options, false);

    public async ValueTask<IcebergTable> LoadTableAsync(IReadOnlyList<string> identifier, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        ArgumentNullException.ThrowIfNull(identifier);
        cancellationToken.ThrowIfCancellationRequested();
        if (identifier.Count != 2) throw new ArgumentException("Glue identifiers require exactly one database and one table name.", nameof(identifier));
        foreach (string name in identifier)
            if (string.IsNullOrEmpty(name) || name.Length > 255 || name.Any(c => !(c is >= 'a' and <= 'z' or >= '0' and <= '9' or '_' or '-')))
                throw new ArgumentException("Glue database and table names must be lowercase ASCII names without path separators.", nameof(identifier));
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(options.RequestTimeout);
        var token = deadline.Token;
        byte[] body = JsonSerializer.SerializeToUtf8Bytes(new { CatalogId, DatabaseName = identifier[0], Name = identifier[1] });
        using var request = new HttpRequestMessage(HttpMethod.Post, Endpoint) { Content = new ByteArrayContent(body) };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/x-amz-json-1.1");
        request.Headers.Add("X-Amz-Target", "AWSGlue.GetTable");
        var current = await credentials.GetCredentialsAsync(token).ConfigureAwait(false);
        IcebergS3Signer.Sign(request, Region, current, options.Clock.GetUtcNow(), service: "glue",
            payloadSha256: Convert.ToHexStringLower(SHA256.HashData(body)));
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token).ConfigureAwait(false);
        if (response.RequestMessage?.RequestUri != Endpoint || (int)response.StatusCode is >= 300 and < 400)
            throw new UnauthorizedAccessException("Glue redirects or changed response origins are forbidden.");
        if (response.StatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
            throw new UnauthorizedAccessException("Glue catalog access was denied.");
        if (response.StatusCode == HttpStatusCode.NotFound) throw new KeyNotFoundException("No such Glue database or table.");
        if (response.Content.Headers.ContentLength is { } length && length > options.MaxResponseBytes)
            throw new InvalidDataException("Glue response exceeds its byte limit.");
        await using var input = await response.Content.ReadAsStreamAsync(token).ConfigureAwait(false);
        using var bytes = new MemoryStream();
        byte[] buffer = new byte[8192];
        while (true)
        {
            int read = await input.ReadAsync(buffer, token).ConfigureAwait(false);
            if (read == 0) break;
            if (read > options.MaxResponseBytes - bytes.Length) throw new InvalidDataException("Glue response exceeds its byte limit.");
            bytes.Write(buffer, 0, read);
        }
        try
        {
            using var json = JsonDocument.Parse(bytes.GetBuffer().AsMemory(0, (int)bytes.Length), new JsonDocumentOptions { MaxDepth = 32 });
            MetadataJson.ValidateTree(json.RootElement);
            var root = json.RootElement;
            if (root.ValueKind != JsonValueKind.Object) throw new InvalidDataException("Glue response must be a JSON object.");
            if (!response.IsSuccessStatusCode)
            {
                string error = root.TryGetProperty("__type", out var type) && type.ValueKind == JsonValueKind.String ? type.GetString()! : "";
                error = error[(error.LastIndexOf('#') + 1)..];
                if (error == "EntityNotFoundException" || response.StatusCode == HttpStatusCode.NotFound) throw new KeyNotFoundException("No such Glue database or table.");
                if (error is "AccessDeniedException" or "UnauthorizedException") throw new UnauthorizedAccessException("Glue catalog access was denied.");
                throw new HttpRequestException($"Glue GetTable failed with HTTP {(int)response.StatusCode}.", null, response.StatusCode);
            }
            if (!root.TryGetProperty("Table", out var table) || table.ValueKind != JsonValueKind.Object)
                throw new InvalidDataException("Glue response has no table definition.");
            if (table.TryGetProperty("CatalogId", out var account) && (account.ValueKind != JsonValueKind.String || account.GetString() != CatalogId) ||
                table.TryGetProperty("DatabaseName", out var database) && (database.ValueKind != JsonValueKind.String || database.GetString() != identifier[0]) ||
                !table.TryGetProperty("Name", out var tableName) || tableName.ValueKind != JsonValueKind.String || tableName.GetString() != identifier[1])
                throw new InvalidDataException("Glue returned a different account, database or table identity.");
            if (Present(table, "TargetTable") || Present(table, "FederatedTable") || Present(table, "ViewDefinition") ||
                table.TryGetProperty("TableType", out var tableType) && tableType.ValueKind == JsonValueKind.String && tableType.GetString() == "VIRTUAL_VIEW")
                throw new NotSupportedException("Glue resource links, federated tables and views are unsupported.");
            if (!table.TryGetProperty("Parameters", out var parameters) || parameters.ValueKind != JsonValueKind.Object ||
                !parameters.TryGetProperty("table_type", out var iceberg) || iceberg.ValueKind != JsonValueKind.String ||
                !string.Equals(iceberg.GetString(), "ICEBERG", StringComparison.OrdinalIgnoreCase))
                throw new NotSupportedException("Glue table is not an Iceberg table.");
            if (!parameters.TryGetProperty("metadata_location", out var location) || location.ValueKind != JsonValueKind.String || string.IsNullOrWhiteSpace(location.GetString()))
                throw new InvalidDataException("Glue Iceberg table is missing metadata_location.");
            return await IcebergTable.LoadAsync(files, location.GetString()!, cancellationToken: token).ConfigureAwait(false);
        }
        catch (JsonException error) { throw new InvalidDataException("Invalid Glue response JSON.", error); }
    }

    private static bool Present(JsonElement table, string name) => table.TryGetProperty(name, out var value) && value.ValueKind != JsonValueKind.Null;
    public void Dispose()
    {
        if (disposed) return;
        disposed = true;
        if (ownsHttp) http.Dispose();
    }
}
