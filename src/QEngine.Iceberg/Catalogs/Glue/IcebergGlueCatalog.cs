using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace QEngine.Iceberg;

public sealed record IcebergGlueCatalogOptions(string Region, string CatalogId)
{
    public Uri? Endpoint { get; init; }
    public bool AllowLoopbackEndpoint { get; init; }
    public int MaxResponseBytes { get; init; } = 1024 * 1024;
    public int MaxPages { get; init; } = 1000;
    public int MaxRetries { get; init; } = 4;
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromMilliseconds(100);
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeProvider Clock { get; init; } = TimeProvider.System;
    internal IcebergRemoteCache? RemoteCache { get; init; }
    internal string? PrincipalScopeHash { get; init; }
}

public sealed record IcebergGlueDatabase(
    string Name,
    string? LocationUri,
    string? Description,
    IReadOnlyDictionary<string, string> Parameters)
{
    internal string? RawDatabaseJson { get; init; }
}

public sealed record IcebergGlueTableSummary(
    string DatabaseName,
    string Name,
    string? VersionId,
    string? MetadataLocation,
    string? TableType,
    IReadOnlyDictionary<string, string> Parameters);

public sealed record IcebergGlueTableRecord(
    IcebergTable Table,
    string? VersionId,
    IReadOnlyDictionary<string, string> Parameters)
{
    internal string? TableType { get; init; }
    internal string? Description { get; init; }
    internal string? Owner { get; init; }
    internal int? Retention { get; init; }
    internal string? PartitionKeysJson { get; init; }
    internal string? InputFormat { get; init; }
    internal string? OutputFormat { get; init; }
    internal string? SerdeInfoJson { get; init; }
    internal string? StorageDescriptorParametersJson { get; init; }
    internal string? RawTableJson { get; init; }
}

public sealed record IcebergGlueTableVersion(
    string VersionId,
    string? MetadataLocation,
    IReadOnlyDictionary<string, string> Parameters);

/// <summary>
/// Native AWS Glue Iceberg catalog supporting full database/table CRUD, VersionId CAS commits,
/// lost-acknowledgement reconciliation, and Glue Iceberg REST endpoint connectivity.
/// </summary>
public sealed partial class IcebergGlueCatalog : IDisposable
{
    public const string CallerAccountCatalogId = "self";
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
        var endpoint = ValidateAndResolveEndpoint(options, isRest: false);
        if (http.DefaultRequestHeaders.Any(header => header.Key.Equals("Authorization", StringComparison.OrdinalIgnoreCase) ||
            header.Key.Equals("Cookie", StringComparison.OrdinalIgnoreCase) || header.Key.StartsWith("x-amz-", StringComparison.OrdinalIgnoreCase)))
            throw new ArgumentException("Use the scoped AWS credential provider without default signing headers or cookies.", nameof(http));
        this.http = http; this.files = files; this.credentials = credentials; this.options = options; this.ownsHttp = ownsHttp;
        Endpoint = endpoint;
    }

    public static IcebergGlueCatalog Create(IIcebergFileIO files, IIcebergS3CredentialProvider credentials, IcebergGlueCatalogOptions options)
    {
        var http = IcebergHttpHelper.CreatePooledClient();
        try { return new(http, files, credentials, options, true); }
        catch { http.Dispose(); throw; }
    }

    public static IcebergGlueCatalog Connect(HttpClient http, IIcebergFileIO files, IIcebergS3CredentialProvider credentials,
        IcebergGlueCatalogOptions options) => new(http, files, credentials, options, false);

    public static ValueTask<IcebergRestCatalog> CreateRestAsync(IIcebergFileIO? files, IIcebergS3CredentialProvider credentials,
        IcebergGlueCatalogOptions options, bool requestVendedCredentials = true, bool useFips = false,
        CancellationToken cancellationToken = default, bool allowImplicitWriteEndpoints = false)
    {
        ArgumentNullException.ThrowIfNull(credentials);
        ArgumentNullException.ThrowIfNull(options);
        var restEndpoint = ValidateAndResolveEndpoint(options, isRest: true, useFips: useFips);
        string restWarehouse = options.CatalogId == CallerAccountCatalogId ? ":" : options.CatalogId;
        return IcebergRestCatalog.CreateAsync(restEndpoint, files, new()
        {
            Properties = new Dictionary<string, string> { ["warehouse"] = restWarehouse },
            SigV4 = new(options.Region, "glue", credentials, options.Clock),
            RequestVendedCredentials = requestVendedCredentials,
            AllowImplicitWriteEndpoints = allowImplicitWriteEndpoints,
            RequestTimeout = options.RequestTimeout,
            MaxRetries = options.MaxRetries,
            RetryDelay = options.RetryDelay,
            Clock = options.Clock,
            RemoteCache = options.RemoteCache,
            PrincipalScopeHash = options.PrincipalScopeHash
        }, cancellationToken);
    }

    private static readonly Regex FederatedCatalogIdPattern = new(
        @"^[0-9]{12}(?::[a-zA-Z0-9_./:-]{1,255})?$",
        RegexOptions.CultureInvariant | RegexOptions.Compiled);

    internal static bool IsValidCatalogId(string? catalogId) =>
        catalogId == CallerAccountCatalogId ||
        (!string.IsNullOrEmpty(catalogId) && FederatedCatalogIdPattern.IsMatch(catalogId));

    internal static Uri ValidateAndResolveEndpoint(IcebergGlueCatalogOptions options, bool isRest, bool useFips = false)
    {
        bool validCatalogId = IsValidCatalogId(options.CatalogId);
        if (options.Region is null || !Regex.IsMatch(options.Region, @"^[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+$", RegexOptions.CultureInvariant) ||
            !validCatalogId)
            throw new ArgumentException("Glue requires an explicit AWS region and 12-digit account/federated catalog ID (or 'self').", nameof(options));
        if (options.MaxResponseBytes <= 0 || options.MaxResponseBytes > 16 * 1024 * 1024 ||
            options.MaxPages <= 0 || options.MaxRetries is < 0 or > 10 ||
            options.RetryDelay < TimeSpan.Zero || options.RetryDelay > TimeSpan.FromSeconds(5) ||
            options.RequestTimeout <= TimeSpan.Zero || options.RequestTimeout > TimeSpan.FromMinutes(10) || options.Clock is null)
            throw new ArgumentOutOfRangeException(nameof(options));
        string suffix = options.Region.StartsWith("cn-", StringComparison.Ordinal) ? "amazonaws.com.cn" : "amazonaws.com";
        string hostPrefix = isRest && useFips ? "glue-fips" : "glue";
        var endpoint = options.Endpoint ?? new Uri(isRest
            ? $"https://{hostPrefix}.{options.Region}.{suffix}/iceberg/"
            : $"https://glue.{options.Region}.{suffix}/");
        bool validPath = isRest
            ? endpoint.AbsolutePath is "/" or "/iceberg" or "/iceberg/"
            : endpoint.AbsolutePath == "/";
        if (!endpoint.IsAbsoluteUri || endpoint.UserInfo.Length != 0 || endpoint.Query.Length != 0 || endpoint.Fragment.Length != 0 || !validPath)
            throw new ArgumentException(isRest
                ? "Glue REST requires a trusted origin root or /iceberg/ path without credentials, query or fragment."
                : "Glue requires a trusted origin root without credentials, path, query or fragment.", nameof(options));
        bool local = options.AllowLoopbackEndpoint && endpoint.IsLoopback && endpoint.Scheme is "http" or "https";
        var hosts = new[]
        {
            $"glue.{options.Region}.{suffix}",
            $"glue-fips.{options.Region}.{suffix}",
            $"glue.{options.Region}.api.aws",
            $"glue-fips.{options.Region}.api.aws"
        };
        if (!local && (endpoint.Scheme != "https" || !endpoint.IsDefaultPort || !hosts.Contains(endpoint.DnsSafeHost, StringComparer.Ordinal)))
            throw new ArgumentException("Glue endpoint must match the configured AWS region; loopback requires explicit test admission.", nameof(options));
        return isRest ? new Uri(endpoint.GetLeftPart(UriPartial.Authority) + "/iceberg/") : endpoint;
    }

    public async ValueTask<IcebergTable> LoadTableAsync(IReadOnlyList<string> identifier, CancellationToken cancellationToken = default) =>
        (await LoadTableRecordAsync(identifier, cancellationToken).ConfigureAwait(false)).Table;

    public async ValueTask<IcebergGlueTableRecord> LoadTableRecordAsync(IReadOnlyList<string> identifier, CancellationToken cancellationToken = default)
    {
        ValidateTableIdentifier(identifier);
        var getReq = new Dictionary<string, object> { ["DatabaseName"] = identifier[0], ["Name"] = identifier[1] };
        AddCatalogId(getReq);
        using var json = await InvokeAsync("AWSGlue.GetTable", getReq, retryable: true, cancellationToken).ConfigureAwait(false);
        var root = json.RootElement;
        if (!root.TryGetProperty("Table", out var table) || table.ValueKind != JsonValueKind.Object)
            throw new InvalidDataException("Glue response has no table definition.");
        bool invalidCatalogId = table.TryGetProperty("CatalogId", out var account) && (
            account.ValueKind != JsonValueKind.String ||
            (CatalogId == CallerAccountCatalogId
                ? !IsValidCatalogId(account.GetString())
                : account.GetString() != CatalogId));
        if (invalidCatalogId ||
            table.TryGetProperty("DatabaseName", out var database) && (database.ValueKind != JsonValueKind.String || database.GetString() != identifier[0]) ||
            !table.TryGetProperty("Name", out var tableName) || tableName.ValueKind != JsonValueKind.String || tableName.GetString() != identifier[1])
            throw new InvalidDataException("Glue returned a different account, database or table identity.");
        if (Present(table, "TargetTable") || Present(table, "FederatedTable") || Present(table, "ViewDefinition") ||
            table.TryGetProperty("TableType", out var tableType) && tableType.ValueKind == JsonValueKind.String && tableType.GetString() == "VIRTUAL_VIEW")
            throw new NotSupportedException("Glue resource links, federated tables and views are unsupported.");
        var parameters = ReadParameters(table);
        if (!parameters.TryGetValue("table_type", out var iceberg) || !string.Equals(iceberg, "ICEBERG", StringComparison.OrdinalIgnoreCase))
            throw new NotSupportedException("Glue table is not an Iceberg table.");
        if (!parameters.TryGetValue("metadata_location", out var location) || string.IsNullOrWhiteSpace(location))
            throw new InvalidDataException("Glue Iceberg table is missing metadata_location.");
        string? versionId = table.TryGetProperty("VersionId", out var ver) && ver.ValueKind == JsonValueKind.String ? ver.GetString() : null;
        string? existingTableType = table.TryGetProperty("TableType", out var tt) && tt.ValueKind == JsonValueKind.String ? tt.GetString() : null;
        string? description = table.TryGetProperty("Description", out var desc) && desc.ValueKind == JsonValueKind.String ? desc.GetString() : null;
        string? owner = table.TryGetProperty("Owner", out var own) && own.ValueKind == JsonValueKind.String ? own.GetString() : null;
        int? retention = table.TryGetProperty("Retention", out var ret) && ret.ValueKind == JsonValueKind.Number && ret.TryGetInt32(out int retVal) ? retVal : null;
        string? partitionKeysJson = table.TryGetProperty("PartitionKeys", out var pks) && pks.ValueKind == JsonValueKind.Array ? pks.GetRawText() : null;
        string? inputFormat = null, outputFormat = null, serdeInfoJson = null, sdParamsJson = null;
        if (table.TryGetProperty("StorageDescriptor", out var sd) && sd.ValueKind == JsonValueKind.Object)
        {
            if (sd.TryGetProperty("InputFormat", out var inf) && inf.ValueKind == JsonValueKind.String) inputFormat = inf.GetString();
            if (sd.TryGetProperty("OutputFormat", out var outf) && outf.ValueKind == JsonValueKind.String) outputFormat = outf.GetString();
            if (sd.TryGetProperty("SerdeInfo", out var serde) && serde.ValueKind == JsonValueKind.Object) serdeInfoJson = serde.GetRawText();
            if (sd.TryGetProperty("Parameters", out var sdp) && sdp.ValueKind == JsonValueKind.Object) sdParamsJson = sdp.GetRawText();
        }
        var loaded = await IcebergTable.LoadAsync(files, location, cancellationToken: cancellationToken).ConfigureAwait(false);
        return new(loaded, versionId, parameters)
        {
            TableType = existingTableType,
            Description = description,
            Owner = owner,
            Retention = retention,
            PartitionKeysJson = partitionKeysJson,
            InputFormat = inputFormat,
            OutputFormat = outputFormat,
            SerdeInfoJson = serdeInfoJson,
            StorageDescriptorParametersJson = sdParamsJson,
            RawTableJson = table.GetRawText()
        };
    }

    private async ValueTask<JsonDocument> InvokeAsync(string target, object payload, bool retryable, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        cancellationToken.ThrowIfCancellationRequested();
        byte[] body = JsonSerializer.SerializeToUtf8Bytes(payload);
        string bodyHash = Convert.ToHexStringLower(SHA256.HashData(body));
        int maxAttempts = retryable ? options.MaxRetries + 1 : 1;
        bool authRefreshed = false;
        for (int attempt = 0; ; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            deadline.CancelAfter(options.RequestTimeout);
            var token = deadline.Token;
            TimeSpan? retryDelay = null;
            try
            {
                using var request = new HttpRequestMessage(HttpMethod.Post, Endpoint) { Content = new ByteArrayContent(body) };
                request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/x-amz-json-1.1");
                request.Headers.Add("X-Amz-Target", target);
                var current = await credentials.GetCredentialsAsync(token).ConfigureAwait(false);
                IcebergS3Signer.Sign(request, Region, current, options.Clock.GetUtcNow(), service: "glue", payloadSha256: bodyHash);
                options.RemoteCache?.RecordCatalogRequest();
                using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, token).ConfigureAwait(false);
                if (response.RequestMessage?.RequestUri != Endpoint || (int)response.StatusCode is >= 300 and < 400)
                    throw new UnauthorizedAccessException("Glue redirects or changed response origins are forbidden.");
                if (response.StatusCode is HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden)
                {
                    if (!authRefreshed && await IcebergHttpHelper.IsExpiredTokenResponseAsync(response, token).ConfigureAwait(false))
                    {
                        authRefreshed = true;
                        await credentials.InvalidateAsync(cancellationToken).ConfigureAwait(false);
                        attempt--;
                        continue;
                    }
                    throw new UnauthorizedAccessException("Glue catalog access was denied.");
                }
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
                JsonDocument json;
                try
                {
                    json = JsonDocument.Parse(bytes.GetBuffer().AsMemory(0, (int)bytes.Length), new JsonDocumentOptions { MaxDepth = 32 });
                }
                catch (JsonException error) { throw new InvalidDataException("Invalid Glue response JSON.", error); }
                bool shouldRefreshToken = false;
                try
                {
                    MetadataJson.ValidateTree(json.RootElement);
                    var root = json.RootElement;
                    if (root.ValueKind != JsonValueKind.Object) throw new InvalidDataException("Glue response must be a JSON object.");
                    if (!response.IsSuccessStatusCode)
                    {
                        string error = root.TryGetProperty("__type", out var type) && type.ValueKind == JsonValueKind.String ? type.GetString()! : "";
                        error = error[(error.LastIndexOf('#') + 1)..];
                        if (!authRefreshed && error is "ExpiredTokenException" or "ExpiredToken" or "RequestExpired")
                        {
                            shouldRefreshToken = true;
                        }
                        else if (retryable && attempt + 1 < maxAttempts && (IsTransientStatus(response.StatusCode) || error is "ThrottlingException" or "InternalServiceException"))
                        {
                            retryDelay = IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(10), response);
                            throw new HttpRequestException($"Glue {target} transient error.", null, response.StatusCode);
                        }
                        else if (error == "EntityNotFoundException") throw new KeyNotFoundException("No such Glue database or table.");
                        else if (error is "AccessDeniedException" or "UnauthorizedException" or "ExpiredTokenException") throw new UnauthorizedAccessException("Glue catalog access was denied.");
                        else if (error is "AlreadyExistsException" or "ConcurrentModificationException" or "ConditionCheckFailureException" or "VersionMismatchException")
                            throw new IcebergConflictException($"Glue {target} conflict ({error}).");
                        else
                            throw new HttpRequestException($"Glue {target} failed with HTTP {(int)response.StatusCode}.", null, response.StatusCode);
                    }
                    if (!shouldRefreshToken)
                        return json;
                }
                catch { json.Dispose(); throw; }
                json.Dispose();
                if (shouldRefreshToken)
                {
                    authRefreshed = true;
                    await credentials.InvalidateAsync(cancellationToken).ConfigureAwait(false);
                    attempt--;
                    continue;
                }
            }
            catch (Exception ex) when (retryable && attempt + 1 < maxAttempts && !cancellationToken.IsCancellationRequested &&
                (ex is IOException && ex is not InvalidDataException ||
                 ex is HttpRequestException httpEx && (httpEx.StatusCode is null || IsTransientStatus(httpEx.StatusCode.Value) || httpEx.Message.Contains("transient", StringComparison.Ordinal)) ||
                 ex is OperationCanceledException))
            {
                var delay = retryDelay ?? IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(10));
                await Task.Delay(delay, options.Clock, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static bool IsTransientStatus(HttpStatusCode status) => (int)status is 408 or 429 or 500 or 502 or 503 or 504;

    private static void ValidateName(string name, string paramName)
    {
        if (string.IsNullOrEmpty(name) || name.Length > 255 || name.Any(c => !(c is >= 'a' and <= 'z' or >= '0' and <= '9' or '_' or '-')))
            throw new ArgumentException("Glue database and table names must be lowercase ASCII names without path separators.", paramName);
    }

    private static void ValidateTableIdentifier(IReadOnlyList<string> identifier)
    {
        ArgumentNullException.ThrowIfNull(identifier);
        if (identifier.Count != 2) throw new ArgumentException("Glue identifiers require exactly one database and one table name.", nameof(identifier));
        ValidateName(identifier[0], nameof(identifier));
        ValidateName(identifier[1], nameof(identifier));
    }

    private static IReadOnlyDictionary<string, string> ReadParameters(JsonElement element)
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        if (element.TryGetProperty("Parameters", out var parameters) && parameters.ValueKind == JsonValueKind.Object)
            foreach (var prop in parameters.EnumerateObject())
                if (prop.Value.ValueKind == JsonValueKind.String) map[prop.Name] = prop.Value.GetString()!;
        return map;
    }

    private void AddCatalogId(Dictionary<string, object> payload)
    {
        if (CatalogId != CallerAccountCatalogId)
            payload["CatalogId"] = CatalogId;
    }

    private static bool Present(JsonElement table, string name) => table.TryGetProperty(name, out var value) && value.ValueKind != JsonValueKind.Null;

    public void Dispose()
    {
        if (disposed) return;
        disposed = true;
        if (ownsHttp) http.Dispose();
    }
}
