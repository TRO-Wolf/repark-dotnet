using System.Collections.Frozen;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using static QEngine.Iceberg.MetadataJson;

namespace QEngine.Iceberg;

public sealed partial class IcebergRestCatalog
{
    private static readonly IReadOnlyDictionary<string, string> VendedHeader =
        new Dictionary<string, string> { ["X-Iceberg-Access-Delegation"] = "vended-credentials" };

    public async ValueTask<IcebergRestNamespace> CreateNamespaceAsync(IReadOnlyList<string> ns,
        IReadOnlyDictionary<string, string>? properties = null, CancellationToken cancellationToken = default)
    {
        RequireEndpoint(CreateNamespaceEndpoint);
        _ = NamespaceText(ns);
        var props = new JsonObject();
        if (properties is not null)
        {
            ValidateProperties(properties);
            foreach (var pair in properties) props[pair.Key] = pair.Value;
        }
        var body = new JsonObject { ["namespace"] = JsonSerializer.SerializeToNode(ns), ["properties"] = props };
        using var response = await PostAsync($"v1/{prefix}namespaces", [], JsonSerializer.SerializeToUtf8Bytes(body), cancellationToken).ConfigureAwait(false);
        var root = response.RootElement;
        var created = Namespace(Required(root, "namespace"));
        if (!created.SequenceEqual(ns)) throw new InvalidDataException("REST created a different namespace than requested.");
        return new(created, StringMap(Optional(root, "properties")));
    }

    public async ValueTask<IcebergRestNamespace> LoadNamespaceMetadataAsync(IReadOnlyList<string> ns,
        CancellationToken cancellationToken = default)
    {
        RequireEndpoint(LoadNamespaceEndpoint);
        string encoded = EncodeNamespace(ns);
        using var response = await GetAsync($"v1/{prefix}namespaces/{encoded}", [], cancellationToken).ConfigureAwait(false);
        var root = response.RootElement;
        var loaded = Namespace(Required(root, "namespace"));
        if (!loaded.SequenceEqual(ns)) throw new InvalidDataException("REST returned a different namespace than requested.");
        return new(loaded, StringMap(Optional(root, "properties")));
    }

    public async ValueTask<bool> NamespaceExistsAsync(IReadOnlyList<string> ns, CancellationToken cancellationToken = default)
    {
        RequireEndpoint(NamespaceExistsEndpoint);
        string encoded = EncodeNamespace(ns);
        var (status, _) = await SendCoreAsync(HttpMethod.Head, $"v1/{prefix}namespaces/{encoded}", [],
            null, null, expectJson: false, allowNotFound: true, cancellationToken).ConfigureAwait(false);
        return status != HttpStatusCode.NotFound;
    }

    public async ValueTask<IcebergRestNamespaceUpdateResult> UpdateNamespacePropertiesAsync(IReadOnlyList<string> ns,
        IReadOnlyList<string>? removals = null, IReadOnlyDictionary<string, string>? updates = null,
        CancellationToken cancellationToken = default)
    {
        RequireEndpoint(UpdateNamespaceEndpoint);
        string encoded = EncodeNamespace(ns);
        var body = new JsonObject();
        if (removals is { Count: > 0 }) body["removals"] = JsonSerializer.SerializeToNode(removals);
        if (updates is { Count: > 0 })
        {
            ValidateProperties(updates);
            var map = new JsonObject();
            foreach (var pair in updates) map[pair.Key] = pair.Value;
            body["updates"] = map;
        }
        using var response = await PostAsync($"v1/{prefix}namespaces/{encoded}/properties", [],
            JsonSerializer.SerializeToUtf8Bytes(body), cancellationToken).ConfigureAwait(false);
        var root = response.RootElement;
        return new(
            Array(root, "updated", String),
            Array(root, "removed", String),
            Array(root, "missing", String));
    }

    public async Task DropNamespaceAsync(IReadOnlyList<string> ns, CancellationToken cancellationToken = default)
    {
        RequireEndpoint(DropNamespaceEndpoint);
        string encoded = EncodeNamespace(ns);
        _ = await SendCoreAsync(HttpMethod.Delete, $"v1/{prefix}namespaces/{encoded}", [],
            null, null, expectJson: false, allowNotFound: false, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<bool> TableExistsAsync(IReadOnlyList<string> identifier, CancellationToken cancellationToken = default)
    {
        RequireEndpoint(TableExistsEndpoint);
        (string ns, string name) = SplitTableIdentifier(identifier);
        var (status, _) = await SendCoreAsync(HttpMethod.Head, $"v1/{prefix}namespaces/{ns}/tables/{name}", [],
            null, null, expectJson: false, allowNotFound: true, cancellationToken).ConfigureAwait(false);
        return status != HttpStatusCode.NotFound;
    }

    public async ValueTask<IcebergRestLoadedTable> CreateTableAsync(IReadOnlyList<string> identifier,
        IcebergSchema schema, IcebergPartitionSpec? partitionSpec = null, IcebergSortOrder? sortOrder = null,
        string? location = null, IReadOnlyDictionary<string, string>? properties = null, bool stageCreate = false,
        IIcebergFileIO? fileIO = null, CancellationToken cancellationToken = default)
    {
        RequireEndpoint(CreateTableEndpoint);
        ArgumentNullException.ThrowIfNull(schema);
        (string ns, string name) = SplitTableIdentifier(identifier);
        var body = new JsonObject
        {
            ["name"] = identifier[^1],
            ["schema"] = IcebergManifestAvroSchemas.TableSchema(schema),
            ["stage-create"] = stageCreate
        };
        if (location is not null) body["location"] = location;
        if (partitionSpec is not null)
        {
            body["partition-spec"] = new JsonObject
            {
                ["spec-id"] = partitionSpec.SpecId,
                ["fields"] = IcebergManifestAvroSchemas.PartitionSpec(partitionSpec)
            };
        }
        if (sortOrder is not null)
        {
            body["write-order"] = new JsonObject
            {
                ["order-id"] = sortOrder.OrderId,
                ["fields"] = new JsonArray(sortOrder.Fields.Select(f => (JsonNode?)new JsonObject
                {
                    ["source-id"] = f.SourceId,
                    ["transform"] = f.Transform,
                    ["direction"] = f.Direction,
                    ["null-order"] = f.NullOrder
                }).ToArray())
            };
        }
        if (properties is { Count: > 0 })
        {
            var map = new JsonObject();
            foreach (var pair in properties) map[pair.Key] = pair.Value;
            body["properties"] = map;
        }
        var headers = options.RequestVendedCredentials ? VendedHeader : null;
        using var response = await PostAsync($"v1/{prefix}namespaces/{ns}/tables", [],
            JsonSerializer.SerializeToUtf8Bytes(body), cancellationToken, headers).ConfigureAwait(false);
        return await ParseLoadedTableAsync(response.RootElement, fileIO, loadFromStorage: !stageCreate, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<IcebergRestLoadedTable> LoadTableWithConfigAsync(IReadOnlyList<string> identifier,
        IIcebergFileIO? fileIO = null, CancellationToken cancellationToken = default)
    {
        RequireEndpoint(LoadEndpoint);
        (string ns, string name) = SplitTableIdentifier(identifier);
        var headers = options.RequestVendedCredentials ? VendedHeader : null;
        using var response = await GetAsync($"v1/{prefix}namespaces/{ns}/tables/{name}", [], cancellationToken, headers).ConfigureAwait(false);
        return await ParseLoadedTableAsync(response.RootElement, fileIO, loadFromStorage: true, cancellationToken).ConfigureAwait(false);
    }

    public async Task DropTableAsync(IReadOnlyList<string> identifier, bool purgeRequested = false,
        CancellationToken cancellationToken = default)
    {
        RequireEndpoint(DropTableEndpoint);
        (string ns, string name) = SplitTableIdentifier(identifier);
        IReadOnlyList<KeyValuePair<string, string>> query = purgeRequested ? [new("purgeRequested", "true")] : [];
        _ = await SendCoreAsync(HttpMethod.Delete, $"v1/{prefix}namespaces/{ns}/tables/{name}", query,
            null, null, expectJson: false, allowNotFound: false, cancellationToken).ConfigureAwait(false);
    }

    public async Task RenameTableAsync(IReadOnlyList<string> source, IReadOnlyList<string> destination,
        CancellationToken cancellationToken = default)
    {
        RequireEndpoint(RenameTableEndpoint);
        _ = SplitTableIdentifier(source);
        _ = SplitTableIdentifier(destination);
        var body = new JsonObject
        {
            ["source"] = new JsonObject
            {
                ["namespace"] = JsonSerializer.SerializeToNode(source.Take(source.Count - 1).ToArray()),
                ["name"] = source[^1]
            },
            ["destination"] = new JsonObject
            {
                ["namespace"] = JsonSerializer.SerializeToNode(destination.Take(destination.Count - 1).ToArray()),
                ["name"] = destination[^1]
            }
        };
        _ = await SendCoreAsync(HttpMethod.Post, $"v1/{prefix}tables/rename", [],
            JsonSerializer.SerializeToUtf8Bytes(body), null, expectJson: false, allowNotFound: false, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<IcebergRestLoadedTable> RegisterTableAsync(IReadOnlyList<string> identifier,
        string metadataLocation, bool overwrite = false, IIcebergFileIO? fileIO = null,
        CancellationToken cancellationToken = default)
    {
        RequireEndpoint(RegisterTableEndpoint);
        ArgumentException.ThrowIfNullOrWhiteSpace(metadataLocation);
        (string ns, _) = SplitTableIdentifier(identifier);
        var body = new JsonObject
        {
            ["name"] = identifier[^1],
            ["metadata-location"] = metadataLocation,
            ["overwrite"] = overwrite
        };
        var headers = options.RequestVendedCredentials ? VendedHeader : null;
        using var response = await PostAsync($"v1/{prefix}namespaces/{ns}/register", [],
            JsonSerializer.SerializeToUtf8Bytes(body), cancellationToken, headers).ConfigureAwait(false);
        return await ParseLoadedTableAsync(response.RootElement, fileIO, loadFromStorage: true, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<IcebergVendedTableHandle> LoadTableWithVendedStorageAsync(
        IReadOnlyList<string> identifier, IcebergS3ReadOptions s3Options, string fallbackRegion,
        Uri? fallbackEndpoint = null, Func<Uri, string, IReadOnlyList<IcebergS3LocationGrant>, IIcebergS3CredentialProvider, IcebergS3ReadOptions, IcebergS3FileIO>? s3Factory = null,
        TimeSpan? refreshMargin = null, CancellationToken cancellationToken = default)
    {
        RequireEndpoint(LoadEndpoint);
        ArgumentNullException.ThrowIfNull(s3Options);
        (string ns, string name) = SplitTableIdentifier(identifier);
        using var response = await GetAsync($"v1/{prefix}namespaces/{ns}/tables/{name}", [], cancellationToken, VendedHeader).ConfigureAwait(false);
        var root = response.RootElement;
        string location = Text(root, "metadata-location");
        var inline = Required(root, "metadata");
        byte[] inlineBytes = Encoding.UTF8.GetBytes(inline.GetRawText());
        var parsedMetadata = IcebergTableMetadata.Parse(inlineBytes);
        var config = StringMap(Optional(root, "config"));
        var vended = ParseVendedCredentials(root, config, parsedMetadata.Location)
            ?? throw new UnauthorizedAccessException("REST catalog did not vend S3 credentials for this table.");
        var storage = CreateVendedS3FileIO(identifier, vended, s3Options, fallbackRegion, fallbackEndpoint, s3Factory, refreshMargin);
        try
        {
            var table = await IcebergTable.LoadAsync(storage, location, cancellationToken: cancellationToken).ConfigureAwait(false);
            if (!JsonElement.DeepEquals(inline, table.Metadata.RawJson))
                throw new InvalidDataException("REST response metadata differs from the immutable metadata object.");
            return new(table, storage, vended, config);
        }
        catch { storage.Dispose(); throw; }
    }

    public IcebergS3FileIO CreateVendedS3FileIO(IReadOnlyList<string> identifier, IcebergVendedCredentials vended,
        IcebergS3ReadOptions s3Options, string fallbackRegion, Uri? fallbackEndpoint = null,
        Func<Uri, string, IReadOnlyList<IcebergS3LocationGrant>, IIcebergS3CredentialProvider, IcebergS3ReadOptions, IcebergS3FileIO>? s3Factory = null,
        TimeSpan? refreshMargin = null)
    {
        ArgumentNullException.ThrowIfNull(vended);
        ArgumentNullException.ThrowIfNull(s3Options);
        string region = vended.Region ?? fallbackRegion;
        Uri s3Endpoint = vended.S3Endpoint ?? fallbackEndpoint ?? new Uri($"https://s3.{region}.amazonaws.com/");
        var grants = vended.Prefixes.Select(ParseGrantPrefix).ToArray();
        if (grants.Length == 0)
            throw new UnauthorizedAccessException("Vended S3 credentials require at least one explicit S3 prefix grant.");
        var provider = new RefreshingVendedCredentialProvider(this, identifier.ToArray(), vended.Credentials,
            refreshMargin ?? TimeSpan.FromSeconds(60), s3Options.Clock);
        return s3Factory is not null
            ? s3Factory(s3Endpoint, region, grants, provider, s3Options)
            : IcebergS3FileIO.Create(s3Endpoint, region, grants, provider, s3Options);
    }

    private async ValueTask<IcebergVendedCredentials> FetchVendedCredentialsAsync(IReadOnlyList<string> identifier, CancellationToken token)
    {
        RequireEndpoint(LoadEndpoint);
        (string ns, string name) = SplitTableIdentifier(identifier);
        using var response = await GetAsync($"v1/{prefix}namespaces/{ns}/tables/{name}", [], token, VendedHeader).ConfigureAwait(false);
        var root = response.RootElement;
        var inline = Required(root, "metadata");
        var parsed = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(inline.GetRawText()));
        var config = StringMap(Optional(root, "config"));
        return ParseVendedCredentials(root, config, parsed.Location)
            ?? throw new UnauthorizedAccessException("REST catalog did not return refreshed vended credentials.");
    }

    private async ValueTask<IcebergRestLoadedTable> ParseLoadedTableAsync(JsonElement root, IIcebergFileIO? overrideFiles,
        bool loadFromStorage, CancellationToken cancellationToken)
    {
        string? location = Optional(root, "metadata-location") is { } locEl ? String(locEl) : null;
        var inline = Required(root, "metadata");
        var inlineBytes = Encoding.UTF8.GetBytes(inline.GetRawText());
        var parsedMetadata = IcebergTableMetadata.Parse(inlineBytes);
        var config = StringMap(Optional(root, "config"));
        var vended = ParseVendedCredentials(root, config, parsedMetadata.Location);
        IIcebergFileIO? activeFiles = overrideFiles ?? files;
        if (!loadFromStorage || location is null)
        {
            if (activeFiles is null) throw new InvalidOperationException("No FileIO was provided for table load.");
            string effectiveLocation = location ?? parsedMetadata.Location;
            return new(IcebergTable.FromInline(activeFiles, effectiveLocation, inlineBytes, parsedMetadata), vended, config);
        }
        if (activeFiles is null)
            throw new InvalidOperationException("Provide FileIO or use LoadTableWithVendedStorageAsync for vended credentials.");
        var table = await IcebergTable.LoadAsync(activeFiles, location, cancellationToken: cancellationToken).ConfigureAwait(false);
        if (!JsonElement.DeepEquals(inline, table.Metadata.RawJson))
            throw new InvalidDataException("REST response metadata differs from the immutable metadata object.");
        return new(table, vended, config);
    }

    internal static IcebergVendedCredentials? ParseVendedCredentials(JsonElement root, IReadOnlyDictionary<string, string> tableConfig,
        string tableLocation)
    {
        var merged = new Dictionary<string, string>(tableConfig, StringComparer.Ordinal);
        var prefixes = new List<string>();
        var storageCreds = Optional(root, "storage-credentials");
        if (storageCreds.HasValue && storageCreds.Value.ValueKind == JsonValueKind.Array)
        {
            foreach (var entry in storageCreds.Value.EnumerateArray())
            {
                if (entry.ValueKind != JsonValueKind.Object) continue;
                if (Optional(entry, "prefix") is { } p && p.ValueKind == JsonValueKind.String)
                {
                    string prefixValue = p.GetString()!;
                    if (!string.IsNullOrWhiteSpace(prefixValue))
                        prefixes.Add(prefixValue.EndsWith('/') ? prefixValue : prefixValue + "/");
                }
                if (Optional(entry, "config") is { } cfg)
                    foreach (var pair in StringMap(cfg)) merged[pair.Key] = pair.Value;
            }
        }
        if (!merged.TryGetValue("s3.access-key-id", out string? accessKey) ||
            !merged.TryGetValue("s3.secret-access-key", out string? secretKey))
            return null;
        merged.TryGetValue("s3.session-token", out string? sessionToken);
        DateTimeOffset? expiresAt = null;
        if (merged.TryGetValue("s3.session-token-expires-at-ms", out string? expText) &&
            long.TryParse(expText, NumberStyles.None, CultureInfo.InvariantCulture, out long expMs))
            expiresAt = DateTimeOffset.FromUnixTimeMilliseconds(expMs);
        merged.TryGetValue("client.region", out string? region);
        if (string.IsNullOrEmpty(region)) merged.TryGetValue("s3.region", out region);
        Uri? s3Endpoint = null;
        if (merged.TryGetValue("s3.endpoint", out string? epText) && !string.IsNullOrWhiteSpace(epText))
        {
            if (!Uri.TryCreate(epText.TrimEnd('/') + "/", UriKind.Absolute, out var parsedEp))
                throw new InvalidDataException("Invalid vended s3.endpoint URI.");
            s3Endpoint = parsedEp;
        }
        if (prefixes.Count == 0 && tableLocation.StartsWith("s3://", StringComparison.Ordinal))
            prefixes.Add(tableLocation.EndsWith('/') ? tableLocation : tableLocation + "/");
        var creds = new IcebergS3Credentials(accessKey, secretKey, sessionToken, expiresAt);
        var safeConfig = merged
            .Where(kv => kv.Key is not ("s3.access-key-id" or "s3.secret-access-key" or "s3.session-token"))
            .ToFrozenDictionary(StringComparer.Ordinal);
        return new(creds, region, s3Endpoint, prefixes.Distinct(StringComparer.Ordinal).ToArray(), safeConfig);
    }

    private static IcebergS3LocationGrant ParseGrantPrefix(string text)
    {
        if (!Uri.TryCreate(text, UriKind.Absolute, out var uri) || uri.Scheme != "s3" ||
            uri.UserInfo.Length != 0 || uri.Query.Length != 0 || uri.Fragment.Length != 0 || !uri.IsDefaultPort)
            throw new UnauthorizedAccessException("Vended S3 prefix must be an s3:// URI.");
        string key = uri.AbsolutePath.TrimStart('/');
        if (key.Length > 0 && !key.EndsWith('/')) key += "/";
        return new(uri.Host, key);
    }

    private static (string EncodedNamespace, string EncodedName) SplitTableIdentifier(IReadOnlyList<string> identifier)
    {
        ArgumentNullException.ThrowIfNull(identifier);
        if (identifier.Count < 2) throw new ArgumentException("Provide namespace segments followed by a table name.", nameof(identifier));
        string ns = EncodeNamespace(identifier.Take(identifier.Count - 1).ToArray());
        ValidateSegment(identifier[^1]);
        return (ns, Uri.EscapeDataString(identifier[^1]));
    }

    private sealed class RefreshingVendedCredentialProvider(
        IcebergRestCatalog catalog, string[] identifier, IcebergS3Credentials initial,
        TimeSpan refreshMargin, TimeProvider clock) : IIcebergS3CredentialProvider
    {
        private readonly SemaphoreSlim gate = new(1, 1);
        private IcebergS3Credentials current = initial;

        public async ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default)
        {
            var now = clock.GetUtcNow();
            var snapshot = Volatile.Read(ref current);
            if (snapshot.ExpiresAt is null || snapshot.ExpiresAt.Value - refreshMargin > now)
                return snapshot;
            await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                now = clock.GetUtcNow();
                if (current.ExpiresAt is null || current.ExpiresAt.Value - refreshMargin > now)
                    return current;
                var reloaded = await catalog.FetchVendedCredentialsAsync(identifier, cancellationToken).ConfigureAwait(false);
                current = reloaded.Credentials;
                return current;
            }
            finally { gate.Release(); }
        }
    }
}
