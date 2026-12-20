using System.Collections.Frozen;
using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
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
                ["fields"] = new JsonArray(sortOrder.Fields.Select(f =>
                {
                    var field = new JsonObject
                    {
                        ["transform"] = f.Transform,
                        ["direction"] = f.Direction,
                        ["null-order"] = f.NullOrder
                    };
                    if (f.SourceIds is { Count: > 1 } multi)
                        field["source-ids"] = new JsonArray(multi.Select(id => (JsonNode?)id).ToArray());
                    else
                        field["source-id"] = f.EffectiveSourceIds[0];
                    return (JsonNode?)field;
                }).ToArray())
            };
        }
        if (properties is { Count: > 0 })
        {
            ValidateProperties(properties);
            var map = new JsonObject();
            foreach (var pair in properties) map[pair.Key] = pair.Value;
            body["properties"] = map;
        }
        var headers = options.RequestVendedCredentials ? VendedHeader : null;
        using var response = await PostAsync($"v1/{prefix}namespaces/{ns}/tables", [],
            JsonSerializer.SerializeToUtf8Bytes(body), cancellationToken, headers).ConfigureAwait(false);
        return await ParseLoadedTableAsync(response.RootElement, fileIO, loadFromStorage: !stageCreate, cancellationToken).ConfigureAwait(false);
    }

    internal async ValueTask<(IcebergTableMetadata Metadata, string MetadataLocation)> CreateTableForRemoteAsync(
        IReadOnlyList<string> identifier, IcebergSchema schema, string? location, IReadOnlyDictionary<string, string>? properties,
        bool stageCreate, IcebergS3ReadOptions? vendedOptions, string? fallbackRegion, Uri? fallbackEndpoint,
        Uri? trustedS3Origin, bool pinRegion, CancellationToken cancellationToken, IcebergPartitionSpec? partitionSpec = null,
        IIcebergS3CredentialProvider? ambientS3TablesCredentials = null)
    {
        RequireEndpoint(CreateTableEndpoint);
        ArgumentNullException.ThrowIfNull(schema);
        (string ns, _) = SplitTableIdentifier(identifier);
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
        if (properties is { Count: > 0 })
        {
            ValidateProperties(properties);
            var map = new JsonObject();
            foreach (var pair in properties) map[pair.Key] = pair.Value;
            body["properties"] = map;
        }
        var headers = options.RequestVendedCredentials ? VendedHeader : null;
        using var response = await PostAsync($"v1/{prefix}namespaces/{ns}/tables", [],
            JsonSerializer.SerializeToUtf8Bytes(body), cancellationToken, headers).ConfigureAwait(false);
        var root = response.RootElement;
        string? metadataLocation = Optional(root, "metadata-location") is { } locEl ? String(locEl) : null;
        var inline = Required(root, "metadata");
        var inlineBytes = Encoding.UTF8.GetBytes(inline.GetRawText());
        var parsed = IcebergTableMetadata.Parse(inlineBytes);
        var config = StringMap(Optional(root, "config"));
        var vended = ParseVendedCredentials(root, config, parsed.Location, options.Clock);
        if (!stageCreate && metadataLocation is not null)
        {
            if (vended is not null && vendedOptions is not null && fallbackRegion is not null)
            {
                using var storage = CreateVendedS3FileIOCore(identifier, vended, vendedOptions, fallbackRegion,
                    fallbackEndpoint, null, null, trustedS3Origin, pinRegion, parsed.TableUuid, parsed.Location);
                var table = await IcebergTable.LoadAsync(storage, metadataLocation, cancellationToken: cancellationToken).ConfigureAwait(false);
                if (!parsed.SemanticallyMatches(table.Metadata))
                    throw new InvalidDataException("REST response metadata differs from the immutable metadata object.");
                return (table.Metadata, table.MetadataLocation);
            }
            if (pinRegion && ambientS3TablesCredentials is not null && vendedOptions is not null && fallbackRegion is not null)
            {
                var tableGrant = ParseGrantPrefix(parsed.Location);
                if (IsDedicatedS3TablesBucket(tableGrant.Bucket))
                {
                    Uri s3Endpoint = ResolveTrustedS3Endpoint(null, fallbackRegion, fallbackEndpoint, trustedS3Origin);
                    using var storage = IcebergS3FileIO.Create(s3Endpoint, fallbackRegion, [tableGrant], ambientS3TablesCredentials, ApplyConfigS3Options(vendedOptions, config));
                    var table = await IcebergTable.LoadAsync(storage, metadataLocation, cancellationToken: cancellationToken).ConfigureAwait(false);
                    if (!parsed.SemanticallyMatches(table.Metadata))
                        throw new InvalidDataException("REST response metadata differs from the immutable metadata object.");
                    return (table.Metadata, table.MetadataLocation);
                }
            }
            if (options.RequestVendedCredentials && vendedOptions is not null && fallbackRegion is not null)
            {
                using var handle = await LoadTableWithManagedStorageCoreAsync(identifier, vendedOptions, fallbackRegion,
                    fallbackEndpoint, null, null, trustedS3Origin, pinRegion, ambientS3TablesCredentials, cancellationToken).ConfigureAwait(false);
                if (!parsed.SemanticallyMatches(handle.Table.Metadata))
                    throw new InvalidDataException("REST response metadata differs from the immutable metadata object.");
                return (handle.Table.Metadata, handle.Table.MetadataLocation);
            }
            if (files is not null)
            {
                var table = await IcebergTable.LoadAsync(files, metadataLocation, cancellationToken: cancellationToken).ConfigureAwait(false);
                if (!parsed.SemanticallyMatches(table.Metadata))
                    throw new InvalidDataException("REST response metadata differs from the immutable metadata object.");
                return (table.Metadata, table.MetadataLocation);
            }
        }
        return (parsed, metadataLocation ?? parsed.Location);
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

    public ValueTask<IcebergVendedTableHandle> LoadTableWithVendedStorageAsync(
        IReadOnlyList<string> identifier, IcebergS3ReadOptions s3Options, string fallbackRegion,
        Uri? fallbackEndpoint = null, Func<Uri, string, IReadOnlyList<IcebergS3LocationGrant>, IIcebergS3CredentialProvider, IcebergS3ReadOptions, IcebergS3FileIO>? s3Factory = null,
        TimeSpan? refreshMargin = null, Uri? trustedS3Origin = null, CancellationToken cancellationToken = default) =>
        LoadTableWithVendedStorageCoreAsync(identifier, s3Options, fallbackRegion, fallbackEndpoint, s3Factory,
            refreshMargin, trustedS3Origin, pinRegion: false, cancellationToken);

    internal async ValueTask<IcebergVendedTableHandle> LoadTableWithVendedStorageCoreAsync(
        IReadOnlyList<string> identifier, IcebergS3ReadOptions s3Options, string fallbackRegion,
        Uri? fallbackEndpoint, Func<Uri, string, IReadOnlyList<IcebergS3LocationGrant>, IIcebergS3CredentialProvider, IcebergS3ReadOptions, IcebergS3FileIO>? s3Factory,
        TimeSpan? refreshMargin, Uri? trustedS3Origin, bool pinRegion, CancellationToken cancellationToken)
    {
        var handle = await LoadTableWithManagedStorageCoreAsync(identifier, s3Options, fallbackRegion, fallbackEndpoint,
            s3Factory, refreshMargin, trustedS3Origin, pinRegion, ambientS3TablesCredentials: null, cancellationToken).ConfigureAwait(false);
        return new(handle.Table, handle.Storage, handle.VendedCredentials!, handle.Config);
    }

    internal async ValueTask<IcebergManagedTableHandle> LoadTableWithManagedStorageCoreAsync(
        IReadOnlyList<string> identifier, IcebergS3ReadOptions s3Options, string fallbackRegion,
        Uri? fallbackEndpoint, Func<Uri, string, IReadOnlyList<IcebergS3LocationGrant>, IIcebergS3CredentialProvider, IcebergS3ReadOptions, IcebergS3FileIO>? s3Factory,
        TimeSpan? refreshMargin, Uri? trustedS3Origin, bool pinRegion,
        IIcebergS3CredentialProvider? ambientS3TablesCredentials, CancellationToken cancellationToken)
    {
        RequireEndpoint(LoadEndpoint);
        ArgumentNullException.ThrowIfNull(s3Options);
        if (refreshMargin is { } margin && margin < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(refreshMargin), "Refresh margin cannot be negative.");
        (string ns, string name) = SplitTableIdentifier(identifier);
        var headers = (options.RequestVendedCredentials || ambientS3TablesCredentials is null) ? VendedHeader : null;
        using var response = await GetAsync($"v1/{prefix}namespaces/{ns}/tables/{name}", [], cancellationToken, headers).ConfigureAwait(false);
        var root = response.RootElement;
        string location = Text(root, "metadata-location");
        var inline = Required(root, "metadata");
        byte[] inlineBytes = Encoding.UTF8.GetBytes(inline.GetRawText());
        var parsedMetadata = IcebergTableMetadata.Parse(inlineBytes);
        var config = StringMap(Optional(root, "config"));
        var vended = ParseVendedCredentials(root, config, parsedMetadata.Location, options.Clock);
        IcebergS3FileIO storage;
        if (vended is not null)
        {
            if (pinRegion && vended.Region is not null && vended.Region != fallbackRegion)
                throw new UnauthorizedAccessException("Vended S3 region does not match the configured catalog region.");
            storage = CreateVendedS3FileIOCore(identifier, vended, s3Options, fallbackRegion, fallbackEndpoint,
                s3Factory, refreshMargin, trustedS3Origin, pinRegion, parsedMetadata.TableUuid, parsedMetadata.Location);
        }
        else if (pinRegion && ambientS3TablesCredentials is not null)
        {
            var tableGrant = ParseGrantPrefix(parsedMetadata.Location);
            if (!IsDedicatedS3TablesBucket(tableGrant.Bucket))
                throw new UnauthorizedAccessException("REST catalog did not vend S3 credentials for this table.");
            Uri s3Endpoint = ResolveTrustedS3Endpoint(null, fallbackRegion, fallbackEndpoint, trustedS3Origin);
            var effectiveOpts = ApplyConfigS3Options(s3Options, config);
            storage = s3Factory is not null
                ? s3Factory(s3Endpoint, fallbackRegion, [tableGrant], ambientS3TablesCredentials, effectiveOpts)
                : IcebergS3FileIO.Create(s3Endpoint, fallbackRegion, [tableGrant], ambientS3TablesCredentials, effectiveOpts);
        }
        else
        {
            throw new UnauthorizedAccessException("REST catalog did not vend S3 credentials for this table.");
        }
        try
        {
            var table = await IcebergTable.LoadAsync(storage, location, cancellationToken: cancellationToken).ConfigureAwait(false);
            if (!parsedMetadata.SemanticallyMatches(table.Metadata))
                throw new InvalidDataException("REST response metadata differs from the immutable metadata object.");
            return new(table, storage, vended, RedactSensitiveConfig(config));
        }
        catch { storage.Dispose(); throw; }
    }

    public IcebergS3FileIO CreateVendedS3FileIO(IReadOnlyList<string> identifier, IcebergVendedCredentials vended,
        IcebergS3ReadOptions s3Options, string fallbackRegion, Uri? fallbackEndpoint = null,
        Func<Uri, string, IReadOnlyList<IcebergS3LocationGrant>, IIcebergS3CredentialProvider, IcebergS3ReadOptions, IcebergS3FileIO>? s3Factory = null,
        TimeSpan? refreshMargin = null, Uri? trustedS3Origin = null) =>
        CreateVendedS3FileIOCore(identifier, vended, s3Options, fallbackRegion, fallbackEndpoint, s3Factory,
            refreshMargin, trustedS3Origin, pinRegion: false, expectedTableUuid: null, expectedLocation: null);

    private IcebergS3FileIO CreateVendedS3FileIOCore(IReadOnlyList<string> identifier, IcebergVendedCredentials vended,
        IcebergS3ReadOptions s3Options, string fallbackRegion, Uri? fallbackEndpoint,
        Func<Uri, string, IReadOnlyList<IcebergS3LocationGrant>, IIcebergS3CredentialProvider, IcebergS3ReadOptions, IcebergS3FileIO>? s3Factory,
        TimeSpan? refreshMargin, Uri? trustedS3Origin, bool pinRegion, string? expectedTableUuid, string? expectedLocation)
    {
        ArgumentNullException.ThrowIfNull(vended);
        ArgumentNullException.ThrowIfNull(s3Options);
        TimeSpan margin = refreshMargin ?? TimeSpan.FromSeconds(60);
        if (margin < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(refreshMargin), "Refresh margin cannot be negative.");
        if (pinRegion && vended.Region is not null && vended.Region != fallbackRegion)
            throw new UnauthorizedAccessException("Vended S3 region does not match the configured catalog region.");
        string region = vended.Region ?? fallbackRegion;
        Uri s3Endpoint = ResolveTrustedS3Endpoint(vended.S3Endpoint, region, fallbackEndpoint, trustedS3Origin);
        var grants = vended.Prefixes.Select(ParseGrantPrefix).ToArray();
        if (grants.Length == 0 || grants.Any(g => g.KeyPrefix.Length == 0 && !IsDedicatedS3TablesBucket(g.Bucket)))
            throw new UnauthorizedAccessException("Vended S3 credentials require explicit table-scoped S3 prefix grants.");
        var effectiveOptions = ApplyConfigS3Options(s3Options, vended.Config);
        AddRef();
        var provider = new RefreshingVendedCredentialProvider(this, identifier.ToArray(), vended.Credentials,
            margin, effectiveOptions.Clock, expectedTableUuid, expectedLocation, region, fallbackEndpoint, trustedS3Origin, pinRegion);
        try
        {
            var storage = s3Factory is not null
                ? s3Factory(s3Endpoint, region, grants, provider, effectiveOptions)
                : IcebergS3FileIO.Create(s3Endpoint, region, grants, provider, effectiveOptions);
            storage.AttachDisposable(provider);
            return storage;
        }
        catch
        {
            provider.Dispose();
            throw;
        }
    }

    internal static IcebergS3ReadOptions ApplyConfigS3Options(IcebergS3ReadOptions options, IReadOnlyDictionary<string, string> config)
    {
        if (config.Count == 0) return options;
        bool forcePathStyle = options.ForcePathStyle;
        if (!forcePathStyle && config.TryGetValue("s3.path-style-access", out string? pathStyle) &&
            string.Equals(pathStyle, "true", StringComparison.OrdinalIgnoreCase))
            forcePathStyle = true;

        string? sseType = options.SseType;
        string? sseKey = options.SseKmsKeyId;
        bool bucketKey = options.SseBucketKeyEnabled;
        if (sseType is null && config.TryGetValue("s3.sse.type", out string? rawSse) && !string.IsNullOrWhiteSpace(rawSse))
        {
            sseType = rawSse.Trim().ToLowerInvariant() switch
            {
                "s3" or "aes256" => "AES256",
                "kms" or "aws:kms" => "aws:kms",
                "dsse" or "aws:kms:dsse" => "aws:kms:dsse",
                _ => null
            };
            if (sseType is not null && sseType.StartsWith("aws:kms", StringComparison.Ordinal))
            {
                if (sseKey is null && config.TryGetValue("s3.sse.key", out string? rawKey) && !string.IsNullOrWhiteSpace(rawKey))
                    sseKey = rawKey.Trim();
                if (config.TryGetValue("s3.sse.bucket-key-enabled", out string? rawBk))
                    bucketKey = !string.Equals(rawBk.Trim(), "false", StringComparison.OrdinalIgnoreCase);
            }
        }
        if (forcePathStyle == options.ForcePathStyle && sseType == options.SseType &&
            sseKey == options.SseKmsKeyId && bucketKey == options.SseBucketKeyEnabled)
            return options;
        return options with
        {
            ForcePathStyle = forcePathStyle,
            SseType = sseType,
            SseKmsKeyId = sseKey,
            SseBucketKeyEnabled = bucketKey
        };
    }

    internal async ValueTask<IcebergVendedCredentials> FetchVendedCredentialsAsync(IReadOnlyList<string> identifier,
        string? expectedTableUuid, string? expectedLocation, string expectedRegion, Uri? fallbackEndpoint,
        Uri? trustedS3Origin, bool pinRegion, CancellationToken token)
    {
        RequireEndpoint(LoadEndpoint, allowDisposedRef: true);
        (string ns, string name) = SplitTableIdentifier(identifier);
        using var response = await GetAsync($"v1/{prefix}namespaces/{ns}/tables/{name}", [], token, VendedHeader, allowDisposedRef: true).ConfigureAwait(false);
        var root = response.RootElement;
        var inline = Required(root, "metadata");
        var parsed = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(inline.GetRawText()));
        if (expectedTableUuid is not null && parsed.TableUuid != expectedTableUuid)
            throw new UnauthorizedAccessException("Refreshed table UUID does not match the pinned table.");
        if (expectedLocation is not null &&
            !string.Equals(parsed.Location.TrimEnd('/'), expectedLocation.TrimEnd('/'), StringComparison.Ordinal))
            throw new UnauthorizedAccessException("Refreshed table location does not match the pinned table.");
        var config = StringMap(Optional(root, "config"));
        var reloaded = ParseVendedCredentials(root, config, parsed.Location, options.Clock)
            ?? throw new UnauthorizedAccessException("REST catalog did not return refreshed vended credentials.");
        if (pinRegion && reloaded.Region is not null && reloaded.Region != expectedRegion)
            throw new UnauthorizedAccessException("Refreshed vended S3 region does not match the pinned region.");
        string activeRegion = reloaded.Region ?? expectedRegion;
        _ = ResolveTrustedS3Endpoint(reloaded.S3Endpoint, activeRegion, fallbackEndpoint, trustedS3Origin);
        return reloaded;
    }

    private async ValueTask<IcebergRestLoadedTable> ParseLoadedTableAsync(JsonElement root, IIcebergFileIO? overrideFiles,
        bool loadFromStorage, CancellationToken cancellationToken)
    {
        string? location = Optional(root, "metadata-location") is { } locEl ? String(locEl) : null;
        var inline = Required(root, "metadata");
        var inlineBytes = Encoding.UTF8.GetBytes(inline.GetRawText());
        var parsedMetadata = IcebergTableMetadata.Parse(inlineBytes);
        var config = StringMap(Optional(root, "config"));
        var vended = ParseVendedCredentials(root, config, parsedMetadata.Location, options.Clock);
        var safeConfig = RedactSensitiveConfig(config);
        IIcebergFileIO? activeFiles = overrideFiles ?? files;
        if (!loadFromStorage || location is null)
        {
            if (activeFiles is null) throw new InvalidOperationException("No FileIO was provided for table load.");
            string effectiveLocation = location ?? parsedMetadata.Location;
            return new(IcebergTable.FromInline(activeFiles, effectiveLocation, inlineBytes, parsedMetadata), vended, safeConfig);
        }
        if (activeFiles is null)
            throw new InvalidOperationException("Provide FileIO or use LoadTableWithVendedStorageAsync for vended credentials.");
        var table = await IcebergTable.LoadAsync(activeFiles, location, cancellationToken: cancellationToken).ConfigureAwait(false);
        if (!parsedMetadata.SemanticallyMatches(table.Metadata))
            throw new InvalidDataException("REST response metadata differs from the immutable metadata object.");
        return new(table, vended, safeConfig);
    }

    internal static IcebergVendedCredentials? ParseVendedCredentials(JsonElement root, IReadOnlyDictionary<string, string> tableConfig,
        string tableLocation, TimeProvider? clock = null)
    {
        var merged = new Dictionary<string, string>(tableConfig, StringComparer.Ordinal);
        var prefixes = new List<string>();
        (string? AccessKey, string? SecretKey, string? SessionToken, string? ExpiresAtMs, string? Region, string? Endpoint)? seenCredSet = null;
        if (tableConfig.ContainsKey("s3.access-key-id") || tableConfig.ContainsKey("s3.secret-access-key"))
            seenCredSet = ExtractCredentialTuple(tableConfig);
        var storageCreds = Optional(root, "storage-credentials");
        if (storageCreds.HasValue)
        {
            if (storageCreds.Value.ValueKind != JsonValueKind.Array)
                throw new InvalidDataException("REST storage-credentials must be a JSON array.");
            foreach (var entry in storageCreds.Value.EnumerateArray())
            {
                if (entry.ValueKind != JsonValueKind.Object)
                    throw new InvalidDataException("REST storage-credentials entry must be a JSON object.");
                if (Optional(entry, "prefix") is not { ValueKind: JsonValueKind.String } p ||
                    string.IsNullOrWhiteSpace(p.GetString()))
                    throw new UnauthorizedAccessException("Vended storage credential entry requires a non-empty S3 prefix.");
                var entryGrant = ParseGrantPrefix(p.GetString()!);
                prefixes.Add($"s3://{entryGrant.Bucket}/{entryGrant.KeyPrefix}");
                if (Optional(entry, "config") is { } cfg)
                {
                    var entryConfig = StringMap(cfg);
                    foreach (var pair in entryConfig)
                    {
                        if (IsCredentialOrEndpointKey(pair.Key) &&
                            merged.TryGetValue(pair.Key, out string? existingVal) &&
                            !string.Equals(existingVal, pair.Value, StringComparison.Ordinal))
                            throw new InvalidDataException("Conflicting vended storage credential entries are not supported.");
                    }
                    if (entryConfig.ContainsKey("s3.access-key-id") || entryConfig.ContainsKey("s3.secret-access-key"))
                    {
                        var tuple = ExtractCredentialTuple(entryConfig);
                        if (seenCredSet.HasValue && seenCredSet.Value != tuple)
                            throw new InvalidDataException("Conflicting vended storage credential entries are not supported.");
                        seenCredSet = tuple;
                    }
                    foreach (var pair in entryConfig) merged[pair.Key] = pair.Value;
                }
            }
        }
        bool hasAccessKey = merged.TryGetValue("s3.access-key-id", out string? accessKey);
        bool hasSecretKey = merged.TryGetValue("s3.secret-access-key", out string? secretKey);
        if (hasAccessKey != hasSecretKey)
            throw new InvalidDataException("Incomplete vended S3 credentials.");
        if (!hasAccessKey || !hasSecretKey)
            return null;
        var tableGrant = ParseGrantPrefix(tableLocation);
        bool allowBucketRoot = IsDedicatedS3TablesBucket(tableGrant.Bucket);
        if (tableGrant.KeyPrefix.Length == 0 && !allowBucketRoot)
            throw new UnauthorizedAccessException("Vended S3 credentials cannot grant whole-bucket access.");
        if (prefixes.Count == 0)
            prefixes.Add($"s3://{tableGrant.Bucket}/{tableGrant.KeyPrefix}");
        var clampedPrefixes = new List<string>(prefixes.Count);
        foreach (string p in prefixes)
        {
            var grant = ParseGrantPrefix(p);
            if ((grant.KeyPrefix.Length == 0 && !allowBucketRoot) ||
                !string.Equals(grant.Bucket, tableGrant.Bucket, StringComparison.Ordinal))
                throw new UnauthorizedAccessException("Vended S3 prefix must stay strictly within the table location.");
            if (grant.KeyPrefix.StartsWith(tableGrant.KeyPrefix, StringComparison.Ordinal))
            {
                clampedPrefixes.Add($"s3://{grant.Bucket}/{grant.KeyPrefix}");
            }
            else if (tableGrant.KeyPrefix.StartsWith(grant.KeyPrefix, StringComparison.Ordinal))
            {
                // Enclosing warehouse/database grant (e.g. Lake Formation): clamp client-side access strictly to tableGrant.
                clampedPrefixes.Add($"s3://{tableGrant.Bucket}/{tableGrant.KeyPrefix}");
            }
            else
            {
                throw new UnauthorizedAccessException("Vended S3 prefix must stay strictly within the table location.");
            }
        }
        merged.TryGetValue("s3.session-token", out string? sessionToken);
        DateTimeOffset? expiresAt = null;
        string? expText = merged.TryGetValue("s3.session-token-expires-at-ms", out string? s3Exp)
            ? s3Exp
            : merged.TryGetValue("expiration-time", out string? genericExp) ? genericExp : null;
        if (expText is not null)
        {
            if (!long.TryParse(expText, NumberStyles.None, CultureInfo.InvariantCulture, out long expMs) ||
                expMs > DateTimeOffset.MaxValue.ToUnixTimeMilliseconds())
                throw new InvalidDataException("Invalid or out-of-range vended s3.session-token-expires-at-ms.");
            expiresAt = DateTimeOffset.FromUnixTimeMilliseconds(expMs);
        }
        else if (!string.IsNullOrEmpty(sessionToken))
        {
            expiresAt = (clock ?? TimeProvider.System).GetUtcNow().AddMinutes(45);
        }
        merged.TryGetValue("client.region", out string? clientRegion);
        merged.TryGetValue("s3.region", out string? s3Region);
        if (!string.IsNullOrEmpty(clientRegion) && !string.IsNullOrEmpty(s3Region) && clientRegion != s3Region)
            throw new InvalidDataException("Conflicting vended S3 region properties.");
        string? region = !string.IsNullOrEmpty(clientRegion) ? clientRegion : !string.IsNullOrEmpty(s3Region) ? s3Region : null;
        if (region is not null && !Regex.IsMatch(region, "^[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+$", RegexOptions.CultureInvariant))
            throw new InvalidDataException("Invalid vended S3 region.");
        Uri? s3Endpoint = null;
        if (merged.TryGetValue("s3.endpoint", out string? epText) && !string.IsNullOrWhiteSpace(epText))
        {
            if (epText.Any(char.IsControl) || epText.Any(char.IsWhiteSpace) || epText.Contains('\\') ||
                !Uri.TryCreate(epText, UriKind.Absolute, out var parsedEp) ||
                parsedEp.UserInfo.Length != 0 || parsedEp.Query.Length != 0 || parsedEp.Fragment.Length != 0 ||
                parsedEp.AbsolutePath != "/")
                throw new InvalidDataException("Invalid vended s3.endpoint URI.");
            s3Endpoint = new Uri(parsedEp.GetLeftPart(UriPartial.Authority) + "/");
        }
        var creds = new IcebergS3Credentials(accessKey!, secretKey!, sessionToken, expiresAt);
        return new(creds, region, s3Endpoint, clampedPrefixes.Distinct(StringComparer.Ordinal).ToArray(), RedactSensitiveConfig(merged));
    }

    private static (string? AccessKey, string? SecretKey, string? SessionToken, string? ExpiresAtMs, string? Region, string? Endpoint)
        ExtractCredentialTuple(IReadOnlyDictionary<string, string> map)
    {
        map.TryGetValue("s3.access-key-id", out string? ak);
        map.TryGetValue("s3.secret-access-key", out string? sk);
        map.TryGetValue("s3.session-token", out string? st);
        map.TryGetValue("s3.session-token-expires-at-ms", out string? exp);
        map.TryGetValue("client.region", out string? reg);
        if (string.IsNullOrEmpty(reg)) map.TryGetValue("s3.region", out reg);
        map.TryGetValue("s3.endpoint", out string? ep);
        return (ak, sk, st, exp, reg, ep?.TrimEnd('/'));
    }

    private static bool IsCredentialOrEndpointKey(string key) =>
        IsSensitiveConfigKey(key) ||
        key.Equals("s3.session-token-expires-at-ms", StringComparison.OrdinalIgnoreCase) ||
        key.Equals("client.region", StringComparison.OrdinalIgnoreCase) ||
        key.Equals("s3.region", StringComparison.OrdinalIgnoreCase) ||
        key.Equals("s3.endpoint", StringComparison.OrdinalIgnoreCase);

    private static bool IsSensitiveConfigKey(string key) =>
        key.Equals("s3.access-key-id", StringComparison.OrdinalIgnoreCase) ||
        key.Equals("s3.secret-access-key", StringComparison.OrdinalIgnoreCase) ||
        key.Equals("s3.session-token", StringComparison.OrdinalIgnoreCase);

    private static IReadOnlyDictionary<string, string> RedactSensitiveConfig(IReadOnlyDictionary<string, string> config) =>
        config.Where(kv => !IsSensitiveConfigKey(kv.Key)).ToFrozenDictionary(StringComparer.Ordinal);

    internal static Uri ResolveTrustedS3Endpoint(Uri? vendedEndpoint, string region, Uri? fallbackEndpoint, Uri? trustedS3Origin)
    {
        if (string.IsNullOrEmpty(region) || !Regex.IsMatch(region, "^[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+$", RegexOptions.CultureInvariant))
            throw new ArgumentException("Invalid S3 region.", nameof(region));
        if (trustedS3Origin is not null) ValidateS3Origin(trustedS3Origin, nameof(trustedS3Origin));
        if (fallbackEndpoint is not null) ValidateS3Origin(fallbackEndpoint, nameof(fallbackEndpoint));
        if (trustedS3Origin is not null && fallbackEndpoint is not null && !OriginsEqual(fallbackEndpoint, trustedS3Origin))
            throw new UnauthorizedAccessException("Fallback S3 endpoint does not match the trusted S3 origin.");
        string suffix = region.StartsWith("cn-", StringComparison.Ordinal) ? "amazonaws.com.cn" : "amazonaws.com";
        Uri defaultAws = new($"https://s3.{region}.{suffix}/");
        if (vendedEndpoint is null)
            return fallbackEndpoint ?? trustedS3Origin ?? defaultAws;
        if (!vendedEndpoint.IsAbsoluteUri || vendedEndpoint.AbsolutePath != "/" ||
            vendedEndpoint.UserInfo.Length != 0 || vendedEndpoint.Query.Length != 0 || vendedEndpoint.Fragment.Length != 0)
            throw new UnauthorizedAccessException("Vended s3.endpoint must be a canonical origin URI.");
        if (trustedS3Origin is not null)
        {
            if (!OriginsEqual(vendedEndpoint, trustedS3Origin))
                throw new UnauthorizedAccessException("Vended s3.endpoint is outside the trusted S3 origin policy.");
            return new Uri(vendedEndpoint.GetLeftPart(UriPartial.Authority) + "/");
        }
        if (fallbackEndpoint is not null)
        {
            if (!OriginsEqual(vendedEndpoint, fallbackEndpoint))
                throw new UnauthorizedAccessException("Vended s3.endpoint does not match the configured S3 endpoint.");
            return new Uri(vendedEndpoint.GetLeftPart(UriPartial.Authority) + "/");
        }
        if (!IsStandardAwsS3Origin(vendedEndpoint, region, suffix))
            throw new UnauthorizedAccessException("Untrusted server-vended s3.endpoint is rejected.");
        return new Uri(vendedEndpoint.GetLeftPart(UriPartial.Authority) + "/");
    }

    private static void ValidateS3Origin(Uri origin, string paramName)
    {
        if (!origin.IsAbsoluteUri || origin.AbsolutePath != "/" ||
            origin.UserInfo.Length != 0 || origin.Query.Length != 0 || origin.Fragment.Length != 0 ||
            (origin.Scheme != Uri.UriSchemeHttps && !(origin.Scheme == Uri.UriSchemeHttp && origin.IsLoopback)))
            throw new ArgumentException("Use an HTTPS S3 origin root; HTTP is allowed only on loopback.", paramName);
    }

    private static bool OriginsEqual(Uri left, Uri right) =>
        string.Equals(left.Scheme, right.Scheme, StringComparison.OrdinalIgnoreCase) &&
        string.Equals(left.IdnHost, right.IdnHost, StringComparison.OrdinalIgnoreCase) &&
        left.Port == right.Port;

    private static bool IsStandardAwsS3Origin(Uri endpoint, string region, string suffix)
    {
        if (endpoint.Scheme != Uri.UriSchemeHttps || !endpoint.IsDefaultPort) return false;
        string host = endpoint.DnsSafeHost;
        return host == $"s3.{region}.{suffix}" ||
            host == $"s3-fips.{region}.{suffix}" ||
            host == $"s3.dualstack.{region}.{suffix}" ||
            host == $"s3-fips.dualstack.{region}.{suffix}";
    }

    internal static bool IsDedicatedS3TablesBucket(string bucket)
    {
        const string suffix = "--table-s3";
        if (bucket.Length is < 14 or > 63 || !bucket.EndsWith(suffix, StringComparison.Ordinal))
            return false;
        ReadOnlySpan<char> stem = bucket.AsSpan(0, bucket.Length - suffix.Length);
        if (stem.Length == 0 || !char.IsAsciiLetterLower(stem[0]) && !char.IsAsciiDigit(stem[0]))
            return false;
        if (!char.IsAsciiLetterLower(stem[^1]) && !char.IsAsciiDigit(stem[^1]))
            return false;
        foreach (char c in stem)
        {
            if (!(c is >= 'a' and <= 'z' or >= '0' and <= '9' or '-'))
                return false;
        }
        return true;
    }

    internal static bool IsDedicatedS3TablesLocation(string location)
    {
        try { return IsDedicatedS3TablesBucket(ParseGrantPrefix(location).Bucket); }
        catch { return false; }
    }

    internal static IcebergS3LocationGrant ParseGrantPrefix(string text)
    {
        if (string.IsNullOrEmpty(text) || !text.StartsWith("s3://", StringComparison.Ordinal) ||
            text.IndexOfAny(['%', '\\', '?', '#', '@']) >= 0 || text.Any(char.IsControl))
            throw new UnauthorizedAccessException("Vended S3 prefix must be a canonical s3:// URI.");
        string normalized = text.EndsWith('/') ? text : text + "/";
        var (bucket, key) = IcebergHttpHelper.ParseS3Location(normalized, allowEmptyKey: true);
        if (key.Length > 0 && !key.EndsWith('/')) key += "/";
        return new(bucket, key);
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
        TimeSpan refreshMargin, TimeProvider clock, string? expectedTableUuid, string? expectedLocation,
        string expectedRegion, Uri? fallbackEndpoint, Uri? trustedS3Origin, bool pinRegion) : IIcebergS3CredentialProvider, IDisposable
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
                var reloaded = await catalog.FetchVendedCredentialsAsync(identifier, expectedTableUuid,
                    expectedLocation, expectedRegion, fallbackEndpoint, trustedS3Origin, pinRegion, cancellationToken).ConfigureAwait(false);
                Volatile.Write(ref current, reloaded.Credentials);
                Volatile.Write(ref invalidated, 0);
                return reloaded.Credentials;
            }
            finally { gate.Release(); }
        }

        public ValueTask InvalidateAsync(CancellationToken cancellationToken = default)
        {
            Volatile.Write(ref invalidated, 1);
            return ValueTask.CompletedTask;
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref disposed, 1) != 0) return;
            gate.Dispose();
            catalog.ReleaseRef();
        }
    }
}
