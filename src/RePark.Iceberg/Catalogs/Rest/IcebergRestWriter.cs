using System.Security.Cryptography;
using System.Text.Json;

namespace RePark.Iceberg;

/// <summary>Conditional REST publication to one explicitly authorized existing S3 table.</summary>
public sealed partial class IcebergRestWriter : IIcebergMergeCatalog, IIcebergDeleteCatalog, IDisposable
{
    private sealed record Grant(string Uri, string Warehouse, string[] Identifier, string TableUuid, string Location);
    private readonly Grant grant;
    private readonly IcebergRemoteReadContext context;
    private readonly IcebergRestCatalog catalog;
    private readonly IcebergRestJournal journal;
    private readonly string target;
    private readonly long stageLimit;
    private readonly IReadOnlyDictionary<string, string>? initialProperties;

    private IcebergRestWriter(Grant grant, IcebergRemoteReadContext context, IcebergRestCatalog catalog,
        IcebergRestJournal journal, long stageLimit, IReadOnlyDictionary<string, string>? initialProperties = null)
    {
        this.grant = grant;
        this.context = context;
        this.catalog = catalog;
        this.journal = journal;
        this.stageLimit = stageLimit;
        this.initialProperties = initialProperties;
        target = Digest(grant);
    }

    public static Task<IcebergRestWriter> OpenAsync(IcebergRemoteReadSettings settings,
        IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces, CancellationToken token) =>
        OpenCoreAsync(settings, identifier, grantedNamespaces, false, token);

    private static async Task<IcebergRestWriter> OpenCoreAsync(IcebergRemoteReadSettings settings,
        IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces, bool inspection, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(settings);
        if (settings.Storage is not IcebergRemoteS3Storage s3 || s3.LogicalPrefix is not null || s3.StoragePrefix is not null)
            throw new UnauthorizedAccessException("REST publication requires direct native S3 storage without prefix remapping.");
        if (identifier is null || identifier.Count < 2 ||
            !IcebergRemoteReadFactory.IsNamespaceAuthorized(string.Join('.', identifier.SkipLast(1)), grantedNamespaces))
            throw new UnauthorizedAccessException("REST publication requires an authorized namespace grant.");

        string? serialized = ReParkEnv.Get("REPARK_ICEBERG_REST_WRITE_TABLE");
        Grant? grant = null;
        if (serialized is not null)
        {
            if (serialized.Length > 16_384 ||
                JsonSerializer.Deserialize<Grant>(serialized, JsonSerializerOptions.Web) is not { } parsed ||
                (settings.GlueCatalogId is not null && !settings.GlueUseRest) ||
                parsed.Uri != settings.Uri ||
                string.IsNullOrEmpty(parsed.Warehouse) ||
                parsed.Warehouse != (settings.S3TableBucketArn ?? settings.Warehouse ?? settings.GlueCatalogId) ||
                parsed.Identifier is null || !parsed.Identifier.SequenceEqual(identifier) ||
                !Guid.TryParseExact(parsed.TableUuid, "D", out _) || string.IsNullOrEmpty(parsed.Location) ||
                !parsed.Location.StartsWith("s3://", StringComparison.Ordinal) || parsed.Location.EndsWith('/'))
                throw new UnauthorizedAccessException("REST publication requires a host-granted table, namespace and S3 location.");
            if (!settings.RequestVendedCredentials &&
                !s3.AllowedLocations.Any(prefix => (parsed.Location + "/").StartsWith(prefix, StringComparison.Ordinal)))
                throw new UnauthorizedAccessException("REST publication requires a host-granted table, namespace and S3 location.");
            grant = parsed;
        }
        else if (settings.S3TableBucketArn is not null || (settings.GlueCatalogId is not null && settings.GlueUseRest) ||
            string.Equals(ReParkEnv.Get("REPARK_ICEBERG_REMOTE_CATALOG_WRITE"), "1", StringComparison.Ordinal))
        {
            if (!inspection)
                IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(identifier, grantedNamespaces);
        }
        else
        {
            throw new UnauthorizedAccessException("REST publication requires a host-granted table, namespace and S3 location.");
        }

        var journal = new IcebergRestJournal(readOnly: inspection);
        var context = IcebergRemoteReadFactory.Open(settings);
        try
        {
            var rest = await context.ConnectCatalogAsync(token, allowImplicitWriteEndpoints: !inspection).ConfigureAwait(false);
            try
            {
                if (!inspection) rest.RequireCommit();
                IReadOnlyDictionary<string, string>? loadedProps = null;
                if (grant is null)
                {
                    var (loadedTable, _) = await context.LoadTableWithWriteStorageAsync(identifier, token).ConfigureAwait(false);
                    loadedProps = loadedTable.Metadata.Properties;
                    string loc = loadedTable.Metadata.Location.TrimEnd('/');
                    if (!settings.RequestVendedCredentials &&
                        !(settings.S3TableBucketArn is not null && IcebergRestCatalog.IsDedicatedS3TablesLocation(loc)))
                        IcebergRemoteReadFactory.RequireAllowedS3Location(loc, s3);
                    string warehouse = settings.S3TableBucketArn ?? settings.GlueCatalogId ?? settings.Warehouse ?? "";
                    grant = new Grant(settings.Uri, warehouse, identifier.ToArray(), loadedTable.Metadata.TableUuid, loc);
                }
                return new(grant, context, rest, journal, s3.MaxScratchBytes, loadedProps);
            }
            catch { rest.Dispose(); throw; }
        }
        catch { context.Dispose(); throw; }
    }

    private static string Digest<T>(T value) =>
        Convert.ToHexStringLower(SHA256.HashData(JsonSerializer.SerializeToUtf8Bytes(value)));

    private void RequireTarget(IReadOnlyList<string> identifier, string? expectedUuid, Guid operation)
    {
        if (operation == Guid.Empty || !identifier.SequenceEqual(grant.Identifier) || expectedUuid != grant.TableUuid)
            throw new IcebergConflictException("Remote write requires the authorized target and expected table UUID.");
    }

    private async Task<(IcebergTable Table, IcebergS3FileIO Storage)> LoadForWriteAsync(CancellationToken token)
    {
        var (table, storage) = await context.LoadTableWithWriteStorageAsync(grant.Identifier, token).ConfigureAwait(false);
        if (table.Metadata.TableUuid != grant.TableUuid ||
            !string.Equals(table.Metadata.Location.TrimEnd('/'), grant.Location.TrimEnd('/'), StringComparison.Ordinal))
            throw new IcebergConflictException("Remote table identity or location changed.");
        return (table, storage);
    }

    private async Task<IcebergTable> LoadAsync(CancellationToken token) =>
        (await LoadForWriteAsync(token).ConfigureAwait(false)).Table;

    /// <summary>Reconcile against an existing journal without initializing a writer or requiring a commit endpoint.</summary>
    public static async Task<IcebergWriteReceipt?> ReconcileAsync(IcebergRemoteReadSettings settings,
        IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces, Guid operation,
        CancellationToken cancellationToken = default)
    {
        if (operation == Guid.Empty) throw new ArgumentException("Expected a nonempty operation UUID.", nameof(operation));
        using var observer = await OpenCoreAsync(settings, identifier, grantedNamespaces, true, cancellationToken)
            .ConfigureAwait(false);
        return await observer.ReconcileAsync(operation, cancellationToken).ConfigureAwait(false);
    }

    public async Task<IcebergWriteReceipt?> ReconcileAsync(Guid operation, CancellationToken token)
    {
        var intent = ReadIntent(operation);
        if (intent is null) return null;
        return await ReconcileIntentAsync(operation, intent, token).ConfigureAwait(false);
    }

    private async Task<IcebergWriteReceipt> ReconcileIntentAsync(Guid operation,
        IcebergRestJournal.Intent intent, CancellationToken token)
    {
        try
        {
            var table = await LoadAsync(token).ConfigureAwait(false);
            if (!HasProof(table, operation, intent))
                throw new InvalidDataException("No matching retained REST publication proof.");
            return intent.Receipt with { Replayed = true };
        }
        catch (Exception error) { throw new IcebergCommitUnknownException(operation, error); }
    }

    private static bool HasProof(IcebergTable table, Guid operation, IcebergRestJournal.Intent intent)
    {
        var snapshot = table.Metadata.Snapshots.SingleOrDefault(s => s.SnapshotId == intent.Receipt.SnapshotId);
        if (snapshot is null || snapshot.ManifestList != intent.ManifestList) return false;
        bool reachable = (table.Metadata.CurrentSnapshotId is long mainHead &&
                IcebergRefOperations.IsAncestor(table.Metadata, snapshot.SnapshotId, mainHead)) ||
            table.Metadata.References.Values.Any(r => r.Type == "branch" &&
                IcebergRefOperations.IsAncestor(table.Metadata, snapshot.SnapshotId, r.SnapshotId));
        return reachable &&
            (snapshot.Summary.TryGetValue("repark.commit-id", out string? id) || snapshot.Summary.TryGetValue("qengine.commit-id", out id)) && id == operation.ToString("D") &&
            (snapshot.Summary.TryGetValue("repark.input-sha256", out string? digest) || snapshot.Summary.TryGetValue("qengine.input-sha256", out digest)) && digest == intent.Fingerprint;
    }

    private async Task<IcebergWriteReceipt?> ReplayAsync(Guid operation, string fingerprint, CancellationToken token)
    {
        var intent = ReadIntent(operation);
        if (intent is null) return null;
        if (intent.Fingerprint != fingerprint) throw new IcebergConflictException("REST operation input changed.");
        return await ReconcileIntentAsync(operation, intent, token).ConfigureAwait(false);
    }

    // Map only local evidence failures. Grant errors, conflicts and remote failures keep their own contract.
    private static bool JournalReadFailed(Exception error) =>
        error is Microsoft.Data.Sqlite.SqliteException or InvalidDataException or InvalidCastException or JsonException;

    private IcebergRestJournal.Intent? ReadIntent(Guid operation)
    {
        IcebergRestJournal.Intent? intent;
        try { intent = journal.Read(operation); }
        catch (Exception error) when (JournalReadFailed(error))
        {
            throw new IcebergCommitUnknownException(operation, error);
        }
        if (intent is not null && (intent.Target != target || intent.Receipt.OperationId != operation ||
            intent.Receipt.TableUuid != grant.TableUuid))
            throw new IcebergConflictException("Operation belongs to another REST target.");
        return intent;
    }

    internal async Task<string?> TryGetWritePropertyAsync(string key, Guid operationId, CancellationToken token)
    {
        try
        {
            if (operationId != Guid.Empty && ReadIntent(operationId) is { } existing && existing.Receipt.Kind != "delete")
                return null;
            if (initialProperties is not null)
                return initialProperties.TryGetValue(key, out string? v) ? v : null;
            var (prior, _) = await LoadForWriteAsync(token).ConfigureAwait(false);
            return prior.Metadata.Properties.TryGetValue(key, out string? loaded) ? loaded : null;
        }
        catch { return null; }
    }

    public void Dispose()
    {
        catalog.Dispose();
        context.Dispose();
    }
}
