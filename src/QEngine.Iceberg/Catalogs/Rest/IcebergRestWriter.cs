using System.Security.Cryptography;
using System.Text.Json;

namespace QEngine.Iceberg;

/// <summary>Conditional REST publication to one explicitly authorized existing S3 table.</summary>
public sealed partial class IcebergRestWriter : IIcebergMergeCatalog, IDisposable
{
    private sealed record Grant(string Uri, string Warehouse, string[] Identifier, string TableUuid, string Location);
    private readonly Grant grant;
    private readonly IcebergRemoteReadContext context;
    private readonly IcebergRestCatalog catalog;
    private readonly IcebergRestJournal journal;
    private readonly string target;
    private readonly long stageLimit;

    private IcebergRestWriter(Grant grant, IcebergRemoteReadContext context, IcebergRestCatalog catalog,
        IcebergRestJournal journal, long stageLimit)
    {
        this.grant = grant;
        this.context = context;
        this.catalog = catalog;
        this.journal = journal;
        this.stageLimit = stageLimit;
        target = Digest(grant);
    }

    public static Task<IcebergRestWriter> OpenAsync(IcebergRemoteReadSettings settings,
        IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces, CancellationToken token) =>
        OpenCoreAsync(settings, identifier, grantedNamespaces, false, token);

    private static async Task<IcebergRestWriter> OpenCoreAsync(IcebergRemoteReadSettings settings,
        IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces, bool inspection, CancellationToken token)
    {
        string? serialized = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_REST_WRITE_TABLE");
        if (serialized is null || serialized.Length > 16_384 ||
            JsonSerializer.Deserialize<Grant>(serialized, JsonSerializerOptions.Web) is not { } grant ||
            settings.GlueCatalogId is not null || settings.Storage is not IcebergRemoteS3Storage s3 ||
            s3.LogicalPrefix is not null || s3.StoragePrefix is not null || grant.Uri != settings.Uri ||
            string.IsNullOrEmpty(grant.Warehouse) || grant.Warehouse != settings.Warehouse ||
            grant.Identifier is null || !grant.Identifier.SequenceEqual(identifier) || identifier.Count < 2 ||
            !grantedNamespaces.Contains(string.Join('.', identifier.SkipLast(1))) ||
            !Guid.TryParseExact(grant.TableUuid, "D", out _) || string.IsNullOrEmpty(grant.Location) ||
            !grant.Location.StartsWith("s3://", StringComparison.Ordinal) || grant.Location.EndsWith('/') ||
            !s3.AllowedLocations.Any(prefix => (grant.Location + "/").StartsWith(prefix, StringComparison.Ordinal)))
            throw new UnauthorizedAccessException("REST publication requires a host-granted table, namespace and S3 location.");
        var journal = new IcebergRestJournal(readOnly: inspection);
        var context = IcebergRemoteReadFactory.Open(settings);
        try
        {
            var rest = await context.ConnectCatalogAsync(token).ConfigureAwait(false);
            try
            {
                if (!inspection) rest.RequireCommit();
                return new(grant, context, rest, journal, s3.MaxScratchBytes);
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

    private async Task<IcebergTable> LoadAsync(CancellationToken token)
    {
        var table = await catalog.LoadTableAsync(grant.Identifier, token).ConfigureAwait(false);
        if (table.Metadata.TableUuid != grant.TableUuid || table.Metadata.Location != grant.Location)
            throw new IcebergConflictException("Remote table identity or location changed.");
        return table;
    }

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
        return snapshot is not null && snapshot.ManifestList == intent.ManifestList &&
            new IcebergInspection(table.Metadata).InspectSnapshot(snapshot.SnapshotId).Snapshot?.IsCurrentAncestor == true &&
            snapshot.Summary.TryGetValue("qengine.commit-id", out string? id) && id == operation.ToString("D") &&
            snapshot.Summary.TryGetValue("qengine.input-sha256", out string? digest) && digest == intent.Fingerprint;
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

    public void Dispose()
    {
        catalog.Dispose();
        context.Dispose();
    }
}
