namespace QEngine.Iceberg;

/// <summary>Per-version observations. Even a matching digest never authorizes removal or replay.</summary>
public sealed record IcebergRestObjectVersion(string VersionId, bool IsLatest, string State, long? Length, string? Sha256);
public sealed record IcebergRestObjectInventory(string Location, long ExpectedBytes, string ExpectedSha256,
    IReadOnlyList<IcebergRestObjectVersion> Versions);
public sealed record IcebergRestUploadAttempt(Guid AttemptId, string State, IReadOnlyList<IcebergRestObjectInventory> Objects);
public sealed record IcebergRestUploadInventory(Guid OperationId, string TableUuid, string TableLocation,
    string Publication, long? VerifiedSnapshotId, IReadOnlyList<IcebergRestUploadAttempt> Attempts);

public sealed partial class IcebergRestWriter
{
    /// <summary>Open an existing journal read-only, validate the grant and inspect retained S3 versions.
    /// A point-in-time observation is neither a writer fence nor a complete snapshot reference graph.</summary>
    public static async Task<IcebergRestUploadInventory> InspectUploadsAsync(IcebergRemoteReadSettings settings,
        IReadOnlyList<string> identifier, IReadOnlyList<string> grantedNamespaces, Guid operation,
        string expectedTableUuid, CancellationToken cancellationToken = default)
    {
        using var observer = await OpenCoreAsync(settings, identifier, grantedNamespaces, true, cancellationToken)
            .ConfigureAwait(false);
        observer.RequireTarget(identifier, expectedTableUuid, operation);
        IcebergRestJournal.Observation observation;
        try { observation = observer.journal.Observe(operation); }
        catch (Exception error) when (JournalReadFailed(error))
        {
            throw new IcebergCommitUnknownException(operation, error);
        }
        var intent = observation.Publication;
        if (intent is not null && (intent.Target != observer.target || intent.Receipt.TableUuid != expectedTableUuid ||
            intent.Receipt.OperationId != operation || intent.Receipt.SnapshotId is not > 0))
            throw new IcebergConflictException("Publication belongs to a different operation or table.");
        foreach (var entry in observation.Plans)
        {
            var plan = entry.Plan;
            if (plan.Target != observer.target || plan.TableUuid != expectedTableUuid ||
                plan.TableLocation != observer.grant.Location)
                throw new IcebergConflictException("Inventory belongs to a different REST grant.");
        }
        var table = await observer.LoadAsync(cancellationToken).ConfigureAwait(false);
        bool verified = intent is not null && !observation.Rejected && HasProof(table, operation, intent);
        string publication = intent is null ? "absent" : observation.Rejected ? "rejected" :
            verified ? "verified" : "unresolved";
        long budget = observer.stageLimit;
        int remainingVersions = 32_768;
        var storage = observer.context.WriteStorage;
        var attempts = new List<IcebergRestUploadAttempt>();
        foreach (var entry in observation.Plans)
        {
            var objects = new List<IcebergRestObjectInventory>();
            foreach (var item in entry.Plan.Objects)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var versions = new List<IcebergRestObjectVersion>();
                var listing = await storage.ListVersionsAsync(item.Location, cancellationToken).ConfigureAwait(false);
                foreach (var version in listing)
                {
                    if (--remainingVersions < 0)
                        throw new InvalidDataException("REST inventory exceeds the per-operation version limit.");
                    var identity = version.Object;
                    string? sha = null;
                    string state;
                    if (identity is null) state = "delete-marker";
                    else if (version.VersionId == "null") state = "unversioned";
                    else if (identity.Length != item.Length) state = "size-mismatch";
                    else if (identity.Length > budget) state = "over-budget";
                    else
                    {
                        budget -= identity.Length;
                        sha = await storage.HashVersionAsync(identity, cancellationToken).ConfigureAwait(false);
                        state = sha == item.Sha256 ? "matched" : "digest-mismatch";
                    }
                    versions.Add(new(version.VersionId, version.IsLatest, state, identity?.Length, sha));
                }
                objects.Add(new(item.Location, item.Length, item.Sha256, versions));
            }
            attempts.Add(new(entry.Plan.AttemptId, entry.Claimed ? "claimed" : entry.Abandoned ? "abandoned" :
                "unclaimed", objects));
        }
        return new(operation, expectedTableUuid, observer.grant.Location, publication,
            verified ? intent!.Receipt.SnapshotId : null, attempts);
    }
}
