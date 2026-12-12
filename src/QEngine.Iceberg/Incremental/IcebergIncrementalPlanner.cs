using System.Globalization;
using System.Runtime.CompilerServices;

namespace QEngine.Iceberg;

/// <summary>An exclusive/inclusive append range tied to one immutable table metadata revision.</summary>
public sealed record IcebergAppendRange(
    IcebergScanPin Pin,
    long FromSnapshotIdExclusive,
    long ToSnapshotIdInclusive,
    string Reference,
    IReadOnlyList<long> SnapshotIds)
{
    public bool IsEmpty => FromSnapshotIdExclusive == ToSnapshotIdInclusive;
}

/// <summary>
/// Validates a complete retained ancestry before reading manifests. Never advances a consumer
/// over a missing ancestor, a divergent branch, or an operation that requires a full refresh.
/// </summary>
public sealed class IcebergIncrementalPlanner
{
    private readonly IcebergScanPlanner scanPlanner;

    public IcebergIncrementalPlanner(IcebergPlanningLimits? limits = null, IcebergManifestReadOptions? manifestOptions = null) =>
        scanPlanner = new IcebergScanPlanner(limits, manifestOptions);

    public IcebergAppendRange BindAppendRange(IcebergTable table, string expectedTableUuid,
        long fromSnapshotIdExclusive, long toSnapshotIdInclusive, string reference = "main")
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentException.ThrowIfNullOrWhiteSpace(reference);
        if (fromSnapshotIdExclusive <= 0 || toSnapshotIdInclusive <= 0)
            throw new ArgumentOutOfRangeException(nameof(fromSnapshotIdExclusive), "Append range endpoints must be positive snapshot IDs.");
        if (!Guid.TryParse(expectedTableUuid, out var expectedUuid) || !Guid.TryParse(table.Metadata.TableUuid, out var actualUuid) || expectedUuid != actualUuid)
            throw new InvalidDataException("Append range table identity (UUID) changed; a full refresh is required.");
        var snapshots = table.Metadata.Snapshots.ToDictionary(snapshot => snapshot.SnapshotId);
        if (!snapshots.ContainsKey(fromSnapshotIdExclusive) || !snapshots.TryGetValue(toSnapshotIdInclusive, out var end))
            throw new KeyNotFoundException("An append range ancestry endpoint is missing or expired; a full refresh is required.");
        if (!table.Metadata.References.TryGetValue(reference, out var selectedRef))
            throw new KeyNotFoundException($"Iceberg reference '{reference}' does not exist.");
        // Stop exactly at the retained bound. Expired ancestors before either bound are irrelevant.
        Walk(selectedRef.SnapshotId, toSnapshotIdInclusive, snapshots, null);
        List<IcebergSnapshot> changes = [];
        Walk(end.SnapshotId, fromSnapshotIdExclusive, snapshots, changes);
        foreach (var snapshot in changes) ValidateAppend(snapshot);
        changes.Reverse();
        var ids = Array.AsReadOnly(changes.Select(snapshot => snapshot.SnapshotId).ToArray());
        return new IcebergAppendRange(IcebergScanPin.Create(table, snapshotId: toSnapshotIdInclusive),
            fromSnapshotIdExclusive, toSnapshotIdInclusive, reference, ids);
    }

    public async IAsyncEnumerable<IcebergScanTask> PlanAppendAsync(IcebergTable table, string expectedTableUuid,
        long fromSnapshotIdExclusive, long toSnapshotIdInclusive, string reference = "main",
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var range = BindAppendRange(table, expectedTableUuid, fromSnapshotIdExclusive, toSnapshotIdInclusive, reference);
        if (range.IsEmpty) yield break;
        var addedSnapshots = range.SnapshotIds.ToHashSet();
        // The endpoint is authoritative. A manifest rewrite may turn an appended file into an
        // EXISTING entry while preserving its adding snapshot; filtering only ADDED loses rows.
        // Use the ordinary scan contract so older deletes still bind to explicitly older data ages.
        await foreach (var task in scanPlanner.PlanAsync(table, snapshotId: toSnapshotIdInclusive,
            cancellationToken: cancellationToken).ConfigureAwait(false))
            if (addedSnapshots.Contains(task.Data.SnapshotId)) yield return task;
    }

    public async IAsyncEnumerable<IcebergScanTask> PlanAppendAsync(IcebergTable table, IcebergAppendRange range,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(range);
        cancellationToken.ThrowIfCancellationRequested();
        if (range.Pin.MetadataLocation != table.MetadataLocation || range.Pin.MetadataSha256 != table.MetadataSha256 ||
            range.Pin.SnapshotId != range.ToSnapshotIdInclusive)
            throw new InvalidDataException("Append range pin does not match the immutable table revision.");
        var rebound = BindAppendRange(table, range.Pin.TableUuid, range.FromSnapshotIdExclusive, range.ToSnapshotIdInclusive, range.Reference);
        if (range.Pin.SchemaId != rebound.Pin.SchemaId || !range.SnapshotIds.SequenceEqual(rebound.SnapshotIds))
            throw new InvalidDataException("Append range ancestry or schema differs from its immutable pin.");
        await foreach (var task in PlanAppendAsync(table, range.Pin.TableUuid, range.FromSnapshotIdExclusive,
            range.ToSnapshotIdInclusive, range.Reference, cancellationToken).ConfigureAwait(false)) yield return task;
    }

    private static void Walk(long tip, long stop, IReadOnlyDictionary<long, IcebergSnapshot> snapshots, List<IcebergSnapshot>? changes)
    {
        HashSet<long> seen = [];
        while (tip != stop)
        {
            if (!seen.Add(tip)) throw new InvalidDataException("Cyclic Iceberg append ancestry.");
            if (!snapshots.TryGetValue(tip, out var current))
                throw new InvalidOperationException("Append ancestry is expired before its bound; a full refresh is required.");
            changes?.Add(current);
            if (current.ParentSnapshotId is not { } parent)
                throw new InvalidOperationException("Append bounds are outside the selected ancestry; a full refresh is required.");
            tip = parent;
        }
    }

    private static void ValidateAppend(IcebergSnapshot snapshot)
    {
        if (!snapshot.Summary.TryGetValue("operation", out var operation) || operation != "append")
            throw new InvalidOperationException("Non-append Iceberg history requires a full refresh.");
        foreach (string key in new[] { "deleted-data-files", "added-delete-files", "removed-delete-files" })
        {
            if (!snapshot.Summary.TryGetValue(key, out var text)) continue;
            if (!long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out long count))
                throw new InvalidDataException($"Invalid Iceberg append summary count '{key}'.");
            if (count != 0) throw new InvalidOperationException("Iceberg data removals or delete changes require a full refresh.");
        }
    }
}
