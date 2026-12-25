using System.Globalization;

namespace QEngine.Iceberg;

public sealed record IcebergReferenceInfo(string Name, string Type, int? MinSnapshotsToKeep, long? MaxSnapshotAgeMs,
    long? MaxRefAgeMs);

public sealed record IcebergSnapshotInfo(long SnapshotId, long? ParentSnapshotId, long TimestampMs, long SequenceNumber,
    int? SchemaId, bool SchemaAvailable, bool IsCurrent, bool IsCurrentAncestor, bool? ParentRetained, bool LineageComplete,
    string Operation, IReadOnlyDictionary<string, long> Summary, IReadOnlyList<IcebergReferenceInfo> Refs);

public sealed record IcebergSnapshotInspection(string TableUuid, string Selector, string SchemaSource,
    IcebergSnapshotInfo? Snapshot, IcebergSchema Schema, IcebergSchema CurrentSchema, IReadOnlyList<long> Ancestors)
{
    public bool Explicit => Selector != "current";
    public bool LineageComplete => Snapshot?.LineageComplete ?? true;
}

/// <summary>Path-free snapshot history and lineage, derived from one immutable metadata revision.</summary>
public sealed class IcebergInspection
{
    private static readonly HashSet<string> Counters = new(StringComparer.Ordinal)
    {
        "added-data-files", "deleted-data-files", "added-delete-files", "removed-delete-files",
        "added-records", "deleted-records", "added-files-size", "removed-files-size", "changed-partition-count",
        "added-position-delete-files", "removed-position-delete-files", "added-equality-delete-files",
        "removed-equality-delete-files", "added-position-deletes", "removed-position-deletes", "added-equality-deletes",
        "removed-equality-deletes", "total-records", "total-files-size", "total-data-files", "total-delete-files",
        "total-position-deletes", "total-equality-deletes"
    };

    private readonly IcebergTableMetadata metadata;
    private readonly Dictionary<long, IcebergSnapshot> snapshots;
    private readonly Dictionary<int, IcebergSchema> schemas;
    private readonly HashSet<long> current;
    private readonly HashSet<long> complete = [];
    private readonly ILookup<long, IcebergReferenceInfo> references;

    public IcebergInspection(IcebergTableMetadata metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        this.metadata = metadata;
        schemas = metadata.Schemas.ToDictionary(s => s.SchemaId);
        snapshots = metadata.Snapshots.ToDictionary(s => s.SnapshotId);
        current = Lineage(metadata.CurrentSnapshotId).ToHashSet();
        // Upgraded v1 ancestors may all have sequence zero. Resolve each retained edge once.
        var visited = new HashSet<long>();
        var path = new List<long>();
        foreach (var snapshot in metadata.Snapshots)
        {
            path.Clear();
            long? cursor = snapshot.SnapshotId;
            while (cursor is long id && snapshots.TryGetValue(id, out var row) && visited.Add(id))
            {
                path.Add(id);
                cursor = row.ParentSnapshotId;
            }
            if (cursor is null || complete.Contains(cursor.Value)) complete.UnionWith(path);
        }
        references = metadata.References.OrderBy(pair => pair.Key, StringComparer.Ordinal)
            .ToLookup(pair => pair.Value.SnapshotId, pair => new IcebergReferenceInfo(pair.Key, pair.Value.Type,
                pair.Value.MinSnapshotsToKeep, pair.Value.MaxSnapshotAgeMs, pair.Value.MaxRefAgeMs));
    }

    public IReadOnlyList<IcebergSnapshotInfo> Snapshots() => metadata.Snapshots
        .OrderBy(s => s.TimestampMs).ThenBy(s => s.SnapshotId).Select(Info).ToArray();

    public IcebergSnapshotInspection InspectSnapshot(long? snapshotId = null, string? reference = null,
        long? asOfTimestampMs = null)
    {
        var selected = metadata.SelectSnapshot(snapshotId, reference, asOfTimestampMs);
        string selector = snapshotId.HasValue ? "snapshot_id" : reference is not null ? "ref" :
            asOfTimestampMs.HasValue ? "as_of_ms" : "current";
        bool historical = selector != "current" && (reference is null || metadata.References[reference].Type == "tag");
        var schema = historical && selected?.SchemaId is int id
            ? schemas.GetValueOrDefault(id) ?? throw new InvalidDataException("Historical Iceberg snapshot schema is unavailable.")
            : metadata.CurrentSchema;
        string source = !historical ? "current" : selected?.SchemaId is null ? "current_fallback" : "snapshot";
        return new(metadata.TableUuid, selector, source, selected is null ? null : Info(selected),
            schema, metadata.CurrentSchema, Lineage(selected?.ParentSnapshotId).ToArray());
    }

    private IEnumerable<long> Lineage(long? start)
    {
        while (start is long id && snapshots.TryGetValue(id, out var row))
        {
            yield return id;
            start = row.ParentSnapshotId;
        }
    }

    private IcebergSnapshotInfo Info(IcebergSnapshot snapshot)
    {
        var counts = new SortedDictionary<string, long>(StringComparer.Ordinal);
        foreach (var (name, value) in snapshot.Summary)
        {
            if (!Counters.Contains(name)) continue;
            if (value.Length == 0 || !value.All(char.IsAsciiDigit) ||
                !long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var count))
                throw new InvalidDataException("Invalid Iceberg snapshot summary count.");
            counts.Add(name, count);
        }
        var id = snapshot.SnapshotId;
        return new(id, snapshot.ParentSnapshotId, snapshot.TimestampMs, snapshot.SequenceNumber, snapshot.SchemaId,
            snapshot.SchemaId is null || schemas.ContainsKey(snapshot.SchemaId.Value), id == metadata.CurrentSnapshotId, current.Contains(id),
            snapshot.ParentSnapshotId is long parent ? snapshots.ContainsKey(parent) : null,
            complete.Contains(id), snapshot.Summary["operation"], counts, references[id].ToArray());
    }
}
