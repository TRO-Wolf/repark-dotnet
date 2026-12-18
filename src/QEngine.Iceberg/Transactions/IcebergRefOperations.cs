using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

public sealed record IcebergRefOptions(
    int? MinSnapshotsToKeep = null,
    long? MaxSnapshotAgeMs = null,
    long? MaxRefAgeMs = null);

public static class IcebergRefOperations
{
    public static IcebergTableMetadata CreateBranch(IcebergTableMetadata metadata, string name, long snapshotId,
        IcebergRefOptions? options = null) =>
        SetRef(metadata, name, "branch", snapshotId, allowReplace: false, options);

    public static IcebergTableMetadata ReplaceBranch(IcebergTableMetadata metadata, string name, long snapshotId,
        IcebergRefOptions? options = null) =>
        SetRef(metadata, name, "branch", snapshotId, allowReplace: true, options);

    public static IcebergTableMetadata DropBranch(IcebergTableMetadata metadata, string name, bool ifExists = false) =>
        RemoveRef(metadata, name, expectedType: "branch", ifExists);

    public static IcebergTableMetadata CreateTag(IcebergTableMetadata metadata, string name, long snapshotId,
        long? maxRefAgeMs = null) =>
        SetRef(metadata, name, "tag", snapshotId, allowReplace: false, new IcebergRefOptions(MaxRefAgeMs: maxRefAgeMs));

    public static IcebergTableMetadata ReplaceTag(IcebergTableMetadata metadata, string name, long snapshotId,
        long? maxRefAgeMs = null) =>
        SetRef(metadata, name, "tag", snapshotId, allowReplace: true, new IcebergRefOptions(MaxRefAgeMs: maxRefAgeMs));

    public static IcebergTableMetadata DropTag(IcebergTableMetadata metadata, string name, bool ifExists = false) =>
        RemoveRef(metadata, name, expectedType: "tag", ifExists);

    public static IcebergTableMetadata FastForward(IcebergTableMetadata metadata, string fromBranch, string toBranch)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ValidateRefName(fromBranch);
        ValidateRefName(toBranch);
        if (!metadata.References.TryGetValue(toBranch, out var targetRef) || targetRef.Type != "branch")
            throw new KeyNotFoundException($"Iceberg source branch '{toBranch}' does not exist.");

        long? fromId = fromBranch == "main"
            ? metadata.CurrentSnapshotId
            : metadata.References.TryGetValue(fromBranch, out var existing)
                ? (existing.Type == "branch" ? existing.SnapshotId : throw new IcebergConflictException($"Ref '{fromBranch}' is not a branch."))
                : null;

        if (fromId.HasValue && fromId.Value == targetRef.SnapshotId)
            return metadata;
        if (fromId.HasValue && !IsAncestor(metadata, fromId.Value, targetRef.SnapshotId))
            throw new IcebergConflictException($"Cannot fast-forward branch '{fromBranch}' (snapshot {fromId.Value}) to non-descendant branch '{toBranch}' (snapshot {targetRef.SnapshotId}).");

        return SetRef(metadata, fromBranch, "branch", targetRef.SnapshotId, allowReplace: true,
            metadata.References.TryGetValue(fromBranch, out var prev)
                ? new IcebergRefOptions(prev.MinSnapshotsToKeep, prev.MaxSnapshotAgeMs, prev.MaxRefAgeMs) : null);
    }

    public static IcebergTableMetadata RollbackToSnapshot(IcebergTableMetadata metadata, long targetSnapshotId,
        string branchName = "main", bool requireAncestor = true)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ValidateRefName(branchName);
        if (!metadata.Snapshots.Any(s => s.SnapshotId == targetSnapshotId))
            throw new KeyNotFoundException($"Iceberg snapshot {targetSnapshotId} does not exist.");

        long? currentId = branchName == "main"
            ? metadata.CurrentSnapshotId
            : metadata.References.TryGetValue(branchName, out var existing) && existing.Type == "branch"
                ? existing.SnapshotId
                : throw new KeyNotFoundException($"Iceberg branch '{branchName}' does not exist.");

        if (currentId == targetSnapshotId) return metadata;
        if (requireAncestor && currentId.HasValue && !IsAncestor(metadata, targetSnapshotId, currentId.Value))
            throw new IcebergConflictException($"Snapshot {targetSnapshotId} is not an ancestor of branch '{branchName}' head {currentId.Value}.");

        var prevOpts = metadata.References.TryGetValue(branchName, out var prev)
            ? new IcebergRefOptions(prev.MinSnapshotsToKeep, prev.MaxSnapshotAgeMs, prev.MaxRefAgeMs) : null;
        return SetRef(metadata, branchName, "branch", targetSnapshotId, allowReplace: true, prevOpts);
    }

    public static IcebergTableMetadata RollbackToTimestamp(IcebergTableMetadata metadata, long timestampMs,
        string branchName = "main")
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ValidateRefName(branchName);
        long? currentId = branchName == "main"
            ? metadata.CurrentSnapshotId
            : metadata.References.TryGetValue(branchName, out var existing) && existing.Type == "branch"
                ? existing.SnapshotId
                : throw new KeyNotFoundException($"Iceberg branch '{branchName}' does not exist.");
        if (!currentId.HasValue)
            throw new InvalidOperationException($"Branch '{branchName}' has no current snapshot to roll back.");

        var byId = metadata.Snapshots.ToDictionary(s => s.SnapshotId);
        var visited = new HashSet<long>();
        long? cursor = currentId;
        while (cursor.HasValue && visited.Add(cursor.Value) && byId.TryGetValue(cursor.Value, out var snap))
        {
            if (snap.TimestampMs <= timestampMs)
                return RollbackToSnapshot(metadata, snap.SnapshotId, branchName, requireAncestor: true);
            cursor = snap.ParentSnapshotId;
        }
        throw new InvalidOperationException($"No ancestor snapshot exists on branch '{branchName}' at or before timestamp {timestampMs}.");
    }

    public static JsonObject BuildSetRefUpdate(string name, string type, long snapshotId, IcebergRefOptions? options = null)
    {
        ValidateRefName(name);
        ValidateOptions(type, options);
        var update = new JsonObject
        {
            ["action"] = "set-snapshot-ref",
            ["ref-name"] = name,
            ["type"] = type,
            ["snapshot-id"] = snapshotId
        };
        if (options?.MinSnapshotsToKeep is int minKeep) update["min-snapshots-to-keep"] = minKeep;
        if (options?.MaxSnapshotAgeMs is long maxAge) update["max-snapshot-age-ms"] = maxAge;
        if (options?.MaxRefAgeMs is long refAge) update["max-ref-age-ms"] = refAge;
        return update;
    }

    public static JsonObject BuildRemoveRefUpdate(string name)
    {
        ValidateRefName(name);
        if (name == "main") throw new ArgumentException("Cannot remove the 'main' branch.", nameof(name));
        return new JsonObject { ["action"] = "remove-snapshot-ref", ["ref-name"] = name };
    }

    public static IcebergTableMetadata CherryPick(IcebergTableMetadata metadata, long snapshotId)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        var target = metadata.Snapshots.SingleOrDefault(s => s.SnapshotId == snapshotId)
            ?? throw new KeyNotFoundException($"Iceberg snapshot {snapshotId} does not exist.");
        if (metadata.CurrentSnapshotId == snapshotId) return metadata;
        if (metadata.CurrentSnapshotId.HasValue && IsAncestor(metadata, snapshotId, metadata.CurrentSnapshotId.Value))
            throw new IcebergConflictException($"Snapshot {snapshotId} is already an ancestor of 'main'.");
        if (!target.Summary.TryGetValue("operation", out string? op) || op != "append")
            throw new IcebergConflictException("Cherry-pick requires an append snapshot.");
        // Fast-forward cleanly when main is already the parent of the staged snapshot.
        if (target.ParentSnapshotId == metadata.CurrentSnapshotId)
            return SetRef(metadata, "main", "branch", snapshotId, allowReplace: true,
                metadata.References.TryGetValue("main", out var prev)
                    ? new IcebergRefOptions(prev.MinSnapshotsToKeep, prev.MaxSnapshotAgeMs, prev.MaxRefAgeMs) : null);
        throw new IcebergConflictException(
            $"Cannot fast-forward cherry-pick snapshot {snapshotId} whose parent ({target.ParentSnapshotId}) differs from current main ({metadata.CurrentSnapshotId}).");
    }

    public static bool IsAncestor(IcebergTableMetadata metadata, long candidateAncestorId, long descendantId)
    {
        if (candidateAncestorId == descendantId) return true;
        var byId = metadata.Snapshots.ToDictionary(s => s.SnapshotId);
        var visited = new HashSet<long>();
        long? cursor = descendantId;
        while (cursor.HasValue && visited.Add(cursor.Value) && byId.TryGetValue(cursor.Value, out var snap))
        {
            if (snap.ParentSnapshotId == candidateAncestorId) return true;
            cursor = snap.ParentSnapshotId;
        }
        return false;
    }

    private static IcebergTableMetadata SetRef(IcebergTableMetadata metadata, string name, string type, long snapshotId,
        bool allowReplace, IcebergRefOptions? options)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ValidateRefName(name);
        ValidateOptions(type, options);
        if (name == "main" && type != "branch")
            throw new ArgumentException("The 'main' reference must be a branch.", nameof(type));
        if (!metadata.Snapshots.Any(s => s.SnapshotId == snapshotId))
            throw new KeyNotFoundException($"Iceberg snapshot {snapshotId} does not exist.");

        if (metadata.References.TryGetValue(name, out var existing))
        {
            if (!allowReplace)
                throw new IcebergConflictException($"Iceberg reference '{name}' already exists.");
            if (existing.Type != type)
                throw new IcebergConflictException($"Iceberg reference '{name}' exists with type '{existing.Type}', not '{type}'.");
        }

        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        long now = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), checked(metadata.LastUpdatedMs + 1));
        if (metadata.SnapshotLog.Count > 0)
            now = Math.Max(now, metadata.SnapshotLog[^1].TimestampMs);
        root["last-updated-ms"] = now;
        var refs = (root["refs"] ??= new JsonObject()).AsObject();
        var refObj = new JsonObject
        {
            ["snapshot-id"] = snapshotId,
            ["type"] = type
        };
        if (options?.MinSnapshotsToKeep is int minKeep) refObj["min-snapshots-to-keep"] = minKeep;
        if (options?.MaxSnapshotAgeMs is long maxAge) refObj["max-snapshot-age-ms"] = maxAge;
        if (options?.MaxRefAgeMs is long refAge) refObj["max-ref-age-ms"] = refAge;
        refs[name] = refObj;

        if (name == "main")
        {
            root["current-snapshot-id"] = snapshotId;
            (root["snapshot-log"] ??= new JsonArray()).AsArray().Add(new JsonObject
            {
                ["timestamp-ms"] = now,
                ["snapshot-id"] = snapshotId
            });
        }
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    private static IcebergTableMetadata RemoveRef(IcebergTableMetadata metadata, string name, string expectedType, bool ifExists)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ValidateRefName(name);
        if (name == "main") throw new ArgumentException("Cannot drop the 'main' branch.", nameof(name));
        if (!metadata.References.TryGetValue(name, out var existing))
        {
            if (ifExists) return metadata;
            throw new KeyNotFoundException($"Iceberg {expectedType} '{name}' does not exist.");
        }
        if (existing.Type != expectedType)
            throw new IcebergConflictException($"Iceberg reference '{name}' is a {existing.Type}, not a {expectedType}.");

        var root = JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        root["last-updated-ms"] = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), checked(metadata.LastUpdatedMs + 1));
        root["refs"]?.AsObject().Remove(name);
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    private static void ValidateRefName(string name)
    {
        if (string.IsNullOrWhiteSpace(name) || name.Length > 255 || name.Any(char.IsControl))
            throw new ArgumentException("Invalid Iceberg reference name.", nameof(name));
    }

    private static void ValidateOptions(string type, IcebergRefOptions? options)
    {
        if (type is not ("branch" or "tag"))
            throw new ArgumentException($"Unsupported Iceberg reference type '{type}'.", nameof(type));
        if (options is null) return;
        if (type == "tag" && (options.MinSnapshotsToKeep.HasValue || options.MaxSnapshotAgeMs.HasValue))
            throw new ArgumentException("Iceberg tags cannot specify branch snapshot retention options.");
        if (options.MinSnapshotsToKeep is <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), "min-snapshots-to-keep must be positive.");
        if (options.MaxSnapshotAgeMs is <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), "max-snapshot-age-ms must be positive.");
        if (options.MaxRefAgeMs is <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), "max-ref-age-ms must be positive.");
    }
}
