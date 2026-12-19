namespace QEngine.Iceberg;

public sealed record IcebergExpirationDryRunOptions(
    long OlderThanMs,
    int RetainLast = 1,
    IReadOnlyCollection<long>? PinnedSnapshotIds = null,
    int MaxSnapshots = 10_000,
    int MaxFileVisits = 1_000_000,
    long? NowMs = null);

public sealed record IcebergExpirationInventory(
    string TableUuid,
    string MetadataSha256,
    long OlderThanMs,
    int RetainLast,
    IReadOnlyList<long> RetainedSnapshotIds,
    IReadOnlyList<long> ExpirableSnapshotIds,
    int CandidateReclaimableDataFiles,
    long CandidateReclaimableDataBytes,
    int CandidateReclaimableDeleteFiles,
    long CandidateReclaimableDeleteBytes,
    int CandidateReclaimableManifests,
    long CandidateReclaimableManifestBytes,
    bool BlockedByActivity,
    IReadOnlyList<string> SafetyWarnings);

public sealed record IcebergOrphanDryRunOptions(
    long OlderThanMs,
    int MaxScannedFiles = 500_000,
    int MaxRevisions = 1_000);

public sealed record IcebergOrphanCandidate(string FilePath, long SizeBytes, long LastModifiedMs);

public sealed record IcebergOrphanInventory(
    string TableUuid,
    string MetadataSha256,
    long OlderThanMs,
    int ReachableFileCount,
    int ScannedFileCount,
    IReadOnlyList<IcebergOrphanCandidate> CandidateOrphans,
    long CandidateOrphanBytes,
    bool BlockedByActivity,
    IReadOnlyList<string> SafetyWarnings);

public sealed record IcebergExpirationExecutionResult(
    IcebergExpirationInventory Plan,
    bool Applied,
    int ExpiredSnapshotCount,
    int DeletedDataFiles,
    int DeletedDeleteFiles,
    int DeletedManifestFiles,
    long DeletedBytes,
    bool DelegatedToManagedMaintenance = false,
    string? ManagedMaintenanceMessage = null);

public sealed record IcebergOrphanExecutionResult(
    IcebergOrphanInventory Plan,
    bool Applied,
    int DeletedFiles,
    long DeletedBytes,
    bool DelegatedToManagedMaintenance = false,
    string? ManagedMaintenanceMessage = null);

internal sealed record IcebergExpirationDetailedPlan(
    IcebergExpirationInventory Inventory,
    IReadOnlyDictionary<string, long> ReclaimableData,
    IReadOnlyDictionary<string, long> ReclaimableDeletes,
    IReadOnlyDictionary<string, long> ReclaimableManifests);

/// <summary>Maintenance planners and metadata transforms for snapshot expiration and orphan cleanup.</summary>
public static class IcebergMaintenanceInventory
{
    public static async Task<IcebergExpirationInventory> PlanSnapshotExpirationAsync(
        IcebergTable table,
        IcebergExpirationDryRunOptions options,
        IcebergCatalogActivity? activity = null,
        IReadOnlyCollection<long>? catalogRegisteredSnapshotPins = null,
        CancellationToken cancellationToken = default) =>
        (await PlanSnapshotExpirationDetailedAsync(table, options, activity, catalogRegisteredSnapshotPins, cancellationToken)
            .ConfigureAwait(false)).Inventory;

    internal static async Task<IcebergExpirationDetailedPlan> PlanSnapshotExpirationDetailedAsync(
        IcebergTable table,
        IcebergExpirationDryRunOptions options,
        IcebergCatalogActivity? activity = null,
        IReadOnlyCollection<long>? catalogRegisteredSnapshotPins = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfNegative(options.RetainLast);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxSnapshots);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxFileVisits);
        cancellationToken.ThrowIfCancellationRequested();

        var metadata = table.Metadata;
        if (metadata.Snapshots.Count > options.MaxSnapshots)
            throw new InvalidDataException("Expiration dry-run snapshot limit exceeded.");

        var byId = metadata.Snapshots.ToDictionary(s => s.SnapshotId);
        var retained = new HashSet<long>();
        var warnings = new List<string>();
        bool blocked = CheckActivity(activity, warnings);

        if (metadata.CurrentSnapshotId is long currentId)
            retained.Add(currentId);

        // Protect explicit and catalog-registered reader pins.
        foreach (long pin in options.PinnedSnapshotIds ?? [])
            if (byId.ContainsKey(pin)) retained.Add(pin);
        foreach (long pin in catalogRegisteredSnapshotPins ?? [])
            if (byId.ContainsKey(pin)) retained.Add(pin);

        // Protect all ref heads and branch-level retention chains.
        long referenceNowMs = options.NowMs ?? Math.Max(options.OlderThanMs, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        foreach (var (refName, r) in metadata.References)
        {
            if (!byId.ContainsKey(r.SnapshotId)) continue;
            retained.Add(r.SnapshotId);
            if (r.Type != "branch") continue;
            int minKeep = r.MinSnapshotsToKeep ?? (refName == "main" ? options.RetainLast : 1);
            long ageCutoff = r.MaxSnapshotAgeMs.HasValue
                ? (referenceNowMs > r.MaxSnapshotAgeMs.Value ? referenceNowMs - r.MaxSnapshotAgeMs.Value : 0L)
                : options.OlderThanMs;
            ProtectBranchChain(byId, r.SnapshotId, Math.Max(1, minKeep), ageCutoff, retained);
        }

        // Protect main lineage even when refs["main"] is implicit.
        if (metadata.CurrentSnapshotId is long mainHead)
            ProtectBranchChain(byId, mainHead, Math.Max(1, options.RetainLast), options.OlderThanMs, retained);

        // Protect any snapshot newer than the cutoff timestamp.
        foreach (var snap in metadata.Snapshots)
            if (snap.TimestampMs >= options.OlderThanMs)
                retained.Add(snap.SnapshotId);

        var expirable = metadata.Snapshots
            .Where(s => !retained.Contains(s.SnapshotId))
            .Select(s => s.SnapshotId)
            .OrderBy(id => id)
            .ToArray();
        var retainedSorted = metadata.Snapshots
            .Where(s => retained.Contains(s.SnapshotId))
            .Select(s => s.SnapshotId)
            .OrderBy(id => id)
            .ToArray();

        if (expirable.Length == 0)
        {
            var emptyInv = new IcebergExpirationInventory(
                metadata.TableUuid, table.MetadataSha256, options.OlderThanMs, options.RetainLast,
                retainedSorted, expirable, 0, 0, 0, 0, 0, 0, blocked, warnings);
            return new IcebergExpirationDetailedPlan(emptyInv,
                new Dictionary<string, long>(StringComparer.Ordinal),
                new Dictionary<string, long>(StringComparer.Ordinal),
                new Dictionary<string, long>(StringComparer.Ordinal));
        }

        var retainedData = new HashSet<string>(StringComparer.Ordinal);
        var retainedDeletes = new HashSet<string>(StringComparer.Ordinal);
        var retainedManifests = new HashSet<string>(StringComparer.Ordinal);
        int visits = 0;

        foreach (long snapId in retainedSorted)
            await CollectSnapshotObjectsAsync(table, byId[snapId], retainedData, retainedDeletes, retainedManifests,
                null, null, null, options.MaxFileVisits, () => ++visits, cancellationToken).ConfigureAwait(false);

        var reclaimData = new Dictionary<string, long>(StringComparer.Ordinal);
        var reclaimDeletes = new Dictionary<string, long>(StringComparer.Ordinal);
        var reclaimManifests = new Dictionary<string, long>(StringComparer.Ordinal);

        foreach (long snapId in expirable)
            await CollectSnapshotObjectsAsync(table, byId[snapId], retainedData, retainedDeletes, retainedManifests,
                reclaimData, reclaimDeletes, reclaimManifests, options.MaxFileVisits, () => ++visits, cancellationToken).ConfigureAwait(false);

        var inv = new IcebergExpirationInventory(
            metadata.TableUuid, table.MetadataSha256, options.OlderThanMs, options.RetainLast,
            retainedSorted, expirable,
            reclaimData.Count, reclaimData.Values.Sum(),
            reclaimDeletes.Count, reclaimDeletes.Values.Sum(),
            reclaimManifests.Count, reclaimManifests.Values.Sum(),
            blocked, warnings);
        return new IcebergExpirationDetailedPlan(inv, reclaimData, reclaimDeletes, reclaimManifests);
    }

    public static IcebergTableMetadata BuildExpiredMetadata(IcebergTableMetadata metadata, IReadOnlyCollection<long> expiredSnapshotIds)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(expiredSnapshotIds);
        if (expiredSnapshotIds.Count == 0) return metadata;
        var expired = expiredSnapshotIds.ToHashSet();
        if (metadata.CurrentSnapshotId is long cur && expired.Contains(cur))
            throw new IcebergConflictException($"Cannot expire the current snapshot {cur}.");
        foreach (var (refName, r) in metadata.References)
            if (expired.Contains(r.SnapshotId))
                throw new IcebergConflictException($"Cannot expire snapshot {r.SnapshotId} referenced by '{refName}'.");

        var root = System.Text.Json.Nodes.JsonNode.Parse(metadata.RawJson.GetRawText())!.AsObject();
        long now = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), checked(metadata.LastUpdatedMs + 1));
        root["last-updated-ms"] = now;

        if (root["snapshots"] is System.Text.Json.Nodes.JsonArray snaps)
        {
            var kept = new System.Text.Json.Nodes.JsonArray();
            foreach (var item in snaps)
            {
                if (item is System.Text.Json.Nodes.JsonObject obj &&
                    obj["snapshot-id"]?.GetValue<long>() is long sid && expired.Contains(sid))
                    continue;
                kept.Add(item?.DeepClone());
            }
            root["snapshots"] = kept;
        }
        if (root["snapshot-log"] is System.Text.Json.Nodes.JsonArray slog)
        {
            var keptLog = new System.Text.Json.Nodes.JsonArray();
            foreach (var item in slog)
            {
                if (item is System.Text.Json.Nodes.JsonObject obj &&
                    obj["snapshot-id"]?.GetValue<long>() is long sid && expired.Contains(sid))
                    continue;
                keptLog.Add(item?.DeepClone());
            }
            root["snapshot-log"] = keptLog;
        }
        foreach (string statsKey in new[] { "statistics", "partition-statistics" })
        {
            if (root[statsKey] is System.Text.Json.Nodes.JsonArray statsArr)
            {
                var keptStats = new System.Text.Json.Nodes.JsonArray();
                foreach (var item in statsArr)
                {
                    if (item is System.Text.Json.Nodes.JsonObject obj &&
                        obj["snapshot-id"]?.GetValue<long>() is long sid && expired.Contains(sid))
                        continue;
                    keptStats.Add(item?.DeepClone());
                }
                root[statsKey] = keptStats;
            }
        }
        return IcebergTableMetadata.Parse(System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(root));
    }

    public static System.Text.Json.Nodes.JsonObject BuildRestRemoveSnapshotsUpdate(IReadOnlyCollection<long> expiredSnapshotIds)
    {
        var ids = new System.Text.Json.Nodes.JsonArray();
        foreach (long sid in expiredSnapshotIds) ids.Add(sid);
        return new System.Text.Json.Nodes.JsonObject
        {
            ["action"] = "remove-snapshots",
            ["snapshot-ids"] = ids
        };
    }

    public static async Task<IcebergOrphanInventory> PlanOrphanFilesAsync(
        IcebergTable table,
        IcebergOrphanDryRunOptions options,
        IcebergCatalogActivity? activity = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxScannedFiles);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxRevisions);
        cancellationToken.ThrowIfCancellationRequested();

        IcebergLocalFileIO? local = table.Files as IcebergLocalFileIO;
        IIcebergObjectListingFileIO? s3 = table.Files as IIcebergObjectListingFileIO;
        if (local is null && s3 is null)
            throw new NotSupportedException("Orphan file inventory requires local or S3 table storage.");

        var metadata = table.Metadata;
        var warnings = new List<string>();
        bool blocked = CheckActivity(activity, warnings);
        if (blocked)
            warnings.Add("Active staging or unresolved catalog activity detected; orphan candidates must not be deleted.");

        var reachable = new HashSet<string>(StringComparer.Ordinal);
        void Mark(string location)
        {
            if (local is not null)
            {
                try { reachable.Add(local.Resolve(location)); }
                catch (Exception ex) when (ex is UnauthorizedAccessException or InvalidDataException) { }
            }
            else
            {
                reachable.Add(NormalizeS3Uri(location));
            }
        }

        var currentSnapshotIds = metadata.Snapshots.Select(s => s.SnapshotId).ToHashSet();
        Mark(table.MetadataLocation);
        await CollectRevisionReachableAsync(table, metadata, Mark, allowMissingExpiredManifests: false, currentSnapshotIds, cancellationToken).ConfigureAwait(false);

        int revCount = 1;
        foreach (var logEntry in metadata.MetadataLog)
        {
            if (++revCount > options.MaxRevisions)
                throw new InvalidDataException("Orphan dry-run exceeded metadata revision limit.");
            Mark(logEntry.MetadataFile);
            try
            {
                var prior = await IcebergTable.LoadAsync(table.Files, logEntry.MetadataFile, cancellationToken: cancellationToken).ConfigureAwait(false);
                await CollectRevisionReachableAsync(prior, prior.Metadata, Mark, allowMissingExpiredManifests: true, currentSnapshotIds, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is IOException or InvalidDataException or KeyNotFoundException)
            {
                warnings.Add($"Could not read historical metadata file '{logEntry.MetadataFile}'; treat orphan results conservatively.");
                blocked = true;
            }
        }

        var orphans = new List<IcebergOrphanCandidate>();
        int scanned = 0;
        long orphanBytes = 0;

        if (local is not null)
        {
            string tableRoot = local.Resolve(metadata.Location);
            foreach (string sub in new[] { "data", "metadata" })
            {
                string dir = Path.Combine(tableRoot, sub);
                if (!Directory.Exists(dir)) continue;
                var stack = new Stack<string>();
                stack.Push(dir);
                while (stack.Count > 0)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    string current = stack.Pop();
                    var dirInfo = new DirectoryInfo(current);
                    if ((dirInfo.Attributes & FileAttributes.ReparsePoint) != 0) continue;
                    foreach (var childDir in dirInfo.EnumerateDirectories())
                        stack.Push(childDir.FullName);
                    foreach (var file in dirInfo.EnumerateFiles())
                    {
                        if ((file.Attributes & FileAttributes.ReparsePoint) != 0) continue;
                        if (++scanned > options.MaxScannedFiles)
                            throw new InvalidDataException("Orphan dry-run exceeded maximum scanned file limit.");
                        string full = Path.GetFullPath(file.FullName);
                        if (reachable.Contains(full)) continue;
                        long modifiedMs = new DateTimeOffset(file.LastWriteTimeUtc).ToUnixTimeMilliseconds();
                        if (modifiedMs >= options.OlderThanMs) continue;
                        orphans.Add(new IcebergOrphanCandidate(new Uri(full).AbsoluteUri, file.Length, modifiedMs));
                        orphanBytes = checked(orphanBytes + file.Length);
                    }
                }
            }
        }
        else
        {
            string baseLoc = metadata.Location.TrimEnd('/');
            foreach (string sub in new[] { "data", "metadata" })
            {
                string prefixLoc = $"{baseLoc}/{sub}/";
                int remaining = options.MaxScannedFiles - scanned;
                if (remaining <= 0)
                    throw new InvalidDataException("Orphan dry-run exceeded maximum scanned file limit.");
                var listed = await s3!.ListObjectsV2Async(prefixLoc, remaining + 1, cancellationToken).ConfigureAwait(false);
                foreach (var obj in listed)
                {
                    if (++scanned > options.MaxScannedFiles)
                        throw new InvalidDataException("Orphan dry-run exceeded maximum scanned file limit.");
                    string norm = NormalizeS3Uri(obj.Location);
                    if (reachable.Contains(norm)) continue;
                    if (obj.LastModifiedMs >= options.OlderThanMs) continue;
                    orphans.Add(new IcebergOrphanCandidate(norm, obj.SizeBytes, obj.LastModifiedMs));
                    orphanBytes = checked(orphanBytes + obj.SizeBytes);
                }
            }
        }

        orphans.Sort((a, b) => string.CompareOrdinal(a.FilePath, b.FilePath));
        return new IcebergOrphanInventory(
            metadata.TableUuid, table.MetadataSha256, options.OlderThanMs,
            reachable.Count, scanned, orphans, orphanBytes, blocked, warnings);
    }

    private static string NormalizeS3Uri(string uri)
    {
        if (uri.StartsWith("s3a://", StringComparison.OrdinalIgnoreCase)) return "s3://" + uri[6..];
        if (uri.StartsWith("s3n://", StringComparison.OrdinalIgnoreCase)) return "s3://" + uri[6..];
        return uri;
    }

    private static bool CheckActivity(IcebergCatalogActivity? activity, List<string> warnings)
    {
        if (activity is null) return false;
        bool blocked = false;
        if (activity.RegisteredReaders > 0)
            warnings.Add($"{activity.RegisteredReaders} active registered reader pin(s) detected.");
        int staging = activity.DataStagingAttempts + activity.EpochStagingAttempts + activity.CompactionStagingAttempts +
            activity.KeyedMergeStagingAttempts + activity.MergeStagingAttempts + activity.SchemaStagingAttempts +
            activity.PartitionStagingAttempts;
        if (staging > 0)
        {
            blocked = true;
            warnings.Add($"{staging} active catalog staging attempt(s) detected.");
        }
        if (activity.UnresolvedMergeReservations > 0)
        {
            blocked = true;
            warnings.Add($"{activity.UnresolvedMergeReservations} unresolved merge reservation(s) detected.");
        }
        return blocked;
    }

    private static void ProtectBranchChain(Dictionary<long, IcebergSnapshot> byId, long headId,
        int minKeep, long ageCutoffMs, HashSet<long> retained)
    {
        var visited = new HashSet<long>();
        long? cursor = headId;
        int kept = 0;
        while (cursor.HasValue && visited.Add(cursor.Value) && byId.TryGetValue(cursor.Value, out var snap))
        {
            if (kept < minKeep || snap.TimestampMs >= ageCutoffMs)
            {
                retained.Add(snap.SnapshotId);
                kept++;
            }
            cursor = snap.ParentSnapshotId;
        }
    }

    private static async Task CollectSnapshotObjectsAsync(
        IcebergTable table, IcebergSnapshot snapshot,
        HashSet<string> retainedData, HashSet<string> retainedDeletes, HashSet<string> retainedManifests,
        Dictionary<string, long>? reclaimData, Dictionary<string, long>? reclaimDeletes,
        Dictionary<string, long>? reclaimManifests,
        int maxVisits, Func<int> nextVisit, CancellationToken ct)
    {
        var reader = new IcebergManifestReader();
        bool measureManifestList = reclaimManifests is not null &&
            !retainedManifests.Contains(snapshot.ManifestList) &&
            !reclaimManifests.ContainsKey(snapshot.ManifestList);
        if (reclaimManifests is null)
            retainedManifests.Add(snapshot.ManifestList);

        await using var list = await table.Files.OpenReadAsync(snapshot.ManifestList, ct).ConfigureAwait(false);
        CountingReadStream? counting = null;
        Stream listStream = list;
        if (measureManifestList)
        {
            if (list.CanSeek)
                reclaimManifests![snapshot.ManifestList] = list.Length;
            else
                listStream = counting = new CountingReadStream(list);
        }

        await foreach (var m in reader.ReadManifestListAsync(listStream, ct).ConfigureAwait(false))
        {
            if (reclaimManifests is null)
                retainedManifests.Add(m.ManifestPath);
            else if (!retainedManifests.Contains(m.ManifestPath))
                reclaimManifests.TryAdd(m.ManifestPath, m.ManifestLength);

            await using var ms = await table.Files.OpenReadAsync(m.ManifestPath, ct).ConfigureAwait(false);
            await foreach (var e in reader.ReadLiveEntriesAsync(ms, m, ct).ConfigureAwait(false))
            {
                if (nextVisit() > maxVisits)
                    throw new InvalidDataException("Expiration dry-run file visit limit exceeded.");
                bool isData = e.DataFile.Content == IcebergFileContent.Data;
                if (reclaimData is null)
                    (isData ? retainedData : retainedDeletes).Add(e.DataFile.FilePath);
                else
                {
                    var keep = isData ? retainedData : retainedDeletes;
                    var reclaim = isData ? reclaimData : reclaimDeletes!;
                    if (!keep.Contains(e.DataFile.FilePath))
                        reclaim.TryAdd(e.DataFile.FilePath, e.DataFile.FileSizeInBytes);
                }
            }
        }
        if (counting is not null)
            reclaimManifests![snapshot.ManifestList] = counting.BytesRead;
    }

    private sealed class CountingReadStream(Stream inner) : Stream
    {
        public long BytesRead { get; private set; }
        public override bool CanRead => inner.CanRead;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => BytesRead; set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override int Read(byte[] buffer, int offset, int count)
        {
            int n = inner.Read(buffer, offset, count);
            BytesRead += n;
            return n;
        }

        public override int Read(Span<byte> buffer)
        {
            int n = inner.Read(buffer);
            BytesRead += n;
            return n;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            int n = await inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            BytesRead += n;
            return n;
        }

        public override async Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            int n = await inner.ReadAsync(buffer.AsMemory(offset, count), cancellationToken).ConfigureAwait(false);
            BytesRead += n;
            return n;
        }
    }

    private static async Task CollectRevisionReachableAsync(IcebergTable table, IcebergTableMetadata metadata,
        Action<string> mark, bool allowMissingExpiredManifests, HashSet<long> currentSnapshotIds, CancellationToken ct)
    {
        foreach (var stat in metadata.Statistics) mark(stat.StatisticsPath);
        foreach (var pstat in metadata.PartitionStatistics) mark(pstat.StatisticsPath);
        var reader = new IcebergManifestReader();
        var visitedManifests = new HashSet<string>(StringComparer.Ordinal);
        foreach (var snap in metadata.Snapshots)
        {
            bool isExpired = allowMissingExpiredManifests && !currentSnapshotIds.Contains(snap.SnapshotId);
            mark(snap.ManifestList);
            Stream list;
            try
            {
                list = await table.Files.OpenReadAsync(snap.ManifestList, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (isExpired && ex is FileNotFoundException or KeyNotFoundException)
            {
                continue;
            }
            await using (list)
            {
                await foreach (var m in reader.ReadManifestListAsync(list, ct).ConfigureAwait(false))
                {
                    mark(m.ManifestPath);
                    if (!visitedManifests.Add(m.ManifestPath)) continue;
                    Stream ms;
                    try
                    {
                        ms = await table.Files.OpenReadAsync(m.ManifestPath, ct).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (isExpired && ex is FileNotFoundException or KeyNotFoundException)
                    {
                        continue;
                    }
                    await using (ms)
                    {
                        await foreach (var e in reader.ReadManifestAsync(ms, m, ct).ConfigureAwait(false))
                            mark(e.DataFile.FilePath);
                    }
                }
            }
        }
    }
}
