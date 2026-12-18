namespace QEngine.Iceberg;

public sealed record IcebergExpirationDryRunOptions(
    long OlderThanMs,
    int RetainLast = 1,
    IReadOnlyCollection<long>? PinnedSnapshotIds = null,
    int MaxSnapshots = 10_000,
    int MaxFileVisits = 1_000_000);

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

/// <summary>Strictly read-only maintenance planners. Never deletes files or mutates catalog state.</summary>
public static class IcebergMaintenanceInventory
{
    public static async Task<IcebergExpirationInventory> PlanSnapshotExpirationAsync(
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
        foreach (var (refName, r) in metadata.References)
        {
            if (!byId.ContainsKey(r.SnapshotId)) continue;
            retained.Add(r.SnapshotId);
            if (r.Type != "branch") continue;
            int minKeep = r.MinSnapshotsToKeep ?? (refName == "main" ? options.RetainLast : 1);
            long ageCutoff = r.MaxSnapshotAgeMs.HasValue
                ? Math.Max(0, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - r.MaxSnapshotAgeMs.Value)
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
            return new IcebergExpirationInventory(
                metadata.TableUuid, table.MetadataSha256, options.OlderThanMs, options.RetainLast,
                retainedSorted, expirable, 0, 0, 0, 0, 0, 0, blocked, warnings);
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

        return new IcebergExpirationInventory(
            metadata.TableUuid, table.MetadataSha256, options.OlderThanMs, options.RetainLast,
            retainedSorted, expirable,
            reclaimData.Count, reclaimData.Values.Sum(),
            reclaimDeletes.Count, reclaimDeletes.Values.Sum(),
            reclaimManifests.Count, reclaimManifests.Values.Sum(),
            blocked, warnings);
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

        if (table.Files is not IcebergLocalFileIO local)
            throw new NotSupportedException("Orphan file dry-run inventory currently requires local table storage.");

        var metadata = table.Metadata;
        var warnings = new List<string>();
        bool blocked = CheckActivity(activity, warnings);
        if (blocked)
            warnings.Add("Active staging or unresolved catalog activity detected; orphan candidates must not be deleted.");

        var reachable = new HashSet<string>(StringComparer.Ordinal);
        void Mark(string location)
        {
            try { reachable.Add(local.Resolve(location)); }
            catch (Exception ex) when (ex is UnauthorizedAccessException or InvalidDataException) { }
        }

        Mark(table.MetadataLocation);
        await CollectRevisionReachableAsync(table, metadata, Mark, cancellationToken).ConfigureAwait(false);

        int revCount = 1;
        foreach (var logEntry in metadata.MetadataLog)
        {
            if (++revCount > options.MaxRevisions)
                throw new InvalidDataException("Orphan dry-run exceeded metadata revision limit.");
            Mark(logEntry.MetadataFile);
            try
            {
                var prior = await IcebergTable.LoadAsync(table.Files, logEntry.MetadataFile, cancellationToken: cancellationToken).ConfigureAwait(false);
                await CollectRevisionReachableAsync(prior, prior.Metadata, Mark, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is IOException or InvalidDataException)
            {
                warnings.Add($"Could not read historical metadata file '{logEntry.MetadataFile}'; treat orphan results conservatively.");
                blocked = true;
            }
        }

        string tableRoot = local.Resolve(metadata.Location);
        var orphans = new List<IcebergOrphanCandidate>();
        int scanned = 0;
        long orphanBytes = 0;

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

        orphans.Sort((a, b) => string.CompareOrdinal(a.FilePath, b.FilePath));
        return new IcebergOrphanInventory(
            metadata.TableUuid, table.MetadataSha256, options.OlderThanMs,
            reachable.Count, scanned, orphans, orphanBytes, blocked, warnings);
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
        if (reclaimManifests is null)
            retainedManifests.Add(snapshot.ManifestList);
        else if (!retainedManifests.Contains(snapshot.ManifestList) && !reclaimManifests.ContainsKey(snapshot.ManifestList))
        {
            await using var listInfo = await table.Files.OpenReadAsync(snapshot.ManifestList, ct).ConfigureAwait(false);
            reclaimManifests[snapshot.ManifestList] = listInfo.Length;
        }

        await using var list = await table.Files.OpenReadAsync(snapshot.ManifestList, ct).ConfigureAwait(false);
        await foreach (var m in reader.ReadManifestListAsync(list, ct).ConfigureAwait(false))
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
    }

    private static async Task CollectRevisionReachableAsync(IcebergTable table, IcebergTableMetadata metadata,
        Action<string> mark, CancellationToken ct)
    {
        foreach (var stat in metadata.Statistics) mark(stat.StatisticsPath);
        foreach (var pstat in metadata.PartitionStatistics) mark(pstat.StatisticsPath);
        var reader = new IcebergManifestReader();
        var visitedManifests = new HashSet<string>(StringComparer.Ordinal);
        foreach (var snap in metadata.Snapshots)
        {
            mark(snap.ManifestList);
            await using var list = await table.Files.OpenReadAsync(snap.ManifestList, ct).ConfigureAwait(false);
            await foreach (var m in reader.ReadManifestListAsync(list, ct).ConfigureAwait(false))
            {
                mark(m.ManifestPath);
                if (!visitedManifests.Add(m.ManifestPath)) continue;
                await using var ms = await table.Files.OpenReadAsync(m.ManifestPath, ct).ConfigureAwait(false);
                await foreach (var e in reader.ReadManifestAsync(ms, m, ct).ConfigureAwait(false))
                    mark(e.DataFile.FilePath);
            }
        }
    }
}
