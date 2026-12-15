namespace QEngine.Iceberg;

/// <summary>Distinct local objects attributed to the first applicable group of snapshots.</summary>
public sealed record IcebergManifestUsage(int ManifestLists, long ManifestListBytes,
    int DataManifests, long DataManifestBytes, int DeleteManifests, long DeleteManifestBytes);

/// <summary>Distinct statistics objects referenced by a set of metadata revisions.</summary>
public sealed record IcebergStatisticsUsage(int Files, long Bytes, int PartitionFiles, long PartitionBytes);

/// <summary>
/// Reachability from one revision and its direct metadata log. Catalog inspections also include durable reader registrations.
/// This is neither a directory listing nor a determination that any file is safe to delete.
/// </summary>
public sealed record IcebergMetadataInventory(string TableUuid, string MetadataSha256, long? SnapshotId,
    int CurrentMetadataBytes, int PreviousMetadataFiles, long PreviousMetadataBytes, int SnapshotCount,
    int ManifestVisits, IcebergManifestUsage Current, IcebergManifestUsage OtherHeads, IcebergManifestUsage Pinned,
    IcebergManifestUsage HistoryOnly, IcebergManifestUsage PreviousOnly)
{
    public IcebergCatalogActivity? Activity { get; init; }
    public int StatisticsVisits { get; init; }
    public IcebergStatisticsUsage CurrentStatistics { get; init; } = new(0, 0, 0, 0);
    public IcebergStatisticsUsage PreviousOnlyStatistics { get; init; } = new(0, 0, 0, 0);
}

/// <summary>Bound cumulative work separately from the per-file JSON and Avro decoder limits.</summary>
public sealed record IcebergMetadataInspectionLimits(int MaxRevisions = 1_000, int MaxSnapshots = 1_000,
    int MaxManifestVisits = 100_000, long MaxMetadataBytes = 64L << 20, long MaxIndexBytes = 64L << 20)
{
    public int MaxStatisticsVisits { get; init; } = 100_000;
}

/// <summary>Local, read-only metadata inspection. No data files or manifest entries are read.</summary>
public static class IcebergMetadataInspection
{
    private enum Group { Current, OtherHeads, Pinned, HistoryOnly, PreviousOnly }
    private sealed record Snapshot(string List, long Sequence, HashSet<int> Specs, Group Group);
    private readonly record struct Descriptor(long Length, IcebergManifestContent Content, int SpecId,
        long Sequence, long MinSequence, long AddedBy);

    // Statistics are referenced directly by revisions. A new revision can replace statistics
    // for the same snapshot without changing its manifest list or snapshot ID.
    private sealed class StatisticsIndex(IcebergTable table, IIcebergLocationAccess locations,
        Action<string> register, int maxVisits)
    {
        // A partition statistics file has no Puffin footer field.
        private readonly Dictionary<string, (long Size, long? Footer)> files = new(StringComparer.Ordinal);
        private int count, partitions;
        private long bytes, partitionBytes;
        public int Visits { get; private set; }

        public async ValueTask IncludeAsync(IcebergTableMetadata metadata, CancellationToken token)
        {
            foreach (var item in metadata.Statistics)
                await IncludeFileAsync(item.StatisticsPath, item.FileSizeInBytes, item.FileFooterSizeInBytes, token)
                    .ConfigureAwait(false);
            foreach (var item in metadata.PartitionStatistics)
                await IncludeFileAsync(item.StatisticsPath, item.FileSizeInBytes, null, token).ConfigureAwait(false);
        }

        private async ValueTask IncludeFileAsync(string path, long length, long? footer, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            if (Visits == maxVisits) throw new InvalidDataException("Iceberg statistics visit limit exceeded.");
            Visits++;
            string key = locations.ResolveLocation(path);
            if (files.TryGetValue(key, out var known))
            {
                if (known != (length, footer)) throw new InvalidDataException("Conflicting Iceberg statistics descriptors.");
                return;
            }
            register(key);
            await using var input = await table.Files.OpenReadAsync(path, token).ConfigureAwait(false);
            if (input.Length != length) throw new InvalidDataException("Invalid Iceberg statistics file size.");
            files.Add(key, (length, footer));
            checked
            {
                if (footer.HasValue)
                {
                    count++;
                    bytes += length;
                }
                else
                {
                    partitions++;
                    partitionBytes += length;
                }
            }
        }

        public IcebergStatisticsUsage TakeTotals()
        {
            var usage = new IcebergStatisticsUsage(count, bytes, partitions, partitionBytes);
            count = partitions = 0;
            bytes = partitionBytes = 0;
            return usage;
        }
    }

    private sealed class Totals
    {
        public int Lists, Data, Deletes;
        public long ListBytes, DataBytes, DeleteBytes;

        public void Add(Descriptor file)
        {
            checked
            {
                if (file.Content == IcebergManifestContent.Data)
                {
                    Data++;
                    DataBytes += file.Length;
                }
                else
                {
                    Deletes++;
                    DeleteBytes += file.Length;
                }
            }
        }

        public IcebergManifestUsage Freeze() => new(Lists, ListBytes, Data, DataBytes, Deletes, DeleteBytes);
    }

    public static Task<IcebergMetadataInventory> InspectAsync(IcebergTable table,
        IReadOnlyCollection<long>? pinnedSnapshotIds = null, IcebergMetadataInspectionLimits? limits = null,
        CancellationToken cancellationToken = default) =>
        InspectRegisteredAsync(table, pinnedSnapshotIds, limits, [], cancellationToken);

    internal static async Task<IcebergMetadataInventory> InspectRegisteredAsync(IcebergTable table,
        IReadOnlyCollection<long>? pinnedSnapshotIds, IcebergMetadataInspectionLimits? limits,
        Dictionary<string, HashSet<long>> registrations, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(table);
        limits ??= new();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.MaxRevisions);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.MaxSnapshots);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.MaxManifestVisits);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.MaxMetadataBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.MaxStatisticsVisits);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limits.MaxIndexBytes);
        cancellationToken.ThrowIfCancellationRequested();
        var locations = IcebergLocationAccess.Require(table.Files);
        if (locations.IsRemote) throw new NotSupportedException("Metadata inventory requires local storage.");
        var metadata = table.Metadata;
        if (metadata.MetadataLog.Count >= limits.MaxRevisions || table.MetadataLength > limits.MaxMetadataBytes)
            throw new InvalidDataException("Iceberg metadata inventory revision or byte limit exceeded.");
        if (pinnedSnapshotIds?.Count > limits.MaxSnapshots)
            throw new InvalidDataException("Iceberg metadata inventory pin limit exceeded.");
        var pins = new HashSet<long>();
        foreach (long id in pinnedSnapshotIds ?? [])
            if (id <= 0 || !pins.Add(id)) throw new ArgumentException("Expected distinct, positive Iceberg snapshot pins.");

        var objects = new HashSet<string>(StringComparer.Ordinal);
        long budget = limits.MaxIndexBytes;
        void Reserve(long bytes)
        {
            budget -= bytes;
            if (budget < 0) throw new InvalidDataException("Iceberg metadata inventory index byte limit exceeded.");
        }
        void Register(string key)
        {
            Reserve(320L + 2L * key.Length);
            if (!objects.Add(key)) throw new InvalidDataException("Duplicate or conflicting Iceberg metadata object.");
        }

        foreach (var registered in registrations.Values)
        {
            Reserve(320L + 96L * registered.Count);
            pins.UnionWith(registered);
            if (pins.Count > limits.MaxSnapshots) throw new InvalidDataException("Iceberg metadata inventory pin limit exceeded.");
        }

        var heads = metadata.References.Values.Select(r => r.SnapshotId).ToHashSet();
        var snapshots = new Dictionary<long, Snapshot>();
        void Include(IcebergTable revision, bool previous)
        {
            if (!string.Equals(metadata.TableUuid, revision.Metadata.TableUuid, StringComparison.OrdinalIgnoreCase))
                throw new InvalidDataException("Iceberg metadata history belongs to another table.");
            // A snapshot can appear in several revisions with different statistics. Require
            // each registration's exact revision and snapshot, even if the ID occurs elsewhere.
            registrations.Remove(revision.MetadataSha256, out var required);
            HashSet<int>? specs = null;
            foreach (var snapshot in revision.Metadata.Snapshots)
            {
                cancellationToken.ThrowIfCancellationRequested();
                long id = snapshot.SnapshotId;
                required?.Remove(id);
                if (snapshots.TryGetValue(id, out var known))
                {
                    if (known.List != snapshot.ManifestList || known.Sequence != snapshot.SequenceNumber)
                        throw new InvalidDataException("Conflicting Iceberg snapshot descriptors across revisions.");
                    continue;
                }
                if (snapshots.Count == limits.MaxSnapshots)
                    throw new InvalidDataException("Iceberg metadata inventory snapshot limit exceeded.");
                Register(locations.ResolveLocation(snapshot.ManifestList));
                Reserve(192L + 2L * snapshot.ManifestList.Length);
                if (specs is null)
                {
                    Reserve(128L + 64L * revision.Metadata.PartitionSpecs.Count);
                    specs = revision.Metadata.PartitionSpecs.Select(s => s.SpecId).ToHashSet();
                }
                var group = id == metadata.CurrentSnapshotId ? Group.Current : heads.Contains(id) ? Group.OtherHeads
                    : pins.Contains(id) ? Group.Pinned : previous ? Group.PreviousOnly : Group.HistoryOnly;
                snapshots.Add(id, new(snapshot.ManifestList, snapshot.SequenceNumber, specs, group));
            }
            if (required is { Count: > 0 })
                throw new InvalidDataException("Registered Iceberg snapshot is missing from its pinned revision.");
        }

        Register(locations.ResolveLocation(table.MetadataLocation));
        Include(table, previous: false);
        var statistics = new StatisticsIndex(table, locations, Register, limits.MaxStatisticsVisits);
        await statistics.IncludeAsync(metadata, cancellationToken).ConfigureAwait(false);
        var currentStatistics = statistics.TakeTotals();
        long previousBytes = 0;
        // Process newest first, retaining only descriptors. Older logs are deliberately not followed.
        foreach (var entry in metadata.MetadataLog.Reverse())
        {
            cancellationToken.ThrowIfCancellationRequested();
            Register(locations.ResolveLocation(entry.MetadataFile));
            var prior = await IcebergTable.LoadBoundedAsync(table.Files, entry.MetadataFile, null,
                limits.MaxMetadataBytes - table.MetadataLength - previousBytes, cancellationToken).ConfigureAwait(false);
            previousBytes = checked(previousBytes + prior.MetadataLength);
            Include(prior, previous: true);
            await statistics.IncludeAsync(prior.Metadata, cancellationToken).ConfigureAwait(false);
        }
        if (registrations.Count > 0)
            throw new InvalidDataException("Registered Iceberg revision is outside the inspected metadata history.");
        if (!pins.IsSubsetOf(snapshots.Keys)) throw new InvalidDataException("Unknown Iceberg snapshot pin.");

        var reader = new IcebergManifestReader();
        var manifests = new Dictionary<string, (Descriptor File, long LastSnapshot)>(StringComparer.Ordinal);
        Totals[] totals = [new(), new(), new(), new(), new()];
        int visits = 0;
        foreach (var (id, snapshot) in snapshots.OrderBy(pair => pair.Value.Group))
        {
            var bucket = totals[(int)snapshot.Group];
            await using var list = await table.Files.OpenReadAsync(snapshot.List, cancellationToken).ConfigureAwait(false);
            bucket.Lists++;
            bucket.ListBytes = checked(bucket.ListBytes + list.Length);
            await foreach (var item in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (visits == limits.MaxManifestVisits)
                    throw new InvalidDataException("Iceberg metadata inventory manifest visit limit exceeded.");
                visits++;
                if (!snapshot.Specs.Contains(item.PartitionSpecId) || item.SequenceNumber > snapshot.Sequence)
                    throw new InvalidDataException("Invalid Iceberg manifest spec or sequence.");
                string key = locations.ResolveLocation(item.ManifestPath);
                var descriptor = new Descriptor(item.ManifestLength, item.Content, item.PartitionSpecId,
                    item.SequenceNumber, item.MinSequenceNumber, item.AddedSnapshotId);
                if (manifests.TryGetValue(key, out var known))
                {
                    if (known.LastSnapshot == id || known.File != descriptor)
                        throw new InvalidDataException("Duplicate or conflicting Iceberg manifest.");
                    manifests[key] = (descriptor, id);
                    continue;
                }
                Register(key);
                await using var stream = await table.Files.OpenReadAsync(item.ManifestPath, cancellationToken).ConfigureAwait(false);
                if (stream.Length != descriptor.Length) throw new InvalidDataException("Invalid Iceberg manifest size.");
                manifests.Add(key, (descriptor, id));
                bucket.Add(descriptor);
            }
        }
        cancellationToken.ThrowIfCancellationRequested();
        return new(metadata.TableUuid, table.MetadataSha256, metadata.CurrentSnapshotId, table.MetadataLength,
            metadata.MetadataLog.Count, previousBytes, snapshots.Count, visits, totals[0].Freeze(), totals[1].Freeze(),
            totals[2].Freeze(), totals[3].Freeze(), totals[4].Freeze())
        {
            StatisticsVisits = statistics.Visits,
            CurrentStatistics = currentStatistics,
            PreviousOnlyStatistics = statistics.TakeTotals()
        };
    }
}
