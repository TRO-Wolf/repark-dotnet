using System.Runtime.CompilerServices;

namespace QEngine.Iceberg;

public sealed record IcebergScanTask(int SpecId, IcebergManifestEntry Data,
    IReadOnlyList<IcebergManifestEntry> Deletes)
{
    public bool SnapshotHasDeletes { get; init; }
}

public sealed record IcebergPlanningLimits(
    int MaxManifests = 100_000,
    int MaxLiveFiles = 1_000_000,
    long MaxIndexBytes = 64 * 1024 * 1024);

/// <summary>Plan from a single metadata revision. Delete metadata is indexed before data tasks are streamed.</summary>
public sealed class IcebergScanPlanner
{
    private readonly IcebergManifestReader reader;
    private readonly IcebergPlanningLimits limits;

    public IcebergScanPlanner(IcebergPlanningLimits? limits = null, IcebergManifestReadOptions? manifestOptions = null)
    {
        this.limits = limits ?? new();
        if (this.limits.MaxManifests <= 0 || this.limits.MaxLiveFiles <= 0 || this.limits.MaxIndexBytes <= 0)
            throw new ArgumentOutOfRangeException(nameof(limits));
        reader = new(manifestOptions);
    }

    public async IAsyncEnumerable<IcebergScanTask> PlanAsync(IcebergTable table,
        long? snapshotId = null, string? reference = null, long? asOfTimestampMs = null,
        [EnumeratorCancellation] CancellationToken cancellationToken = default,
        Func<IcebergManifest, IcebergPartitionSpec, bool>? manifestPredicate = null)
    {
        ArgumentNullException.ThrowIfNull(table);
        cancellationToken.ThrowIfCancellationRequested();
        var snapshot = table.Metadata.SelectSnapshot(snapshotId, reference, asOfTimestampMs);
        if (snapshot is null) yield break;
        var specs = table.Metadata.PartitionSpecs.ToDictionary(s => s.SpecId);
        var manifests = new List<IcebergManifest>();
        var manifestPaths = new HashSet<string>(StringComparer.Ordinal);
        var paths = new HashSet<string>(StringComparer.Ordinal);
        var dvSlices = new HashSet<(string Path, long Offset, long Size)>();
        var deletes = new IcebergDeleteIndex();
        bool hasDeletes = false;
        long budget = limits.MaxIndexBytes;
        var cacheAware = table.Files as IIcebergCacheAwareFileIO;
        var cache = cacheAware?.RemoteCache is { IsEnabled: true } enabledCache ? enabledCache : null;

        IReadOnlyList<IcebergManifest>? cachedManifestList = null;
        if (cache is not null)
        {
            cacheAware!.AuthorizeLocation(snapshot.ManifestList);
            cache.TryGetManifestList(cacheAware.StorageScope, snapshot.ManifestList, out cachedManifestList);
        }
        if (cachedManifestList is not null)
        {
            foreach (var manifest in cachedManifestList)
            {
                cancellationToken.ThrowIfCancellationRequested();
                AddManifest(manifest);
            }
        }
        else
        {
            List<IcebergManifest>? rawManifests = cache is not null ? [] : null;
            await using (var list = await table.Files.OpenReadAsync(snapshot.ManifestList, cancellationToken).ConfigureAwait(false))
            {
                await foreach (var manifest in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
                {
                    rawManifests?.Add(manifest);
                    AddManifest(manifest);
                }
            }
            if (cache is not null && rawManifests is not null)
                cache.SetManifestList(cacheAware!.StorageScope, snapshot.ManifestList, rawManifests);
        }

        foreach (var kind in new[] { IcebergManifestContent.Deletes, IcebergManifestContent.Data })
        foreach (var manifest in manifests)
        {
            if (manifest.Content != kind) continue;
            cancellationToken.ThrowIfCancellationRequested();
            var spec = specs[manifest.PartitionSpecId];
            IReadOnlyList<IcebergManifestEntry>? cachedEntries = null;
            if (cache is not null)
            {
                cacheAware!.AuthorizeLocation(manifest.ManifestPath);
                cache.TryGetManifestEntries(cacheAware.StorageScope, manifest.ManifestPath, manifest.ManifestLength, out cachedEntries);
            }
            if (cachedEntries is not null)
            {
                foreach (var entry in cachedEntries)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (ProcessEntry(entry, spec, kind) is { } task)
                        yield return task;
                }
            }
            else
            {
                List<IcebergManifestEntry>? collected = cache is not null ? [] : null;
                bool collectAllowed = collected is not null;
                await using var stream = await table.Files.OpenReadAsync(manifest.ManifestPath, cancellationToken).ConfigureAwait(false);
                if (stream.CanSeek && stream.Length != manifest.ManifestLength)
                    throw new InvalidDataException("Iceberg manifest length differs from the manifest list.");
                await foreach (var entry in reader.ReadLiveEntriesAsync(stream, manifest, cancellationToken).ConfigureAwait(false))
                {
                    if (collectAllowed)
                    {
                        if (collected!.Count < 100_000) collected.Add(entry);
                        else { collected.Clear(); collectAllowed = false; }
                    }
                    if (ProcessEntry(entry, spec, kind) is { } task)
                        yield return task;
                }
                if (collectAllowed && cache is not null)
                    cache.SetManifestEntries(cacheAware!.StorageScope, manifest.ManifestPath, manifest.ManifestLength, collected!);
            }
        }

        void AddManifest(IcebergManifest manifest)
        {
            if (manifests.Count >= limits.MaxManifests) throw new InvalidDataException("Too many Iceberg manifests.");
            if (!specs.ContainsKey(manifest.PartitionSpecId) || manifest.SequenceNumber > snapshot.SequenceNumber ||
                !manifestPaths.Add(manifest.ManifestPath))
                throw new InvalidDataException("Unknown partition spec, invalid sequence or duplicate manifest.");
            if (manifest.Content == IcebergManifestContent.Data && manifestPredicate is not null &&
                !manifestPredicate(manifest, specs[manifest.PartitionSpecId]))
                return;
            Reserve(320L + manifest.ManifestPath.Length * 2L);
            // Summary bounds can be large. Never retain them once manifest selection is complete.
            manifests.Add(manifest with { Partitions = null });
        }

        IcebergScanTask? ProcessEntry(IcebergManifestEntry entry, IcebergPartitionSpec spec, IcebergManifestContent kind)
        {
            var file = entry.DataFile;
            if ((long)paths.Count + dvSlices.Count >= limits.MaxLiveFiles) throw new InvalidDataException("Too many live Iceberg files.");
            Reserve(96L + file.FilePath.Length * 2L);
            if (file.IsDeletionVector)
            {
                if (!dvSlices.Add((file.FilePath, file.ContentOffset!.Value, file.ContentSizeInBytes!.Value)))
                    throw new InvalidDataException("Duplicate live Iceberg deletion vector slice.");
            }
            else if (!paths.Add(file.FilePath))
                throw new InvalidDataException("Duplicate live Iceberg file.");
            if (file.Partition.Count != spec.Fields.Count || spec.Fields.Any(f => !file.Partition.ContainsKey(f.FieldId)))
                throw new InvalidDataException("Iceberg file partition does not match its writer spec.");
            if (table.Files is IcebergLocalFileIO local) local.Resolve(file.FilePath);
            if (kind == IcebergManifestContent.Deletes)
            {
                Reserve(768L + 8L * (file.EqualityIds?.Count ?? 0) + 2L * (file.ReferencedDataFile?.Length ?? 0)
                    + file.Partition.Values.Sum(v => 160L + (v switch { byte[] b => b.Length, string s => s.Length * 2L, _ => 0L })));
                hasDeletes = true;
                deletes.Add(spec.SpecId, entry, unpartitionedSpec: spec.Fields.All(f => f.Transform == "void"));
                return null;
            }
            return new(spec.SpecId, entry, deletes.Match(spec.SpecId, entry, cancellationToken))
            {
                SnapshotHasDeletes = hasDeletes
            };
        }

        void Reserve(long bytes)
        {
            budget -= bytes;
            if (budget < 0) throw new InvalidDataException("Iceberg planning index exceeded its byte budget.");
        }
    }
}
