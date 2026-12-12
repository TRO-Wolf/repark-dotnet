namespace QEngine.Iceberg;

/// <summary>
/// Tracks live files independently of possibly absent snapshot summary counters. Match by exact
/// manifest identity, but reject duplicate physical paths even if two URI spellings differ.
/// </summary>
internal sealed class IcebergOverwriteInventory(IIcebergLocationAccess locations)
{
    private readonly HashSet<string> paths = new(StringComparer.Ordinal);
    private long indexBytes;
    public int Count => paths.Count;
    public long Rows { get; private set; }
    public long Bytes { get; private set; }

    public void Add(IcebergDataFile file)
    {
        if (Count >= 1_000_000)
            throw new InvalidDataException("Iceberg overwrite exceeds the 1,000,000 live source file limit.");
        string path = locations.ResolveLocation(file.FilePath);
        indexBytes = checked(indexBytes + 96L + path.Length * 2L);
        if (indexBytes > 64L << 20)
            throw new InvalidDataException("Iceberg overwrite exceeds the 64 MiB source file index limit.");
        if (!paths.Add(path)) throw new InvalidDataException("Duplicate live source data file.");
        Rows = checked(Rows + file.RecordCount);
        Bytes = checked(Bytes + file.FileSizeInBytes);
    }
}

internal sealed class IcebergRewriteSelection
{
    private readonly HashSet<string> pending = new(StringComparer.Ordinal);

    public IcebergRewriteSelection(IReadOnlyCollection<string> paths, CancellationToken token)
    {
        long bytes = 0;
        foreach (var path in paths)
        {
            token.ThrowIfCancellationRequested();
            if (string.IsNullOrEmpty(path)) throw new InvalidDataException("Missing Iceberg replacement file path.");
            bytes = checked(bytes + 96L + path.Length * 2L);
            if (pending.Count >= 1_000_000 || bytes > 64L << 20)
                throw new InvalidDataException("Oversized Iceberg replacement file index.");
            if (!pending.Add(path)) throw new InvalidDataException("Duplicate Iceberg replacement file.");
        }
    }

    // Only affected manifests need a second pass to write EXISTING and DELETED entries.
    // Never copy a manifest containing only historical tombstones into another snapshot.
    public async Task<(bool HasLiveFiles, bool Affected)> InspectAsync(IcebergManifestReader reader,
        Stream input, IcebergManifest manifest, IcebergOverwriteInventory inventory, CancellationToken token)
    {
        bool live = false, affected = false;
        await foreach (var entry in reader.ReadLiveEntriesAsync(input, manifest, token).ConfigureAwait(false))
        {
            inventory.Add(entry.DataFile);
            live = true;
            affected |= pending.Contains(entry.DataFile.FilePath);
        }
        return (live, affected);
    }

    public bool Take(string path) => pending.Remove(path);

    public void VerifyComplete()
    {
        if (pending.Count != 0)
            throw new InvalidDataException("A selected Iceberg replacement file was not live in the pinned snapshot.");
    }
}
