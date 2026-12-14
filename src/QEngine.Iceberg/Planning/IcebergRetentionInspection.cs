namespace QEngine.Iceberg;

/// <summary>Distinct physical paths and their declared lengths. Includes both kinds of delete file.</summary>
public sealed record IcebergRetainedFiles(int DataFiles, long DataBytes, int DeleteFiles, long DeleteBytes);

/// <summary>
/// Path-free file accounting at one pinned revision. Each file is counted once, in priority
/// order: current, other named heads, then retained history. No category grants deletion authority.
/// </summary>
public sealed record IcebergRetentionInventory(string TableUuid, string MetadataSha256, long? SnapshotId,
    int SnapshotCount, int FileVisits, IcebergRetainedFiles Current, IcebergRetainedFiles OtherHeads,
    IcebergRetainedFiles HistoryOnly);

/// <summary>Read-only inspection of the live file sets of all retained snapshots.</summary>
public static class IcebergRetentionInspection
{
    private readonly record struct Descriptor(long Size, long Rows, IcebergFileContent Content, string Format);
    private sealed class Totals
    {
        private int dataFiles, deleteFiles;
        private long dataBytes, deleteBytes;

        public void Add(Descriptor file)
        {
            checked
            {
                if (file.Content == IcebergFileContent.Data)
                {
                    dataFiles++;
                    dataBytes += file.Size;
                }
                else
                {
                    deleteFiles++;
                    deleteBytes += file.Size;
                }
            }
        }

        public IcebergRetainedFiles Freeze() => new(dataFiles, dataBytes, deleteFiles, deleteBytes);
    }

    /// <summary>
    /// Inspect local manifest descriptors, including branch-only snapshots. The cross-snapshot
    /// index has a separate budget from each snapshot's manifest and file validation indexes.
    /// Incomplete inspection fails without returning partial totals.
    /// </summary>
    public static async Task<IcebergRetentionInventory> InspectAsync(IcebergTable table,
        int maxSnapshots = 1_000, int maxFileVisits = 1_000_000, long maxIndexBytes = 64L << 20,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxSnapshots);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxFileVisits);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxIndexBytes);
        cancellationToken.ThrowIfCancellationRequested();
        var locations = IcebergLocationAccess.Require(table.Files);
        if (locations.IsRemote) throw new NotSupportedException("Retention inspection requires local storage.");
        locations.ResolveLocation(table.MetadataLocation);
        var metadata = table.Metadata;
        if (metadata.Snapshots.Count > maxSnapshots)
            throw new InvalidDataException("Iceberg retention snapshot limit exceeded.");

        var heads = metadata.References.Values.Select(reference => reference.SnapshotId).ToHashSet();
        int Priority(IcebergSnapshot snapshot) => snapshot.SnapshotId == metadata.CurrentSnapshotId ? 0
            : heads.Contains(snapshot.SnapshotId) ? 1 : 2;
        Totals[] totals = [new(), new(), new()];
        var seen = new Dictionary<string, Descriptor>(StringComparer.Ordinal);
        int visits = 0;
        foreach (var snapshot in metadata.Snapshots.OrderBy(Priority))
        {
            var bucket = totals[Priority(snapshot)];
            await foreach (var file in IcebergFileInspection.FilesAsync(table, snapshot.SnapshotId, cancellationToken)
                .ConfigureAwait(false))
            {
                if (visits == maxFileVisits)
                    throw new InvalidDataException("Iceberg retention file visit limit exceeded.");
                visits++;
                string key = locations.ResolveLocation(file.FilePath);
                var descriptor = new Descriptor(file.FileSizeInBytes, file.RecordCount, file.Content, file.FileFormat);
                if (seen.TryGetValue(key, out var prior))
                {
                    if (prior != descriptor)
                        throw new InvalidDataException("Conflicting descriptors for the same retained Iceberg file.");
                    continue;
                }
                // Charge the resolved identity, retained format, dictionary entry and growth.
                maxIndexBytes -= 256L + 2L * (key.Length + (long)file.FileFormat.Length);
                if (maxIndexBytes < 0)
                    throw new InvalidDataException("Iceberg retention index byte limit exceeded.");
                seen.Add(key, descriptor);
                bucket.Add(descriptor);
            }
        }
        cancellationToken.ThrowIfCancellationRequested();
        return new(metadata.TableUuid, table.MetadataSha256, metadata.CurrentSnapshotId, metadata.Snapshots.Count,
            visits, totals[0].Freeze(), totals[1].Freeze(), totals[2].Freeze());
    }
}
