using System.Runtime.CompilerServices;

namespace QEngine.Iceberg;

public sealed record IcebergFileInfo(string FilePath, long FileSizeInBytes, long RecordCount, int SpecId,
    IcebergFileContent Content, string FileFormat);

/// <summary>Independent bounds for each output page and the exact duplicate-detection indexes.</summary>
public sealed record IcebergFilePageOptions
{
    public int MaxFilesPerPage { get; init; } = 1024;
    public long MaxBytesPerPage { get; init; } = 1024 * 1024;
    public long MaxFileIndexBytes { get; init; } = 64L * 1024 * 1024;
    public long MaxManifestIndexBytes { get; init; } = 16L * 1024 * 1024;

    public void Validate()
    {
        if (MaxFilesPerPage is <= 0 or > 65_536)
            throw new ArgumentOutOfRangeException(nameof(MaxFilesPerPage), "File pages must contain at most 65536 files.");
        if (MaxBytesPerPage is < 256 or > 16L * 1024 * 1024)
            throw new ArgumentOutOfRangeException(nameof(MaxBytesPerPage), "File page byte limits must be between 256 bytes and 16 MiB.");
        if (MaxFileIndexBytes <= 0) throw new ArgumentOutOfRangeException(nameof(MaxFileIndexBytes));
        if (MaxManifestIndexBytes <= 0) throw new ArgumentOutOfRangeException(nameof(MaxManifestIndexBytes));
    }
}

/// <summary>
/// A nonempty page in manifest-list and manifest-entry order. EstimatedBytes conservatively charges
/// encoded rows, including string escaping and row overhead; the one-time stream header is separate.
/// </summary>
public sealed record IcebergFilePage(string TableUuid, long SnapshotId, IReadOnlyList<IcebergFileInfo> Files,
    long EstimatedBytes);

/// <summary>Authorized local or S3 inventory. Includes live delete files even when they match no live data.</summary>
public static class IcebergFileInspection
{
    /// <summary>
    /// Streams one selected immutable snapshot without accumulating the inventory. The snapshot is
    /// selected when this method is called, so later catalog appends cannot move the enumeration.
    /// Exact duplicate indexes have independent byte limits rather than a total response-size limit.
    /// </summary>
    public static IAsyncEnumerable<IcebergFileInfo> FilesAsync(IcebergTable table, long? snapshotId = null,
        CancellationToken cancellationToken = default)
    {
        var (locations, snapshot) = Select(table, snapshotId, cancellationToken);
        return ReadFilesAsync(table, locations, snapshot, new(), cancellationToken);
    }

    /// <summary>
    /// Streams bounded pages in one linear pass over the selected snapshot. There are no external
    /// continuation tokens or retained server sessions; disposing the enumerator closes its streams.
    /// Empty snapshots yield no pages. A single row larger than the byte limit fails explicitly.
    /// </summary>
    public static IAsyncEnumerable<IcebergFilePage> FilePagesAsync(IcebergTable table,
        IcebergFilePageOptions? options = null, long? snapshotId = null,
        CancellationToken cancellationToken = default)
    {
        options ??= new();
        options.Validate();
        var (locations, snapshot) = Select(table, snapshotId, cancellationToken);
        return ReadPagesAsync(table, locations, snapshot, options, cancellationToken);
    }

    private static (IIcebergLocationAccess Locations, IcebergSnapshot? Snapshot) Select(IcebergTable table,
        long? snapshotId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(table);
        cancellationToken.ThrowIfCancellationRequested();
        var locations = IcebergLocationAccess.Require(table.Files);
        // Unwrap the closed authorization chain now, including relocations around unknown IO.
        bool remote = locations.IsRemote;
        try
        {
            locations.ResolveLocation(table.MetadataLocation);
            var snapshot = table.Metadata.SelectSnapshot(snapshotId);
            if (snapshot is not null) locations.ResolveLocation(snapshot.ManifestList);
            return (locations, snapshot);
        }
        catch (Exception error) when (remote && error is not OperationCanceledException)
        { throw Redact(error); }
    }

    private static async IAsyncEnumerable<IcebergFilePage> ReadPagesAsync(IcebergTable table,
        IIcebergLocationAccess locations, IcebergSnapshot? snapshot, IcebergFilePageOptions options,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (snapshot is null) yield break;
        List<IcebergFileInfo> page = [];
        long bytes = 0;
        await foreach (var file in ReadFilesAsync(table, locations, snapshot, options, cancellationToken).ConfigureAwait(false))
        {
            long size = 256L + 6L * (file.FilePath.Length + file.FileFormat.Length);
            if (size > options.MaxBytesPerPage)
                throw new InvalidDataException("An Iceberg file inventory row exceeds the page byte limit.");
            if (page.Count > 0 && bytes + size > options.MaxBytesPerPage)
            {
                yield return new(table.Metadata.TableUuid, snapshot.SnapshotId, page.AsReadOnly(), bytes);
                cancellationToken.ThrowIfCancellationRequested();
                page = [];
                bytes = 0;
            }
            page.Add(file);
            bytes += size;
            if (page.Count == options.MaxFilesPerPage)
            {
                yield return new(table.Metadata.TableUuid, snapshot.SnapshotId, page.AsReadOnly(), bytes);
                cancellationToken.ThrowIfCancellationRequested();
                page = [];
                bytes = 0;
            }
        }
        if (page.Count > 0)
            yield return new(table.Metadata.TableUuid, snapshot.SnapshotId, page.AsReadOnly(), bytes);
    }

    private static async IAsyncEnumerable<IcebergFileInfo> ReadFilesAsync(IcebergTable table,
        IIcebergLocationAccess locations, IcebergSnapshot? snapshot, IcebergFilePageOptions options,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var iterator = ReadFilesCoreAsync(table, locations, snapshot, options, cancellationToken).GetAsyncEnumerator();
        try
        {
            while (true)
            {
                bool next;
                try { next = await iterator.MoveNextAsync().ConfigureAwait(false); }
                catch (ValidationFailure error) { throw new InvalidDataException(error.Message); }
                catch (Exception error) when (locations.IsRemote && error is not OperationCanceledException)
                { throw Redact(error); }
                if (!next) yield break;
                yield return iterator.Current;
            }
        }
        finally
        {
            try { await iterator.DisposeAsync().ConfigureAwait(false); }
            catch (Exception error) when (locations.IsRemote && error is not OperationCanceledException)
            { throw Redact(error); }
        }
    }

    private static async IAsyncEnumerable<IcebergFileInfo> ReadFilesCoreAsync(IcebergTable table,
        IIcebergLocationAccess locations, IcebergSnapshot? snapshot, IcebergFilePageOptions options,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (snapshot is null) yield break;
        var specs = table.Metadata.PartitionSpecs.ToDictionary(s => s.SpecId);
        var reader = new IcebergManifestReader();
        var manifests = new HashSet<string>(StringComparer.Ordinal);
        var paths = new HashSet<string>(StringComparer.Ordinal);
        long manifestBudget = options.MaxManifestIndexBytes;
        long fileBudget = options.MaxFileIndexBytes;
        // Recheck the selected path at enumeration time so revoked host policy cannot bypass checks.
        locations.ResolveLocation(snapshot.ManifestList);
        await using var list = await table.Files.OpenReadAsync(snapshot.ManifestList, cancellationToken).ConfigureAwait(false);
        await foreach (var manifest in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();
            string manifestPath = locations.ResolveLocation(manifest.ManifestPath);
            Reserve(ref manifestBudget, manifestPath, "manifest");
            if (!specs.TryGetValue(manifest.PartitionSpecId, out var spec) || manifest.SequenceNumber > snapshot.SequenceNumber ||
                !manifests.Add(manifestPath)) throw new ValidationFailure("Invalid or duplicate Iceberg manifest.");
            await using var stream = await table.Files.OpenReadAsync(manifest.ManifestPath, cancellationToken).ConfigureAwait(false);
            if (stream.Length != manifest.ManifestLength) throw new ValidationFailure("Invalid Iceberg manifest size.");
            await foreach (var entry in reader.ReadLiveEntriesAsync(stream, manifest, cancellationToken).ConfigureAwait(false))
            {
                cancellationToken.ThrowIfCancellationRequested();
                var file = entry.DataFile;
                string path = locations.ResolveLocation(file.FilePath);
                if (file.ReferencedDataFile is not null) locations.ResolveLocation(file.ReferencedDataFile);
                Reserve(ref fileBudget, path, "file");
                if (!paths.Add(path)) throw new ValidationFailure("Duplicate live Iceberg file.");
                if (file.Partition.Count != spec.Fields.Count || spec.Fields.Any(f => !file.Partition.ContainsKey(f.FieldId)))
                    throw new ValidationFailure("Iceberg file partition does not match its writer spec.");
                yield return new(file.FilePath, file.FileSizeInBytes, file.RecordCount, manifest.PartitionSpecId,
                    file.Content, file.FileFormat);
            }
        }
    }

    private static void Reserve(ref long budget, string path, string kind)
    {
        // Charge the retained UTF-16 path, hash-set entry, capacity growth and allocation overhead.
        long bytes = 256L + path.Length * 2L;
        if (bytes > budget) throw new ValidationFailure($"Iceberg file inventory {kind} index exceeded its byte budget.");
        budget -= bytes;
    }

    // Reader/HTTP failures can contain untrusted Avro strings, object paths or credential-provider
    // diagnostics. Preserve only our own constant validation messages and never retain an inner error.
    private sealed class ValidationFailure(string message) : Exception(message);
    private static Exception Redact(Exception error) => error switch
    {
        UnauthorizedAccessException => new UnauthorizedAccessException("Iceberg file inventory storage access was denied."),
        NotSupportedException => new NotSupportedException("Unsupported Iceberg file inventory metadata."),
        KeyNotFoundException => new KeyNotFoundException("Iceberg file inventory metadata object does not exist."),
        ObjectDisposedException => new ObjectDisposedException("Iceberg file inventory storage"),
        InvalidDataException => new InvalidDataException("Invalid Iceberg file inventory metadata."),
        IOException or HttpRequestException => new IOException("Unable to read Iceberg file inventory metadata."),
        _ => new InvalidDataException("Unable to read Iceberg file inventory metadata.")
    };
}
