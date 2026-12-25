using System.Security.Cryptography;
using System.Text.Json;

namespace QEngine.Iceberg;

public sealed partial class IcebergLocalCatalog : IIcebergMergeCatalog
{
    /// <summary>Validate the merge envelope and write grant before consuming a source or creating scratch files.</summary>
    public void ValidateMergeRequest(IcebergMergeRequest request)
    {
        _ = NormalizeMerge(request);
        _ = WritableName(request.Identifier);
    }

    public async Task<IcebergWriteReceipt> MergeAsync(IcebergMergeRequest request, string inputSha256,
        Func<IcebergTable, string, CancellationToken, IcebergMergeStagedData> stage,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(stage);
        request = NormalizeMerge(request);
        cancellationToken.ThrowIfCancellationRequested();
        var (ns, name) = WritableName(request.Identifier);
        if (inputSha256 is not { Length: 64 } || !inputSha256.All(char.IsAsciiHexDigit))
            throw new ArgumentException("Merge requires a SHA-256 source fingerprint.", nameof(inputSha256));
        var fingerprint = MergeFingerprint(request, inputSha256);
        using (var db = Open())
            if (Receipt(db, null, ns, name, request.OperationId, fingerprint, "merge") is { } replay)
            {
                IcebergTable current;
                try { current = await LoadTableAsync(request.Identifier, cancellationToken).ConfigureAwait(false); }
                catch (Exception error) when (error is KeyNotFoundException or FileNotFoundException or DirectoryNotFoundException)
                { throw new IcebergCommitUnknownException(request.OperationId, error); }
                if (current.Metadata.TableUuid != replay.TableUuid)
                    throw new IcebergCommitUnknownException(request.OperationId, new InvalidOperationException("The original merge table identity is no longer current."));
                return replay;
            }
        var prior = await LoadTableAsync(request.Identifier, cancellationToken).ConfigureAwait(false);
        if (request.ExpectedTableUuid is not null && !Guid.Parse(prior.Metadata.TableUuid).Equals(Guid.Parse(request.ExpectedTableUuid)) ||
            prior.Metadata.CurrentSnapshotId != request.ExpectedSnapshotId)
            throw new IcebergConflictException("The Iceberg merge table identity or snapshot differs from the expected base.");
        var (targetRows, hasDeletes) = await ValidateMergeTableWithDeletesAsync(prior, request.Options!, cancellationToken).ConfigureAwait(false);
        var root = Files.Resolve(prior.Metadata.Location);
        if (root == Files.Warehouse) throw new UnauthorizedAccessException("A writable merge target needs a dedicated directory.");
        var attemptId = Guid.NewGuid();
        var data = Files.Resolve(Path.Combine(root, "data", attemptId.ToString("N")));
        var metadata = Files.Resolve(Path.Combine(root, "metadata"));
        var artifacts = new List<string>();
        var attempt = RegisterWriteAttempt(ns, name, prior, "merge", request.OperationId, attemptId, cancellationToken);
        var retain = false;
        try
        {
            Directory.CreateDirectory(data);
            Directory.CreateDirectory(metadata);
            var result = stage(prior, data, cancellationToken);
            if (result.Counts.Inserted < 0 || result.Counts.Updated < 0 || result.Counts.Deleted < 0 || result.Counts.Unchanged < 0)
                throw new InvalidDataException("Merge counts must be nonnegative.");
            long scannedTarget = checked(result.Counts.Updated + result.Counts.Deleted + result.Counts.Unchanged);
            if (hasDeletes ? scannedTarget > targetRows : scannedTarget != targetRows)
                throw new InvalidDataException("Merge counts do not cover the pinned target rows exactly.");
            var files = result.Files.ToArray();
            var seen = new HashSet<string>(StringComparer.Ordinal);
            long bytes = 0, rows = 0;
            foreach (var file in files)
            {
                var path = Files.Resolve(file.FilePath);
                if (Path.GetDirectoryName(path) != data || !seen.Add(path) || file.Content != IcebergFileContent.Data ||
                    file.FileFormat != "PARQUET" || file.Partition.Count != 0 || file.RecordCount <= 0 ||
                    file.FileSizeInBytes <= 0 || new FileInfo(path).Length != file.FileSizeInBytes || file.FileSizeInBytes > request.Options!.MaxStageBytes - bytes)
                    throw new InvalidDataException("Invalid, unowned or oversized merge output file.");
                bytes += file.FileSizeInBytes;
                rows = checked(rows + file.RecordCount);
                using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.Read);
                RandomAccess.FlushToDisk(handle);
            }
            if (rows != result.Counts.OutputRows || rows > request.Options!.MaxRows)
                throw new InvalidDataException("Merge output rows do not match its counts or exceed the row limit.");
            var counts = result.Counts;
            if (counts.IsUnchanged)
                return Publish(new(ns, name, request.OperationId, fingerprint, prior.MetadataLocation, prior.MetadataLocation,
                    prior.Metadata.TableUuid, prior.Metadata.CurrentSnapshotId, rows, "merge", Unchanged: true,
                    Inserted: counts.Inserted, Updated: counts.Updated, Deleted: counts.Deleted, UnchangedRows: counts.Unchanged), cancellationToken);
            var commit = new IcebergSnapshotCommit(Files, prior, prior.Metadata, metadata, artifacts);
            var (location, snapshot) = await commit.StageAsync(IcebergWriteMode.Overwrite, request.OperationId, files, cancellationToken).ConfigureAwait(false);
            IcebergDurability.SyncDirectories(data, metadata, Files.Warehouse);
            return Publish(new(ns, name, request.OperationId, fingerprint, prior.MetadataLocation, location,
                prior.Metadata.TableUuid, snapshot, rows, "merge", Inserted: counts.Inserted, Updated: counts.Updated,
                Deleted: counts.Deleted, UnchangedRows: counts.Unchanged), cancellationToken, committing: () => retain = true,
                writeAttempt: attempt);
        }
        finally
        {
            if (!retain) CleanupStagedOutput(attempt, artifacts, data);
        }
    }

    internal static IcebergMergeRequest NormalizeMerge(IcebergMergeRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(request.Keys);
        if (request.OperationId == Guid.Empty || request.ExpectedSnapshotId <= 0 ||
            request.ExpectedTableUuid is not null && !Guid.TryParse(request.ExpectedTableUuid, out _))
            throw new ArgumentException("Merge requires a valid operation ID, table UUID and existing pinned target snapshot.");
        var keys = request.Keys.ToArray();
        var stamps = request.StampColumns?.ToArray() ?? [];
        if (keys.Length is 0 or > 64 || keys.Concat(stamps).Any(string.IsNullOrWhiteSpace) ||
            keys.Concat(stamps).Distinct(StringComparer.Ordinal).Count() != keys.Length + stamps.Length)
            throw new ArgumentException("Expected unique merge keys and disjoint stamp columns.");
        var options = request.Options ?? new();
        options.Validate();
        return request with { Identifier = request.Identifier.ToArray(), Keys = keys, StampColumns = stamps,
            ExpectedTableUuid = request.ExpectedTableUuid is null ? null : Guid.Parse(request.ExpectedTableUuid).ToString("D"),
            DeleteMissingIn = request.DeleteMissingIn?.Clone(), Options = options };
    }

    internal static string MergeFingerprint(IcebergMergeRequest request, string sourceDigest)
    {
        using var output = new MemoryStream();
        using (var writer = new Utf8JsonWriter(output))
        {
            writer.WriteStartArray(); writer.WriteStringValue("merge-v1");
            JsonSerializer.Serialize(writer, request.Identifier); writer.WriteStringValue(request.ExpectedTableUuid);
            writer.WriteNumberValue(request.ExpectedSnapshotId); JsonSerializer.Serialize(writer, request.Keys);
            JsonSerializer.Serialize(writer, request.StampColumns); writer.WriteStringValue(sourceDigest.ToLowerInvariant());
            if (request.DeleteMissingIn.HasValue) Canonical(writer, request.DeleteMissingIn.Value); else writer.WriteNullValue();
            writer.WriteEndArray();
        }
        return Convert.ToHexStringLower(SHA256.HashData(output.ToArray()));
        static void Canonical(Utf8JsonWriter writer, JsonElement value)
        {
            if (value.ValueKind == JsonValueKind.Object)
            {
                writer.WriteStartObject();
                foreach (var property in value.EnumerateObject().OrderBy(property => property.Name, StringComparer.Ordinal))
                { writer.WritePropertyName(property.Name); Canonical(writer, property.Value); }
                writer.WriteEndObject();
            }
            else if (value.ValueKind == JsonValueKind.Array)
            { writer.WriteStartArray(); foreach (var item in value.EnumerateArray()) Canonical(writer, item); writer.WriteEndArray(); }
            else value.WriteTo(writer);
        }
    }

    internal static async Task<long> ValidateMergeTable(IcebergTable table, IcebergMergeOptions options, CancellationToken token)
    {
        var (rows, _) = await ValidateMergeTableWithDeletesAsync(table, options, token).ConfigureAwait(false);
        return rows;
    }

    internal static async Task<(long PhysicalRows, bool HasDeletes)> ValidateMergeTableWithDeletesAsync(IcebergTable table, IcebergMergeOptions options, CancellationToken token)
    {
        var metadata = table.Metadata;
        if (metadata.PartitionSpecs.Count != 1 || metadata.PartitionSpecs[0].Fields.Count != 0 ||
            metadata.CurrentSchema.Fields.Any(field => field.Type is not IcebergPrimitiveType) ||
            metadata.Properties.Keys.Any(key => key.StartsWith("encryption.", StringComparison.Ordinal) || key is "write.data.path" or "write.metadata.path" or "write.location-provider.impl"))
            throw new NotSupportedException("Merge requires an unpartitioned v2/v3 table with primitive columns and standard storage.");
        bool hasDeletes = false;
        if (metadata.SelectSnapshot() is { } snapshot)
        {
            var reader = new IcebergManifestReader();
            await using var list = await table.Files.OpenReadAsync(snapshot.ManifestList, token).ConfigureAwait(false);
            await foreach (var manifest in reader.ReadManifestListAsync(list, token).ConfigureAwait(false))
                if (manifest.Content == IcebergManifestContent.Deletes)
                {
                    await using var input = await table.Files.OpenReadAsync(manifest.ManifestPath, token).ConfigureAwait(false);
                    await foreach (var _ in reader.ReadLiveEntriesAsync(input, manifest, token).ConfigureAwait(false))
                    {
                        hasDeletes = true;
                        break;
                    }
                }
        }
        long rows = await ValidateMergeFilesAsync(table, options, token, allowDeletes: true).ConfigureAwait(false);
        return (rows, hasDeletes);
    }

    // Callers validate the supported partition spec and check delete-only snapshots separately.
    internal static async Task<long> ValidateMergeFilesAsync(IcebergTable table, IcebergMergeOptions options,
        CancellationToken token, Action<IcebergDataFile>? inspect = null, bool allowDeletes = false,
        bool allowSorted = false, bool enforceRowAndByteLimits = true)
    {
        long bytes = 0, rows = 0;
        var files = 0;
        int fileLimit = enforceRowAndByteLimits ? options.MaxInputFiles : Math.Max(options.MaxInputFiles, 100_000);
        await foreach (var task in new IcebergScanPlanner(new(MaxIndexBytes: Math.Min(16L << 20, options.MaxMemoryBytes)))
            .PlanAsync(table, cancellationToken: token).ConfigureAwait(false))
        {
            var file = task.Data.DataFile;
            if ((!allowDeletes && (task.SnapshotHasDeletes || task.Deletes.Count != 0)) ||
                file.FileFormat != "PARQUET" || (!allowSorted && file.SortOrderId is > 0))
                throw new NotSupportedException("Merge does not yet support live delete files or sorted files.");
            if (++files > fileLimit ||
                (enforceRowAndByteLimits && (file.FileSizeInBytes > options.MaxInputBytes - bytes || file.RecordCount > options.MaxRows - rows)))
                throw new InvalidDataException("Merge target exceeds its input file, byte or row limit.");
            inspect?.Invoke(file);
            bytes = checked(bytes + file.FileSizeInBytes);
            rows = checked(rows + file.RecordCount);
        }
        return rows;
    }
}
