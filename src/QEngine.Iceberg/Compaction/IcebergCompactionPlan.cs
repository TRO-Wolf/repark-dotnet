namespace QEngine.Iceberg;

public sealed record IcebergCompactionOptions
{
    public long SmallFileBytes { get; init; } = 4L << 20;
    public long MaxInputBytes { get; init; } = 64L << 20;
    public long MaxRows { get; init; } = 250_000;
    public long MaxDecodedBytes { get; init; } = 64L << 20;
    public long MaxOutputBytes { get; init; } = 128L << 20;
    public int MaxInputFiles { get; init; } = 10_000;
    public long MaxPlanningBytes { get; init; } = 16L << 20;

    internal void Validate()
    {
        if (SmallFileBytes <= 0 || MaxInputBytes <= 0 || MaxRows <= 0 || MaxDecodedBytes <= 0 ||
            MaxOutputBytes <= 0 || MaxInputFiles <= 0 || MaxPlanningBytes <= 0)
            throw new ArgumentOutOfRangeException(nameof(IcebergCompactionOptions), "Compaction limits must be positive.");
    }
}

public sealed record IcebergCompactionRequest(IReadOnlyList<string> Identifier, Guid OperationId,
    string ExpectedTableUuid, long? ExpectedSnapshotId, int ExpectedSchemaId, IcebergCompactionOptions? Options = null);

/// <summary>A bounded selection of nonempty small files from one immutable local metadata revision.</summary>
public sealed class IcebergCompactionPlan
{
    private IcebergCompactionPlan(IcebergTable table, IcebergCompactionOptions options,
        IReadOnlyList<IcebergManifestEntry> selected, long inputBytes, long rows)
        => (Table, Options, SelectedFiles, InputBytes, Rows) = (table, options, selected, inputBytes, rows);

    public IcebergTable Table { get; }
    public IcebergCompactionOptions Options { get; }
    public IReadOnlyList<IcebergManifestEntry> SelectedFiles { get; }
    public long InputBytes { get; }
    public long Rows { get; }
    public bool IsNoOp => SelectedFiles.Count < 2;

    public static async Task<IcebergCompactionPlan> CreateAsync(IcebergTable table,
        IcebergCompactionOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        options ??= new(); options.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        ValidateProfile(table);
        var limits = new IcebergPlanningLimits(MaxIndexBytes: options.MaxPlanningBytes);
        List<IcebergManifestEntry> selected = [];
        long bytes = 0, rows = 0, retained = 0;
        bool anyData = false;
        await foreach (var task in new IcebergScanPlanner(limits).PlanAsync(table, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            anyData = true;
            if (task.SnapshotHasDeletes || task.Deletes.Count != 0)
                throw new NotSupportedException("Compaction requires a table without live delete files.");
            var file = task.Data.DataFile;
            if (file.FileFormat != "PARQUET" || file.Partition.Count != 0 || file.SortOrderId is > 0)
                throw new NotSupportedException("Compaction requires unpartitioned, unsorted Parquet data files.");
            if (file.RecordCount == 0 || file.FileSizeInBytes > options.SmallFileBytes) continue;
            if (selected.Count >= options.MaxInputFiles) throw new InvalidDataException("Compaction exceeds max_input_files.");
            // A single eligible file is an unchanged operation, so rewrite-only input
            // limits apply once there is an actual group of at least two files.
            if (selected.Count > 0 && (file.FileSizeInBytes > options.MaxInputBytes - bytes || file.RecordCount > options.MaxRows - rows))
                throw new InvalidDataException("Compaction exceeds max_input_bytes or max_rows.");
            long cost = 768L + file.FilePath.Length * 2L +
                160L * ((file.ColumnSizes?.Count ?? 0) + (file.ValueCounts?.Count ?? 0) + (file.NullValueCounts?.Count ?? 0) +
                    (file.NaNValueCounts?.Count ?? 0) + (file.LowerBounds?.Count ?? 0) + (file.UpperBounds?.Count ?? 0)) +
                (file.LowerBounds?.Values.Sum(value => (long)value.Length) ?? 0) +
                (file.UpperBounds?.Values.Sum(value => (long)value.Length) ?? 0) + (file.SplitOffsets?.Count ?? 0) * 8L;
            if (cost > options.MaxPlanningBytes - retained) throw new InvalidDataException("Compaction selection exceeds max_planning_bytes.");
            retained += cost; bytes += file.FileSizeInBytes; rows += file.RecordCount;
            selected.Add(task.Data);
        }
        // A delete-only snapshot yields no data tasks, so it still needs an explicit live-delete check.
        if (!anyData && table.Metadata.SelectSnapshot() is { } snapshot)
        {
            var reader = new IcebergManifestReader();
            await using var list = await table.Files.OpenReadAsync(snapshot.ManifestList, cancellationToken).ConfigureAwait(false);
            await foreach (var manifest in reader.ReadManifestListAsync(list, cancellationToken).ConfigureAwait(false))
            {
                if (manifest.Content != IcebergManifestContent.Deletes) continue;
                await using var input = await table.Files.OpenReadAsync(manifest.ManifestPath, cancellationToken).ConfigureAwait(false);
                await foreach (var _ in reader.ReadLiveEntriesAsync(input, manifest, cancellationToken).ConfigureAwait(false))
                    throw new NotSupportedException("Compaction requires a table without live delete files.");
            }
        }
        return new(table, options, selected.AsReadOnly(), bytes, rows);
    }

    private static void ValidateProfile(IcebergTable table)
    {
        var metadata = table.Metadata;
        if (table.Files is not IcebergLocalFileIO || metadata.FormatVersion is not (2 or 3) || metadata.PartitionSpecs.Count != 1 ||
            metadata.PartitionSpecs[0].Fields.Count != 0 || metadata.DefaultSortOrderId != 0)
            throw new NotSupportedException("Compaction requires a local unpartitioned, unsorted v2/v3 table with a single partition spec.");
        if (metadata.Properties.Keys.Any(key => key.StartsWith("encryption.", StringComparison.Ordinal) ||
            key is "write.data.path" or "write.metadata.path" or "write.location-provider.impl"))
            throw new NotSupportedException("Compaction does not support encryption or custom storage policies.");
        foreach (var field in metadata.CurrentSchema.Fields)
            if (field.Type is not IcebergPrimitiveType primitive || primitive.Name is not
                ("boolean" or "int" or "long" or "float" or "double" or "string" or "date" or "timestamp" or "timestamptz" or "timestamp_ns" or "timestamptz_ns") && primitive.Precision is null)
                throw new NotSupportedException($"Compaction does not support Iceberg field type '{field.Type}'.");
    }
}
