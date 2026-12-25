using System.Globalization;
using System.Text;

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

/// <summary>A bounded selection of small or delete-bearing files from one immutable metadata revision.</summary>
public sealed class IcebergCompactionPlan
{
    private IcebergCompactionPlan(IcebergTable table, IcebergCompactionOptions options,
        IReadOnlyList<IcebergManifestEntry> selected, IReadOnlySet<string> obsoleteDeletePaths,
        bool hasDeletes, long inputBytes, long rows)
        => (Table, Options, SelectedFiles, ObsoleteDeleteFilePaths, HasDeletes, InputBytes, Rows) =
            (table, options, selected, obsoleteDeletePaths, hasDeletes, inputBytes, rows);

    public IcebergTable Table { get; }
    public IcebergCompactionOptions Options { get; }
    public IReadOnlyList<IcebergManifestEntry> SelectedFiles { get; }
    public IReadOnlySet<string> ObsoleteDeleteFilePaths { get; }
    public bool HasDeletes { get; }
    public long InputBytes { get; }
    public long Rows { get; }
    public bool IsNoOp => SelectedFiles.Count == 0 || (SelectedFiles.Count < 2 && !HasDeletes);

    public static async Task<IcebergCompactionPlan> CreateAsync(IcebergTable table,
        IcebergCompactionOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(table);
        options ??= new(); options.Validate();
        cancellationToken.ThrowIfCancellationRequested();
        ValidateProfile(table);

        var metadata = table.Metadata;
        bool isPartitioned = metadata.PartitionSpecs.Any(s => s.Fields.Count > 0);
        var limits = new IcebergPlanningLimits(MaxIndexBytes: options.MaxPlanningBytes);
        var allTasks = new List<IcebergScanTask>();
        await foreach (var task in new IcebergScanPlanner(limits).PlanAsync(table, cancellationToken: cancellationToken).ConfigureAwait(false))
        {
            cancellationToken.ThrowIfCancellationRequested();
            allTasks.Add(task);
        }

        // Identify candidate tasks: Parquet files that are small, carry live deletes, or come from a historical partition spec.
        var candidateTasks = new List<IcebergScanTask>();
        if (!isPartitioned)
        {
            foreach (var task in allTasks)
            {
                var file = task.Data.DataFile;
                if (!string.Equals(file.FileFormat, "PARQUET", StringComparison.OrdinalIgnoreCase) || file.RecordCount == 0)
                    continue;
                if (file.FileSizeInBytes <= options.SmallFileBytes || task.Deletes.Count > 0)
                    candidateTasks.Add(task);
            }
        }
        else
        {
            var groups = new Dictionary<string, List<IcebergScanTask>>(StringComparer.Ordinal);
            foreach (var task in allTasks)
            {
                var file = task.Data.DataFile;
                if (!string.Equals(file.FileFormat, "PARQUET", StringComparison.OrdinalIgnoreCase) || file.RecordCount == 0)
                    continue;
                bool hasDel = task.Deletes.Count > 0;
                bool isSmall = file.FileSizeInBytes <= options.SmallFileBytes;
                bool oldSpec = task.SpecId != metadata.DefaultSpecId;
                if (!hasDel && !isSmall && !oldSpec) continue;
                string key = $"{task.SpecId}:{CanonicalPartitionKey(file.Partition)}";
                if (!groups.TryGetValue(key, out var list))
                    groups[key] = list = [];
                list.Add(task);
            }
            foreach (var group in groups.Values)
            {
                if (group.Count >= 2 || group.Any(t => t.Deletes.Count > 0))
                    candidateTasks.AddRange(group);
            }
        }

        List<IcebergManifestEntry> selected = [];
        var selectedPaths = new HashSet<string>(StringComparer.Ordinal);
        long bytes = 0, rows = 0, retained = 0;
        bool hasDeletes = false;

        foreach (var task in candidateTasks)
        {
            var file = task.Data.DataFile;
            if (selected.Count >= options.MaxInputFiles)
                throw new InvalidDataException("Compaction exceeds max_input_files.");
            bool willRewrite = selected.Count > 0 || task.Deletes.Count > 0;
            if (willRewrite && (file.FileSizeInBytes > options.MaxInputBytes - bytes || file.RecordCount > options.MaxRows - rows))
                throw new InvalidDataException("Compaction exceeds max_input_bytes or max_rows.");
            long cost = 768L + file.FilePath.Length * 2L +
                160L * ((file.ColumnSizes?.Count ?? 0) + (file.ValueCounts?.Count ?? 0) + (file.NullValueCounts?.Count ?? 0) +
                    (file.NaNValueCounts?.Count ?? 0) + (file.LowerBounds?.Count ?? 0) + (file.UpperBounds?.Count ?? 0)) +
                (file.LowerBounds?.Values.Sum(value => (long)value.Length) ?? 0) +
                (file.UpperBounds?.Values.Sum(value => (long)value.Length) ?? 0) + (file.SplitOffsets?.Count ?? 0) * 8L;
            if (cost > options.MaxPlanningBytes - retained)
                throw new InvalidDataException("Compaction selection exceeds max_planning_bytes.");
            retained += cost;
            bytes += file.FileSizeInBytes;
            rows += file.RecordCount;
            if (task.Deletes.Count > 0) hasDeletes = true;
            selected.Add(task.Data);
            selectedPaths.Add(file.FilePath);
        }

        // Determine which delete files become obsolete after replacing selectedPaths:
        // 1) Any DV or single-file position delete whose ReferencedDataFile is in selectedPaths.
        // 2) Any multi-file position delete or equality delete not referenced by any unselected live data task.
        var neededByUnselected = new HashSet<string>(StringComparer.Ordinal);
        foreach (var task in allTasks)
        {
            if (selectedPaths.Contains(task.Data.DataFile.FilePath)) continue;
            foreach (var del in task.Deletes)
                neededByUnselected.Add(del.DataFile.FilePath);
        }
        var obsoleteDeletes = new HashSet<string>(StringComparer.Ordinal);
        foreach (var task in candidateTasks)
        {
            if (!selectedPaths.Contains(task.Data.DataFile.FilePath)) continue;
            foreach (var del in task.Deletes)
            {
                if (del.DataFile.ReferencedDataFile is { } refPath)
                {
                    if (selectedPaths.Contains(refPath))
                        obsoleteDeletes.Add(del.DataFile.FilePath);
                }
                else if (!neededByUnselected.Contains(del.DataFile.FilePath))
                {
                    obsoleteDeletes.Add(del.DataFile.FilePath);
                }
            }
        }

        return new(table, options, selected.AsReadOnly(), obsoleteDeletes, hasDeletes, bytes, rows);
    }

    private static string CanonicalPartitionKey(IReadOnlyDictionary<int, object?> partition)
    {
        if (partition.Count == 0) return string.Empty;
        var sb = new StringBuilder();
        foreach (var kv in partition.OrderBy(p => p.Key))
        {
            sb.Append(kv.Key.ToString(CultureInfo.InvariantCulture)).Append('=');
            sb.Append(kv.Value switch
            {
                null => "<null>",
                byte[] bytes => Convert.ToBase64String(bytes),
                IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
                _ => kv.Value.ToString()
            });
            sb.Append(';');
        }
        return sb.ToString();
    }

    private static void ValidateProfile(IcebergTable table)
    {
        var metadata = table.Metadata;
        if (metadata.FormatVersion is not (2 or 3))
            throw new NotSupportedException("Compaction requires an Iceberg v2 or v3 table.");
        if (metadata.Properties.Keys.Any(key => key.StartsWith("encryption.", StringComparison.Ordinal)))
            throw new NotSupportedException("Compaction does not support table encryption.");
    }
}
