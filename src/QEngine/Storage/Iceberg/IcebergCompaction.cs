using Apache.Arrow;
using ParquetSharp.Arrow;
using QEngine.Iceberg;

namespace QEngine;

/// <summary>Streaming partition-, sort- and delete-aware Parquet bin-pack compactor (local and remote S3).</summary>
public static class IcebergCompaction
{
    public static Task<IcebergWriteReceipt> CompactAsync(IcebergLocalCatalog catalog, IcebergCompactionRequest request,
        EngineOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        return catalog.CompactAsync(request, (plan, directory, token) => Rewrite(plan, directory, token, options), cancellationToken);
    }

    /// <summary>Stream selected files through NativeIcebergScan into IcebergDataWriter (partitioned, sorted, delete-aware).</summary>
    public static IcebergStagedData Rewrite(IcebergCompactionPlan plan, string directory,
        CancellationToken cancellationToken = default, EngineOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        cancellationToken.ThrowIfCancellationRequested();
        if (plan.IsNoOp) throw new InvalidOperationException("A no-op compaction does not need a data rewrite.");
        options ??= new();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxStateRows);
        if (plan.Rows > Math.Min(options.MaxStateRows, int.MaxValue))
            throw new InvalidDataException("Compaction exceeds the engine row-state limit.");

        long budget = Math.Min(plan.Options.MaxDecodedBytes, options.MaxMemoryBytes);
        var metadata = plan.Table.Metadata;
        var defaultSpec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        bool preserveLineage = metadata.FormatVersion >= 3;
        var writeSchema = preserveLineage ? metadata.CurrentSchema.WithRowLineageFields() : metadata.CurrentSchema;
        IEnumerable<string>? scanColumns = preserveLineage
            ? metadata.CurrentSchema.Fields.Select(f => f.Name).Concat(["_row_id", "_last_updated_sequence_number"])
            : null;

        var selected = plan.SelectedFiles.Select(entry => entry.DataFile.FilePath).ToHashSet(StringComparer.Ordinal);
        int batchSize = (int)Math.Min(options.BatchSize, Math.Max(1, Math.Min(4096, plan.Options.MaxRows)));
        var scanOptions = options with { BatchSize = batchSize, ParquetParallelism = 1 };
        var source = QueryEngine.BindIcebergFiles(plan.Table, selected, scanOptions, scanColumns);

        long streamedRows = 0;
        var budgeted = new Relation(source.Schema, ct => StreamBudgeted(source, budget, plan.Options.MaxRows, ct));
        var sorted = IcebergDataWriter.SortForTable(budgeted, metadata, options);

        long defaultTargetBytes = defaultSpec.Fields.Count == 0 && plan.InputBytes <= (128L << 20)
            ? long.MaxValue
            : 128L << 20;
        var baseWriteOpts = new IcebergDataWriteOptions
        {
            RowGroupRows = (int)Math.Min(65_536, Math.Max(1, plan.Options.MaxRows)),
            RowGroupBytes = Math.Max(1, Math.Min(8L << 20, budget)),
            TargetFileSizeBytes = defaultTargetBytes,
            MaxRowGroupsPerFile = int.MaxValue,
            MaxFiles = Math.Max(1, Math.Min(10_000, plan.SelectedFiles.Count)),
            MaxValueBytes = (int)Math.Min(1L << 20, Math.Max(1, budget)),
            MaxStageBytes = plan.Options.MaxOutputBytes,
            MaxBufferedBytes = Math.Max(1, Math.Min(64L << 20, budget))
        };
        var writeOptions = IcebergDataWriteOptions.FromTableProperties(metadata.Properties, baseWriteOpts, metadata.DefaultSortOrderId);
        // Always cap stage bytes by compaction's explicit MaxOutputBytes limit.
        writeOptions = writeOptions with { MaxStageBytes = plan.Options.MaxOutputBytes };

        IcebergDataWriteResult? staged = null;
        try
        {
            staged = defaultSpec.Fields.Count == 0
                ? IcebergDataWriter.WriteWithDigest(sorted, writeSchema, directory, cancellationToken, writeOptions)
                : IcebergDataWriter.WriteWithDigest(sorted, writeSchema, defaultSpec, directory, cancellationToken, writeOptions);

            if (!plan.HasDeletes && (streamedRows != plan.Rows || staged.RecordCount != plan.Rows))
                throw new InvalidDataException("Compaction output row count differs from its manifest.");
            if (plan.HasDeletes && (streamedRows > plan.Rows || staged.RecordCount != streamedRows))
                throw new InvalidDataException("Compaction delete-filtered output row count is inconsistent.");
            long totalBytes = staged.Files.Sum(f => f.FileSizeInBytes);
            if (totalBytes > plan.Options.MaxOutputBytes)
                throw new InvalidDataException("Compaction output exceeds max_output_bytes.");
            return new(staged.Files, staged.InputSha256);
        }
        catch
        {
            if (staged is not null)
                foreach (var file in staged.Files)
                    try { File.Delete(new Uri(file.FilePath).LocalPath); }
                    catch (IOException) { }
                    catch (UnauthorizedAccessException) { }
            throw;
        }

        IEnumerable<RecordBatch> StreamBudgeted(Relation input, long decodedBudget, long maxRows, CancellationToken token)
        {
            foreach (var batch in input.Read(token))
            {
                using var owner = new BatchOwner(batch);
                token.ThrowIfCancellationRequested();
                long batchBytes = 0;
                for (int row = 0; row < batch.Length; row++)
                {
                    if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                    long rowBytes = RetainedSize.Row(batch, row);
                    if (rowBytes > decodedBudget - batchBytes)
                        throw new InvalidDataException("Compaction exceeds max_decoded_bytes while streaming batch.");
                    batchBytes += rowBytes;
                }
                streamedRows = checked(streamedRows + batch.Length);
                if (streamedRows > maxRows)
                    throw new InvalidDataException("Compaction streamed rows exceed max_rows.");
                yield return owner.Slice(0, batch.Length);
            }
        }
    }
}
