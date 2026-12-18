using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;

namespace QEngine;

/// <summary>Bounded local Parquet rewriting with decoded-row verification before conditional publication.</summary>
public static class IcebergCompaction
{
    public static Task<IcebergWriteReceipt> CompactAsync(IcebergLocalCatalog catalog, IcebergCompactionRequest request,
        EngineOptions? options = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        return catalog.CompactAsync(request, (plan, directory, token) => Rewrite(plan, directory, token, options), cancellationToken);
    }

    /// <summary>Rewrite only selected files, verify the ordered logical row digest, and return one owned output file.</summary>
    public static IcebergStagedData Rewrite(IcebergCompactionPlan plan, string directory,
        CancellationToken cancellationToken = default, EngineOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentException.ThrowIfNullOrWhiteSpace(directory);
        cancellationToken.ThrowIfCancellationRequested();
        if (plan.IsNoOp) throw new InvalidOperationException("A no-op compaction does not need a data rewrite.");
        if (plan.Table.Files is not IcebergLocalFileIO local) throw new NotSupportedException("Compaction requires local files.");
        options ??= new();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxStateRows);
        if (plan.Rows > Math.Min(options.MaxStateRows, int.MaxValue)) throw new InvalidDataException("Compaction exceeds the engine row-state limit.");
        long budget = Math.Min(plan.Options.MaxDecodedBytes, options.MaxMemoryBytes);
        Preflight(plan.SelectedFiles.Select(entry => entry.DataFile), local, budget, cancellationToken);
        // One-row source batches cap dictionary expansion before the accumulated rewrite budget
        // can inspect a value. The bounded row store is then encoded in normal-sized row groups.
        var scanOptions = options with { BatchSize = 1, ParquetParallelism = 1 };
        var selected = plan.SelectedFiles.Select(entry => entry.DataFile.FilePath).ToHashSet(StringComparer.Ordinal);
        bool preserveLineage = plan.Table.Metadata.FormatVersion >= 3;
        var writeSchema = preserveLineage ? plan.Table.Metadata.CurrentSchema.WithRowLineageFields() : plan.Table.Metadata.CurrentSchema;
        IEnumerable<string>? scanColumns = preserveLineage
            ? plan.Table.Metadata.CurrentSchema.Fields.Select(f => f.Name).Concat(["_row_id", "_last_updated_sequence_number"])
            : null;
        var source = QueryEngine.BindIcebergFiles(plan.Table, selected, scanOptions, scanColumns);
        List<object?[]> rows = [];
        long retained = 24;
        foreach (var batch in source.Read(cancellationToken))
        {
            using (batch)
            {
                cancellationToken.ThrowIfCancellationRequested();
                for (int row = 0; row < batch.Length; ++row)
                {
                    long rowBytes = RetainedSize.Row(batch, row) + 8L;
                    // Arrow UTF-8 may be larger than the corresponding CLR UTF-16 string.
                    foreach (var array in batch.Arrays)
                        if (array is StringArray text && !text.IsNull(row)) rowBytes = checked(rowBytes + text.GetBytes(row).Length);
                    if (rowBytes > budget - retained) throw new InvalidDataException("Compaction exceeds max_decoded_bytes while accumulating rows.");
                    retained += rowBytes;
                    rows.Add(batch.Arrays.Select(array => array is StringArray text && !text.IsNull(row)
                        ? IcebergSingleValue.Decode("string", text.GetBytes(row)) : ArrowValues.Get(array, row)).ToArray());
                    if (rows.Count > plan.Rows) throw new InvalidDataException("Compaction source row count differs from its manifest.");
                }
            }
        }
        if (rows.Count != plan.Rows) throw new InvalidDataException("Compaction source row count differs from its manifest.");
        var materialized = BatchViews.Build(source.Schema, rows.Count, column =>
            ArrowValues.Build(source.Schema.GetFieldByIndex(column).DataType, rows.Select(row => row[column])));
        using var owner = new BatchOwner(materialized);
        long arrowBytes = materialized.Arrays.Sum(array => array.Data.Buffers.Sum(buffer => (long)buffer.Length));
        if (arrowBytes > budget) throw new InvalidDataException("Compaction exceeds max_decoded_bytes in its Arrow rewrite.");
        rows.Clear();
        var input = new Relation(source.Schema, ReadInput);
        var writeOptions = new IcebergDataWriteOptions
        {
            RowGroupRows = (int)Math.Min(65_536, plan.Options.MaxRows), RowGroupBytes = budget,
            TargetFileSizeBytes = long.MaxValue, MaxRowGroupsPerFile = int.MaxValue, MaxFiles = 1,
            MaxValueBytes = (int)Math.Min(int.MaxValue, budget), MaxStageBytes = plan.Options.MaxOutputBytes
        };
        IcebergDataWriteResult? staged = null;
        try
        {
            staged = IcebergDataWriter.WriteWithDigest(input, writeSchema, directory, cancellationToken, writeOptions);
            if (staged.Files.Count != 1 || staged.RecordCount != plan.Rows) throw new InvalidDataException("Compaction output has an unexpected file or row count.");
            Preflight(staged.Files, local, budget, cancellationToken);
            string path = local.Resolve(staged.Files[0].FilePath);
            var physical = ParquetScan.Bind(path, null, null, 1);
            var verification = new Relation(physical.Schema, token => QueryResources.Execute(physical, scanOptions, token, null));
            string digest = IcebergDataWriter.ComputeInputDigest(verification, writeSchema, cancellationToken, writeOptions);
            if (digest != staged.InputSha256) throw new InvalidDataException("Compaction output differs from its decoded source rows.");
            return new(staged.Files, staged.InputSha256);
        }
        catch
        {
            if (staged is not null)
                foreach (var file in staged.Files)
                    try { File.Delete(local.Resolve(file.FilePath)); }
                    catch (IOException) { }
                    catch (UnauthorizedAccessException) { }
            throw;
        }

        IEnumerable<RecordBatch> ReadInput(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            yield return owner.Slice(0, owner.Batch.Length);
        }
    }

    private static void Preflight(IEnumerable<IcebergDataFile> files, IcebergLocalFileIO local, long budget, CancellationToken token)
    {
        long decoded = 0;
        foreach (var file in files)
        {
            token.ThrowIfCancellationRequested();
            string path = local.Resolve(file.FilePath);
            using var reader = new FileReader(path);
            using var parquet = reader.ParquetReader;
            using var metadata = parquet.FileMetaData;
            if (new FileInfo(path).Length != file.FileSizeInBytes || metadata.NumRows != file.RecordCount)
                throw new InvalidDataException("Compaction input size or record count differs from its manifest.");
            for (int groupIndex = 0; groupIndex < metadata.NumRowGroups; ++groupIndex)
            {
                token.ThrowIfCancellationRequested();
                using var groupReader = parquet.RowGroup(groupIndex);
                var group = groupReader.MetaData;
                for (int column = 0; column < group.NumColumns; ++column)
                {
                    using var chunk = group.GetColumnChunkMetaData(column);
                    long bytes = chunk.TotalUncompressedSize;
                    if (bytes < 0 || bytes > budget - decoded) throw new InvalidDataException("Compaction exceeds max_decoded_bytes in uncompressed Parquet row groups.");
                    decoded += bytes;
                }
            }
        }
    }
}
