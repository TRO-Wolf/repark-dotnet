using System.Text.Json;
using Apache.Arrow;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergRowMutation
{
    /// <summary>Execute a SQL MERGE over one pinned target with a bounded, single-pass source.</summary>
    public static async Task<IcebergWriteReceipt> SqlMergeAsync(IcebergLocalCatalog catalog, IcebergWriteRequest request,
        Relation source, JsonElement clause, EngineOptions options, long maxStageBytes,
        IReadOnlyList<IcebergScanPin>? sourcePins = null, CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        if (request is not null && !string.IsNullOrWhiteSpace(request.ExpectedTableUuid) &&
            IsMergeOnRead(await catalog.TryGetWritePropertyAsync(request.Identifier, "write.merge.mode", request.OperationId, token).ConfigureAwait(false)))
        {
            return await ApplyMergeOnReadSqlMergeAsync(catalog, request, source, clause, options, maxStageBytes, sourcePins, token).ConfigureAwait(false);
        }
        return await SqlMergeCoreAsync(catalog.SqlMergeAsync, request!, source, clause, options, maxStageBytes, sourcePins, token).ConfigureAwait(false);
    }

    /// <summary>Use the same SQL actions with a bounded selective REST copy-on-write or merge-on-read publication.</summary>
    public static async Task<IcebergWriteReceipt> SqlMergeAsync(IcebergRestWriter catalog, IcebergWriteRequest request,
        Relation source, JsonElement clause, EngineOptions options, long maxStageBytes,
        IReadOnlyList<IcebergScanPin>? sourcePins = null, CancellationToken token = default,
        bool rebindTargetSnapshot = false)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        if (request is not null && !string.IsNullOrWhiteSpace(request.ExpectedTableUuid) &&
            IsMergeOnRead(await catalog.TryGetWritePropertyAsync("write.merge.mode", request.OperationId, token).ConfigureAwait(false)))
        {
            return await ApplyMergeOnReadSqlMergeAsync(catalog, request, source, clause, options, maxStageBytes, sourcePins, token).ConfigureAwait(false);
        }
        return await SqlMergeCoreAsync((write, intent, stage, digest, ct) => catalog.SqlMergeAsync(write, intent, stage, digest,
            new IcebergMergeOptions { MaxStageBytes = maxStageBytes, MaxInputBytes = maxStageBytes,
                MaxMemoryBytes = options.MaxMemoryBytes, MaxSpillBytes = options.MaxSpillBytes,
                MaxRows = options.MaxStateRows, BatchRows = options.BatchSize }, rebindTargetSnapshot, ct),
            request!, source, clause, options, maxStageBytes, sourcePins, token).ConfigureAwait(false);
    }

    /// <summary>Use the same SQL actions with a bounded selective Glue RPC copy-on-write or merge-on-read publication.</summary>
    public static async Task<IcebergWriteReceipt> SqlMergeAsync(IcebergGlueWriter catalog, IcebergWriteRequest request,
        Relation source, JsonElement clause, EngineOptions options, long maxStageBytes,
        IReadOnlyList<IcebergScanPin>? sourcePins = null, CancellationToken token = default,
        bool rebindTargetSnapshot = false)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        if (request is not null && !string.IsNullOrWhiteSpace(request.ExpectedTableUuid) &&
            IsMergeOnRead(await catalog.TryGetWritePropertyAsync("write.merge.mode", request.OperationId, token).ConfigureAwait(false)))
        {
            return await ApplyMergeOnReadSqlMergeAsync(catalog, request, source, clause, options, maxStageBytes, sourcePins, token).ConfigureAwait(false);
        }
        return await SqlMergeCoreAsync((write, intent, stage, digest, ct) => catalog.SqlMergeAsync(write, intent, stage, digest,
            new IcebergMergeOptions { MaxStageBytes = maxStageBytes, MaxInputBytes = maxStageBytes,
                MaxMemoryBytes = options.MaxMemoryBytes, MaxSpillBytes = options.MaxSpillBytes,
                MaxRows = options.MaxStateRows, BatchRows = options.BatchSize }, rebindTargetSnapshot, ct),
            request!, source, clause, options, maxStageBytes, sourcePins, token).ConfigureAwait(false);
    }

    private static Task<IcebergWriteReceipt> SqlMergeCoreAsync(
        Func<IcebergWriteRequest, JsonElement, Func<IcebergTable, string, CancellationToken, IcebergRewriteData>,
            Func<CancellationToken, string>, CancellationToken, Task<IcebergWriteReceipt>> publish,
        IcebergWriteRequest request, Relation source, JsonElement clause,
        EngineOptions options, long maxStageBytes, IReadOnlyList<IcebergScanPin>? sourcePins, CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(options);
        token.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxStateRows);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStageBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxSpillBytes);
        if (options.SpillDirectory is not null) ArgumentException.ThrowIfNullOrWhiteSpace(options.SpillDirectory);
        var sourceSchema = IcebergDataWriter.SourceSchema(source.Schema, formatVersion: 3);
        var writer = Writer(options, maxStageBytes);
        clause = clause.Clone();
        request = request with { InputSchemaJson = IcebergDataWriter.SchemaJson(source.Schema, formatVersion: 3) };
        var intent = JsonSerializer.SerializeToElement(new { clause, pins = sourcePins ?? [] });
        return publish(request, intent, Stage, Digest, token);

        string Digest(CancellationToken ct) =>
            IcebergDataWriter.ComputeInputDigest(BoundedSource(null), sourceSchema, ct, writer);

        Relation BoundedSource(MergeIndex? index, BoundSqlMerge? boundActions = null) =>
            new(source.Schema, ct => ReadSource(source, index, options, ct, boundActions));

        IcebergRewriteData Stage(IcebergTable table, string directory, CancellationToken ct)
        {
            var schema = table.Metadata.CurrentSchema;
            bool preserveLineage = table.Metadata.FormatVersion >= 3;
            var writeSchema = preserveLineage ? schema.WithRowLineageFields() : schema;
            var spec = table.Metadata.PartitionSpecs.Single(value => value.SpecId == table.Metadata.DefaultSpecId);
            var targetSchema = NativeIcebergScan.ScanSchema(schema.Fields.ToArray(), null);
            var actions = BindSqlMerge(clause, targetSchema, source.Schema, writer.MaxValueBytes, schema);
            var columns = actions.TargetKeys.Select(i => targetSchema.GetFieldByIndex(i).Name).ToArray();
            // Validate all actions, partition routing and writable types even for an empty input.
            _ = IcebergDataWriter.ComputeInputDigest(Empty(targetSchema), schema, spec, ct, writer);
            bool matched = actions.HasMatched;
            bool insert = actions.HasInsert;
            bool bySource = actions.HasNotMatchedBySource;
            bool modifiesTarget = matched || bySource;
            using var index = new MergeIndex(source.Schema, actions.SourceKeys, options, matched, actions.SourceOnFilter);
            string digest;
            using (IcebergMergeDiagnostics.Measure("source-index"))
                digest = IcebergDataWriter.ComputeInputDigest(BoundedSource(index, actions), sourceSchema, ct, writer);
            var scanOptions = options with
            {
                MaxMemoryBytes = options.MaxMemoryBytes - index.Bytes,
                ExecutionParallelism = 1, ParquetParallelism = 1
            };
            var replaced = new MutationFileIndex(Math.Min(64L << 20, scanOptions.MaxMemoryBytes / 8));
            JsonElement scanPred = bySource
                ? JsonSerializer.SerializeToElement(new { lit = true })
                : actions.TargetOnFilterPredicate is { } targetFilterPred
                    ? JsonSerializer.SerializeToElement(new { op = "and", left = index.Candidates(columns), right = targetFilterPred })
                    : index.Candidates(columns);
            var target = NativeIcebergScan.BindForMutation(table, scanPred, scanOptions,
                    modifiesTarget ? replaced.Add : static _ => { }, preserveLineage);
            int seqCol = preserveLineage ? target.Schema.GetFieldIndex("_last_updated_sequence_number", StringComparer.Ordinal) : -1;
            var outputSchema = WithNullableLineageSeq(target.Schema, seqCol);
            var counts = new MergeChanges();
            var rows = new Relation(outputSchema, cancel =>
            {
                var windows = MergeRows(target, outputSchema, targetSchema.FieldsList.Count, actions, index, counts, insert, scanOptions, seqCol, cancel);
                return spec.Fields.Count == 0 ? PackMergeOutput(windows, writer, cancel) : windows;
            });
            var tableWriter = IcebergDataWriteOptions.FromTableProperties(table.Metadata.Properties, writer, table.Metadata.DefaultSortOrderId);
            var output = IcebergDataWriter.SortForTable(
                new Relation(outputSchema, cancel => QueryResources.Execute(rows, scanOptions, cancel, null)),
                table.Metadata, scanOptions);
            using var outputPhase = IcebergMergeDiagnostics.Measure("target-output");
            var result = IcebergDataWriter.WriteWithDigest(output, writeSchema, spec, directory, ct, tableWriter);
            return new(new(result.Files, digest), checked(counts.Updated + counts.Deleted), counts.Inserted)
                { UpdatedRows = counts.Updated, ReplacedFilePaths = replaced.Paths, ScannedSurvivingRows = modifiesTarget ? counts.Scanned : 0 };
        }
    }

    // Forward the same batches to the digest and the key index. On replay only the digest is needed.
    private static IEnumerable<RecordBatch> ReadSource(Relation input, MergeIndex? index, EngineOptions options,
        CancellationToken token, BoundSqlMerge? actions = null)
    {
        // Build the index inside the same execution as its producer. A spill in a
        // source operator and the MERGE index must share the configured disk cap.
        var indexed = new Relation(input.Schema, Read);
        return QueryResources.Execute(indexed, options, token, null);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            long rows = 0;
            using var filterMem = actions?.SourceOnFilter is not null ? QueryResources.Current.MemoryAccount("MERGE source filter") : null;
            if (filterMem is not null) actions!.Begin(filterMem, ct);
            foreach (var batch in input.Read(ct))
            {
                using var owner = new BatchOwner(batch);
                rows = checked(rows + batch.Length);
                if (rows > options.MaxStateRows && options.SpillDirectory is null)
                    throw new StateLimitException("MERGE source exceeds MaxStateRows.");
                if (index is not null)
                {
                    index.BeginInsertWindow();
                    try
                    {
                        for (int row = 0; row < batch.Length; row++)
                        {
                            ct.ThrowIfCancellationRequested();
                            index.Add(batch, row, ct);
                        }
                    }
                    finally { index.EndInsertWindow(); }
                }
                yield return owner.Slice(0, batch.Length);
            }
        }
    }

    private sealed class MergeChanges
    {
        public long Updated, Deleted, Inserted, Scanned;
    }

    internal sealed class MergeInput(object?[] values)
    {
        internal object?[] Values { get; } = values;
        internal bool Matched;
        internal bool Duplicate;
        internal bool Matchable { get; init; } = true;
    }

    private static object?[] ReadValues(RecordBatch batch, int row)
    {
        var result = new object?[batch.ColumnCount];
        for (int column = 0; column < result.Length; column++)
            result[column] = MergeValue(batch.Column(column), row);
        return result;
    }

    private static object? MergeValue(IArrowArray column, int row) => column.IsNull(row) ? null :
        ArrowValues.IsNested(column.Data.DataType) ? StructColumns.ReadPayload(column, row) :
        column is StringArray text ? IcebergSingleValue.Decode("string", text.GetBytes(row)) : ArrowValues.Get(column, row);
}
