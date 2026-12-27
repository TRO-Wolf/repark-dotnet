using System.Buffers;
using System.Security.Cryptography;
using System.Text.Json;
using Apache.Arrow;
using RePark.Iceberg;

namespace RePark;

public static partial class IcebergRowMutation
{
    /// <summary>Merge-on-read predicate DELETE: projects only predicate columns + (_file, _pos) with full partition/stats/row-group pruning.</summary>
    public static Task<IcebergWriteReceipt> ApplyMergeOnReadDeleteAsync(
        IIcebergDeleteCatalog catalog,
        IcebergDeleteCommitRequest request,
        JsonElement predicate,
        EngineOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();
        ValidatePredicate(predicate);
        predicate = predicate.Clone();

        string intentSha = ComputeCanonicalJsonSha256(predicate);
        var effectiveRequest = request.IntentFingerprint is not null
            ? request
            : request with { IntentFingerprint = intentSha };

        return catalog.CommitDeletesAsync(effectiveRequest, async (table, dataDir, snapshotId, ct) =>
        {
            var required = CollectReferencedColumns(predicate);
            required.Add("_file");
            required.Add("_pos");
            var scanOptions = options with { ParquetParallelism = 1, ExecutionParallelism = 1 };
            var boundScan = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), scanOptions,
                required: required, predicate: predicate);
            var scan = new Relation(boundScan.Schema, token => QueryResources.Execute(boundScan, scanOptions, token, null));
            var matches = BindPredicate(predicate, scan.Schema);
            var deletes = new MorDeleteAccumulator(Math.Max(64L << 10, options.MaxMemoryBytes / 2));

            foreach (var batch in scan.Read(ct))
            {
                using (batch)
                {
                    ct.ThrowIfCancellationRequested();
                    var files = (StringArray)batch.Column("_file");
                    var poses = (Int64Array)batch.Column("_pos");
                    for (int r = 0; r < batch.Length; r++)
                    {
                        if (matches(batch, r) != true) continue;
                        deletes.Add(files, r, poses.GetValue(r)!.Value);
                    }
                }
            }

            if (table.Metadata.FormatVersion >= 3)
            {
                return await IcebergDeleteWriter.WriteDeletionVectorsAsync(
                    table, deletes.ByFile, dataDir,
                    snapshotId,
                    checked(table.Metadata.LastSequenceNumber + 1), ct).ConfigureAwait(false);
            }
            return await IcebergDeleteWriter.WritePositionDeletesAsync(table, deletes.ByFile, dataDir, ct).ConfigureAwait(false);
        }, cancellationToken);
    }

    /// <summary>Atomic merge-on-read UPDATE: emits merged DVs / position deletes for matched rows and new Parquet files for updated rows.</summary>
    public static Task<IcebergWriteReceipt> ApplyMergeOnReadUpdateAsync(
        IIcebergDeleteCatalog catalog,
        IcebergWriteRequest request,
        JsonElement predicate,
        JsonElement assignments,
        EngineOptions options,
        long maxStageBytes,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxStateRows);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStageBytes);
        ValidatePredicate(predicate);
        ValidateAssignments(assignments);
        predicate = predicate.Clone();
        assignments = assignments.Clone();
        if (string.IsNullOrWhiteSpace(request.ExpectedTableUuid))
            throw new ArgumentException("Merge-on-read UPDATE requires ExpectedTableUuid.", nameof(request));

        string intentSha = ComputeCanonicalJsonSha256(JsonSerializer.SerializeToElement(new
        {
            op = "mor-update-v1",
            predicate,
            assignments
        }));
        var deleteReq = new IcebergDeleteCommitRequest(
            request.Identifier, request.OperationId, request.ExpectedTableUuid,
            request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue ? request.ExpectedSnapshotId : null,
            IntentFingerprint: intentSha, Branch: request.Branch, ReceiptKind: "data");
        var writerOpts = Writer(options, maxStageBytes);

        return catalog.CommitDeletesAsync(deleteReq, async (table, dataDir, snapshotId, ct) =>
        {
            var schema = table.Metadata.CurrentSchema;
            if ((request.ExpectedSchemaId is { } sid && sid != table.Metadata.CurrentSchemaId) ||
                (request.ExpectedSpecId is { } spid && spid != table.Metadata.DefaultSpecId))
                throw new IcebergConflictException("Table schema or partition spec changed.");
            bool preserveLineage = table.Metadata.FormatVersion >= 3;
            var writeSchema = preserveLineage ? schema.WithRowLineageFields() : schema;
            var spec = table.Metadata.PartitionSpecs.Single(s => s.SpecId == table.Metadata.DefaultSpecId);

            var required = schema.Fields.Select(f => f.Name).Concat(["_file", "_pos"]).ToHashSet(StringComparer.Ordinal);
            if (preserveLineage)
            {
                required.Add("_row_id");
                required.Add("_last_updated_sequence_number");
            }
            var scanOptions = options with { ParquetParallelism = 1, ExecutionParallelism = 1 };
            var boundScan = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), scanOptions,
                required: required, predicate: predicate);
            var target = new Relation(boundScan.Schema, token => QueryResources.Execute(boundScan, scanOptions, token, null));
            var userSchema = NativeIcebergScan.ScanSchema(schema.Fields.ToArray(), null);
            var matches = BindPredicate(predicate, userSchema);
            var state = new UpdateExpressionBudget(writerOpts.MaxValueBytes);
            var boundAssignments = BindAssignments(assignments, userSchema, state, out var evaluationSchema);

            var outputFields = new List<Field>(userSchema.FieldsList);
            if (preserveLineage)
            {
                outputFields.Add(boundScan.Schema.GetFieldByName("_row_id"));
                var seqField = boundScan.Schema.GetFieldByName("_last_updated_sequence_number");
                outputFields.Add(new Field(seqField.Name, seqField.DataType, nullable: true, seqField.Metadata));
            }
            var outputSchema = new Schema(outputFields, userSchema.Metadata);
            int seqCol = preserveLineage ? outputSchema.GetFieldIndex("_last_updated_sequence_number", StringComparer.Ordinal) : -1;
            int rowIdScanCol = preserveLineage ? boundScan.Schema.GetFieldIndex("_row_id", StringComparer.Ordinal) : -1;
            int fileScanCol = boundScan.Schema.GetFieldIndex("_file", StringComparer.Ordinal);
            int posScanCol = boundScan.Schema.GetFieldIndex("_pos", StringComparer.Ordinal);
            var userScanOrdinals = userSchema.FieldsList.Select(f => boundScan.Schema.GetFieldIndex(f.Name, StringComparer.Ordinal)).ToArray();

            _ = IcebergDataWriter.ComputeInputDigest(Empty(outputSchema), writeSchema, spec, ct, writerOpts);

            var deletes = new MorDeleteAccumulator(Math.Max(64L << 10, options.MaxMemoryBytes / 2));
            long totalMatched = 0;

            var updatedStream = new Relation(outputSchema, token => ReadUpdatedOnly(token));
            var execStream = new Relation(outputSchema, token => QueryResources.Execute(updatedStream, options, token, null));
            var tableWriter = IcebergDataWriteOptions.FromTableProperties(table.Metadata.Properties, writerOpts, table.Metadata.DefaultSortOrderId);
            var writtenData = IcebergDataWriter.WriteWithDigest(
                IcebergDataWriter.SortForTable(execStream, table.Metadata, options),
                writeSchema, spec, dataDir, ct, tableWriter);

            if (totalMatched == 0)
                return new IcebergStagedDeletes([], intentSha, NewlyDeletedRows: 0);

            var stagedDeletes = table.Metadata.FormatVersion >= 3
                ? await IcebergDeleteWriter.WriteDeletionVectorsAsync(table, deletes.ByFile, dataDir, snapshotId,
                    checked(table.Metadata.LastSequenceNumber + 1), ct).ConfigureAwait(false)
                : await IcebergDeleteWriter.WritePositionDeletesAsync(table, deletes.ByFile, dataDir, ct).ConfigureAwait(false);

            return stagedDeletes with
            {
                AddedDataFiles = writtenData.Files,
                UpdatedRows = totalMatched,
                DeletedRows = 0,
                InsertedRows = 0
            };

            IEnumerable<RecordBatch> ReadUpdatedOnly(CancellationToken token)
            {
                var byCol = boundAssignments.ToDictionary(a => a.Column);
                foreach (var batch in target.Read(token))
                {
                    using var owner = new BatchOwner(batch);
                    using var memory = QueryResources.Current.MemoryAccount("Iceberg MOR UPDATE batch");
                    memory.Reserve(new RetainedSize.BatchTracker().Add(batch));
                    state.Begin(memory, token);

                    var files = (StringArray)batch.Column(fileScanCol);
                    var poses = (Int64Array)batch.Column(posScanCol);
                    var selected = new List<int>();
                    for (int row = 0; row < batch.Length; row++)
                    {
                        token.ThrowIfCancellationRequested();
                        using var evalRowUser = row == 0 ? null : (IDisposable?)null;
                        if (EvalMatchesOnScanBatch(batch, row) != true) continue;
                        deletes.Add(files, row, poses.GetValue(row)!.Value);
                        selected.Add(row);
                    }
                    if (selected.Count == 0) continue;
                    totalMatched = checked(totalMatched + selected.Count);

                    int[] indices = selected.ToArray();
                    using var gatheredUser = BatchViews.Build(userSchema, indices.Length,
                        c => ArrowValues.Gather(batch.Column(userScanOrdinals[c]), indices, token));
                    var allTrueBuilder = new BooleanArray.Builder();
                    allTrueBuilder.Reserve(indices.Length);
                    for (int i = 0; i < indices.Length; i++) allTrueBuilder.Append(true);
                    using var allTrueMask = allTrueBuilder.Build();
                    using var evalBatch = BatchViews.Build(evaluationSchema, indices.Length, c =>
                        ArrowArrayFactory.SliceShared(c == userSchema.FieldsList.Count ? allTrueMask : gatheredUser.Column(c), 0, indices.Length));

                    yield return BatchViews.Build(outputSchema, indices.Length, c =>
                    {
                        if (preserveLineage && c == userSchema.FieldsList.Count)
                            return ArrowValues.Gather(batch.Column(rowIdScanCol), indices, token);
                        if (c == seqCol)
                        {
                            var b = new Int64Array.Builder();
                            b.Reserve(indices.Length);
                            for (int i = 0; i < indices.Length; i++) b.AppendNull();
                            return b.Build();
                        }
                        if (!byCol.TryGetValue(c, out var assignment))
                            return ArrowArrayFactory.SliceShared(gatheredUser.Column(c), 0, indices.Length);
                        var output = assignment.Project is not null
                            ? assignment.Project(evalBatch, token)
                            : ArrowValues.Build(outputSchema.GetFieldByIndex(c).DataType,
                                Enumerable.Range(0, indices.Length).Select(r =>
                                    assignment.PayloadColumn < 0 ? null : StructColumns.ReadPayload(gatheredUser.Column(assignment.PayloadColumn), r)));
                        if (!outputSchema.GetFieldByIndex(c).IsNullable && output.NullCount != 0)
                        {
                            output.Dispose();
                            throw new ArgumentException($"UPDATE produced NULL for required column '{outputSchema.GetFieldByIndex(c).Name}'.");
                        }
                        return output;
                    });
                }
            }

            bool? EvalMatchesOnScanBatch(RecordBatch scanBatch, int row)
            {
                // userSchema fields are aligned by ordinal prefix in boundScan when all user fields precede virtuals.
                bool aligned = true;
                for (int i = 0; i < userScanOrdinals.Length; i++)
                    if (userScanOrdinals[i] != i) { aligned = false; break; }
                if (aligned) return matches(scanBatch, row);
                using var reordered = BatchViews.Build(userSchema, 1,
                    c => ArrowArrayFactory.SliceShared(scanBatch.Column(userScanOrdinals[c]), row, 1));
                return matches(reordered, 0);
            }
        }, cancellationToken);
    }

    /// <summary>Atomic merge-on-read SQL MERGE: emits merged DVs / position deletes for updated/deleted rows and new Parquet files for updated/inserted rows.</summary>
    public static Task<IcebergWriteReceipt> ApplyMergeOnReadSqlMergeAsync(
        IIcebergDeleteCatalog catalog,
        IcebergWriteRequest request,
        Relation source,
        JsonElement clause,
        EngineOptions options,
        long maxStageBytes,
        IReadOnlyList<IcebergScanPin>? sourcePins = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();
        if (string.IsNullOrWhiteSpace(request.ExpectedTableUuid))
            throw new ArgumentException("Merge-on-read SQL MERGE requires ExpectedTableUuid.", nameof(request));
        clause = clause.Clone();
        var writerOpts = Writer(options, maxStageBytes);
        var sourceSchema = IcebergDataWriter.SourceSchema(source.Schema, formatVersion: 3);

        var deleteReq = new IcebergDeleteCommitRequest(
            request.Identifier, request.OperationId, request.ExpectedTableUuid,
            request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue ? request.ExpectedSnapshotId : null,
            Branch: request.Branch, ReceiptKind: "data",
            RequireExpectedSnapshot: request.RequireExpectedSnapshot);

        return catalog.CommitDeletesAsync(deleteReq, async (table, dataDir, snapshotId, ct) =>
        {
            var schema = table.Metadata.CurrentSchema;
            if ((request.ExpectedSchemaId is { } sid && sid != table.Metadata.CurrentSchemaId) ||
                (request.ExpectedSpecId is { } spid && spid != table.Metadata.DefaultSpecId))
                throw new IcebergConflictException("Table schema or partition spec changed.");
            bool preserveLineage = table.Metadata.FormatVersion >= 3;
            var writeSchema = preserveLineage ? schema.WithRowLineageFields() : schema;
            var spec = table.Metadata.PartitionSpecs.Single(s => s.SpecId == table.Metadata.DefaultSpecId);
            var targetSchema = NativeIcebergScan.ScanSchema(schema.Fields.ToArray(), null);
            var actions = BindSqlMerge(clause, targetSchema, source.Schema, writerOpts.MaxValueBytes, schema);
            var keyCols = actions.TargetKeys.Select(i => targetSchema.GetFieldByIndex(i).Name).ToArray();
            _ = IcebergDataWriter.ComputeInputDigest(Empty(targetSchema), schema, spec, ct, writerOpts);

            bool hasMatched = actions.HasMatched;
            bool hasInsert = actions.HasInsert;
            bool hasBySource = actions.HasNotMatchedBySource;

            using var index = new MergeIndex(source.Schema, actions.SourceKeys, options, hasMatched, actions.SourceOnFilter);
            string sourceDigest = IcebergDataWriter.ComputeInputDigest(
                new Relation(source.Schema, t => ReadSource(source, index, options, t, actions)), sourceSchema, ct, writerOpts);
            string fingerprint = ComputeCanonicalJsonSha256(JsonSerializer.SerializeToElement(new
            {
                op = "mor-sql-merge-v1",
                clause,
                pins = sourcePins ?? [],
                sourceDigest
            }));

            var scanOptions = options with
            {
                MaxMemoryBytes = Math.Max(1, options.MaxMemoryBytes - index.Bytes),
                ExecutionParallelism = 1,
                ParquetParallelism = 1
            };
            var required = schema.Fields.Select(f => f.Name).Concat(["_file", "_pos"]).ToHashSet(StringComparer.Ordinal);
            if (preserveLineage)
            {
                required.Add("_row_id");
                required.Add("_last_updated_sequence_number");
            }
            var candidatePred = hasBySource
                ? JsonSerializer.SerializeToElement(new { lit = true })
                : actions.TargetOnFilterPredicate is { } targetFilterPred
                    ? JsonSerializer.SerializeToElement(new { op = "and", left = index.Candidates(keyCols), right = targetFilterPred })
                    : index.Candidates(keyCols);
            var boundScan = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), scanOptions,
                required: required, predicate: candidatePred);
            var target = new Relation(boundScan.Schema, token => QueryResources.Execute(boundScan, scanOptions, token, null));

            var outputFields = new List<Field>(targetSchema.FieldsList);
            if (preserveLineage)
            {
                outputFields.Add(boundScan.Schema.GetFieldByName("_row_id"));
                var seqField = boundScan.Schema.GetFieldByName("_last_updated_sequence_number");
                outputFields.Add(new Field(seqField.Name, seqField.DataType, nullable: true, seqField.Metadata));
            }
            var outputSchema = new Schema(outputFields, targetSchema.Metadata);
            int userWidth = targetSchema.FieldsList.Count;
            int rowIdScanCol = preserveLineage ? boundScan.Schema.GetFieldIndex("_row_id", StringComparer.Ordinal) : -1;
            int fileScanCol = boundScan.Schema.GetFieldIndex("_file", StringComparer.Ordinal);
            int posScanCol = boundScan.Schema.GetFieldIndex("_pos", StringComparer.Ordinal);
            int seqCol = preserveLineage ? outputSchema.GetFieldIndex("_last_updated_sequence_number", StringComparer.Ordinal) : -1;
            var userScanOrdinals = targetSchema.FieldsList.Select(f => boundScan.Schema.GetFieldIndex(f.Name, StringComparer.Ordinal)).ToArray();

            var deletes = new MorDeleteAccumulator(Math.Max(64L << 10, options.MaxMemoryBytes / 2));
            var changes = new MergeChanges();

            var outRel = new Relation(outputSchema, token =>
            {
                var windows = ReadMorMerge(token);
                return spec.Fields.Count == 0 ? PackMergeOutput(windows, writerOpts, token) : windows;
            });
            var execOut = new Relation(outputSchema, token => QueryResources.Execute(outRel, scanOptions, token, null));
            var tableWriter = IcebergDataWriteOptions.FromTableProperties(table.Metadata.Properties, writerOpts, table.Metadata.DefaultSortOrderId);
            var writtenData = IcebergDataWriter.WriteWithDigest(
                IcebergDataWriter.SortForTable(execOut, table.Metadata, scanOptions),
                writeSchema, spec, dataDir, ct, tableWriter);

            if (changes.Updated == 0 && changes.Deleted == 0 && changes.Inserted == 0)
                return new IcebergStagedDeletes([], fingerprint, NewlyDeletedRows: 0);

            IcebergStagedDeletes stagedDeletes;
            if (deletes.TotalPositions > 0)
            {
                stagedDeletes = table.Metadata.FormatVersion >= 3
                    ? await IcebergDeleteWriter.WriteDeletionVectorsAsync(table, deletes.ByFile, dataDir, snapshotId,
                        checked(table.Metadata.LastSequenceNumber + 1), ct).ConfigureAwait(false)
                    : await IcebergDeleteWriter.WritePositionDeletesAsync(table, deletes.ByFile, dataDir, ct).ConfigureAwait(false);
            }
            else
            {
                stagedDeletes = new IcebergStagedDeletes([], fingerprint, NewlyDeletedRows: 0);
            }

            return stagedDeletes with
            {
                InputSha256 = fingerprint,
                AddedDataFiles = writtenData.Files,
                InsertedRows = changes.Inserted,
                UpdatedRows = changes.Updated,
                DeletedRows = changes.Deleted
            };

            IEnumerable<RecordBatch> ReadMorMerge(CancellationToken token)
            {
                int limit = Math.Min(scanOptions.BatchSize, 4096);
                foreach (var batch in target.Read(token))
                {
                    using var owner = new BatchOwner(batch);
                    var files = (StringArray)batch.Column(fileScanCol);
                    var poses = (Int64Array)batch.Column(posScanCol);
                    using var userBatch = BatchViews.Build(targetSchema, batch.Length,
                        c => ArrowArrayFactory.SliceShared(batch.Column(userScanOrdinals[c]), 0, batch.Length), owner);

                    for (int start = 0; start < batch.Length;)
                    {
                        token.ThrowIfCancellationRequested();
                        int window = Math.Min(limit, batch.Length - start);
                        using var memory = QueryResources.Current.MemoryAccount("MOR MERGE matches");
                        if (index.IsResident)
                        {
                            memory.Reserve(window * 8L);
                            var slots = new MergeMatchSlot[window];
                            System.Array.Fill(slots, new MergeMatchSlot(-1, -1));
                            int matchedCount = 0;
                            actions.Begin(memory, token);
                            for (int i = 0; i < window; i++)
                            {
                                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                                if (actions.TargetOnFilter is not null && actions.TargetOnFilter(userBatch, start + i) != true)
                                    continue;
                                if (index.TryMatchResident(userBatch, actions.TargetKeys, start + i, out var slot) && !index.ProbeOnly)
                                {
                                    slots[i] = slot;
                                    matchedCount++;
                                }
                            }
                            if ((!index.ProbeOnly && matchedCount > 0) || hasBySource)
                            {
                                int[] evalIndices = hasBySource
                                    ? Enumerable.Range(0, window).ToArray()
                                    : Enumerable.Range(0, window).Where(i => slots[i].BatchIdx >= 0).ToArray();
                                int[] targetGather = new int[evalIndices.Length];
                                var evalSlots = new MergeMatchSlot[evalIndices.Length];
                                for (int k = 0; k < evalIndices.Length; k++)
                                {
                                    targetGather[k] = start + evalIndices[k];
                                    evalSlots[k] = slots[evalIndices[k]];
                                }
                                int width = outputSchema.FieldsList.Count;
                                using var joined = BatchViews.Build(actions.JoinedSchema, evalIndices.Length, col =>
                                    col < userWidth
                                        ? ArrowValues.Gather(userBatch.Column(col), targetGather, token)
                                        : index.GatherResidentColumn(col - userWidth, evalSlots, token));
                                actions.Begin(memory, token);
                                var updatedOut = new List<object?[]>(evalIndices.Length);
                                for (int m = 0; m < evalIndices.Length; m++)
                                {
                                    if ((m & 1023) == 0) token.ThrowIfCancellationRequested();
                                    int batchRow = targetGather[m];
                                    var values = new object?[width];
                                    for (int c = 0; c < userWidth; c++)
                                        values[c] = MergeValue(userBatch.Column(c), batchRow);
                                    if (preserveLineage)
                                    {
                                        values[userWidth] = MergeValue(batch.Column(rowIdScanCol), batchRow);
                                        values[seqCol] = null;
                                    }
                                    string act = evalSlots[m].BatchIdx >= 0
                                        ? actions.Apply(joined, m, matched: true, values)
                                        : actions.ApplyNotMatchedBySource(joined, m, values);
                                    if (act is "delete" or "update")
                                        deletes.Add(files, batchRow, poses.GetValue(batchRow)!.Value);
                                    if (act == "delete") { changes.Deleted++; continue; }
                                    if (act == "update")
                                    {
                                        changes.Updated++;
                                        for (int c = 0; c < width; c++)
                                            if (values[c] is null && !outputSchema.GetFieldByIndex(c).IsNullable)
                                                throw new ArgumentException($"MERGE produced NULL for required column '{outputSchema.GetFieldByIndex(c).Name}'.");
                                        updatedOut.Add(values);
                                    }
                                }
                                if (updatedOut.Count > 0)
                                    yield return BatchViews.Build(outputSchema, updatedOut.Count, c =>
                                        ArrowValues.Build(outputSchema.GetFieldByIndex(c).DataType, updatedOut.Select(r => r[c])));
                            }
                            start += window;
                            continue;
                        }

                        memory.Reserve(RetainedSize.ReferenceArray(window));
                        var pairs = new MergeInput?[window];
                        int spilledMatchedCount = 0;
                        actions.Begin(memory, token);
                        index.BeginProbeWindow(memory);
                        try
                        {
                            for (int i = 0; i < window; i++)
                            {
                                token.ThrowIfCancellationRequested();
                                if (actions.TargetOnFilter is not null && actions.TargetOnFilter(userBatch, start + i) != true)
                                    continue;
                                var src = index.Match(userBatch, actions.TargetKeys, start + i, memory);
                                if (src is not null && !index.ProbeOnly)
                                {
                                    index.ReserveMatch(memory, checked(3 * RetainedSize.Row(src.Values)));
                                    pairs[i] = src;
                                    spilledMatchedCount++;
                                }
                                if (memory.HeldBytes > memory.AvailableBytes / 4) window = i + 1;
                            }
                        }
                        finally { index.EndProbeWindow(); }

                        if ((!index.ProbeOnly && spilledMatchedCount > 0) || hasBySource)
                        {
                            int[] evalIndices = hasBySource
                                ? Enumerable.Range(0, window).ToArray()
                                : Enumerable.Range(0, window).Where(i => pairs[i] is not null).ToArray();
                            int[] targetGather = new int[evalIndices.Length];
                            var evalPairs = new MergeInput?[evalIndices.Length];
                            for (int k = 0; k < evalIndices.Length; k++)
                            {
                                targetGather[k] = start + evalIndices[k];
                                evalPairs[k] = pairs[evalIndices[k]];
                            }
                            int width = outputSchema.FieldsList.Count;
                            using var joined = BatchViews.Build(actions.JoinedSchema, evalIndices.Length, col =>
                            {
                                if (col < userWidth)
                                    return ArrowValues.Gather(userBatch.Column(col), targetGather, token);
                                var type = actions.JoinedSchema.GetFieldByIndex(col).DataType;
                                return ArrowValues.Build(type, evalPairs.Select(p => p?.Values[col - userWidth]));
                            });
                            actions.Begin(memory, token);
                            var updatedOut = new List<object?[]>(evalIndices.Length);
                            for (int m = 0; m < evalIndices.Length; m++)
                            {
                                token.ThrowIfCancellationRequested();
                                int batchRow = targetGather[m];
                                var values = new object?[width];
                                for (int c = 0; c < userWidth; c++)
                                    values[c] = MergeValue(userBatch.Column(c), batchRow);
                                if (preserveLineage)
                                {
                                    values[userWidth] = MergeValue(batch.Column(rowIdScanCol), batchRow);
                                    values[seqCol] = null;
                                }
                                string act = evalPairs[m] is not null
                                    ? actions.Apply(joined, m, matched: true, values)
                                    : actions.ApplyNotMatchedBySource(joined, m, values);
                                if (act is "delete" or "update")
                                    deletes.Add(files, batchRow, poses.GetValue(batchRow)!.Value);
                                if (act == "delete") { changes.Deleted++; continue; }
                                if (act == "update")
                                {
                                    changes.Updated++;
                                    for (int c = 0; c < width; c++)
                                        if (values[c] is null && !outputSchema.GetFieldByIndex(c).IsNullable)
                                            throw new ArgumentException($"MERGE produced NULL for required column '{outputSchema.GetFieldByIndex(c).Name}'.");
                                    updatedOut.Add(values);
                                }
                            }
                            if (updatedOut.Count > 0)
                                yield return BatchViews.Build(outputSchema, updatedOut.Count, c =>
                                    ArrowValues.Build(outputSchema.GetFieldByIndex(c).DataType, updatedOut.Select(r => r[c])));
                        }
                        start += window;
                    }
                }

                if (!hasInsert) yield break;
                if (index.IsResident)
                {
                    foreach (var slots in index.ResidentUnmatchedBatches(limit, token))
                    {
                        token.ThrowIfCancellationRequested();
                        using var memory = QueryResources.Current.MemoryAccount("MOR MERGE inserts");
                        memory.Reserve(slots.Length * 8L);
                        var outBatch = ApplyMergeBatchResident(outputSchema, userWidth, null, slots, index, actions, changes, memory, seqCol, token);
                        if (outBatch is not null) yield return outBatch;
                    }
                    yield break;
                }
                foreach (var rows in IndexBatches(index, limit, token))
                {
                    token.ThrowIfCancellationRequested();
                    using var memory = QueryResources.Current.MemoryAccount("MOR MERGE inserts");
                    memory.Reserve(RetainedSize.ReferenceArray(rows.Length));
                    var outBatch = ApplyMergeBatch(outputSchema, userWidth, null, rows, actions, changes, memory, seqCol, token);
                    if (outBatch is not null) yield return outBatch;
                }
            }
        }, cancellationToken);
    }

    private sealed class MorDeleteAccumulator(long maxMemoryBytes)
    {
        private readonly Dictionary<string, Roaring64Bitmap> byFile = new(StringComparer.Ordinal);
        private byte[]? lastPathUtf8;
        private Roaring64Bitmap? lastBitmap;
        private long trackedBytes;
        private int checkStride;

        internal IReadOnlyDictionary<string, Roaring64Bitmap> ByFile => byFile;
        internal long TotalPositions { get; private set; }

        internal void Add(StringArray files, int row, long pos)
        {
            ReadOnlySpan<byte> utf8 = files.GetBytes(row);
            Roaring64Bitmap bm;
            if (lastPathUtf8 is not null && lastBitmap is not null && utf8.SequenceEqual(lastPathUtf8))
            {
                bm = lastBitmap;
            }
            else
            {
                string fp = System.Text.Encoding.UTF8.GetString(utf8);
                if (!byFile.TryGetValue(fp, out bm!))
                {
                    trackedBytes += 128L + (fp.Length * 2L);
                    if (trackedBytes > maxMemoryBytes)
                        throw new StateLimitException("Merge-on-read delete accumulator exceeded maxMemoryBytes.");
                    byFile[fp] = bm = new Roaring64Bitmap();
                }
                lastPathUtf8 = utf8.ToArray();
                lastBitmap = bm;
            }
            if (bm.Add(pos))
            {
                TotalPositions++;
                if ((++checkStride & 255) == 0)
                {
                    long total = 0;
                    foreach (var (k, v) in byFile)
                        total += 128L + (k.Length * 2L) + v.EstimatedMemoryBytes;
                    trackedBytes = total;
                    if (trackedBytes > maxMemoryBytes)
                        throw new StateLimitException("Merge-on-read delete accumulator exceeded maxMemoryBytes.");
                }
            }
        }
    }

    private static HashSet<string> CollectReferencedColumns(JsonElement predicate)
    {
        var cols = new HashSet<string>(StringComparer.Ordinal);
        Visit(predicate);
        return cols;

        void Visit(JsonElement node)
        {
            if (node.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in node.EnumerateArray()) Visit(item);
                return;
            }
            if (node.ValueKind != JsonValueKind.Object) return;
            if (node.TryGetProperty("col", out var col) && col.ValueKind == JsonValueKind.String &&
                col.GetString() is { Length: > 0 } name)
            {
                cols.Add(name);
                return;
            }
            foreach (var prop in node.EnumerateObject()) Visit(prop.Value);
        }
    }

    private static string ComputeCanonicalJsonSha256(JsonElement element)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer))
            WriteCanonicalJson(writer, element);
        return Convert.ToHexStringLower(SHA256.HashData(buffer.WrittenSpan));
    }

    private static void WriteCanonicalJson(Utf8JsonWriter writer, JsonElement element)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                writer.WriteStartObject();
                foreach (var prop in element.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal))
                {
                    writer.WritePropertyName(prop.Name);
                    WriteCanonicalJson(writer, prop.Value);
                }
                writer.WriteEndObject();
                break;
            case JsonValueKind.Array:
                writer.WriteStartArray();
                foreach (var item in element.EnumerateArray())
                    WriteCanonicalJson(writer, item);
                writer.WriteEndArray();
                break;
            default:
                element.WriteTo(writer);
                break;
        }
    }
}
