using System.Security.Cryptography;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using RePark.Iceberg;

namespace RePark;

/// <summary>Streams a predicate-scoped copy-on-write mutation through the native reader and writer.</summary>
public static partial class IcebergRowMutation
{
    private const int MaxFiles = 10_000;
    private static readonly string DeleteDigest = Convert.ToHexStringLower(SHA256.HashData("RePark.Iceberg.delete.v1"u8));

    public static async Task<IcebergWriteReceipt> ApplyAsync(IcebergLocalCatalog catalog, IcebergWriteRequest request,
        Relation? incoming, JsonElement predicate, EngineOptions options, long maxStageBytes,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        if (incoming is null && request is not null && !string.IsNullOrWhiteSpace(request.ExpectedTableUuid) &&
            IsMergeOnRead(await catalog.TryGetWritePropertyAsync(request.Identifier, "write.delete.mode", request.OperationId, token).ConfigureAwait(false)))
        {
            return await ApplyMergeOnReadDeleteAsync(catalog,
                new IcebergDeleteCommitRequest(request.Identifier, request.OperationId, request.ExpectedTableUuid,
                    request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue ? request.ExpectedSnapshotId : null,
                    Branch: request.Branch, ReceiptKind: "data"),
                predicate, options, token).ConfigureAwait(false);
        }
        return await ApplyCoreAsync(catalog.RewriteAsync, request!, incoming, predicate, options, maxStageBytes, token).ConfigureAwait(false);
    }

    public static async Task<IcebergWriteReceipt> ApplyAsync(IcebergRestWriter catalog, IcebergWriteRequest request,
        Relation? incoming, JsonElement predicate, EngineOptions options, long maxStageBytes,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        if (incoming is null && request is not null && !string.IsNullOrWhiteSpace(request.ExpectedTableUuid) &&
            IsMergeOnRead(await catalog.TryGetWritePropertyAsync("write.delete.mode", request.OperationId, token).ConfigureAwait(false)))
        {
            return await ApplyMergeOnReadDeleteAsync(catalog,
                new IcebergDeleteCommitRequest(request.Identifier, request.OperationId, request.ExpectedTableUuid,
                    request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue ? request.ExpectedSnapshotId : null,
                    Branch: request.Branch, ReceiptKind: "data"),
                predicate, options, token).ConfigureAwait(false);
        }
        return await ApplyCoreAsync((req, pred, isDel, stage, digest, ct) =>
            catalog.RewriteAsync(req, pred, isDel, stage, digest, maxStageBytes, ct),
            request!, incoming, predicate, options, maxStageBytes, token).ConfigureAwait(false);
    }

    public static async Task<IcebergWriteReceipt> ApplyAsync(IcebergGlueWriter catalog, IcebergWriteRequest request,
        Relation? incoming, JsonElement predicate, EngineOptions options, long maxStageBytes,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        if (incoming is null && request is not null && !string.IsNullOrWhiteSpace(request.ExpectedTableUuid) &&
            IsMergeOnRead(await catalog.TryGetWritePropertyAsync("write.delete.mode", request.OperationId, token).ConfigureAwait(false)))
        {
            return await ApplyMergeOnReadDeleteAsync(catalog,
                new IcebergDeleteCommitRequest(request.Identifier, request.OperationId, request.ExpectedTableUuid,
                    request.RequireExpectedSnapshot || request.ExpectedSnapshotId.HasValue ? request.ExpectedSnapshotId : null,
                    Branch: request.Branch, ReceiptKind: "data"),
                predicate, options, token).ConfigureAwait(false);
        }
        return await ApplyCoreAsync((req, pred, isDel, stage, digest, ct) =>
            catalog.RewriteAsync(req, pred, isDel, stage, digest, maxStageBytes, ct),
            request!, incoming, predicate, options, maxStageBytes, token).ConfigureAwait(false);
    }

    private static bool IsMergeOnRead(string? value) =>
        string.Equals(value?.Trim(), "merge-on-read", StringComparison.OrdinalIgnoreCase);

    private static Task<IcebergWriteReceipt> ApplyCoreAsync(
        Func<IcebergWriteRequest, JsonElement, bool, Func<IcebergTable, string, CancellationToken, IcebergRewriteData>,
            Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string>, CancellationToken, Task<IcebergWriteReceipt>> publish,
        IcebergWriteRequest request, Relation? incoming, JsonElement predicate, EngineOptions options, long maxStageBytes,
        CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(options);
        token.ThrowIfCancellationRequested();
        if (request.Mode != IcebergWriteMode.Overwrite)
            throw new ArgumentException("Row mutations require overwrite mode.", nameof(request));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxStateRows);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStageBytes);
        ValidatePredicate(predicate);
        predicate = predicate.Clone();
        var writer = Writer(options, maxStageBytes);
        return publish(request, predicate, incoming is null, Stage, Digest, token);

        IcebergRewriteData Stage(IcebergTable table, string directory, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            var schema = table.Metadata.CurrentSchema;
            bool preserveLineage = table.Metadata.FormatVersion >= 3;
            var writeSchema = preserveLineage ? schema.WithRowLineageFields() : schema;
            var spec = table.Metadata.PartitionSpecs.Single(value => value.SpecId == table.Metadata.DefaultSpecId);
            var replaced = new MutationFileIndex(Math.Min(64L << 20, options.MaxMemoryBytes / 8));
            var target = NativeIcebergScan.BindForMutation(table, predicate,
                options with { ParquetParallelism = 1, ExecutionParallelism = 1 }, replaced.Add, preserveLineage);
            var userSchema = preserveLineage ? NativeIcebergScan.ScanSchema(schema.Fields.ToArray(), null) : target.Schema;
            var matches = BindPredicate(predicate, userSchema);
            if (incoming is not null) ValidateSource(incoming.Schema, userSchema);
            // Bind the native writer even for an empty target, before scanning or creating any files.
            _ = IcebergDataWriter.ComputeInputDigest(Empty(target.Schema), writeSchema, spec, cancellation, writer);
            var tableWriter = IcebergDataWriteOptions.FromTableProperties(table.Metadata.Properties, writer, table.Metadata.DefaultSortOrderId);
            var counts = new Counts();
            var remainingRel = IcebergDataWriter.SortForTable(Remaining(target, matches, counts), table.Metadata, options);
            var retained = IcebergDataWriter.WriteWithDigest(remainingRel, writeSchema, spec,
                directory, cancellation, tableWriter);
            try
            {
                if (incoming is null) return new(new(retained.Files, DeleteDigest), counts.Matched, 0)
                    { ReplacedFilePaths = replaced.Paths, ScannedSurvivingRows = counts.Scanned };
                var remainingBytes = maxStageBytes - retained.Files.Sum(file => file.FileSizeInBytes);
                var remainingFiles = MaxFiles - retained.Files.Count;
                var source = IcebergDataWriter.SortForTable(
                    CheckedIncoming(incoming, BindPredicate(predicate, incoming.Schema), remainingBytes, remainingFiles),
                    table.Metadata, options);
                var added = IcebergDataWriter.WriteWithDigest(source, schema, spec, directory, cancellation,
                    tableWriter with { MaxStageBytes = Math.Max(1, remainingBytes), MaxFiles = Math.Max(1, remainingFiles) });
                return new(new(retained.Files.Concat(added.Files).ToArray(), added.InputSha256), counts.Matched, added.RecordCount)
                    { ReplacedFilePaths = replaced.Paths, ScannedSurvivingRows = counts.Scanned };
            }
            catch
            {
                foreach (var file in retained.Files)
                    try { File.Delete(new Uri(file.FilePath).LocalPath); }
                    catch (IOException) { }
                    catch (UnauthorizedAccessException) { }
                throw;
            }
        }

        string Digest(IcebergSchema schema, IcebergPartitionSpec spec, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            if (incoming is null) return DeleteDigest;
            var targetSchema = NativeIcebergScan.ScanSchema(schema.Fields.ToArray(), null);
            ValidateSource(incoming.Schema, targetSchema);
            // The catalog fingerprints the predicate separately. A changed predicate on a completed
            // operation must conflict even when its incoming rows no longer satisfy that predicate.
            return IcebergDataWriter.ComputeInputDigest(incoming, schema, spec, cancellation, writer);
        }
    }

    private static IcebergDataWriteOptions Writer(EngineOptions options, long maxStageBytes) => new()
    {
        RowGroupRows = options.BatchSize,
        RowGroupBytes = Math.Max(1, Math.Min(8L << 20, options.MaxMemoryBytes / 8)),
        MaxValueBytes = (int)Math.Max(1, Math.Min(1L << 20, options.MaxMemoryBytes / 16)),
        MaxBoundBytes = (int)Math.Max(1, Math.Min(16L << 10, options.MaxMemoryBytes / 16)),
        MaxBufferedBytes = Math.Max(1, Math.Min(64L << 20, options.MaxMemoryBytes / 2)),
        MaxPartitionKeyBytes = Math.Max(1, Math.Min(16L << 20, options.MaxMemoryBytes / 8)),
        MaxPartitions = Math.Min(1024, options.MaxStateRows),
        MaxStageBytes = maxStageBytes, MaxFiles = MaxFiles
    };

    private static Func<RecordBatch, int, bool?> BindPredicate(JsonElement predicate, Schema schema)
    {
        var bound = ScalarExpression.Bind(predicate, schema);
        if (bound.Type is not BooleanType) throw new ArgumentException("Row mutation requires a boolean predicate.", nameof(predicate));
        return bound.CompilePredicate();
    }

    private static void ValidateSource(Schema source, Schema target)
    {
        var names = source.FieldsList.Select(field => field.Name).ToHashSet(StringComparer.Ordinal);
        if (names.Count != source.FieldsList.Count || names.Count != target.FieldsList.Count ||
            target.FieldsList.Any(field => !names.Contains(field.Name)))
            throw new ArgumentException("Incoming columns must exactly match every target column.", nameof(source));
        foreach (var field in target.FieldsList)
        {
            var actual = source.GetFieldByIndex(source.GetFieldIndex(field.Name, StringComparer.Ordinal));
            if (!ArrowValues.IsPayloadSupported(actual.DataType) || !ArrowValues.SameType(field.DataType, actual.DataType))
                throw new ArgumentException($"Incoming type must exactly match target column '{field.Name}'.", nameof(source));
        }
    }

    private static Relation Empty(Schema schema) => new(schema, token =>
    {
        token.ThrowIfCancellationRequested();
        return [];
    });

    private sealed class Counts { internal long Matched; internal long Scanned; }

    // The planner already rejects duplicate identities. Retain the exact manifest strings once,
    // without a second planning pass or another hash index. Include list growth and string overhead.
    internal sealed class MutationFileIndex(long maxBytes)
    {
        private readonly List<string> paths = [];
        private long bytes = 32;
        internal IReadOnlyCollection<string> Paths => paths;

        internal void Add(string path)
        {
            long size = 96L + path.Length * 2L;
            if (size > maxBytes - bytes)
                throw new InvalidDataException("Iceberg mutation file index exceeded its byte budget.");
            bytes += size;
            paths.Add(path);
        }
    }

    private static Relation Remaining(Relation target, Func<RecordBatch, int, bool?> matches, Counts counts) =>
        new(target.Schema, token => ReadRemaining(target, matches, counts, token));

    private static IEnumerable<RecordBatch> ReadRemaining(Relation target, Func<RecordBatch, int, bool?> matches,
        Counts counts, CancellationToken token)
    {
        foreach (var batch in target.Read(token))
        {
            using var owner = new BatchOwner(batch);
            var retained = QueryEngine.SelectRows(owner, Select, token);
            if (retained is not null) yield return retained;
        }
        int Select(RecordBatch batch, int[] selection, CancellationToken cancellation)
        {
            counts.Scanned = checked(counts.Scanned + batch.Length);
            int count = 0;
            for (int row = 0; row < batch.Length; row++)
            {
                cancellation.ThrowIfCancellationRequested();
                if (matches(batch, row) == true) counts.Matched = checked(counts.Matched + 1);
                else selection[count++] = row; // SQL UNKNOWN remains outside the mutation scope.
            }
            return count;
        }
    }

    private static Relation CheckedIncoming(Relation input, Func<RecordBatch, int, bool?> matches,
        long remainingBytes, int remainingFiles) =>
        new(input.Schema, token => ReadIncoming(input, matches, remainingBytes, remainingFiles, token));

    private static IEnumerable<RecordBatch> ReadIncoming(Relation input, Func<RecordBatch, int, bool?> matches,
        long remainingBytes, int remainingFiles, CancellationToken token)
    {
        foreach (var batch in input.Read(token))
        {
            using var owner = new BatchOwner(batch);
            token.ThrowIfCancellationRequested();
            if (!QueryEngine.SchemaMatches(input.Schema, batch.Schema) || batch.ColumnCount != input.Schema.FieldsList.Count ||
                batch.Arrays.Any(column => column.Length != batch.Length) ||
                batch.Arrays.Where((column, index) => !ArrowValues.SameType(column.Data.DataType, input.Schema.GetFieldByIndex(index).DataType)).Any())
                throw new InvalidDataException("Incoming batch does not match its declared schema.");
            if (batch.Length > 0 && (remainingBytes <= 0 || remainingFiles <= 0))
                throw new InvalidDataException("Row mutation exceeded its combined staging byte or file limit.");
            for (int row = 0; row < batch.Length; row++)
            {
                token.ThrowIfCancellationRequested();
                if (matches(batch, row) != true)
                    throw new ArgumentException("Incoming row does not satisfy the overwrite predicate.");
            }
            yield return owner.Slice(0, batch.Length);
        }
    }

    private static void ValidatePredicate(JsonElement predicate)
    {
        if (predicate.ValueKind != JsonValueKind.Object || System.Text.Encoding.UTF8.GetByteCount(predicate.GetRawText()) > 65_536)
            throw new ArgumentException("Row mutation predicate must be an expression object of at most 64 KiB.", nameof(predicate));
        int nodes = 0;
        Visit(predicate, 0);
        void Visit(JsonElement node, int depth)
        {
            if (++nodes > 2048 || depth > 64) throw new ArgumentException("Row mutation predicate exceeds its expression limit.", nameof(predicate));
            if (node.ValueKind == JsonValueKind.Array)
                foreach (var child in node.EnumerateArray()) Visit(child, depth + 1);
            if (node.ValueKind != JsonValueKind.Object) return;
            if (node.EnumerateObject().Any(property => property.Name is "qualifier" or "scalarSubquery" or "existsSubquery" or "inSubquery" or "subquery"))
                throw new NotSupportedException("Qualified columns and subqueries are not supported in row mutation predicates.");
            if (node.TryGetProperty("window", out _)) throw new NotSupportedException("Window expressions are not supported in row mutation predicates.");
            if (node.TryGetProperty("op", out var operation) && operation.GetString() is not
                ("eq" or "ne" or "lt" or "le" or "gt" or "ge" or "and" or "or" or "not" or "isnull" or "isnotnull" or
                "in" or "between" or "add" or "sub" or "mul" or "div" or "tryDivide" or "mod" or "negate" or
                "cast" or "tryCast" or "coalesce" or "if" or "fillNa" or "isnan" or "nullif" or "ifnull" or "nvl" or
                "abs" or "ceil" or "ceiling" or "floor" or "round" or "sqrt" or "exp" or "ln" or "log10" or "log2" or
                "sin" or "cos" or "tan" or "sign" or "signum" or "pow" or "power" or "greatest" or "least" or
                "like" or "contains" or "startsWith" or "endsWith" or "substring" or "substr" or "concat_ws" or
                "lpad" or "rpad" or "concat" or "length" or "octet_length" or "upper" or "lower" or "trim" or "ltrim" or "rtrim" or
                "reverse" or "initcap" or "replace" or "repeat" or "rlike" or "regexp_like" or "regexp_replace" or
                "regexp_extract" or "split" or "instr" or "locate" or "translate" or
                "year" or "month" or "dayofmonth" or "dayofweek" or "dayofyear" or "quarter" or "weekofyear" or
                "hour" or "minute" or "second" or "date_trunc" or "date_format" or "to_date" or "to_timestamp" or
                "date_add" or "date_sub" or "add_months" or "datediff" or "last_day" or
                "getField" or "getItem" or "get" or "element_at" or "try_element_at" or
                "size" or "cardinality" or "array_size" or "map_keys" or "map_values" or
                "struct" or "named_struct" or "array" or "create_map" or "map"))
                throw new NotSupportedException($"Unsupported or nondeterministic row mutation predicate operator '{operation.GetString()}'.");
            foreach (var property in node.EnumerateObject()) Visit(property.Value, depth + 1);
        }
    }
}
