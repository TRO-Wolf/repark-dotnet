using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

/// <summary>Bounded, ordered copy-on-write merge. Unchanged matches retain all original stamp values.</summary>
public static partial class IcebergMerge
{
    public static async Task<IcebergMergeReceipt> MergeAsync(IIcebergMergeCatalog catalog, Relation source,
        IcebergMergeRequest request, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(request);
        request = request with { Identifier = request.Identifier.ToArray(), Keys = request.Keys.ToArray(),
            StampColumns = request.StampColumns?.ToArray() ?? [], DeleteMissingIn = request.DeleteMissingIn?.Clone(), Options = request.Options ?? new() };
        catalog.ValidateMergeRequest(request);
        cancellationToken.ThrowIfCancellationRequested();
        var options = request.Options!;
        ValidateColumns(source.Schema, request);
        var scope = Scope(source.Schema, request.DeleteMissingIn);
        var sourceSchema = IcebergDataWriter.SourceSchema(source.Schema);
        var work = Directory.CreateTempSubdirectory("qengine-iceberg-merge-");
        try
        {
            var sourceEngine = Engine(options, Path.Combine(work.FullName, "source-sort"));
            var incoming = Ordered(Sort(Budget(source, options), request.Keys, sourceEngine), request.Keys, scope, validateSourceScope: true);
            var staged = IcebergDataWriter.WriteWithDigest(incoming, sourceSchema, Path.Combine(work.FullName, "source"), cancellationToken, Writer(options));
            var replayable = StagedSource(source.Schema, staged.Files, sourceEngine);
            var receipt = await catalog.MergeAsync(request, staged.InputSha256, Stage, cancellationToken).ConfigureAwait(false);
            return new(receipt, receipt.Inserted, receipt.Updated, receipt.Deleted, receipt.UnchangedRows);

            IcebergMergeStagedData Stage(IcebergTable table, string directory, CancellationToken token)
            {
                bool preserveLineage = table.Metadata.FormatVersion >= 3;
                var targetCols = preserveLineage
                    ? table.Metadata.CurrentSchema.Fields.Select(f => f.Name).Concat(["_row_id", "_last_updated_sequence_number"])
                    : null;
                var target = QueryEngine.BindIceberg(table, Engine(options, null), columns: targetCols);
                var targetDataSchema = preserveLineage
                    ? new Schema(target.Schema.FieldsList.Take(target.Schema.FieldsList.Count - 2), null)
                    : target.Schema;
                if (!SameSchema(targetDataSchema, source.Schema)) throw new ArgumentException("Source columns and types must match the merge target.");
                var targetEngine = Engine(options, Path.Combine(work.FullName, "target-sort"));
                var old = Ordered(Sort(Budget(target, options), request.Keys, targetEngine), request.Keys,
                    Scope(target.Schema, request.DeleteMissingIn), validateSourceScope: false);
                var counts = new MutableCounts();
                var merged = Changes(old, replayable, request.Keys, request.StampColumns!, request.DeleteMissingIn.HasValue,
                    Scope(target.Schema, request.DeleteMissingIn), counts, options, preserveLineage);
                var writeSchema = preserveLineage ? table.Metadata.CurrentSchema.WithRowLineageFields() : table.Metadata.CurrentSchema;
                var tableWriter = IcebergDataWriteOptions.FromTableProperties(table.Metadata.Properties, Writer(options), table.Metadata.DefaultSortOrderId);
                var files = IcebergDataWriter.Write(
                    IcebergDataWriter.SortForTable(merged, table.Metadata, targetEngine),
                    writeSchema, directory, token, tableWriter);
                return new(files, new(counts.Inserted, counts.Updated, counts.Deleted, counts.Unchanged));
            }
        }
        finally
        {
            try { work.Delete(recursive: true); } catch (IOException) { } catch (UnauthorizedAccessException) { }
        }
    }

    private static void ValidateColumns(Schema schema, IcebergMergeRequest request)
    {
        var names = schema.FieldsList.Select(field => field.Name).ToHashSet(StringComparer.Ordinal);
        if (names.Count != schema.FieldsList.Count || names.Contains("__qengine_in_scope"))
            throw new ArgumentException("Merge columns must be distinct and cannot use reserved field '__qengine_in_scope'.");
        if (request.Keys.Concat(request.StampColumns!).Any(name => !names.Contains(name)))
            throw new ArgumentException("Unknown merge key or stamp column.");
    }

    private static Func<RecordBatch, int, bool?>? Scope(Schema schema, JsonElement? expression)
    {
        if (!expression.HasValue) return null;
        var bound = ScalarExpression.Bind(expression.Value, schema);
        if (bound.Type is not BooleanType) throw new ArgumentException("delete_missing_in must be a boolean predicate.");
        return bound.CompilePredicate();
    }

    private static EngineOptions Engine(IcebergMergeOptions options, string? spill) => new(options.BatchRows,
        (int)Math.Min(options.MaxRows, int.MaxValue), Math.Max(1, options.MaxMemoryBytes / 3), spill, options.MaxSpillBytes)
    { ExecutionParallelism = 1, ParquetParallelism = 1 };

    private static IcebergDataWriteOptions Writer(IcebergMergeOptions options) => new()
    {
        RowGroupRows = options.BatchRows, RowGroupBytes = Math.Max(1, Math.Min(8L << 20, options.MaxMemoryBytes / 8)),
        MaxValueBytes = (int)Math.Max(1, Math.Min(1L << 20, options.MaxMemoryBytes / 16)), MaxStageBytes = options.MaxStageBytes
    };

    private static Relation Sort(Relation input, IReadOnlyList<string> keys, EngineOptions options)
    {
        var node = JsonSerializer.SerializeToElement(new { op = "sort", input = new { op = "merge-input" }, keys = keys.Select(column => new { column }) });
        var sorted = RelationalOps.Bind(node, _ => input, options);
        return new(sorted.Schema, token => QueryResources.Execute(sorted, options, token, null));
    }

    private static Relation Budget(Relation input, IcebergMergeOptions options) =>
        new(input.Schema, token => BudgetRead(input, options, token));

    private static IEnumerable<RecordBatch> BudgetRead(Relation input, IcebergMergeOptions options, CancellationToken token)
    {
        long rows = 0, bytes = 0;
        foreach (var batch in input.Read(token))
        {
            using var owner = new BatchOwner(batch);
            for (var row = 0; row < batch.Length; row++)
            {
                token.ThrowIfCancellationRequested();
                if (++rows > options.MaxRows) throw new InvalidDataException("Merge input exceeds the row limit.");
                var size = RetainedSize.Row(batch, row);
                if (size > Math.Min(options.MaxDecodedBytes, options.MaxStageBytes) - bytes)
                    throw new InvalidDataException("Merge input exceeds the decoded staging byte limit.");
                bytes += size;
            }
            yield return owner.Slice(0, batch.Length);
        }
    }

    private static Relation StagedSource(Schema schema, IReadOnlyList<IcebergDataFile> files, EngineOptions options)
    {
        return new(schema, Read);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            foreach (var file in files)
            {
                token.ThrowIfCancellationRequested();
                var scan = ParquetScan.Bind(new Uri(file.FilePath).LocalPath, null, null, options.BatchSize);
                if (!SameSchema(schema, scan.Schema)) throw new InvalidDataException("Merge source staging schema changed.");
                foreach (var batch in QueryResources.Execute(scan, options, token, null)) yield return batch;
            }
        }
    }

    private static bool SameSchema(Schema a, Schema b) => a.FieldsList.Count == b.FieldsList.Count &&
        a.FieldsList.Zip(b.FieldsList).All(pair => pair.First.Name == pair.Second.Name && ArrowValues.SameType(pair.First.DataType, pair.Second.DataType));
}
