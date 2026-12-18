using System.Text.Json;
using Apache.Arrow;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergRowMutation
{
    /// <summary>Merge-on-read predicate DELETE: emits v3 Puffin DVs or v2 Parquet position deletes without rewriting data files.</summary>
    public static Task<IcebergWriteReceipt> ApplyMergeOnReadDeleteAsync(
        IcebergLocalCatalog catalog,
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

        return catalog.CommitDeletesAsync(request, async (table, dataDir, ct) =>
        {
            var schemaFields = table.Metadata.CurrentSchema.Fields.Select(f => f.Name).Concat(["_file", "_pos"]).ToArray();
            var scan = QueryEngine.BindIceberg(table, options with { ParquetParallelism = 1, ExecutionParallelism = 1 },
                columns: schemaFields);
            var matches = BindPredicate(predicate, scan.Schema);
            var matched = new List<(string FilePath, long Pos)>();
            var byFile = new Dictionary<string, IReadOnlyList<long>>(StringComparer.Ordinal);
            long maxMatches = options.MaxStateRows;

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
                        if (matched.Count >= maxMatches)
                            throw new StateLimitException("Merge-on-read DELETE matched rows exceeded maxStateRows.");
                        string fp = files.GetString(r);
                        long pos = poses.GetValue(r)!.Value;
                        matched.Add((fp, pos));
                        if (!byFile.TryGetValue(fp, out var list))
                            byFile[fp] = list = new List<long>();
                        ((List<long>)list).Add(pos);
                    }
                }
            }

            if (table.Metadata.FormatVersion >= 3)
            {
                return await IcebergDeleteWriter.WriteDeletionVectorsAsync(
                    table, byFile, dataDir,
                    (table.Metadata.CurrentSnapshotId ?? 0) + 1,
                    table.Metadata.LastSequenceNumber + 1, ct).ConfigureAwait(false);
            }
            return IcebergDeleteWriter.WritePositionDeletes(matched, dataDir, cancellationToken: ct);
        }, cancellationToken);
    }
}
