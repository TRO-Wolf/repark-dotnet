using System.Buffers;
using System.Security.Cryptography;
using System.Text.Json;
using Apache.Arrow;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergRowMutation
{
    /// <summary>Merge-on-read predicate DELETE: emits v3 Puffin DVs or v2 Parquet position deletes without rewriting data files.</summary>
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
                    snapshotId,
                    checked(table.Metadata.LastSequenceNumber + 1), ct).ConfigureAwait(false);
            }
            return await IcebergDeleteWriter.WritePositionDeletesAsync(table, matched, dataDir, ct).ConfigureAwait(false);
        }, cancellationToken);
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
