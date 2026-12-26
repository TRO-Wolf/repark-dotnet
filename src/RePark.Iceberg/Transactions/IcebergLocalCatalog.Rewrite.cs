using System.Security.Cryptography;
using System.Text.Json;

namespace RePark.Iceberg;

internal enum IcebergRewriteKind { Delete, OverwriteWhere, Update, SqlMerge }

/// <summary>A staged replacement for the selected files. Updates preserve the selected row count.</summary>
public sealed record IcebergRewriteData(IcebergStagedData Staged, long MatchedRows, long IncomingRows)
{
    /// <summary>
    /// Exact file paths from the manifests for the live data files whose rows were evaluated. An empty collection
    /// preserves all files. Null retains the full-table behavior of the original staging contract.
    /// </summary>
    public IReadOnlyCollection<string>? ReplacedFilePaths { get; init; }

    /// <summary>For SQL MERGE, the subset of affected target rows that were updated rather than deleted.</summary>
    public long UpdatedRows { get; init; }

    /// <summary>
    /// Optional surviving (post-delete) row count observed while scanning the selected target files.
    /// When set, reconciles output counts exactly against surviving rows even when target files carry deletes.
    /// </summary>
    public long? ScannedSurvivingRows { get; init; }

    internal long SourceRows(long stagedRows, IcebergRewriteKind kind)
    {
        if (MatchedRows < 0 || IncomingRows < 0 || IncomingRows > stagedRows ||
            (kind is IcebergRewriteKind.Delete or IcebergRewriteKind.Update && IncomingRows != 0) ||
            UpdatedRows < 0 || UpdatedRows > MatchedRows || UpdatedRows > stagedRows - IncomingRows ||
            (kind != IcebergRewriteKind.SqlMerge && UpdatedRows != 0) ||
            (kind == IcebergRewriteKind.Update && MatchedRows > stagedRows))
            throw new InvalidDataException("Invalid Iceberg row mutation counts.");
        long computed = kind == IcebergRewriteKind.Update ? stagedRows : checked(stagedRows - IncomingRows + (MatchedRows - UpdatedRows));
        if (ScannedSurvivingRows.HasValue && ScannedSurvivingRows.Value != computed)
            throw new InvalidDataException("Iceberg row mutation counts do not reconcile with the scanned surviving rows.");
        return computed;
    }
}

public sealed partial class IcebergLocalCatalog
{
    private sealed record Rewrite(JsonElement Predicate, IcebergRewriteKind Kind,
        Func<IcebergTable, string, CancellationToken, IcebergRewriteData> Stage, JsonElement? Assignments = null);

    /// <summary>Publish SQL MERGE with a fingerprint over the ordered actions and typed source contents.</summary>
    public Task<IcebergWriteReceipt> SqlMergeAsync(IcebergWriteRequest request, JsonElement clause,
        Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage,
        Func<CancellationToken, string> computeSourceDigest, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(computeSourceDigest);
        ValidateRewrite(request, clause, stage);
        if (string.IsNullOrWhiteSpace(request.ExpectedTableUuid) || !request.RequireExpectedSnapshot ||
            request.ExpectedSchemaId is null || request.ExpectedSpecId is null)
            throw new ArgumentException("SQL MERGE requires a pinned table, snapshot, schema and partition spec.");
        return WriteCoreAsync(request, null, (_, _, token) => computeSourceDigest(token), cancellationToken,
            new(clause.Clone(), IcebergRewriteKind.SqlMerge, stage));
    }

    /// <summary>UPDATE has no incoming data. Its predicate and ordered assignments identify the intent.</summary>
    public static string UpdateDigest { get; } =
        Convert.ToHexStringLower(SHA256.HashData("RePark.Iceberg.update.v1"u8));

    /// <summary>Legacy pre-rename UPDATE digest accepted during replay verification.</summary>
    internal static string LegacyUpdateDigest { get; } =
        Convert.ToHexStringLower(SHA256.HashData("QEngine.Iceberg.update.v1"u8));

    /// <summary>Publish an in-place logical update as a copy-on-write snapshot of the pinned table.</summary>
    public Task<IcebergWriteReceipt> UpdateAsync(IcebergWriteRequest request, JsonElement predicate,
        JsonElement assignments, Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage,
        CancellationToken cancellationToken = default)
    {
        ValidateRewrite(request, predicate, stage);
        if (assignments.ValueKind != JsonValueKind.Array || assignments.GetArrayLength() is < 1 or > 128)
            throw new ArgumentException("UPDATE requires 1 to 128 assignments.");
        return WriteCoreAsync(request, null, static (_, _, _) => UpdateDigest, cancellationToken,
            new(predicate.Clone(), IcebergRewriteKind.Update, stage, assignments.Clone()));
    }

    /// <summary>
    /// Stage against the exact table whose pointer will be compared during publication.
    /// A completed operation can be replayed without evaluating the predicate against a newer snapshot.
    /// </summary>
    public Task<IcebergWriteReceipt> RewriteAsync(IcebergWriteRequest request, JsonElement predicate, bool isDelete,
        Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage,
        Func<IcebergSchema, IcebergPartitionSpec, CancellationToken, string> computeInputDigest,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(computeInputDigest);
        ValidateRewrite(request, predicate, stage);
        var kind = isDelete ? IcebergRewriteKind.Delete : IcebergRewriteKind.OverwriteWhere;
        return WriteCoreAsync(request, null, computeInputDigest, cancellationToken, new(predicate.Clone(), kind, stage));
    }

    private static void ValidateRewrite(IcebergWriteRequest request, JsonElement predicate,
        Func<IcebergTable, string, CancellationToken, IcebergRewriteData> stage)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(stage);
        if (request.Mode != IcebergWriteMode.Overwrite || request.Epoch is not null || request.InitialPartition is not null ||
            predicate.ValueKind != JsonValueKind.Object)
            throw new ArgumentException("A row mutation requires a predicate and an existing batch overwrite target.");
    }

    // Even an unchanged operation needs the same eligibility checks as a published rewrite.
    // Read only the manifest list here. The target scan owns data-file planning.
    internal async Task<string?> TryGetWritePropertyAsync(IReadOnlyList<string> identifier, string key, Guid operationId, CancellationToken token)
    {
        try
        {
            var (ns, name) = WritableName(identifier.ToArray());
            if (operationId != Guid.Empty)
            {
                using var db = Open();
                if (Receipt(db, null, ns, name, operationId, null) is { } existing && existing.Kind != "delete")
                    return null;
            }
            var table = await LoadTableAsync(identifier, token).ConfigureAwait(false);
            return table.Metadata.Properties.TryGetValue(key, out string? val) ? val : null;
        }
        catch { return null; }
    }

    private static async Task ValidateRewriteTargetAsync(IcebergTable table, CancellationToken token)
    {
        if (table.Metadata.SelectSnapshot() is not { } snapshot) return;
        await using var list = await table.Files.OpenReadAsync(snapshot.ManifestList, token).ConfigureAwait(false);
        int count = 0;
        await foreach (var _ in new IcebergManifestReader().ReadManifestListAsync(list, token).ConfigureAwait(false))
        {
            if (++count > 100_000) throw new InvalidDataException("Too many manifests for a local commit.");
        }
    }
}
