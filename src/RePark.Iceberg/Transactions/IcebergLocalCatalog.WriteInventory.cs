using Microsoft.Data.Sqlite;

namespace RePark.Iceberg;

/// <summary>
/// A read-only observation of registered writes against one existing local table.
/// An attempt belongs to exactly one group. A file can still be changing. Counts do
/// not establish that a writer stopped or that its operation committed.
/// </summary>
public sealed record IcebergWriteStagingInventory(Guid TableUuid, Guid OperationId, string MetadataSha256,
    int RegisteredAttempts, int OtherRevisionAttempts, int MissingPaths, int EmptyDirectories,
    int AttemptsWithFiles, int ObservedFiles, long ObservedBytes);

public sealed partial class IcebergLocalCatalog
{
    /// <summary>
    /// Inspect only the physical output targets of registered non-creation, non-SQL-MERGE
    /// writes. Skip paths from other base revisions. Read file metadata only. Never infer
    /// ownership of unregistered files or permission to retry or remove an attempt.
    /// </summary>
    public async Task<IcebergWriteStagingInventory> InspectWriteStagingAsync(IReadOnlyList<string> identifier,
        Guid operationId, Guid expectedTableUuid, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(identifier);
        cancellationToken.ThrowIfCancellationRequested();
        if (operationId == Guid.Empty || expectedTableUuid == Guid.Empty)
            throw new ArgumentException("Expected a nonempty operation ID and table UUID.");
        if (Files.IsRelocated)
            throw new NotSupportedException("Write staging inventory requires native local file locations.");
        var parts = identifier.ToArray();
        using var db = Open();
        long before = CatalogVersion(db);
        string location = Locate(parts, db);
        var table = await IcebergTable.LoadAsync(Files, location, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        if (Guid.Parse(table.Metadata.TableUuid) != expectedTableUuid)
            throw new IcebergConflictException("Iceberg staging inventory table identity changed.");
        string root = Files.Resolve(table.Metadata.Location);
        if (root == Files.Warehouse)
            throw new UnauthorizedAccessException("An Iceberg write requires a dedicated table directory.");
        var attempts = ReadWriteAttempts(db, parts, expectedTableUuid, operationId, cancellationToken);
        var output = new StagingObservation(Files, cancellationToken);
        int other = 0;
        foreach (var (attempt, kind, digest) in attempts)
        {
            cancellationToken.ThrowIfCancellationRequested();
            // A revision can carry a different storage layout. Never project an old
            // registration onto the current table's directories.
            if (digest != table.MetadataSha256) { other++; continue; }
            bool metadata = kind is "schema" or "partition" or "format" or "ref" or "sort" or "properties";
            string path = metadata
                ? Path.Combine(root, "metadata", $"{attempt:N}.metadata.json")
                : Path.Combine(root, "data", kind == "compaction" ? $"compact-{attempt:N}" : $"{attempt:N}");
            output.Observe(path, metadata);
        }
        cancellationToken.ThrowIfCancellationRequested();
        if (Locate(parts, db) != location || CatalogVersion(db) != before)
            throw new InvalidDataException("Iceberg catalog changed during write staging inventory. Repeat the inspection.");
        return new(expectedTableUuid, operationId, table.MetadataSha256, attempts.Count, other, output.MissingPaths,
            output.EmptyDirectories, output.AttemptsWithFiles, output.ObservedFiles, output.ObservedBytes);
    }

    private List<(Guid Attempt, string Kind, string Digest)> ReadWriteAttempts(SqliteConnection db,
        string[] parts, Guid tableUuid, Guid operationId, CancellationToken token)
    {
        using var tx = db.BeginTransaction(deferred: true);
        if (!HasCatalogTable(db, tx, "repark_iceberg_write_staging")) return [];
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        // Scope by name first. Match equivalent UUID spellings to detect hidden
        // registrations, then require exact stored text before visiting any path.
        sql.CommandText = """
            SELECT attempt_id,kind,base_sha256,table_uuid,operation_id FROM repark_iceberg_write_staging
            WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$name
              AND lower(replace(table_uuid,'-',''))=$uuid
              AND lower(replace(operation_id,'-',''))=$operation LIMIT $limit
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", string.Join('.', parts[..^1]));
        sql.Parameters.AddWithValue("$name", parts[^1]);
        sql.Parameters.AddWithValue("$uuid", tableUuid.ToString("N"));
        sql.Parameters.AddWithValue("$operation", operationId.ToString("N"));
        sql.Parameters.AddWithValue("$limit", MaxObservedWriteAttempts + 1);
        var result = new List<(Guid, string, string)>();
        using var rows = sql.ExecuteReader();
        while (rows.Read())
        {
            token.ThrowIfCancellationRequested();
            if (result.Count == MaxObservedWriteAttempts)
                throw new InvalidDataException("Too many attempts for one Iceberg staging inventory.");
            if (!CanonicalStagingId(rows.GetValue(3), out var owner) || owner != tableUuid ||
                !CanonicalStagingId(rows.GetValue(4), out var operation) || operation != operationId ||
                !CanonicalStagingId(rows.GetValue(0), out var attempt) ||
                rows.GetValue(1) is not string kind ||
                kind is not ("data" or "delete" or "epoch" or "merge" or "compaction" or "schema" or "partition" or "format" or "ref" or "sort" or "properties") ||
                rows.GetValue(2) is not string { Length: 64 } digest || !digest.All(char.IsAsciiHexDigitLower))
                throw new InvalidDataException("Invalid Iceberg write staging registration.");
            result.Add((attempt, kind, digest));
        }
        return result;
    }
}
