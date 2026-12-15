using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

/// <summary>
/// Data directory observations for registered attempts to create a table. The published
/// table, if one exists, may belong to a different operation. Counts do not prove liveness.
/// </summary>
public sealed record IcebergCreationStagingInventory(Guid OperationId, bool TableExists, int RegisteredAttempts,
    int MissingPaths, int EmptyDirectories, int AttemptsWithFiles, int ObservedFiles, long ObservedBytes);

public sealed partial class IcebergLocalCatalog
{
    private string CreationRoot(string ns, string name, Guid attempt) =>
        Files.Resolve(Path.Combine(Files.Warehouse, ns, $"{name}-{attempt:N}"));

    /// <summary>
    /// Observe only the private data targets registered for a creation operation. Works before
    /// a pointer exists. Does not enumerate the warehouse, read file contents or authorize cleanup.
    /// </summary>
    public IcebergCreationStagingInventory InspectCreationStaging(IReadOnlyList<string> identifier,
        Guid operationId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(identifier);
        cancellationToken.ThrowIfCancellationRequested();
        if (operationId == Guid.Empty) throw new ArgumentException("Expected a nonempty operation ID.");
        if (Files.IsRelocated)
            throw new NotSupportedException("Creation staging inventory requires native local file locations.");
        var parts = identifier.ToArray();
        if (parts.Length < 2) throw new ArgumentException("Expected a namespace and table name.");
        foreach (var part in parts) ValidateSegment(part);
        string ns = string.Join('.', parts[..^1]), name = parts[^1];

        using var db = Open();
        long before = CatalogVersion(db);
        string? pointer;
        List<Guid> attempts;
        using (var tx = db.BeginTransaction(deferred: true))
        {
            pointer = CreationPointer(parts, db, tx);
            attempts = ReadCreationAttempts(db, tx, ns, name, operationId, cancellationToken);
        }
        // Release the read transaction before visiting any paths. A concurrent
        // catalog commit invalidates the observation, even if it restores the head.
        var output = new StagingObservation(Files, cancellationToken);
        string? published = pointer is null || attempts.Count == 0 ? null : Files.Resolve(pointer);
        foreach (var attempt in attempts)
        {
            cancellationToken.ThrowIfCancellationRequested();
            string root = CreationRoot(ns, name, attempt);
            if (published is not null && ContainsPublishedPointer(root, published))
                throw new InvalidDataException("A registered creation target contains the published pointer.");
            output.Observe(Path.Combine(root, "data", $"{attempt:N}"));
        }
        cancellationToken.ThrowIfCancellationRequested();
        if (CatalogVersion(db) != before)
            throw new InvalidDataException("Iceberg catalog changed during creation staging inventory. Repeat the inspection.");
        return new(operationId, pointer is not null, attempts.Count, output.MissingPaths, output.EmptyDirectories,
            output.AttemptsWithFiles, output.ObservedFiles, output.ObservedBytes);
    }

    private static bool ContainsPublishedPointer(string root, string published)
    {
        string relative = Path.GetRelativePath(root, published);
        return !Path.IsPathRooted(relative) && relative != ".." &&
            !relative.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal);
    }

    private List<Guid> ReadCreationAttempts(SqliteConnection db, SqliteTransaction tx, string ns, string name,
        Guid operationId, CancellationToken token)
    {
        if (!HasCatalogTable(db, tx, "qengine_iceberg_create_staging")) return [];
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        // Find alternate representations of the requested ID as well. Only the
        // exact stored text below can identify a directory for inspection.
        sql.CommandText = """
            SELECT attempt_id,table_uuid,operation_id FROM qengine_iceberg_create_staging
            WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$name
              AND lower(replace(operation_id,'-',''))=$operation
            LIMIT $limit
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", ns);
        sql.Parameters.AddWithValue("$name", name);
        sql.Parameters.AddWithValue("$operation", operationId.ToString("N"));
        sql.Parameters.AddWithValue("$limit", MaxObservedWriteAttempts + 1);
        var result = new List<Guid>();
        using var rows = sql.ExecuteReader();
        while (rows.Read())
        {
            token.ThrowIfCancellationRequested();
            if (result.Count == MaxObservedWriteAttempts)
                throw new InvalidDataException("Too many attempts for one Iceberg staging inventory.");
            if (!CanonicalStagingId(rows.GetValue(2), out var operation) || operation != operationId ||
                !CanonicalStagingId(rows.GetValue(0), out var attempt) || !CanonicalStagingId(rows.GetValue(1), out _))
                throw new InvalidDataException("Invalid Iceberg creation staging registration.");
            result.Add(attempt);
        }
        return result;
    }
}
