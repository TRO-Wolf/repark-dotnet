using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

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
    private const int MaxObservedWriteAttempts = 10_000;
    private const int MaxObservedWriteFiles = 10_000;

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
        int other = 0, missing = 0, empty = 0, populated = 0, files = 0;
        long bytes = 0;
        foreach (var (attempt, kind, digest) in attempts)
        {
            cancellationToken.ThrowIfCancellationRequested();
            // A revision can carry a different storage layout. Never project an old
            // registration onto the current table's directories.
            if (digest != table.MetadataSha256) { other++; continue; }
            bool metadata = kind is "schema" or "partition";
            string path = Files.Resolve(metadata
                ? Path.Combine(root, "metadata", $"{attempt:N}.metadata.json")
                : Path.Combine(root, "data", kind == "compaction" ? $"compact-{attempt:N}" : $"{attempt:N}"));
            FileAttributes attributes;
            try { attributes = File.GetAttributes(path); }
            catch (FileNotFoundException) { missing++; continue; }
            catch (DirectoryNotFoundException) { missing++; continue; }
            if (metadata)
            {
                Observe(path);
                populated++;
                continue;
            }
            if ((attributes & (FileAttributes.Directory | FileAttributes.ReparsePoint)) != FileAttributes.Directory)
                throw new InvalidDataException("Invalid Iceberg staging directory.");
            int prior = files;
            foreach (string item in Directory.EnumerateFileSystemEntries(path))
                Observe(item);
            if (prior == files) empty++;
            else populated++;
        }
        cancellationToken.ThrowIfCancellationRequested();
        if (Locate(parts, db) != location || CatalogVersion(db) != before)
            throw new InvalidDataException("Iceberg catalog changed during write staging inventory. Repeat the inspection.");
        return new(expectedTableUuid, operationId, table.MetadataSha256, attempts.Count, other, missing,
            empty, populated, files, bytes);

        void Observe(string file)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (++files > MaxObservedWriteFiles)
                throw new InvalidDataException("Too many files for one Iceberg staging inventory.");
            var info = new FileInfo(Files.Resolve(file));
            if ((info.Attributes & (FileAttributes.Directory | FileAttributes.ReparsePoint)) != 0)
                throw new InvalidDataException("Unexpected Iceberg staging entry.");
            bytes = checked(bytes + info.Length);
        }
    }

    private List<(Guid Attempt, string Kind, string Digest)> ReadWriteAttempts(SqliteConnection db,
        string[] parts, Guid tableUuid, Guid operationId, CancellationToken token)
    {
        using var tx = db.BeginTransaction(deferred: true);
        if (!HasCatalogTable(db, tx, "qengine_iceberg_write_staging")) return [];
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            SELECT attempt_id,kind,base_sha256 FROM qengine_iceberg_write_staging
            WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$name
              AND table_uuid=$uuid AND operation_id=$operation LIMIT $limit
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", string.Join('.', parts[..^1]));
        sql.Parameters.AddWithValue("$name", parts[^1]);
        sql.Parameters.AddWithValue("$uuid", tableUuid.ToString("D"));
        sql.Parameters.AddWithValue("$operation", operationId.ToString("D"));
        sql.Parameters.AddWithValue("$limit", MaxObservedWriteAttempts + 1);
        var result = new List<(Guid, string, string)>();
        using var rows = sql.ExecuteReader();
        while (rows.Read())
        {
            token.ThrowIfCancellationRequested();
            if (result.Count == MaxObservedWriteAttempts)
                throw new InvalidDataException("Too many attempts for one Iceberg staging inventory.");
            string id = rows.GetString(0), kind = rows.GetString(1), digest = rows.GetString(2);
            if (!Guid.TryParseExact(id, "D", out var attempt) || attempt == Guid.Empty || id != attempt.ToString("D") ||
                kind is not ("data" or "epoch" or "merge" or "compaction" or "schema" or "partition") ||
                digest.Length != 64 || !digest.All(char.IsAsciiHexDigit))
                throw new InvalidDataException("Invalid Iceberg write staging registration.");
            result.Add((attempt, kind, digest));
        }
        return result;
    }
}
