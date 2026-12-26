using Microsoft.Data.Sqlite;

namespace RePark.Iceberg;

public sealed partial class IcebergLocalCatalog
{
    private readonly HashSet<string> grants = new(StringComparer.Ordinal);

    /// <summary>Open or initialize a writable SQLite catalog. Each writable namespace is an explicit grant.</summary>
    public static IcebergLocalCatalog OpenWritable(string root, IEnumerable<string> writeNamespaces, string name = "repark")
        => OpenForOperations(root, writeNamespaces, name, initialize: true);

    public static IcebergLocalCatalog OpenForRecovery(string root, IEnumerable<string> writeNamespaces, string name = "repark")
        => OpenForOperations(root, writeNamespaces, name, initialize: false);

    private static IcebergLocalCatalog OpenForOperations(string root, IEnumerable<string> writeNamespaces, string name, bool initialize)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(root);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(writeNamespaces);
        var allowed = writeNamespaces.ToArray();
        if (allowed.Length == 0) throw new ArgumentException("At least one namespace grant is required.");
        foreach (var ns in allowed)
            if (ns != "*") ValidateNamespace(ns);
        var warehouse = Path.Combine(Path.GetFullPath(root), "warehouse");
        IcebergLocalFileIO.RejectLinks(warehouse);
        if (initialize) Directory.CreateDirectory(warehouse);
        var catalog = new IcebergLocalCatalog(root, name);
        catalog.grants.UnionWith(allowed);
        if (!initialize) return catalog;
        using var db = catalog.Open(write: true, create: true);
        using var tx = db.BeginTransaction();
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            CREATE TABLE IF NOT EXISTS iceberg_tables (
                catalog_name VARCHAR(255) NOT NULL, table_namespace VARCHAR(255) NOT NULL,
                table_name VARCHAR(255) NOT NULL, metadata_location VARCHAR(1000),
                previous_metadata_location VARCHAR(1000), iceberg_type VARCHAR(5),
                PRIMARY KEY(catalog_name, table_namespace, table_name));
            CREATE TABLE IF NOT EXISTS iceberg_namespace_properties (
                catalog_name VARCHAR(255) NOT NULL, namespace VARCHAR(255) NOT NULL,
                property_key VARCHAR(255) NOT NULL, property_value VARCHAR(1000) NOT NULL,
                PRIMARY KEY(catalog_name, namespace, property_key));
            CREATE TABLE IF NOT EXISTS repark_iceberg_uncertain (
                catalog_name TEXT NOT NULL, operation_id TEXT NOT NULL,
                PRIMARY KEY(catalog_name, operation_id));
            CREATE TABLE IF NOT EXISTS repark_iceberg_merge_staging (
                catalog_name TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, operation_id TEXT NOT NULL, attempt_id TEXT NOT NULL,
                PRIMARY KEY(catalog_name, attempt_id));
            CREATE TABLE IF NOT EXISTS repark_iceberg_commits (
                catalog_name TEXT NOT NULL, operation_id TEXT NOT NULL, kind TEXT NOT NULL, unchanged INTEGER NOT NULL,
                input_files INTEGER NOT NULL, output_files INTEGER NOT NULL, context_sha256 TEXT,
                inserted INTEGER NOT NULL, updated INTEGER NOT NULL, deleted INTEGER NOT NULL, unchanged_rows INTEGER NOT NULL,
                namespace TEXT NOT NULL, table_name TEXT NOT NULL, fingerprint TEXT NOT NULL,
                table_uuid TEXT NOT NULL, snapshot_id INTEGER, row_count INTEGER NOT NULL,
                metadata_location TEXT NOT NULL, operation_family TEXT, PRIMARY KEY(catalog_name, operation_id));
            """;
        sql.ExecuteNonQuery();
        // Pre-release data-only receipts remain valid when the catalog gains schema operations.
        sql.CommandText = "SELECT name FROM pragma_table_info('repark_iceberg_commits')";
        var columns = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        using (var fields = sql.ExecuteReader())
            while (fields.Read()) columns.Add(fields.GetString(0));
        foreach (var (column, definition) in new[]
        {
            ("kind", "TEXT NOT NULL DEFAULT 'data'"), ("unchanged", "INTEGER NOT NULL DEFAULT 0"),
            ("input_files", "INTEGER NOT NULL DEFAULT 0"), ("output_files", "INTEGER NOT NULL DEFAULT 0"),
            ("context_sha256", "TEXT"),
            ("inserted", "INTEGER NOT NULL DEFAULT 0"), ("updated", "INTEGER NOT NULL DEFAULT 0"),
            ("deleted", "INTEGER NOT NULL DEFAULT 0"), ("unchanged_rows", "INTEGER NOT NULL DEFAULT 0"),
            ("operation_family", "TEXT")
        })
        {
            if (columns.Contains(column)) continue;
            sql.CommandText = $"ALTER TABLE repark_iceberg_commits ADD COLUMN {column} {definition}";
            sql.ExecuteNonQuery();
        }
        catalog.InstallMergePublicationFamilyGuard(db, tx);
        if (HasCatalogTable(db, tx, "repark_iceberg_merge_reservations"))
            catalog.EnsureMergeOperationFamilyGuard(db, tx);
        tx.Commit();
        return catalog;
    }

    private static void ValidateSegment(string segment)
    {
        if (string.IsNullOrWhiteSpace(segment) || segment.Length > 255 ||
            segment.Any(c => char.IsControl(c) || c is '.' or '/' or '\\' or '%' or ':' or '?' or '#'))
            throw new ArgumentException("Invalid Iceberg namespace or table path segment.");
    }

    private static void ValidateNamespace(string ns)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ns);
        foreach (var segment in ns.Split('.')) ValidateSegment(segment);
    }

    private bool HasGrant(string ns) => grants.Contains("*") || grants.Contains(ns);

    internal (string Namespace, string Name) WritableName(IReadOnlyList<string> identifier)
    {
        ArgumentNullException.ThrowIfNull(identifier);
        if (identifier.Count < 2) throw new ArgumentException("Expected a namespace and table name.");
        foreach (var segment in identifier) ValidateSegment(segment);
        string ns = string.Join('.', identifier.SkipLast(1));
        if (!HasGrant(ns)) throw new UnauthorizedAccessException("Iceberg namespace has no write grant.");
        return (ns, identifier[^1]);
    }

    public void CreateNamespace(string ns, bool ifNotExists = false)
    {
        ValidateNamespace(ns);
        if (!HasGrant(ns)) throw new UnauthorizedAccessException("Iceberg namespace has no write grant.");
        using var db = Open(write: true);
        using var tx = db.BeginTransaction();
        if (NamespaceExists(db, tx, ns))
        {
            if (ifNotExists) return;
            throw new IcebergConflictException("Iceberg namespace already exists.");
        }
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = """
            INSERT INTO iceberg_namespace_properties(catalog_name,namespace,property_key,property_value)
            VALUES($catalog,$ns,'exists','true')
            """;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", ns);
        int inserted = sql.ExecuteNonQuery();
        // Only the exact marker for this grant may change on this fresh connection.
        sql.CommandText = """
            SELECT total_changes() FROM iceberg_namespace_properties
            WHERE catalog_name=$catalog AND namespace=$ns AND property_key='exists' AND property_value='true'
            """;
        if (inserted != 1 || sql.ExecuteScalar() is not 1L)
            throw new IcebergConflictException("Iceberg namespace creation could not be verified.");
        tx.Commit();
    }

    public bool NamespaceExists(string ns)
    {
        ValidateNamespace(ns);
        if (!File.Exists(Path.Combine(Root, "catalog.db"))) return false;
        using var db = Open();
        using var tx = db.BeginTransaction(deferred: true);
        return NamespaceExists(db, tx, ns);
    }

    public void DropNamespace(string ns)
    {
        ValidateNamespace(ns);
        if (!HasGrant(ns)) throw new UnauthorizedAccessException("Iceberg namespace has no write grant.");
        if (!File.Exists(Path.Combine(Root, "catalog.db")))
            throw new KeyNotFoundException($"No such Iceberg namespace '{ns}'.");
        using var db = Open(write: true);
        using var tx = db.BeginTransaction();
        if (!NamespaceExists(db, tx, ns))
            throw new KeyNotFoundException($"No such Iceberg namespace '{ns}'.");
        string childPrefix = EscapeLike(ns) + ".%";
        using (var check = db.CreateCommand())
        {
            check.Transaction = tx;
            check.CommandText = """
                SELECT 1 FROM iceberg_tables
                WHERE catalog_name=$catalog AND (table_namespace=$ns OR table_namespace LIKE $childPrefix ESCAPE '\')
                UNION ALL
                SELECT 1 FROM iceberg_namespace_properties
                WHERE catalog_name=$catalog AND namespace LIKE $childPrefix ESCAPE '\'
                LIMIT 1
                """;
            check.Parameters.AddWithValue("$catalog", Name);
            check.Parameters.AddWithValue("$ns", ns);
            check.Parameters.AddWithValue("$childPrefix", childPrefix);
            if (check.ExecuteScalar() is not null)
                throw new IcebergConflictException($"Cannot drop non-empty Iceberg namespace '{ns}'.");
        }
        using (var del = db.CreateCommand())
        {
            del.Transaction = tx;
            del.CommandText = "DELETE FROM iceberg_namespace_properties WHERE catalog_name=$catalog AND namespace=$ns";
            del.Parameters.AddWithValue("$catalog", Name);
            del.Parameters.AddWithValue("$ns", ns);
            del.ExecuteNonQuery();
        }
        tx.Commit();
    }

    private static string EscapeLike(string value) =>
        value.Replace(@"\", @"\\", StringComparison.Ordinal)
             .Replace("%", @"\%", StringComparison.Ordinal)
             .Replace("_", @"\_", StringComparison.Ordinal);

    public void DropTable(IReadOnlyList<string> identifier, bool purge = false)
    {
        var (ns, name) = WritableName(identifier);
        if (!File.Exists(Path.Combine(Root, "catalog.db")))
            throw new KeyNotFoundException($"No such Iceberg table '{ns}.{name}'.");
        string? purgeDirectory = null;
        using (var db = Open(write: true))
        {
            using var tx = db.BeginTransaction();
            string metadataLocation = Locate(identifier, db, tx);
            if (purge)
            {
                if (HasCatalogTable(db, tx, "repark_iceberg_readers"))
                {
                    using var pinCheck = db.CreateCommand();
                    pinCheck.Transaction = tx;
                    pinCheck.CommandText = """
                        SELECT 1 FROM repark_iceberg_readers
                        WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$name AND released=0
                        LIMIT 1
                        """;
                    pinCheck.Parameters.AddWithValue("$catalog", Name);
                    pinCheck.Parameters.AddWithValue("$ns", ns);
                    pinCheck.Parameters.AddWithValue("$name", name);
                    if (pinCheck.ExecuteScalar() is not null)
                        throw new IcebergConflictException($"Cannot purge Iceberg table '{ns}.{name}' while active reader pins exist.");
                }
                purgeDirectory = ValidatePurgeDirectory(db, tx, ns, name, metadataLocation);
            }
            using var del = db.CreateCommand();
            del.Transaction = tx;
            del.CommandText = """
                DELETE FROM iceberg_tables
                WHERE catalog_name=$catalog AND table_namespace=$ns AND table_name=$name
                """;
            del.Parameters.AddWithValue("$catalog", Name);
            del.Parameters.AddWithValue("$ns", ns);
            del.Parameters.AddWithValue("$name", name);
            if (del.ExecuteNonQuery() != 1)
                throw new KeyNotFoundException($"No such Iceberg table '{ns}.{name}'.");
            tx.Commit();
        }
        if (purgeDirectory is not null && Directory.Exists(purgeDirectory))
            Directory.Delete(purgeDirectory, recursive: true);
    }

    public void RenameTable(IReadOnlyList<string> source, IReadOnlyList<string> destination)
    {
        var (srcNs, srcName) = WritableName(source);
        var (destNs, destName) = WritableName(destination);
        if (srcNs == destNs && srcName == destName)
            throw new IcebergConflictException($"Source and destination Iceberg table names are identical ('{srcNs}.{srcName}').");
        if (!File.Exists(Path.Combine(Root, "catalog.db")))
            throw new KeyNotFoundException($"No such Iceberg table '{srcNs}.{srcName}'.");
        using var db = Open(write: true);
        using var tx = db.BeginTransaction();
        _ = Locate(source, db, tx);
        if (!NamespaceExists(db, tx, destNs))
            throw new KeyNotFoundException($"No such Iceberg namespace '{destNs}'.");
        using (var exists = db.CreateCommand())
        {
            exists.Transaction = tx;
            exists.CommandText = """
                SELECT 1 FROM iceberg_tables
                WHERE catalog_name=$catalog AND table_namespace=$ns AND table_name=$name
                LIMIT 1
                """;
            exists.Parameters.AddWithValue("$catalog", Name);
            exists.Parameters.AddWithValue("$ns", destNs);
            exists.Parameters.AddWithValue("$name", destName);
            if (exists.ExecuteScalar() is not null)
                throw new IcebergConflictException($"Iceberg table '{destNs}.{destName}' already exists.");
        }
        using (var upd = db.CreateCommand())
        {
            upd.Transaction = tx;
            upd.CommandText = """
                UPDATE iceberg_tables
                SET table_namespace=$destNs, table_name=$destName
                WHERE catalog_name=$catalog AND table_namespace=$srcNs AND table_name=$srcName
                """;
            upd.Parameters.AddWithValue("$catalog", Name);
            upd.Parameters.AddWithValue("$srcNs", srcNs);
            upd.Parameters.AddWithValue("$srcName", srcName);
            upd.Parameters.AddWithValue("$destNs", destNs);
            upd.Parameters.AddWithValue("$destName", destName);
            if (upd.ExecuteNonQuery() != 1)
                throw new KeyNotFoundException($"No such Iceberg table '{srcNs}.{srcName}'.");
        }
        if (HasCatalogTable(db, tx, "repark_iceberg_readers"))
        {
            using var updReaders = db.CreateCommand();
            updReaders.Transaction = tx;
            updReaders.CommandText = """
                UPDATE repark_iceberg_readers
                SET namespace=$destNs, table_name=$destName
                WHERE catalog_name=$catalog AND namespace=$srcNs AND table_name=$srcName AND released=0
                """;
            updReaders.Parameters.AddWithValue("$catalog", Name);
            updReaders.Parameters.AddWithValue("$srcNs", srcNs);
            updReaders.Parameters.AddWithValue("$srcName", srcName);
            updReaders.Parameters.AddWithValue("$destNs", destNs);
            updReaders.Parameters.AddWithValue("$destName", destName);
            updReaders.ExecuteNonQuery();
        }
        tx.Commit();
    }

    private string? ValidatePurgeDirectory(SqliteConnection db, SqliteTransaction tx, string ns, string name, string metadataLocation)
    {
        string metaPath = Files.Resolve(metadataLocation);
        string? metaDir = Path.GetDirectoryName(metaPath);
        if (metaDir is null || !string.Equals(Path.GetFileName(metaDir), "metadata", StringComparison.Ordinal))
            throw new UnauthorizedAccessException("Refusing to purge table whose metadata is not inside a dedicated metadata/ directory.");
        string? tableDir = Path.GetDirectoryName(metaDir);
        if (tableDir is null)
            throw new UnauthorizedAccessException("Refusing to purge table without a dedicated table directory.");
        string resolved = Path.TrimEndingDirectorySeparator(Files.Resolve(tableDir));
        string nsRoot = Path.TrimEndingDirectorySeparator(Files.Resolve(Path.Combine(Files.Warehouse, ns)));
        string relative = Path.GetRelativePath(nsRoot, resolved);
        if (string.IsNullOrEmpty(relative) || relative == "." || Path.IsPathRooted(relative) ||
            relative == ".." || relative.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal))
            throw new UnauthorizedAccessException($"Refusing to purge table directory outside namespace '{ns}'.");
        if (File.Exists(metaPath))
        {
            var meta = IcebergTableMetadata.Parse(File.ReadAllBytes(metaPath));
            string declaredRoot = Path.TrimEndingDirectorySeparator(Files.Resolve(meta.Location));
            if (!string.Equals(declaredRoot, resolved, StringComparison.Ordinal))
                throw new UnauthorizedAccessException("Refusing to purge directory that does not match table metadata location.");
        }
        using var sib = db.CreateCommand();
        sib.Transaction = tx;
        sib.CommandText = """
            SELECT metadata_location FROM iceberg_tables
            WHERE NOT (catalog_name=$catalog AND table_namespace=$ns AND table_name=$name)
              AND metadata_location IS NOT NULL
            """;
        sib.Parameters.AddWithValue("$catalog", Name);
        sib.Parameters.AddWithValue("$ns", ns);
        sib.Parameters.AddWithValue("$name", name);
        using var reader = sib.ExecuteReader();
        string resolvedPrefix = resolved + Path.DirectorySeparatorChar;
        while (reader.Read())
        {
            if (reader.GetValue(0) is string otherLoc && !string.IsNullOrEmpty(otherLoc))
            {
                try
                {
                    string otherPath = Files.Resolve(otherLoc);
                    if (otherPath.Equals(resolved, StringComparison.Ordinal) ||
                        otherPath.StartsWith(resolvedPrefix, StringComparison.Ordinal))
                        throw new IcebergConflictException("Cannot purge directory referenced by another catalog table.");
                }
                catch (UnauthorizedAccessException)
                {
                    // Sibling table outside this warehouse cannot live under resolved.
                }
            }
        }
        return resolved;
    }

    private bool NamespaceExists(SqliteConnection db, SqliteTransaction tx, string ns)
    {
        bool hasNsTable = HasCatalogTable(db, tx, "iceberg_namespace_properties");
        bool hasTablesTable = HasCatalogTable(db, tx, "iceberg_tables");
        if (!hasNsTable && !hasTablesTable)
            return false;
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.CommandText = (hasNsTable, hasTablesTable) switch
        {
            (true, true) => """
                SELECT 1 FROM iceberg_namespace_properties WHERE catalog_name=$catalog AND namespace=$ns
                UNION ALL SELECT 1 FROM iceberg_tables WHERE catalog_name=$catalog AND table_namespace=$ns LIMIT 1
                """,
            (true, false) => "SELECT 1 FROM iceberg_namespace_properties WHERE catalog_name=$catalog AND namespace=$ns LIMIT 1",
            _ => "SELECT 1 FROM iceberg_tables WHERE catalog_name=$catalog AND table_namespace=$ns LIMIT 1"
        };
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", ns);
        if (sql.ExecuteScalar() is null) return false;
        if (!hasNsTable) return true;
        sql.CommandText = """
            SELECT property_value FROM iceberg_namespace_properties
            WHERE catalog_name=$catalog AND namespace=$ns AND lower(property_key)='location'
            """;
        using var locations = sql.ExecuteReader();
        while (locations.Read())
        {
            var configured = Files.Resolve(locations.GetString(0));
            if (Path.TrimEndingDirectorySeparator(configured) != Files.Resolve(Path.Combine(Files.Warehouse, ns)))
                throw new UnauthorizedAccessException("Custom Iceberg namespace locations are unsupported.");
        }
        return true;
    }

    public IcebergWriteReceipt? Reconcile(IReadOnlyList<string> identifier, Guid operationId)
    {
        var (ns, name) = WritableName(identifier);
        using var db = Open();
        return Receipt(db, null, ns, name, operationId, null, kind: null);
    }

    private IcebergWriteReceipt? Receipt(SqliteConnection db, SqliteTransaction? tx, string ns, string name,
        Guid operationId, string? fingerprint, string? kind = "data", bool compatible = false,
        string? operationFamily = null)
    {
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        string fields = "kind,unchanged,input_files,output_files,context_sha256,inserted,updated,deleted,unchanged_rows," +
            (operationFamily is null ? "NULL" : "operation_family");
        if (compatible || operationFamily is not null)
        {
            sql.CommandText = "SELECT name FROM pragma_table_info('repark_iceberg_commits')";
            var columns = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            using (var rows = sql.ExecuteReader()) while (rows.Read()) columns.Add(rows.GetString(0));
            fields = string.Join(',', fields.Split(',').Select(field => columns.Contains(field) ? field :
                field == "kind" ? "'data'" : field is "context_sha256" or "operation_family" ? "NULL" : "0"));
        }
        sql.CommandText = "SELECT namespace,table_name,fingerprint,table_uuid,snapshot_id,row_count," + fields +
            " FROM repark_iceberg_commits WHERE catalog_name=$catalog AND operation_id=$operation";
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$operation", operationId.ToString("D"));
        using var row = sql.ExecuteReader();
        if (!row.Read()) return null;
        if ((kind is not null && row.GetString(6) != kind) || row.GetString(0) != ns || row.GetString(1) != name ||
            (fingerprint is not null && row.GetString(2) != fingerprint))
            throw new IcebergConflictException("Iceberg operation ID was used with a different intent.");
        if (operationFamily is not null)
        {
            if (row.IsDBNull(15))
                throw new IcebergCommitUnknownException(operationId,
                    new InvalidDataException("The legacy Iceberg data receipt has no operation-family proof."));
            if (row.GetString(15) != operationFamily)
                throw new IcebergConflictException("Iceberg operation ID belongs to a different operation family.");
        }
        // INTEGER affinity still accepts TEXT, REAL and BLOB. Typed SQLite getters can
        // coerce those to plausible counts, flags or snapshot IDs during recovery.
        long Number(int ordinal, long maximum = long.MaxValue)
        {
            if (row.GetValue(ordinal) is long value && value >= 0 && value <= maximum) return value;
            throw new IcebergCommitUnknownException(operationId,
                new InvalidDataException($"Invalid Iceberg receipt field {row.GetName(ordinal)}."));
        }

        return new(row.GetString(3), row.IsDBNull(4) ? null : Number(4), operationId, Number(5), true,
            Number(7, 1) == 1, (int)Number(8, int.MaxValue), (int)Number(9, int.MaxValue),
            row.GetString(6), row.IsDBNull(10) ? null : row.GetString(10),
            Number(11), Number(12), Number(13), Number(14));
    }

    internal IcebergWriteReceipt Publish(IcebergPublishRequest change, CancellationToken token, Action? committing = null,
        WriteAttempt? writeAttempt = null, Guid? mergeAttemptId = null)
    {
        if (!HasGrant(change.Namespace)) throw new UnauthorizedAccessException("Missing namespace grant.");
        token.ThrowIfCancellationRequested();
        using var db = Open(write: true);
        using var tx = db.BeginTransaction();
        var family = change.OperationFamily ?? change.Kind;
        if (Receipt(db, tx, change.Namespace, change.Name, change.OperationId, change.Fingerprint, change.Kind,
            operationFamily: family == SqlMergeOperationFamily ? family : null) is { } replay)
            return replay;
        ThrowIfMergeFamilyReserved(db, tx, change.OperationId, family);
        ThrowIfMergeFenced(db, tx, change.Namespace, change.Name, change.TableUuid, change.OperationId);
        long expectedChanges = change.ContextSha256 is null ? 0 : ClearRejectedEpochAttempts(db, tx, change);
        if (IsUncertain(db, tx, change.OperationId))
            throw new IcebergCommitUnknownException(change.OperationId, new InvalidOperationException("Earlier submission has no proof."));
        if (!NamespaceExists(db, tx, change.Namespace)) throw new KeyNotFoundException("No such Iceberg namespace.");
        if (change.ExpiredSnapshotIds is { Count: > 0 } expiredSnapshots && HasCatalogTable(db, tx, "repark_iceberg_readers"))
        {
            var expiredSet = expiredSnapshots as HashSet<long> ?? new HashSet<long>(expiredSnapshots);
            string canonicalUuid = Guid.Parse(change.TableUuid).ToString("D");
            using var pinCheck = db.CreateCommand();
            pinCheck.Transaction = tx;
            pinCheck.CommandText = """
                SELECT snapshot_id, table_uuid FROM repark_iceberg_readers
                WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$table AND released=0
                """;
            pinCheck.Parameters.AddWithValue("$catalog", Name);
            pinCheck.Parameters.AddWithValue("$ns", change.Namespace);
            pinCheck.Parameters.AddWithValue("$table", change.Name);
            using var pinRows = pinCheck.ExecuteReader();
            while (pinRows.Read())
            {
                if (pinRows.GetValue(1) is not string owner || (owner != canonicalUuid && !CanonicalRegistrationId(owner, out _)))
                    throw new InvalidDataException("Invalid Iceberg reader registration.");
                if (owner != canonicalUuid) continue;
                if (pinRows.GetValue(0) is not long pinnedSnapshot || pinnedSnapshot <= 0)
                    throw new InvalidDataException("Invalid Iceberg reader registration.");
                if (expiredSet.Contains(pinnedSnapshot))
                    throw new IcebergConflictException($"Cannot expire snapshot {pinnedSnapshot} while an active reader pin exists.");
            }
        }
        using var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", change.Namespace);
        sql.Parameters.AddWithValue("$table", change.Name);
        sql.Parameters.AddWithValue("$location", change.Location);
        object previous = (object?)change.BaseLocation ?? DBNull.Value;
        if (change.Unchanged)
        {
            if (change.BaseLocation != change.Location)
                throw new ArgumentException("An unchanged commit cannot advance the metadata pointer.");
            sql.CommandText = """
                SELECT previous_metadata_location FROM iceberg_tables WHERE catalog_name=$catalog AND table_namespace=$ns
                AND table_name=$table AND metadata_location=$location
                """;
            // SQL NULL is a valid previous pointer. No matching head returns a null reference.
            previous = sql.ExecuteScalar() ?? throw new IcebergConflictException("Iceberg catalog head changed before publication.");
        }
        else if (change.BaseLocation is null)
        {
            sql.CommandText = """
                INSERT INTO iceberg_tables(catalog_name,table_namespace,table_name,metadata_location)
                VALUES($catalog,$ns,$table,$location)
                ON CONFLICT(catalog_name,table_namespace,table_name) DO NOTHING
                """;
        }
        else
        {
            sql.CommandText = """
                UPDATE iceberg_tables SET previous_metadata_location=metadata_location,metadata_location=$location
                WHERE catalog_name=$catalog AND table_namespace=$ns AND table_name=$table AND metadata_location=$base
                """;
            sql.Parameters.AddWithValue("$base", change.BaseLocation);
        }
        if (!change.Unchanged && sql.ExecuteNonQuery() != 1)
            throw new IcebergConflictException("Iceberg catalog head changed before publication.");
        sql.CommandText = """
            INSERT INTO repark_iceberg_commits
            (catalog_name,operation_id,namespace,table_name,fingerprint,table_uuid,snapshot_id,row_count,metadata_location,kind,unchanged,input_files,output_files,context_sha256,
                inserted,updated,deleted,unchanged_rows,operation_family)
            VALUES($catalog,$operation,$ns,$table,$fingerprint,$uuid,$snapshot,$rows,$location,$kind,$unchanged,$inputs,$outputs,$context,
                $inserted,$updated,$deleted,$unchangedRows,$family)
            """;
        sql.Parameters.AddWithValue("$operation", change.OperationId.ToString("D"));
        sql.Parameters.AddWithValue("$fingerprint", change.Fingerprint);
        sql.Parameters.AddWithValue("$kind", change.Kind);
        sql.Parameters.AddWithValue("$family", family);
        sql.Parameters.AddWithValue("$unchanged", change.Unchanged);
        sql.Parameters.AddWithValue("$context", (object?)change.ContextSha256 ?? DBNull.Value);
        sql.Parameters.AddWithValue("$inserted", change.Inserted);
        sql.Parameters.AddWithValue("$updated", change.Updated);
        sql.Parameters.AddWithValue("$deleted", change.Deleted);
        sql.Parameters.AddWithValue("$unchangedRows", change.UnchangedRows);
        sql.Parameters.AddWithValue("$inputs", change.InputFiles);
        sql.Parameters.AddWithValue("$outputs", change.OutputFiles);
        sql.Parameters.AddWithValue("$uuid", change.TableUuid);
        sql.Parameters.AddWithValue("$snapshot", (object?)change.SnapshotId ?? DBNull.Value);
        sql.Parameters.AddWithValue("$rows", change.Rows);
        if (sql.ExecuteNonQuery() != 1)
            throw new IcebergConflictException("Iceberg commit receipt was not recorded.");
        token.ThrowIfCancellationRequested();
        // Losing a staged attempt before publication invalidates the whole change. A rollback
        // restores the marker, including when COMMIT fails with an unknown outcome.
        if (writeAttempt is not null && (!writeAttempt.Matches(change) || !RetireWriteAttempt(db, tx, writeAttempt)))
            throw new IcebergConflictException("Missing Iceberg write staging registration.");
        // One receipt, optionally one pointer and one exact staging retirement.
        expectedChanges += 1 + (change.Unchanged ? 0 : 1) + (writeAttempt is null ? 0 : 1);
        VerifyPublication(sql, previous, family == SqlMergeOperationFamily ? change.TableUuid : null,
            mergeAttemptId, expectedChanges);
        token.ThrowIfCancellationRequested();
        // Publication and proof share one SQLite transaction. A failed COMMIT response is ambiguous.
        committing?.Invoke();
        try { tx.Commit(); }
        catch (Exception error) { throw new IcebergCommitUnknownException(change.OperationId, error); }
        return new(change.TableUuid, change.SnapshotId, change.OperationId, change.Rows, false, change.Unchanged,
            change.InputFiles, change.OutputFiles, change.Kind, change.ContextSha256,
            change.Inserted, change.Updated, change.Deleted, change.UnchangedRows);
    }

    private static void VerifyPublication(SqliteCommand sql, object previous, string? mergeTableUuid,
        Guid? mergeAttemptId, long expectedChanges)
    {
        // SQLite counts the direct mutation before AFTER triggers run. Check the final
        // head and exact replay proof together, after the last staging mutation.
        // On this fresh, unpooled connection total_changes also catches writes
        // elsewhere, such as the loss of another reader pin or an older receipt.
        var filter = TableFilter(sql);
        if (mergeTableUuid is not null)
        {
            // MERGE keeps its lease and registration until after publication. A reservation
            // or a sibling attempt with the same operation ID cannot stand in for this one.
            if (mergeAttemptId is not { } attempt || attempt == Guid.Empty)
                throw new IcebergConflictException("Missing SQL MERGE attempt identity.");
            sql.Parameters.AddWithValue("$attempt", attempt.ToString("D"));
            sql.Parameters.AddWithValue("$registeredUuid", Guid.Parse(mergeTableUuid).ToString("D"));
            filter += """
                 AND EXISTS (SELECT 1 FROM repark_iceberg_merge_staging
                     WHERE catalog_name=$catalog AND namespace=$ns AND table_name=$table
                       AND table_uuid=$registeredUuid AND operation_id=$operation AND attempt_id=$attempt)
                """;
        }
        sql.Parameters.AddWithValue("$previous", previous);
        sql.CommandText = """
            SELECT total_changes() FROM iceberg_tables t JOIN repark_iceberg_commits c ON c.catalog_name=t.catalog_name
            WHERE t.catalog_name=$catalog AND t.table_namespace=$ns AND t.table_name=$table
              AND t.metadata_location=$location AND t.previous_metadata_location IS $previous
              AND c.operation_id=$operation AND c.namespace=$ns AND c.table_name=$table
              AND c.metadata_location=$location AND c.fingerprint=$fingerprint AND c.table_uuid=$uuid
              AND c.snapshot_id IS $snapshot AND c.row_count=$rows AND c.kind=$kind AND c.unchanged=$unchanged
              AND c.input_files=$inputs AND c.output_files=$outputs AND c.context_sha256 IS $context
              AND c.inserted=$inserted AND c.updated=$updated AND c.deleted=$deleted
              AND c.unchanged_rows=$unchangedRows AND c.operation_family=$family
            """ + filter;
        if (sql.ExecuteScalar() is not long changes)
            throw new IcebergConflictException(mergeTableUuid is null
                ? "Iceberg catalog head or receipt changed during publication."
                : "Iceberg catalog head, receipt or staging registration changed during publication.");
        if (changes != expectedChanges)
            throw new IcebergConflictException("Unexpected catalog writes during Iceberg publication.");
    }
}
