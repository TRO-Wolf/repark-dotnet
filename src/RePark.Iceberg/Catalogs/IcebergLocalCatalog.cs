using Microsoft.Data.Sqlite;

namespace RePark.Iceberg;

/// <summary>Reads the SQLite catalog layout used by RePark. No database or warehouse is created on lookup.</summary>
public sealed partial class IcebergLocalCatalog
{
    public string Name { get; }
    public string Root { get; }
    public IcebergLocalFileIO Files { get; }

    public IcebergLocalCatalog(string root, string name = "repark", string? logicalPrefix = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(root);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Root = Path.GetFullPath(root);
        Name = name;
        Files = new(Path.Combine(Root, "warehouse"), logicalPrefix);
    }

    /// <summary>
    /// Checks whether the catalog warehouse directory and catalog.db exist on disk.
    /// Does not open SQLite or inspect schema guards; call catalog read/open APIs to validate schema compatibility.
    /// </summary>
    public static bool IsInitialized(string root)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(root);
        string fullRoot = Path.GetFullPath(root);
        string warehouse = Path.Combine(fullRoot, "warehouse");
        string dbPath = Path.Combine(fullRoot, "catalog.db");
        IcebergLocalFileIO.RejectLinks(warehouse);
        IcebergLocalFileIO.RejectLinks(dbPath);
        return Directory.Exists(warehouse) && File.Exists(dbPath);
    }

    // GetString can decode BLOBs as text even though SQLite treats them as
    // different keys. Registered ownership requires the stored text itself.
    private static bool CanonicalRegistrationId(object stored, out Guid value)
    {
        value = default;
        return stored is string id && Guid.TryParseExact(id, "D", out value) && id == value.ToString("D");
    }

    private SqliteConnection Open(bool write = false, bool create = false)
    {
        var path = Path.Combine(Root, "catalog.db");
        foreach (var suffix in new[] { "", "-wal", "-shm", "-journal" })
            IcebergLocalFileIO.RejectLinks(path + suffix);
        var connection = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = path, Mode = write ? create ? SqliteOpenMode.ReadWriteCreate : SqliteOpenMode.ReadWrite : SqliteOpenMode.ReadOnly,
            Pooling = false, DefaultTimeout = 5
        }.ToString());
        try
        {
            connection.Open();
            using var policy = connection.CreateCommand();
            policy.CommandText = write
                ? "PRAGMA trusted_schema=OFF; PRAGMA synchronous=FULL;"
                : "PRAGMA trusted_schema=OFF; PRAGMA query_only=ON;";
            policy.ExecuteNonQuery();
            using var legacyCheck = connection.CreateCommand();
            legacyCheck.CommandText =
                "SELECT 1 FROM sqlite_master WHERE type IN ('table','trigger','index','view') AND name GLOB 'qengine_iceberg_*' LIMIT 1;";
            if (legacyCheck.ExecuteScalar() is not null)
                throw new InvalidDataException(
                    "Legacy QEngine SQLite Iceberg catalog objects (qengine_iceberg_*) detected; mixed-version access is disabled. Migrate offline with scripts/iceberg/migrate_legacy_catalog.py or recreate the catalog under RePark.");
            return connection;
        }
        catch
        {
            connection.Dispose();
            throw;
        }
    }

    // JDBC V1 adds iceberg_type. Null is a V0-compatible table, VIEW is never a table.
    private static string TableFilter(SqliteCommand command)
    {
        command.CommandText = "SELECT 1 FROM pragma_table_info('iceberg_tables') WHERE name = 'iceberg_type'";
        return command.ExecuteScalar() is null ? "" : " AND (iceberg_type IS NULL OR iceberg_type='TABLE')";
    }

    /// <summary>List namespaces registered in this SQLite catalog without loading table metadata.</summary>
    public IReadOnlyList<string[]> ListNamespaces(IReadOnlyList<string>? parent = null)
    {
        string? parentPrefix = null;
        if (parent is { Count: > 0 })
        {
            foreach (string segment in parent) ValidateNamespace(segment);
            parentPrefix = string.Join('.', parent);
        }
        if (!File.Exists(Path.Combine(Root, "catalog.db"))) return [];
        using var connection = Open();
        using var check = connection.CreateCommand();
        check.CommandText = "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('iceberg_namespace_properties', 'iceberg_tables')";
        var existingTables = new HashSet<string>(StringComparer.Ordinal);
        using (var tableRows = check.ExecuteReader())
        {
            while (tableRows.Read()) existingTables.Add(tableRows.GetString(0));
        }
        var found = new SortedSet<string>(StringComparer.Ordinal);
        void Collect(string sql)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.Parameters.AddWithValue("$catalog", Name);
            using var rows = cmd.ExecuteReader();
            while (rows.Read())
            {
                string ns = rows.GetString(0);
                if (string.IsNullOrWhiteSpace(ns)) continue;
                if (found.Count >= IcebergTableMetadata.MaxCollectionItems)
                    throw new InvalidDataException("Iceberg catalog listing exceeds the namespace limit.");
                found.Add(ns);
            }
        }
        if (existingTables.Contains("iceberg_namespace_properties"))
            Collect("SELECT DISTINCT namespace FROM iceberg_namespace_properties WHERE catalog_name=$catalog");
        if (existingTables.Contains("iceberg_tables"))
            Collect("SELECT DISTINCT table_namespace FROM iceberg_tables WHERE catalog_name=$catalog");
        var result = new List<string[]>();
        foreach (string ns in found)
        {
            if (parentPrefix is not null && !ns.StartsWith(parentPrefix + ".", StringComparison.Ordinal))
                continue;
            result.Add(ns.Split('.'));
        }
        return result;
    }

    /// <summary>List catalog entries without loading table metadata or data files.</summary>
    public IReadOnlyList<string> ListTables(string ns)
    {
        ValidateNamespace(ns);
        if (!File.Exists(Path.Combine(Root, "catalog.db"))) return [];
        using var connection = Open();
        using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT table_name FROM iceberg_tables
            WHERE catalog_name=$catalog AND table_namespace=$namespace
            """ + TableFilter(command) + " ORDER BY table_name";
        command.Parameters.AddWithValue("$catalog", Name);
        command.Parameters.AddWithValue("$namespace", ns);
        using var rows = command.ExecuteReader();
        var names = new List<string>();
        while (rows.Read())
        {
            if (names.Count >= IcebergTableMetadata.MaxCollectionItems)
                throw new InvalidDataException("Iceberg catalog listing exceeds the table limit.");
            names.Add(rows.GetString(0));
        }
        return names;
    }

    public bool TableExists(IReadOnlyList<string> identifier)
    {
        ArgumentNullException.ThrowIfNull(identifier);
        if (identifier.Count < 2 || identifier.Any(p => string.IsNullOrWhiteSpace(p) || p.Contains('.') || p.Contains('\0')))
            throw new ArgumentException("Expected namespace and table name as separate segments.", nameof(identifier));
        if (!File.Exists(Path.Combine(Root, "catalog.db"))) return false;
        try { Locate(identifier); return true; }
        catch (KeyNotFoundException) { return false; }
    }

    private string Locate(IReadOnlyList<string> identifier, SqliteConnection? connection = null, SqliteTransaction? tx = null)
    {
        ArgumentNullException.ThrowIfNull(identifier);
        if (identifier.Count < 2 || identifier.Any(p => string.IsNullOrWhiteSpace(p) || p.Contains('.') || p.Contains('\0')))
            throw new ArgumentException("Expected namespace and table name as separate segments.", nameof(identifier));
        using var owned = connection is null ? Open() : null;
        using var command = (connection ?? owned!).CreateCommand();
        command.Transaction = tx;
        command.CommandText = """
            SELECT metadata_location FROM iceberg_tables
            WHERE catalog_name = $catalog AND table_namespace = $namespace AND table_name = $name
            """ + TableFilter(command) + " LIMIT 2";
        command.Parameters.AddWithValue("$catalog", Name);
        command.Parameters.AddWithValue("$namespace", string.Join('.', identifier.SkipLast(1)));
        command.Parameters.AddWithValue("$name", identifier[^1]);
        using var result = command.ExecuteReader();
        if (!result.Read()) throw new KeyNotFoundException($"No such Iceberg table '{string.Join('.', identifier)}'.");
        if (result.IsDBNull(0)) throw new InvalidDataException("Missing Iceberg metadata location.");
        string location = result.GetString(0);
        if (result.Read()) throw new InvalidDataException("Duplicate catalog record.");
        return location;
    }

    /// <summary>Report gaps in retained history without making incomplete metadata available to scans or writes.</summary>
    public async ValueTask<IcebergInspection> InspectAsync(IReadOnlyList<string> identifier, CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();
        var bytes = await IcebergTable.ReadMetadataAsync(Files, Locate(identifier), token).ConfigureAwait(false);
        var metadata = IcebergTableMetadata.Parse(bytes, inspectionOnly: true);
        Files.Resolve(metadata.Location);
        return new IcebergInspection(metadata);
    }

    public async ValueTask<IcebergTable> LoadTableAsync(IReadOnlyList<string> identifier,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return await IcebergTable.LoadAsync(Files, Locate(identifier), cancellationToken: cancellationToken)
            .ConfigureAwait(false);
    }
}
