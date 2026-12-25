using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

/// <summary>A caller-owned reader identity for one snapshot at one exact local metadata revision.</summary>
public sealed record IcebergReaderRegistration(Guid ReaderId, long SnapshotId, string MetadataSha256);

public sealed partial class IcebergLocalCatalog
{
    private const int MaxRegisteredReaders = 1_000;

    /// <summary>Record a durable pin before reading. Retrying the same registration does not add another reader.</summary>
    public async Task RegisterReaderAsync(IReadOnlyList<string> identifier, IcebergReaderRegistration reader,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var parts = identifier.ToArray();
        var (ns, name) = WritableName(parts);
        using var db = Open(write: true, create: false);
        using var tx = db.BeginTransaction();
        using var sql = ReaderCommand(db, tx, ns, name, reader);
        if (!HasCatalogTable(db, tx, "qengine_iceberg_commits"))
            throw new NotSupportedException("This catalog has no QEngine commit authority.");
        sql.CommandText = """
            CREATE TABLE IF NOT EXISTS qengine_iceberg_readers (
                catalog_name TEXT NOT NULL, reader_id TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, metadata_sha256 TEXT NOT NULL, snapshot_id INTEGER NOT NULL,
                released INTEGER NOT NULL CHECK(released IN (0,1)), PRIMARY KEY(catalog_name,reader_id));
            CREATE INDEX IF NOT EXISTS qengine_iceberg_active_readers
                ON qengine_iceberg_readers(catalog_name,namespace,table_name,table_uuid) WHERE released=0;
            """;
        sql.ExecuteNonQuery();
        // Check replay before the current digest. Publication may have advanced while the acknowledgement was lost.
        var prior = ReadRegistration(sql);
        if (prior is { Released: true }) throw new IcebergConflictException("Iceberg reader ID was already released.");
        var table = await IcebergTable.LoadAsync(Files, Locate(parts, db, tx),
            prior is null ? reader.MetadataSha256 : null, cancellationToken).ConfigureAwait(false);
        string uuid = Guid.Parse(table.Metadata.TableUuid).ToString("D");
        if (prior is { } known)
        {
            if (known.TableUuid != uuid) throw new IcebergConflictException("Iceberg reader table identity changed.");
            return;
        }
        _ = IcebergScanPin.Create(table, reader.SnapshotId);
        sql.Parameters.AddWithValue("$uuid", uuid);
        sql.CommandText = """
            SELECT count(*) FROM qengine_iceberg_readers WHERE catalog_name=$catalog AND namespace=$ns
                AND table_name=$name AND table_uuid=$uuid AND released=0
            """;
        if ((long)sql.ExecuteScalar()! >= MaxRegisteredReaders)
            throw new InvalidOperationException("Iceberg reader registration limit exceeded.");
        // Index retired IDs too. Install on the first new registration so replay
        // against an older catalog need not build and roll back the index.
        sql.CommandText = """
            CREATE INDEX IF NOT EXISTS qengine_iceberg_reader_lookup
                ON qengine_iceberg_readers(catalog_name,lower(replace(reader_id,'-','')));
            """;
        sql.ExecuteNonQuery();
        sql.CommandText = """
            INSERT INTO qengine_iceberg_readers
                (catalog_name,reader_id,namespace,table_name,table_uuid,metadata_sha256,snapshot_id,released)
                VALUES($catalog,$reader,$ns,$name,$uuid,$digest,$snapshot,0)
            """;
        ApplyReaderChange(sql, uuid, released: false);
        cancellationToken.ThrowIfCancellationRequested();
        tx.Commit();
    }

    /// <summary>Retire the exact registration permanently. No catalog pointer or warehouse file is modified.</summary>
    public void ReleaseReader(IReadOnlyList<string> identifier, IcebergReaderRegistration reader)
    {
        var (ns, name) = WritableName(identifier);
        using var db = Open(write: true, create: false);
        using var tx = db.BeginTransaction();
        using var sql = ReaderCommand(db, tx, ns, name, reader);
        if (!HasCatalogTable(db, tx, "qengine_iceberg_readers") || ReadRegistration(sql) is not { } prior)
            throw new KeyNotFoundException("No such Iceberg reader registration.");
        if (prior.Released) return;
        // Keep the retired identity so delayed retries cannot revive a reader or release a later one.
        sql.CommandText = """
            UPDATE qengine_iceberg_readers SET released=1 WHERE catalog_name=$catalog AND reader_id=$reader
                AND namespace=$ns AND table_name=$name AND snapshot_id=$snapshot AND metadata_sha256=$digest AND released=0
            """;
        ApplyReaderChange(sql, prior.TableUuid, released: true);
        tx.Commit();
    }

    private static void ApplyReaderChange(SqliteCommand sql, string tableUuid, bool released)
    {
        // The direct row count excludes trigger writes. This fresh, unpooled
        // connection may change only the requested pin or tombstone.
        if (sql.ExecuteNonQuery() != 1 || ReadRegistration(sql) is not { } stored ||
            stored.Changes != 1 || stored.TableUuid != tableUuid || stored.Released != released)
            throw new IcebergConflictException("Iceberg reader registration changed.");
    }

    private SqliteCommand ReaderCommand(SqliteConnection db, SqliteTransaction tx, string ns, string name,
        IcebergReaderRegistration reader)
    {
        ArgumentNullException.ThrowIfNull(reader);
        if (reader.ReaderId == Guid.Empty || reader.SnapshotId <= 0 ||
            reader.MetadataSha256 is not { Length: 64 } || !reader.MetadataSha256.All(char.IsAsciiHexDigit))
            throw new ArgumentException("Expected an Iceberg reader UUID, positive snapshot ID and metadata SHA-256.");
        var sql = db.CreateCommand();
        sql.Transaction = tx;
        sql.Parameters.AddWithValue("$catalog", Name);
        sql.Parameters.AddWithValue("$ns", ns);
        sql.Parameters.AddWithValue("$name", name);
        sql.Parameters.AddWithValue("$reader", reader.ReaderId.ToString("D"));
        sql.Parameters.AddWithValue("$snapshot", reader.SnapshotId);
        sql.Parameters.AddWithValue("$digest", reader.MetadataSha256.ToLowerInvariant());
        return sql;
    }

    private static (string TableUuid, bool Released, long Changes)? ReadRegistration(SqliteCommand sql)
    {
        // An equality lookup can miss an active pin or tombstone stored as a
        // blob. Find aliases first, then accept exactly one canonical text key.
        sql.CommandText = """
            SELECT table_uuid,released,namespace=$ns AND table_name=$name AND snapshot_id=$snapshot AND metadata_sha256=$digest,
                total_changes(),reader_id
            FROM qengine_iceberg_readers WHERE catalog_name=$catalog
                AND lower(replace(reader_id,'-',''))=replace($reader,'-','') LIMIT 2
            """;
        using var row = sql.ExecuteReader();
        if (!row.Read()) return null;
        if (!row.GetBoolean(2)) throw new IcebergConflictException("Iceberg reader ID belongs to another registration.");
        if (row.GetValue(4) is not string id || !id.Equals(sql.Parameters["$reader"].Value) ||
            row.GetValue(0) is not string owner || !CanonicalRegistrationId(owner, out _) ||
            row.GetValue(1) is not long released || released is not (0 or 1))
            throw new IcebergConflictException("Invalid Iceberg reader registration.");
        long changes = row.GetInt64(3);
        if (row.Read()) throw new IcebergConflictException("Ambiguous Iceberg reader registration.");
        return (owner, released == 1, changes);
    }
}
