using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Data.Sqlite;

namespace RePark.Iceberg;

/// <summary>One durable attempt per operation across host restarts. Unknown attempts are never resubmitted.</summary>
internal sealed partial class IcebergRestJournal
{
    private readonly string path;

    private readonly bool readOnly;

    public IcebergRestJournal(bool readOnly = false)
    {
        string? root = ReParkEnv.Get("REPARK_ICEBERG_REST_JOURNAL");
        if (root is null || !Path.IsPathFullyQualified(root) || !Directory.Exists(root))
            throw new UnauthorizedAccessException("A trusted existing REST journal directory is required.");
        path = Path.Combine(root, "iceberg-publications.db");
        this.readOnly = readOnly;
        if (readOnly) return;
        using var db = Open(initialize: true);
        using var cmd = db.CreateCommand();
        cmd.CommandText = """
            CREATE TABLE IF NOT EXISTS publication(
                operation TEXT PRIMARY KEY, intent TEXT NOT NULL, rejected INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS upload_plan(
                attempt TEXT PRIMARY KEY, operation TEXT NOT NULL, plan TEXT NOT NULL,
                abandoned INTEGER NOT NULL DEFAULT 0, created_at_ms INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS metadata_op(
                operation TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, receipt TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL DEFAULT 0)
            """;
        cmd.ExecuteNonQuery();
        EnsureUploadPlanTimestampColumn(db);
        PruneAgedRows(db);
    }

    private static void EnsureUploadPlanTimestampColumn(SqliteConnection db)
    {
        using var check = db.CreateCommand();
        check.CommandText = "SELECT 1 FROM pragma_table_info('upload_plan') WHERE name='created_at_ms'";
        if (check.ExecuteScalar() is null)
        {
            using var alter = db.CreateCommand();
            alter.CommandText = "ALTER TABLE upload_plan ADD COLUMN created_at_ms INTEGER NOT NULL DEFAULT 0";
            alter.ExecuteNonQuery();
        }
    }

    private static void PruneAgedRows(SqliteConnection db)
    {
        long cutoff = DateTimeOffset.UtcNow.AddDays(-7).ToUnixTimeMilliseconds();
        using var cmd = db.CreateCommand();
        cmd.CommandText = "DELETE FROM metadata_op WHERE created_at_ms > 0 AND created_at_ms < $cutoff";
        cmd.Parameters.AddWithValue("$cutoff", cutoff);
        cmd.ExecuteNonQuery();
    }

    internal static bool IsConfigured =>
        ReParkEnv.Get("REPARK_ICEBERG_REST_JOURNAL") is { } root &&
        Path.IsPathFullyQualified(root) && Directory.Exists(root);

    internal IcebergWriteReceipt? TryReadMetadataOpByOperation(Guid operation)
    {
        using var db = Open();
        using var check = db.CreateCommand();
        check.CommandText = "SELECT 1 FROM sqlite_master WHERE type='table' AND name='metadata_op'";
        if (check.ExecuteScalar() is null) return null;
        using var cmd = db.CreateCommand();
        cmd.CommandText = "SELECT receipt FROM metadata_op WHERE operation=$id";
        cmd.Parameters.AddWithValue("$id", operation.ToString("D"));
        using var reader = cmd.ExecuteReader();
        if (!reader.Read()) return null;
        string raw = reader.GetString(0);
        if (raw.Length < 66 || raw[64] != ':' || Checksum(raw[65..]) != raw[..64])
            throw new IcebergCommitUnknownException(operation, new InvalidDataException("Metadata operation journal checksum failed."));
        var receipt = JsonSerializer.Deserialize<IcebergWriteReceipt>(raw[65..])
            ?? throw new InvalidDataException("Invalid journaled metadata receipt.");
        return receipt with { Replayed = true };
    }

    internal IcebergWriteReceipt? TryReadMetadataOp(Guid operation, string fingerprint)
    {
        using var db = Open();
        using var cmd = db.CreateCommand();
        cmd.CommandText = "SELECT fingerprint,receipt FROM metadata_op WHERE operation=$id";
        cmd.Parameters.AddWithValue("$id", operation.ToString("D"));
        using var reader = cmd.ExecuteReader();
        if (!reader.Read()) return null;
        string storedFp = reader.GetString(0);
        if (!string.Equals(storedFp, fingerprint, StringComparison.Ordinal))
            throw new IcebergConflictException("Remote metadata operation ID was already used with different inputs.");
        string raw = reader.GetString(1);
        if (raw.Length < 66 || raw[64] != ':' || Checksum(raw[65..]) != raw[..64])
            throw new IcebergCommitUnknownException(operation, new InvalidDataException("Metadata operation journal checksum failed."));
        var receipt = JsonSerializer.Deserialize<IcebergWriteReceipt>(raw[65..])
            ?? throw new InvalidDataException("Invalid journaled metadata receipt.");
        return receipt with { Replayed = true };
    }

    internal void RecordMetadataOp(Guid operation, string fingerprint, IcebergWriteReceipt receipt)
    {
        using var db = Open();
        using var tx = db.BeginTransaction();
        using var cmd = db.CreateCommand();
        cmd.Transaction = tx;
        string json = JsonSerializer.Serialize(receipt);
        string signed = Checksum(json) + ":" + json;
        cmd.CommandText = "INSERT OR IGNORE INTO metadata_op(operation,fingerprint,receipt,created_at_ms) VALUES($id,$fp,$receipt,$ts)";
        cmd.Parameters.AddWithValue("$id", operation.ToString("D"));
        cmd.Parameters.AddWithValue("$fp", fingerprint);
        cmd.Parameters.AddWithValue("$receipt", signed);
        cmd.Parameters.AddWithValue("$ts", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        cmd.ExecuteNonQuery();
        tx.Commit();
    }

    internal sealed record SqlMergeContext(long? SnapshotId, int SchemaId, int SpecId, bool RebindTargetSnapshot);
    internal sealed record Intent(string Target, string Fingerprint, string ManifestList, IcebergWriteReceipt Receipt,
        SqlMergeContext? SqlMerge = null, Guid? UploadAttempt = null, string? UploadPlanSha256 = null);

    private SqliteConnection Open(bool initialize = false)
    {
        foreach (string suffix in new[] { "", "-journal", "-wal", "-shm" }) IcebergLocalFileIO.RejectLinks(path + suffix);
        var db = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = path,
            Pooling = false,
            DefaultTimeout = 10,
            Mode = readOnly ? SqliteOpenMode.ReadOnly
                : initialize ? SqliteOpenMode.ReadWriteCreate : SqliteOpenMode.ReadWrite
        }.ToString());
        try
        {
            db.Open();
            using var cmd = db.CreateCommand();
            cmd.CommandText = readOnly
                ? "PRAGMA query_only=ON; PRAGMA busy_timeout=10000; PRAGMA trusted_schema=OFF;"
                : initialize
                    ? "PRAGMA journal_mode=WAL; PRAGMA busy_timeout=10000; PRAGMA trusted_schema=OFF; PRAGMA synchronous=FULL;"
                    : "PRAGMA busy_timeout=10000; PRAGMA trusted_schema=OFF; PRAGMA synchronous=FULL;";
            cmd.ExecuteNonQuery();
            return db;
        }
        catch { db.Dispose(); throw; }
    }

    internal Intent? Read(Guid operation)
    {
        using var db = Open();
        var (intent, rejected) = ReadClaim(db, null, operation);
        if (rejected) throw new IcebergConflictException("The original REST commit was rejected.");
        return intent;
    }

    private static (Intent? Claim, bool Rejected) ReadClaim(SqliteConnection db, SqliteTransaction? transaction, Guid operation)
    {
        using var cmd = db.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "SELECT intent,rejected FROM publication WHERE operation=$id";
        cmd.Parameters.AddWithValue("$id", operation.ToString("D"));
        using var result = cmd.ExecuteReader();
        return result.Read() ? (DecodeIntent(result.GetString(0), operation), Flag(result.GetValue(1))) : (null, false);
    }

    // SQLite integer accessors can truncate REAL values or coerce arbitrary TEXT to zero.
    private static bool Flag(object value) => value switch
    {
        0L => false,
        1L => true,
        _ => throw new InvalidDataException("Invalid REST journal flag.")
    };

    private static Intent DecodeIntent(string value, Guid operation)
    {
        if (value.Length < 66 || value[64] != ':' || Checksum(value[65..]) != value[..64])
            throw new IcebergCommitUnknownException(operation, new InvalidDataException("REST intent checksum failed."));
        var intent = JsonSerializer.Deserialize<Intent>(value[65..]);
        if (intent?.Receipt is null || string.IsNullOrEmpty(intent.Target) || string.IsNullOrEmpty(intent.Fingerprint) ||
            string.IsNullOrEmpty(intent.ManifestList) || string.IsNullOrEmpty(intent.Receipt.TableUuid) ||
            intent.Receipt.OperationId == Guid.Empty || intent.Receipt.SnapshotId is not > 0 ||
            intent.UploadAttempt == Guid.Empty || (intent.UploadPlanSha256 is { } digest &&
                (intent.UploadAttempt is null || digest.Length != 64 || !digest.All(char.IsAsciiHexDigit))))
            throw new InvalidDataException("Invalid REST publication intent.");
        return intent;
    }

    private static string Checksum(string json) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(json)));

    // Each mutation owns a fresh, unpooled connection and one transaction.
    // The proof checks the final row and rejects additional writes by triggers.
    private static void ApplyVerifiedChange(SqliteCommand cmd, Guid operation, string proof)
    {
        int changed = cmd.ExecuteNonQuery();
        cmd.CommandText = proof;
        if (changed != 1 || cmd.ExecuteScalar() is not 1L)
            throw new IcebergCommitUnknownException(operation, new IOException("REST journal change could not be verified."));
    }

    internal void Claim(Intent intent)
    {
        using var db = Open();
        using var transaction = db.BeginTransaction();
        if (intent.UploadAttempt.HasValue) ValidateUploadClaim(db, transaction, intent);
        using var cmd = db.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "INSERT INTO publication(operation,intent) VALUES($id,$intent) ON CONFLICT(operation) DO NOTHING";
        cmd.Parameters.AddWithValue("$id", intent.Receipt.OperationId.ToString("D"));
        string json = JsonSerializer.Serialize(intent);
        cmd.Parameters.AddWithValue("$intent", Checksum(json) + ":" + json);
        ApplyVerifiedChange(cmd, intent.Receipt.OperationId, """
            SELECT total_changes() FROM publication
            WHERE operation=$id AND intent=$intent AND rejected=0
            """);
        transaction.Commit();
    }

    internal void Reject(Guid operation)
    {
        using var db = Open();
        using var transaction = db.BeginTransaction();
        using var cmd = db.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "UPDATE publication SET rejected=1 WHERE operation=$id";
        cmd.Parameters.AddWithValue("$id", operation.ToString("D"));
        ApplyVerifiedChange(cmd, operation, "SELECT total_changes() FROM publication WHERE operation=$id AND rejected=1");
        transaction.Commit();
    }

    private static long TotalChanges(SqliteConnection db, SqliteTransaction transaction)
    {
        using var cmd = db.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "SELECT total_changes()";
        return (long)cmd.ExecuteScalar()!;
    }

    /// <summary>Atomically replace a definitively 409/CAS-rejected claim with a pre-recorded rebased retry attempt.</summary>
    internal void RebaseAttempt(Intent previousIntent, Intent nextIntent)
    {
        Guid operation = nextIntent.Receipt.OperationId;
        if (previousIntent.Receipt.OperationId != operation || !nextIntent.UploadAttempt.HasValue ||
            nextIntent.UploadAttempt == previousIntent.UploadAttempt)
            throw new InvalidDataException("Rebase attempt does not match the prior publication intent.");
        using var db = Open();
        using var transaction = db.BeginTransaction();
        if (ReadClaim(db, transaction, operation) != (previousIntent, false))
            throw new IcebergCommitUnknownException(operation, new InvalidDataException("Cannot rebase a modified journal claim."));
        _ = ValidateUploadClaim(db, transaction, nextIntent);
        long beforeTotal = TotalChanges(db, transaction);
        long expectedDelta = 1;
        if (previousIntent.UploadAttempt is { } prevAttempt)
        {
            using var abandon = db.CreateCommand();
            abandon.Transaction = transaction;
            abandon.CommandText = "UPDATE upload_plan SET abandoned=1 WHERE operation=$id AND attempt=$attempt AND abandoned=0";
            abandon.Parameters.AddWithValue("$id", operation.ToString("D"));
            abandon.Parameters.AddWithValue("$attempt", prevAttempt.ToString("D"));
            if (abandon.ExecuteNonQuery() != 1)
                throw new IcebergCommitUnknownException(operation, new IOException("Prior REST upload plan could not be abandoned during rebase."));
            expectedDelta++;
        }
        string intentJson = JsonSerializer.Serialize(nextIntent);
        using (var updateClaim = db.CreateCommand())
        {
            updateClaim.Transaction = transaction;
            updateClaim.CommandText = "UPDATE publication SET intent=$intent WHERE operation=$id AND rejected=0";
            updateClaim.Parameters.AddWithValue("$id", operation.ToString("D"));
            updateClaim.Parameters.AddWithValue("$intent", Checksum(intentJson) + ":" + intentJson);
            int updated = updateClaim.ExecuteNonQuery();
            updateClaim.CommandText = """
                SELECT total_changes() FROM publication
                WHERE operation=$id AND intent=$intent AND rejected=0
                """;
            if (updated != 1 || updateClaim.ExecuteScalar() is not long afterTotal || afterTotal - beforeTotal != expectedDelta)
                throw new IcebergCommitUnknownException(operation, new IOException("REST journal rebase could not be verified."));
        }
        transaction.Commit();
    }
}
