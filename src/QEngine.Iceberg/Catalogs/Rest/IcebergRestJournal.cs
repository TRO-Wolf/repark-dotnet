using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

/// <summary>One durable attempt per operation across host restarts. Unknown attempts are never resubmitted.</summary>
internal sealed partial class IcebergRestJournal
{
    private readonly string path;

    private readonly bool readOnly;

    public IcebergRestJournal(bool readOnly = false)
    {
        string? root = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_REST_JOURNAL");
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
                abandoned INTEGER NOT NULL DEFAULT 0)
            """;
        cmd.ExecuteNonQuery();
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
            cmd.CommandText = "PRAGMA trusted_schema=OFF; PRAGMA synchronous=FULL;";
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
}
