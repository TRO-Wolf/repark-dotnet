using System.Text.Json;
using Microsoft.Data.Sqlite;

namespace RePark.Iceberg;

internal sealed partial class IcebergRestJournal
{
    internal sealed record PlannedObject(string Location, long Length, string Sha256);
    internal sealed record UploadPlan(Guid OperationId, Guid AttemptId, string Target, string TableUuid,
        string TableLocation, string Fingerprint, IReadOnlyList<PlannedObject> Objects);
    internal sealed record UploadPlanEntry(UploadPlan Plan, bool Claimed, bool Abandoned);

    /// <summary>Persist the complete immutable inventory before any object can be uploaded.</summary>
    internal string RecordUploadPlan(UploadPlan plan)
    {
        ValidateUploadPlan(plan);
        using var db = Open();
        using var transaction = db.BeginTransaction();
        using var cmd = db.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = """
            INSERT INTO upload_plan(attempt,operation,plan,created_at_ms)
            SELECT $attempt,$operation,$plan,$ts WHERE NOT EXISTS(
                SELECT 1 FROM publication WHERE operation=$operation)
            """;
        cmd.Parameters.AddWithValue("$attempt", plan.AttemptId.ToString("D"));
        cmd.Parameters.AddWithValue("$operation", plan.OperationId.ToString("D"));
        string json = JsonSerializer.Serialize(plan);
        string digest = Checksum(json);
        cmd.Parameters.AddWithValue("$plan", digest + ":" + json);
        cmd.Parameters.AddWithValue("$ts", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        ApplyVerifiedChange(cmd, plan.OperationId, """
            SELECT total_changes() FROM upload_plan
            WHERE attempt=$attempt AND operation=$operation AND plan=$plan AND abandoned=0
            """);
        transaction.Commit();
        return digest;
    }

    /// <summary>Persist the complete immutable rebased inventory before uploading any rebased object.</summary>
    internal string RecordRebaseUploadPlan(Intent previousIntent, UploadPlan nextPlan)
    {
        ValidateUploadPlan(nextPlan);
        Guid operation = nextPlan.OperationId;
        if (previousIntent.Receipt.OperationId != operation ||
            previousIntent.UploadAttempt == nextPlan.AttemptId ||
            previousIntent.Target != nextPlan.Target ||
            previousIntent.Fingerprint != nextPlan.Fingerprint ||
            previousIntent.Receipt.TableUuid != nextPlan.TableUuid)
            throw new InvalidDataException("Rebase upload plan does not match the prior publication intent.");
        using var db = Open();
        using var transaction = db.BeginTransaction();
        if (ReadClaim(db, transaction, operation) != (previousIntent, false))
            throw new IcebergCommitUnknownException(operation, new InvalidDataException("Cannot record rebase plan for a modified journal claim."));
        long beforeTotal = TotalChanges(db, transaction);
        using var cmd = db.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "INSERT INTO upload_plan(attempt,operation,plan,created_at_ms) VALUES($attempt,$operation,$plan,$ts)";
        cmd.Parameters.AddWithValue("$attempt", nextPlan.AttemptId.ToString("D"));
        cmd.Parameters.AddWithValue("$operation", operation.ToString("D"));
        string json = JsonSerializer.Serialize(nextPlan);
        string digest = Checksum(json);
        cmd.Parameters.AddWithValue("$plan", digest + ":" + json);
        cmd.Parameters.AddWithValue("$ts", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());
        int changed = cmd.ExecuteNonQuery();
        cmd.CommandText = """
            SELECT total_changes() FROM upload_plan
            WHERE attempt=$attempt AND operation=$operation AND plan=$plan AND abandoned=0
            """;
        if (changed != 1 || cmd.ExecuteScalar() is not long afterTotal || afterTotal - beforeTotal != 1)
            throw new IcebergCommitUnknownException(operation, new IOException("REST journal rebase plan could not be verified."));
        transaction.Commit();
        return digest;
    }

    /// <summary>
    /// Unclaimed plans can still belong to active or interrupted uploaders. Only a caught pre-claim
    /// failure marks an attempt abandoned; neither state authorizes deletion of remote objects.
    /// </summary>
    internal IReadOnlyList<UploadPlanEntry> ReadUploadPlans(Guid operation) => Observe(operation).Plans;

    internal sealed record Observation(Intent? Publication, bool Rejected, IReadOnlyList<UploadPlanEntry> Plans);

    // Capture claims and plans in a single SQLite read snapshot. Release it before network I/O.
    internal Observation Observe(Guid operation)
    {
        using var db = Open();
        using var tx = db.BeginTransaction(deferred: true);
        var (intent, rejected) = ReadClaim(db, tx, operation);
        using var cmd = db.CreateCommand();
        cmd.Transaction = tx;
        cmd.Parameters.AddWithValue("$id", operation.ToString("D"));
        cmd.CommandText = "SELECT attempt,plan,abandoned FROM upload_plan WHERE operation=$id ORDER BY rowid";
        using var rows = cmd.ExecuteReader();
        var plans = new List<UploadPlanEntry>();
        string? claimedAttempt = intent?.UploadAttempt?.ToString("D");
        int count = 0;
        while (rows.Read())
        {
            string attempt = rows.GetString(0);
            bool claimed = claimedAttempt == attempt;
            // Older claims omit the digest. Their original inventory checks still apply.
            var plan = DecodeUploadPlan(rows.GetString(1), operation, claimed ? intent!.UploadPlanSha256 : null);
            if (plan.OperationId != operation || plan.AttemptId.ToString("D") != attempt)
                throw new InvalidDataException("REST upload plan identity does not match its journal row.");
            bool abandoned = Flag(rows.GetValue(2));
            if (claimed && (abandoned || intent!.Target != plan.Target || intent.Fingerprint != plan.Fingerprint ||
                intent.Receipt.TableUuid != plan.TableUuid || !plan.Objects.Any(o => o.Location == intent.ManifestList)))
                throw new InvalidDataException("REST publication and inventory disagree.");
            if ((count = checked(count + plan.Objects.Count)) > 16_384)
                throw new InvalidDataException("REST inventory exceeds the per-operation object limit.");
            plans.Add(new(plan, claimed, abandoned));
        }
        return new(intent, rejected, plans);
    }

    internal void AbandonUploadPlan(Intent intent)
    {
        Guid operation = intent.Receipt.OperationId;
        using var db = Open();
        using var transaction = db.BeginTransaction();
        // If a claim committed before a local error, retain its conservative claimed state.
        if (ReadClaim(db, transaction, operation).Claim?.UploadAttempt != intent.UploadAttempt)
        {
            Guid attempt = ValidateUploadClaim(db, transaction, intent);
            using var cmd = db.CreateCommand();
            cmd.Transaction = transaction;
            cmd.CommandText = "UPDATE upload_plan SET abandoned=1 WHERE operation=$id AND attempt=$attempt";
            cmd.Parameters.AddWithValue("$id", operation.ToString("D"));
            cmd.Parameters.AddWithValue("$attempt", attempt.ToString("D"));
            ApplyVerifiedChange(cmd, operation, """
                SELECT total_changes() FROM upload_plan
                WHERE operation=$id AND attempt=$attempt AND abandoned=1
                """);
        }
        transaction.Commit();
    }

    /// <summary>After fresh remote completion proof, remove only this operation's claimed inventory.</summary>
    internal void CompleteUploadPlan(Intent intent)
    {
        Guid operation = intent.Receipt.OperationId;
        using var db = Open();
        using var transaction = db.BeginTransaction();
        if (ReadClaim(db, transaction, operation) != (intent, false))
            throw new InvalidDataException("REST upload completion does not match the publication claim.");
        Guid attempt = ValidateUploadClaim(db, transaction, intent);
        using var cmd = db.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "DELETE FROM upload_plan WHERE operation=$id AND attempt=$attempt";
        cmd.Parameters.AddWithValue("$id", operation.ToString("D"));
        cmd.Parameters.AddWithValue("$attempt", attempt.ToString("D"));
        ApplyVerifiedChange(cmd, operation, """
            SELECT total_changes() WHERE NOT EXISTS(
                SELECT 1 FROM upload_plan WHERE operation=$id AND attempt=$attempt)
            """);
        transaction.Commit();
    }

    private static Guid ValidateUploadClaim(SqliteConnection db, SqliteTransaction transaction, Intent intent)
    {
        // Only the digest captured before the first PUT can authorize changes to this attempt.
        if (intent.UploadAttempt is not { } attempt || intent.UploadPlanSha256 is null)
            throw new InvalidDataException("REST publication requires its original upload plan digest.");
        using var cmd = db.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "SELECT plan,abandoned FROM upload_plan WHERE operation=$id AND attempt=$attempt";
        cmd.Parameters.AddWithValue("$id", intent.Receipt.OperationId.ToString("D"));
        cmd.Parameters.AddWithValue("$attempt", attempt.ToString("D"));
        using var result = cmd.ExecuteReader();
        if (!result.Read() || result.GetValue(1) is not 0L)
            throw new IcebergCommitUnknownException(intent.Receipt.OperationId,
                new InvalidDataException("REST publication requires its active upload plan."));
        var plan = DecodeUploadPlan(result.GetString(0), intent.Receipt.OperationId, intent.UploadPlanSha256);
        if (plan.OperationId != intent.Receipt.OperationId || plan.AttemptId != attempt ||
            plan.Target != intent.Target || plan.TableUuid != intent.Receipt.TableUuid ||
            plan.Fingerprint != intent.Fingerprint || !plan.Objects.Any(item => item.Location == intent.ManifestList))
            throw new InvalidDataException("REST publication claim does not match its upload plan.");
        return attempt;
    }

    private static UploadPlan DecodeUploadPlan(string value, Guid operation, string? expectedDigest)
    {
        if (value.Length < 66 || value[64] != ':' || Checksum(value[65..]) != value[..64] ||
            (expectedDigest is not null && value[..64] != expectedDigest))
            throw new IcebergCommitUnknownException(operation, new InvalidDataException("REST upload plan checksum failed."));
        var plan = JsonSerializer.Deserialize<UploadPlan>(value[65..]) ?? throw new InvalidDataException("Invalid REST upload plan.");
        ValidateUploadPlan(plan);
        return plan;
    }

    private static void ValidateUploadPlan(UploadPlan plan)
    {
        if (plan.OperationId == Guid.Empty || plan.AttemptId == Guid.Empty ||
            !Guid.TryParseExact(plan.TableUuid, "D", out _) ||
            plan.Target is not { Length: 64 } || !plan.Target.All(char.IsAsciiHexDigit) ||
            plan.Fingerprint is not { Length: 64 } || !plan.Fingerprint.All(char.IsAsciiHexDigit) ||
            string.IsNullOrEmpty(plan.TableLocation) || !plan.TableLocation.StartsWith("s3://", StringComparison.Ordinal) ||
            plan.Objects is null || plan.Objects.Count == 0 || plan.Objects.Any(item => item is null) ||
            plan.Objects.Select(item => item.Location).Distinct(StringComparer.Ordinal).Count() != plan.Objects.Count ||
            plan.Objects.Any(item => string.IsNullOrEmpty(item.Location) ||
                !item.Location.StartsWith(plan.TableLocation + "/", StringComparison.Ordinal) || item.Length < 0 ||
                item.Sha256 is not { Length: 64 } || !item.Sha256.All(char.IsAsciiHexDigit)))
            throw new InvalidDataException("Invalid REST upload inventory.");
    }
}
