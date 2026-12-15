using System.Text.Json;
using Microsoft.Data.Sqlite;

namespace QEngine.Iceberg;

internal sealed partial class IcebergRestJournal
{
    internal sealed record PlannedObject(string Location, long Length, string Sha256);
    internal sealed record UploadPlan(Guid OperationId, Guid AttemptId, string Target, string TableUuid,
        string TableLocation, string Fingerprint, IReadOnlyList<PlannedObject> Objects);
    internal sealed record UploadPlanEntry(UploadPlan Plan, bool Claimed, bool Abandoned);

    /// <summary>Persist the complete immutable inventory before any object can be uploaded.</summary>
    internal void RecordUploadPlan(UploadPlan plan)
    {
        ValidateUploadPlan(plan);
        using var db = Open();
        using var transaction = db.BeginTransaction();
        using var cmd = db.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = """
            INSERT INTO upload_plan(attempt,operation,plan)
            SELECT $attempt,$operation,$plan WHERE NOT EXISTS(
                SELECT 1 FROM publication WHERE operation=$operation)
            """;
        cmd.Parameters.AddWithValue("$attempt", plan.AttemptId.ToString("D"));
        cmd.Parameters.AddWithValue("$operation", plan.OperationId.ToString("D"));
        string json = JsonSerializer.Serialize(plan);
        cmd.Parameters.AddWithValue("$plan", Checksum(json) + ":" + json);
        ApplyVerifiedChange(cmd, plan.OperationId, """
            SELECT total_changes() FROM upload_plan
            WHERE attempt=$attempt AND operation=$operation AND plan=$plan AND abandoned=0
            """);
        transaction.Commit();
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
        using var cmd = db.CreateCommand();
        cmd.Transaction = tx;
        cmd.Parameters.AddWithValue("$id", operation.ToString("D"));
        cmd.CommandText = "SELECT intent,rejected FROM publication WHERE operation=$id";
        Intent? intent = null;
        bool rejected = false;
        using (var result = cmd.ExecuteReader())
        {
            if (result.Read())
            {
                intent = DecodeIntent(result.GetString(0), operation);
                rejected = Flag(result.GetInt64(1));
            }
        }
        cmd.CommandText = "SELECT attempt,plan,abandoned FROM upload_plan WHERE operation=$id ORDER BY rowid";
        using var rows = cmd.ExecuteReader();
        var plans = new List<UploadPlanEntry>();
        int count = 0;
        while (rows.Read())
        {
            var plan = DecodeUploadPlan(rows.GetString(1), operation);
            if (plan.OperationId != operation || plan.AttemptId.ToString("D") != rows.GetString(0))
                throw new InvalidDataException("REST upload plan identity does not match its journal row.");
            bool abandoned = Flag(rows.GetInt64(2));
            bool claimed = intent?.UploadAttempt == plan.AttemptId;
            if (claimed && (abandoned || intent!.Target != plan.Target || intent.Fingerprint != plan.Fingerprint ||
                intent.Receipt.TableUuid != plan.TableUuid || !plan.Objects.Any(o => o.Location == intent.ManifestList)))
                throw new InvalidDataException("REST publication and inventory disagree.");
            if ((count = checked(count + plan.Objects.Count)) > 16_384)
                throw new InvalidDataException("REST inventory exceeds the per-operation object limit.");
            plans.Add(new(plan, claimed, abandoned));
        }
        return new(intent, rejected, plans);

        static bool Flag(long value) => value switch
        {
            0 => false,
            1 => true,
            _ => throw new InvalidDataException("Invalid REST journal flag.")
        };
    }

    internal void AbandonUploadPlan(Guid operation, Guid attempt)
    {
        using var db = Open();
        using var transaction = db.BeginTransaction();
        // If a claim committed before a local error, retain its conservative claimed state.
        if (ReadClaimedUploadAttempt(db, transaction, operation) != attempt)
        {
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
    internal void CompleteUploadPlan(Guid operation, Guid attempt)
    {
        using var db = Open();
        using var transaction = db.BeginTransaction();
        if (ReadClaimedUploadAttempt(db, transaction, operation) != attempt)
            throw new InvalidDataException("REST upload completion does not match the publication claim.");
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

    private static Guid? ReadClaimedUploadAttempt(SqliteConnection db, SqliteTransaction transaction, Guid operation)
    {
        using var cmd = db.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "SELECT intent FROM publication WHERE operation=$id";
        cmd.Parameters.AddWithValue("$id", operation.ToString("D"));
        return cmd.ExecuteScalar() is string value ? DecodeIntent(value, operation).UploadAttempt : null;
    }

    private static void ValidateUploadClaim(SqliteConnection db, SqliteTransaction transaction, Intent intent)
    {
        // Old journals and callers have no upload-attempt field and retain their original contract.
        if (intent.UploadAttempt is not { } attempt) return;
        using var cmd = db.CreateCommand();
        cmd.Transaction = transaction;
        cmd.CommandText = "SELECT plan,abandoned FROM upload_plan WHERE operation=$id AND attempt=$attempt";
        cmd.Parameters.AddWithValue("$id", intent.Receipt.OperationId.ToString("D"));
        cmd.Parameters.AddWithValue("$attempt", attempt.ToString("D"));
        using var result = cmd.ExecuteReader();
        if (!result.Read() || result.GetBoolean(1))
            throw new InvalidDataException("REST publication requires its active upload plan.");
        var plan = DecodeUploadPlan(result.GetString(0), intent.Receipt.OperationId);
        if (plan.OperationId != intent.Receipt.OperationId || plan.AttemptId != attempt ||
            plan.Target != intent.Target || plan.TableUuid != intent.Receipt.TableUuid ||
            plan.Fingerprint != intent.Fingerprint || !plan.Objects.Any(item => item.Location == intent.ManifestList))
            throw new InvalidDataException("REST publication claim does not match its upload plan.");
    }

    private static UploadPlan DecodeUploadPlan(string value, Guid operation)
    {
        if (value.Length < 66 || value[64] != ':' || Checksum(value[65..]) != value[..64])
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
