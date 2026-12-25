using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Cli;

/// <summary>
/// Validates a commit receipt against the request that produced it, with the same rules the Python
/// client applies before it trusts a receipt. Any violation means the outcome is unverified.
/// </summary>
internal static class SqlReceipt
{
    private static readonly string[] Counts = ["inserted", "updated", "deleted", "unchangedRows"];
    private static readonly HashSet<string> Kinds = new(StringComparer.Ordinal)
    {
        "data", "merge", "schema", "partition", "properties", "compaction", "format", "ref", "delete", "sort",
    };

    public static void Validate(JsonObject request, JsonObject result, string operation, string? expectedKind)
    {
        if (Text(result, "operationId") != operation) throw Invalid($"No matching Iceberg receipt for {operation}");
        string uuid = Text(result, "tableUuid");
        if (!Guid.TryParse(uuid, out var parsedUuid) || parsedUuid == Guid.Empty)
            throw Invalid("Expected a nonempty Iceberg table UUID");
        if (request["expectedTableUuid"] is JsonValue expected && expected.GetValue<string>() != uuid)
            throw Invalid("Iceberg receipt belongs to a different table");
        string kind = Text(result, "kind");
        expectedKind = request["expectedReceiptKind"]?.GetValue<string>() ?? expectedKind;
        if (!Kinds.Contains(kind)) throw Invalid("Unrecognized Iceberg receipt kind");
        if (expectedKind is not null && kind != expectedKind) throw Invalid("Unexpected Iceberg receipt kind");
        if (result["contextSha256"] is JsonNode context && (context.GetValueKind() != JsonValueKind.String
            || context.GetValue<string>() is not { Length: 64 } hex || !hex.All(Uri.IsHexDigit)))
            throw Invalid("Invalid Iceberg receipt context");
        bool unchanged = Flag(result, "unchanged");
        _ = Flag(result, "replayed");
        long rows = Count(result["rows"], kind is "schema" or "partition" or "sort" ? 31 : 63);
        long? snapshot = null;
        if (result["snapshotId"] is JsonNode snapshotNode && snapshotNode.GetValueKind() != JsonValueKind.Null)
        {
            if (snapshotNode.GetValueKind() != JsonValueKind.Number || !snapshotNode.AsValue().TryGetValue(out long value) || value <= 0)
                throw Invalid("Invalid Iceberg receipt snapshot");
            snapshot = value;
        }
        string action = request["action"]!.GetValue<string>();
        string? mode = request["mode"]?.GetValue<string>();
        if ((action == "icebergCreateEmpty" || mode == "createEmpty") && (snapshot is not null || rows != 0 || unchanged))
            throw Invalid("Invalid empty-table creation receipt");
        if (snapshot is null && kind is "data" or "merge" or "compaction" or "delete")
        {
            bool emptyCreation = kind == "data" && (action is "icebergReconcile" or "icebergCreateEmpty" || mode == "createEmpty");
            if ((!unchanged && !emptyCreation) || rows != 0) throw Invalid("Missing Iceberg data snapshot");
        }
        if (mode == "sqlMerge" && request.ContainsKey("remote") && snapshot is null) throw Invalid("Missing REST SQL MERGE snapshot");
        var expectedSnapshot = request["expectedSnapshotId"];
        bool baseKnown = request.ContainsKey("expectedSnapshotId") && (request["requireExpectedSnapshot"]?.GetValue<bool>() == true
            || expectedSnapshot is not null || kind is "schema" or "partition" or "sort" or "properties" or "compaction" or "merge");
        if (baseKnown && !request.ContainsKey("remote"))
        {
            long? baseSnapshot = expectedSnapshot?.GetValue<long>();
            if (kind is "schema" or "partition" or "sort" or "properties" || unchanged)
            {
                if (snapshot != baseSnapshot) throw Invalid("Iceberg receipt changed a preserved snapshot");
            }
            else if (kind is "data" or "merge" or "compaction" or "delete" && mode != "createEmpty" && snapshot == baseSnapshot)
                throw Invalid("Iceberg receipt did not publish a new snapshot");
        }
        bool countsPresent = Counts.Any(result.ContainsKey);
        long[] counts = kind == "merge" || countsPresent ? Counts.Select(field => Count(result[field])).ToArray() : [0, 0, 0, 0];
        long inserted = counts[0], updated = counts[1], deleted = counts[2], unchangedRows = counts[3];
        long inputs = result.ContainsKey("inputFiles") || kind == "compaction" ? Count(result["inputFiles"], 31) : 0;
        long outputs = result.ContainsKey("outputFiles") || kind == "compaction" ? Count(result["outputFiles"], 31) : 0;
        if (kind != "compaction" && (inputs != 0 || outputs != 0)) throw Invalid("Unexpected Iceberg file counts");
        if (kind != "merge" && unchangedRows != 0) throw Invalid("Unexpected Iceberg unchanged row count");
        if (kind is "schema" or "partition" or "sort" or "properties" or "compaction" && counts.Any(c => c != 0))
            throw Invalid("Unexpected Iceberg mutation counts");
        switch (kind)
        {
            case "merge":
                if (rows != inserted + updated + unchangedRows || updated + deleted + unchangedRows < 0)
                    throw Invalid("Inconsistent Iceberg MERGE counts");
                if (unchanged != (inserted + updated + deleted == 0)) throw Invalid("Inconsistent Iceberg MERGE unchanged flag");
                return;
            case "data":
                long mutations = inserted + updated + deleted;
                if ((unchanged && rows != 0) || (mutations != 0 && rows != mutations) || (mode == "sqlMerge" && countsPresent && rows != mutations))
                    throw Invalid("Inconsistent Iceberg data counts");
                return;
            case "delete":
                if ((unchanged && (rows != 0 || deleted != 0)) || (!unchanged && deleted != rows))
                    throw Invalid("Inconsistent Iceberg delete counts");
                return;
            case "compaction":
                if (unchanged)
                {
                    if (rows != 0 || inputs != 0 || outputs != 0) throw Invalid("Inconsistent unchanged compaction counts");
                }
                else if (inputs < 1 || outputs > inputs) throw Invalid("Inconsistent Iceberg compaction counts");
                return;
        }
    }

    private static InvalidDataException Invalid(string message) => new(message);

    private static string Text(JsonObject result, string key) =>
        result[key] is JsonValue value && value.GetValueKind() == JsonValueKind.String
            ? value.GetValue<string>()
            : throw Invalid($"Invalid Iceberg receipt field {key}");

    private static bool Flag(JsonObject result, string key) =>
        result[key] is JsonValue value && value.GetValueKind() is JsonValueKind.True or JsonValueKind.False
            ? value.GetValue<bool>()
            : throw Invalid("Invalid Iceberg receipt flags");

    private static long Count(JsonNode? node, int bits = 63)
    {
        if (node is not JsonValue value || value.GetValueKind() != JsonValueKind.Number || !value.TryGetValue(out long count)
            || count < 0 || (bits < 63 && count >= 1L << bits))
            throw Invalid("Expected a nonnegative bounded Iceberg receipt count");
        return count;
    }
}
