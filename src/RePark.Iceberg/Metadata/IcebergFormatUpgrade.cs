using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

/// <summary>Safe in-place format version upgrade (v2 -> v3). Downgrades are always rejected.</summary>
public static class IcebergFormatUpgrade
{
    public static IcebergTableMetadata UpgradeToV3(IcebergTableMetadata current, TimeProvider? clock = null)
    {
        ArgumentNullException.ThrowIfNull(current);
        if (current.FormatVersion == 3) return current;
        if (current.FormatVersion != 2)
            throw new NotSupportedException($"Cannot upgrade Iceberg format version {current.FormatVersion} to v3.");
        var node = JsonNode.Parse(current.RawJson.GetRawText())!.AsObject();
        node["format-version"] = 3;
        node["next-row-id"] = node["next-row-id"]?.GetValue<long>() ?? 0L;
        node["last-updated-ms"] = (clock ?? TimeProvider.System).GetUtcNow().ToUnixTimeMilliseconds();
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(node));
    }

    public static void RejectDowngrade(int currentVersion, int targetVersion)
    {
        if (targetVersion < currentVersion)
            throw new InvalidOperationException($"Cannot downgrade Iceberg table from format version {currentVersion} to {targetVersion}.");
        if (targetVersion is not (2 or 3))
            throw new NotSupportedException($"Unsupported Iceberg target format version {targetVersion}.");
    }

    public static (JsonArray Requirements, JsonArray Updates) BuildRestUpgradeToV3(IcebergTableMetadata current)
    {
        ArgumentNullException.ThrowIfNull(current);
        RejectDowngrade(current.FormatVersion, 3);
        var requirements = new JsonArray(
            new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = current.TableUuid },
            new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = "main", ["snapshot-id"] = current.CurrentSnapshotId });
        var updates = new JsonArray(new JsonObject { ["action"] = "upgrade-format-version", ["format-version"] = 3 });
        return (requirements, updates);
    }
}
