using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

public sealed record IcebergPropertiesEvolutionRequest(IReadOnlyList<string> Identifier, Guid OperationId,
    string ExpectedTableUuid, long? ExpectedSnapshotId,
    IReadOnlyDictionary<string, string>? Updates = null, IReadOnlyList<string>? Removals = null);

/// <summary>Pure table property mutation and safe format-version=3 upgrade validation.</summary>
public static class IcebergPropertiesEvolution
{
    private const int MaxEntries = 256;
    private const int MaxKeyBytes = 256;
    private const int MaxValueBytes = 4096;

    public static void ValidateWritableProperties(IReadOnlyDictionary<string, string>? properties, bool allowFormatVersion = false)
    {
        if (properties is null) return;
        if (properties.Count > MaxEntries)
            throw new ArgumentException($"At most {MaxEntries} Iceberg table properties are supported.");
        foreach (var (key, value) in properties)
        {
            ValidateKey(key, allowFormatVersion);
            if (value is null || System.Text.Encoding.UTF8.GetByteCount(value) > MaxValueBytes || value.Any(char.IsControl))
                throw new ArgumentException($"Invalid value for Iceberg table property '{key}'.");
        }
    }

    public static IcebergTableMetadata Apply(IcebergTableMetadata metadata,
        IReadOnlyDictionary<string, string>? updates, IReadOnlyList<string>? removals, TimeProvider? clock = null)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        var (normalizedUpdates, normalizedRemovals, upgradeToV3) = Normalize(metadata, updates, removals);
        var current = upgradeToV3 ? IcebergFormatUpgrade.UpgradeToV3(metadata, clock) : metadata;
        var root = JsonNode.Parse(current.RawJson.GetRawText())!.AsObject();
        var props = root["properties"]?.AsObject() ?? new JsonObject();
        bool changed = !ReferenceEquals(current, metadata);

        foreach (var (key, value) in normalizedUpdates)
        {
            if (props[key]?.GetValue<string>() != value)
            {
                props[key] = value;
                changed = true;
            }
        }
        foreach (var key in normalizedRemovals)
        {
            if (props.Remove(key))
                changed = true;
        }
        if (!changed) return metadata;
        root["properties"] = props;
        root["last-updated-ms"] = Math.Max((clock ?? TimeProvider.System).GetUtcNow().ToUnixTimeMilliseconds(),
            checked(metadata.LastUpdatedMs + 1));
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    public static (JsonArray Requirements, JsonArray Updates) BuildRestUpdates(IcebergTableMetadata current,
        IReadOnlyDictionary<string, string>? updates, IReadOnlyList<string>? removals)
    {
        ArgumentNullException.ThrowIfNull(current);
        var (normalizedUpdates, normalizedRemovals, upgradeToV3) = Normalize(current, updates, removals);
        var requirements = new JsonArray(
            new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = current.TableUuid },
            new JsonObject { ["type"] = "assert-ref-snapshot-id", ["ref"] = "main", ["snapshot-id"] = current.CurrentSnapshotId });
        var restUpdates = new JsonArray();
        if (upgradeToV3 && current.FormatVersion < 3)
            restUpdates.Add(new JsonObject { ["action"] = "upgrade-format-version", ["format-version"] = 3 });
        if (normalizedUpdates.Count > 0)
        {
            var map = new JsonObject();
            foreach (var (key, value) in normalizedUpdates) map[key] = value;
            restUpdates.Add(new JsonObject { ["action"] = "set-properties", ["updates"] = map });
        }
        if (normalizedRemovals.Count > 0)
        {
            var arr = new JsonArray();
            foreach (var key in normalizedRemovals) arr.Add(key);
            restUpdates.Add(new JsonObject { ["action"] = "remove-properties", ["removals"] = arr });
        }
        return (requirements, restUpdates);
    }

    private static (Dictionary<string, string> Updates, List<string> Removals, bool UpgradeToV3) Normalize(
        IcebergTableMetadata metadata, IReadOnlyDictionary<string, string>? updates, IReadOnlyList<string>? removals)
    {
        bool hasUpdates = updates is { Count: > 0 };
        bool hasRemovals = removals is { Count: > 0 };
        if (hasUpdates == hasRemovals)
            throw new ArgumentException("Provide either property updates or property removals.");
        var cleanUpdates = new Dictionary<string, string>(StringComparer.Ordinal);
        var cleanRemovals = new List<string>();
        bool upgradeToV3 = false;
        if (hasUpdates)
        {
            ValidateWritableProperties(updates, allowFormatVersion: true);
            foreach (var (key, value) in updates!)
            {
                if (key == "format-version")
                {
                    if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out int target))
                        throw new ArgumentException("Iceberg format-version must be 2 or 3.");
                    IcebergFormatUpgrade.RejectDowngrade(metadata.FormatVersion, target);
                    if (target == 3) upgradeToV3 = true;
                    continue;
                }
                cleanUpdates[key] = value;
            }
        }
        else
        {
            if (removals!.Count > MaxEntries)
                throw new ArgumentException($"At most {MaxEntries} Iceberg property removals are supported.");
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var key in removals)
            {
                ValidateKey(key, allowFormatVersion: false);
                if (seen.Add(key)) cleanRemovals.Add(key);
            }
        }
        return (cleanUpdates, cleanRemovals, upgradeToV3);
    }

    private static void ValidateKey(string key, bool allowFormatVersion)
    {
        if (string.IsNullOrWhiteSpace(key) || key != key.Trim() ||
            System.Text.Encoding.UTF8.GetByteCount(key) > MaxKeyBytes || key.Any(char.IsControl))
            throw new ArgumentException("Invalid Iceberg table property key.");
        if (key == "format-version")
        {
            if (!allowFormatVersion)
                throw new ArgumentException("Iceberg property 'format-version' cannot be removed.");
            return;
        }
        if (key.StartsWith("encryption.", StringComparison.OrdinalIgnoreCase) ||
            key is "write.data.path" or "write.metadata.path" or "write.location-provider.impl" or
                "table_type" or "metadata_location" or "previous_metadata_location" or "schema.name-mapping.default")
            throw new UnauthorizedAccessException($"Iceberg table property '{key}' is reserved and cannot be modified.");
    }
}
