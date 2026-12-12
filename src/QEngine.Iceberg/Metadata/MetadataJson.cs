using System.Collections.ObjectModel;
using System.Text.Json;

namespace QEngine.Iceberg;

internal static class MetadataJson
{
    internal static void ValidateTree(JsonElement element)
    {
        if (element.ValueKind == JsonValueKind.Object)
        {
            var names = new HashSet<string>(StringComparer.Ordinal);
            foreach (var property in element.EnumerateObject())
            {
                if (!names.Add(property.Name))
                    throw Error($"Duplicate JSON property '{property.Name}'.");
                if (names.Count > IcebergTableMetadata.MaxCollectionItems)
                    throw Error("Metadata object exceeds the property count limit.");
                ValidateTree(property.Value);
            }
        }
        else if (element.ValueKind == JsonValueKind.Array)
        {
            if (element.GetArrayLength() > IcebergTableMetadata.MaxCollectionItems)
                throw Error("Metadata array exceeds the item count limit.");
            foreach (var item in element.EnumerateArray()) ValidateTree(item);
        }
    }

    internal static InvalidDataException Error(string message) => new($"Invalid Iceberg metadata: {message}");
    internal static void Object(JsonElement value)
    {
        if (value.ValueKind != JsonValueKind.Object) throw Error("Expected a JSON object.");
    }
    internal static JsonElement Required(JsonElement obj, string key)
    {
        Object(obj);
        if (!obj.TryGetProperty(key, out var value) || value.ValueKind == JsonValueKind.Null)
            throw Error($"Required field '{key}' is missing or null.");
        return value;
    }
    internal static JsonElement? Optional(JsonElement obj, string key)
    {
        Object(obj);
        return obj.TryGetProperty(key, out var value) && value.ValueKind != JsonValueKind.Null ? value : null;
    }
    internal static string String(JsonElement value)
    {
        if (value.ValueKind != JsonValueKind.String) throw Error("Expected a JSON string.");
        return value.GetString()!;
    }
    internal static string Text(JsonElement obj, string key, bool allowEmpty = false)
    {
        var text = String(Required(obj, key));
        if ((!allowEmpty && string.IsNullOrWhiteSpace(text)) || text.Any(char.IsControl))
            throw Error($"Field '{key}' contains an empty or invalid name/location.");
        return text;
    }
    internal static long Long(JsonElement value)
    {
        if (value.ValueKind != JsonValueKind.Number || !value.TryGetInt64(out var result))
            throw Error("Expected an exact 64-bit JSON integer.");
        return result;
    }
    internal static long Long(JsonElement obj, string key, long minimum = long.MinValue)
    {
        var result = Long(Required(obj, key));
        if (result < minimum) throw Error($"Field '{key}' must be at least {minimum}.");
        return result;
    }
    internal static long? OptionalLong(JsonElement obj, string key, long minimum = long.MinValue)
    {
        var value = Optional(obj, key);
        if (!value.HasValue) return null;
        var result = Long(value.Value);
        if (result < minimum) throw Error($"Field '{key}' must be at least {minimum}.");
        return result;
    }
    internal static int Int(JsonElement obj, string key, int minimum = 0)
    {
        var result = Long(obj, key, minimum);
        if (result > int.MaxValue) throw Error($"Field '{key}' exceeds the 32-bit integer range.");
        return (int)result;
    }
    internal static int? OptionalInt(JsonElement obj, string key, int minimum = 0)
    {
        var result = OptionalLong(obj, key, minimum);
        if (result > int.MaxValue) throw Error($"Field '{key}' exceeds the 32-bit integer range.");
        return (int?)result;
    }
    internal static bool Bool(JsonElement obj, string key)
    {
        var value = Required(obj, key);
        if (value.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
            throw Error($"Field '{key}' must be a JSON boolean.");
        return value.GetBoolean();
    }
    internal static IReadOnlyList<T> Array<T>(JsonElement array, Func<JsonElement, T> parse)
    {
        if (array.ValueKind != JsonValueKind.Array) throw Error("Expected a JSON array.");
        return System.Array.AsReadOnly(array.EnumerateArray().Select(parse).ToArray());
    }
    internal static IReadOnlyList<T> Array<T>(JsonElement obj, string key, Func<JsonElement, T> parse, bool required = false)
    {
        var value = required ? Required(obj, key) : Optional(obj, key);
        return value.HasValue ? Array(value.Value, parse) : System.Array.Empty<T>();
    }
    internal static IReadOnlyDictionary<string, string> StringMap(JsonElement? value)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        if (value.HasValue)
        {
            Object(value.Value);
            foreach (var property in value.Value.EnumerateObject()) result.Add(property.Name, String(property.Value));
        }
        return new ReadOnlyDictionary<string, string>(result);
    }
    internal static Dictionary<TKey, T> Index<TKey, T>(IEnumerable<T> values, Func<T, TKey> key, string kind) where TKey : notnull
    {
        var result = new Dictionary<TKey, T>();
        foreach (var value in values)
            if (!result.TryAdd(key(value), value)) throw Error($"Duplicate {kind} ID '{key(value)}'.");
        return result;
    }
}
