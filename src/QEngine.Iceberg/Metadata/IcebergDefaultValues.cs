using System.Globalization;
using System.Numerics;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace QEngine.Iceberg;

/// <summary>Iceberg v3 Appendix D JSON single-value default validation and decoding.</summary>
public static class IcebergDefaultValues
{
    private static readonly Regex TimePattern = new(
        @"^(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?$", RegexOptions.CultureInvariant);
    private static readonly Regex TimestampPattern = new(
        @"^(\d{4}-\d{2}-\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})?$",
        RegexOptions.CultureInvariant);

    public static object? Decode(IcebergType type, JsonElement value)
    {
        ArgumentNullException.ThrowIfNull(type);
        return DecodeCore(type, value, required: false);
    }

    public static void Validate(IcebergType type, JsonElement value, bool required)
    {
        ArgumentNullException.ThrowIfNull(type);
        _ = DecodeCore(type, value, required);
    }

    private static object? DecodeCore(IcebergType type, JsonElement value, bool required)
    {
        if (value.ValueKind == JsonValueKind.Null)
        {
            if (required) throw new InvalidDataException("Required Iceberg field cannot have a null default value.");
            return null;
        }
        return type switch
        {
            IcebergPrimitiveType p => DecodePrimitive(p, value),
            IcebergStructType s => DecodeStruct(s, value),
            IcebergListType l => DecodeList(l, value),
            IcebergMapType m => DecodeMap(m, value),
            _ => throw new NotSupportedException($"Unsupported default value type '{type}'.")
        };
    }

    private static object? DecodePrimitive(IcebergPrimitiveType type, JsonElement value)
    {
        if (type.Precision is { } precision)
        {
            if (value.ValueKind != JsonValueKind.String)
                throw new InvalidDataException("Iceberg JSON decimal default must be a string.");
            var dec = IcebergDecimal.Parse(value.GetString()!);
            if (dec.Scale != type.Scale!.Value || BigInteger.Abs(dec.UnscaledValue) >= BigInteger.Pow(10, precision))
                throw new InvalidDataException($"Decimal default '{value.GetString()}' does not match '{type}'.");
            return dec;
        }
        if (type.Length is { } fixedLen)
        {
            byte[] bytes = DecodeHex(value, type.Name);
            if (bytes.Length != fixedLen)
                throw new InvalidDataException($"Fixed default length {bytes.Length} does not match '{type}'.");
            return bytes;
        }
        return type.Name switch
        {
            "unknown" or "variant" or "geometry" or "geography" =>
                throw new InvalidDataException($"Iceberg '{type.Name}' default value must be null."),
            "boolean" => value.ValueKind is JsonValueKind.True or JsonValueKind.False
                ? value.GetBoolean() : throw Error(type),
            "int" => value.ValueKind == JsonValueKind.Number && value.TryGetInt32(out int i) ? i : throw Error(type),
            "long" => value.ValueKind == JsonValueKind.Number && value.TryGetInt64(out long l) ? l : throw Error(type),
            "float" => value.ValueKind == JsonValueKind.Number && value.TryGetSingle(out float f) && float.IsFinite(f) ? f : throw Error(type),
            "double" => value.ValueKind == JsonValueKind.Number && value.TryGetDouble(out double d) && double.IsFinite(d) ? d : throw Error(type),
            "string" => value.ValueKind == JsonValueKind.String ? value.GetString()! : throw Error(type),
            "uuid" => value.ValueKind == JsonValueKind.String && Guid.TryParseExact(value.GetString(), "D", out var g) ? g : throw Error(type),
            "binary" => DecodeHex(value, "binary"),
            "date" => ParseDate(value),
            "time" => ParseTimeMicros(value),
            "timestamp" => ParseTimestamp(value, expectZone: false, nanos: false),
            "timestamptz" => ParseTimestamp(value, expectZone: true, nanos: false),
            "timestamp_ns" => ParseTimestamp(value, expectZone: false, nanos: true),
            "timestamptz_ns" => ParseTimestamp(value, expectZone: true, nanos: true),
            _ when type.Name.StartsWith("geometry(", StringComparison.Ordinal) ||
                   type.Name.StartsWith("geography(", StringComparison.Ordinal) =>
                throw new InvalidDataException($"Iceberg '{type.Name}' default value must be null."),
            _ => throw new NotSupportedException($"Unsupported default value type '{type}'.")
        };
    }

    private static IReadOnlyDictionary<int, object?> DecodeStruct(IcebergStructType type, JsonElement value)
    {
        if (value.ValueKind != JsonValueKind.Object)
            throw new InvalidDataException("Iceberg JSON struct default must be an object keyed by field ID.");
        var byId = type.Fields.ToDictionary(f => f.Id);
        var result = new Dictionary<int, object?>();
        foreach (var prop in value.EnumerateObject())
        {
            if (!int.TryParse(prop.Name, NumberStyles.None, CultureInfo.InvariantCulture, out int id) || !byId.TryGetValue(id, out var field))
                throw new InvalidDataException($"Unknown field ID '{prop.Name}' in struct default.");
            if (!result.TryAdd(id, DecodeCore(field.Type, prop.Value, field.Required)))
                throw new InvalidDataException($"Duplicate field ID '{prop.Name}' in struct default.");
        }
        foreach (var field in type.Fields)
            if (field.Required && !result.ContainsKey(field.Id))
                throw new InvalidDataException($"Missing required field {field.Id} in struct default.");
        return result;
    }

    private static IReadOnlyList<object?> DecodeList(IcebergListType type, JsonElement value)
    {
        if (value.ValueKind != JsonValueKind.Array)
            throw new InvalidDataException("Iceberg JSON list default must be an array.");
        var items = new List<object?>();
        foreach (var item in value.EnumerateArray())
            items.Add(DecodeCore(type.ElementType, item, type.ElementRequired));
        return items;
    }

    private static IReadOnlyList<(object Key, object? Value)> DecodeMap(IcebergMapType type, JsonElement value)
    {
        if (value.ValueKind != JsonValueKind.Object ||
            !value.TryGetProperty("keys", out var keys) || keys.ValueKind != JsonValueKind.Array ||
            !value.TryGetProperty("values", out var values) || values.ValueKind != JsonValueKind.Array ||
            keys.GetArrayLength() != values.GetArrayLength())
            throw new InvalidDataException("Iceberg JSON map default requires equal-length 'keys' and 'values' arrays.");
        var pairs = new List<(object, object?)>(keys.GetArrayLength());
        for (int i = 0; i < keys.GetArrayLength(); i++)
            pairs.Add((DecodeCore(type.KeyType, keys[i], required: true)!, DecodeCore(type.ValueType, values[i], type.ValueRequired)));
        return pairs;
    }

    private static byte[] DecodeHex(JsonElement value, string typeName)
    {
        if (value.ValueKind != JsonValueKind.String)
            throw new InvalidDataException($"Iceberg JSON {typeName} default must be a hex string.");
        try { return Convert.FromHexString(value.GetString()!); }
        catch (FormatException ex) { throw new InvalidDataException($"Invalid hex encoding in {typeName} default.", ex); }
    }

    private static int ParseDate(JsonElement value)
    {
        if (value.ValueKind != JsonValueKind.String ||
            !DateOnly.TryParseExact(value.GetString(), "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var date))
            throw new InvalidDataException("Iceberg JSON date default must use YYYY-MM-DD.");
        return date.DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;
    }

    private static long ParseTimeMicros(JsonElement value)
    {
        if (value.ValueKind != JsonValueKind.String) throw new InvalidDataException("Invalid Iceberg time default.");
        var m = TimePattern.Match(value.GetString()!);
        if (!m.Success) throw new InvalidDataException("Invalid Iceberg time default format.");
        int h = int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture);
        int min = int.Parse(m.Groups[2].Value, CultureInfo.InvariantCulture);
        int s = int.Parse(m.Groups[3].Value, CultureInfo.InvariantCulture);
        if (h > 23 || min > 59 || s > 59) throw new InvalidDataException("Out-of-range Iceberg time default.");
        long frac = m.Groups[4].Success ? long.Parse(m.Groups[4].Value.PadRight(6, '0'), CultureInfo.InvariantCulture) : 0;
        return ((h * 3600L + min * 60L + s) * 1_000_000L) + frac;
    }

    private static long ParseTimestamp(JsonElement value, bool expectZone, bool nanos)
    {
        if (value.ValueKind != JsonValueKind.String) throw new InvalidDataException("Invalid Iceberg timestamp default.");
        var m = TimestampPattern.Match(value.GetString()!);
        if (!m.Success) throw new InvalidDataException("Invalid Iceberg timestamp default format.");
        bool hasZone = m.Groups[6].Success;
        if (expectZone != hasZone)
            throw new InvalidDataException(expectZone ? "Timestamptz default requires a UTC/offset zone." : "Local timestamp default cannot include a timezone.");
        if (!DateOnly.TryParseExact(m.Groups[1].Value, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var date))
            throw new InvalidDataException("Invalid date component in timestamp default.");
        int h = int.Parse(m.Groups[2].Value, CultureInfo.InvariantCulture);
        int min = int.Parse(m.Groups[3].Value, CultureInfo.InvariantCulture);
        int s = int.Parse(m.Groups[4].Value, CultureInfo.InvariantCulture);
        if (h > 23 || min > 59 || s > 59) throw new InvalidDataException("Out-of-range time component in timestamp default.");
        string fracText = m.Groups[5].Success ? m.Groups[5].Value : "";
        if (!nanos && fracText.Length > 6) throw new InvalidDataException("Microsecond timestamp default exceeds 6 fractional digits.");
        long offsetSeconds = 0;
        if (hasZone && m.Groups[6].Value != "Z")
        {
            string z = m.Groups[6].Value;
            int zh = int.Parse(z.AsSpan(1, 2), CultureInfo.InvariantCulture);
            int zm = int.Parse(z.AsSpan(4, 2), CultureInfo.InvariantCulture);
            if (zh > 23 || zm > 59)
                throw new InvalidDataException("Out-of-range timezone offset in timestamp default.");
            offsetSeconds = (z[0] == '+' ? 1 : -1) * (zh * 3600L + zm * 60L);
        }
        try
        {
            long epochDays = date.DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber;
            long totalSeconds = checked(epochDays * 86_400L + h * 3600L + min * 60L + s - offsetSeconds);
            if (nanos)
            {
                long ns = fracText.Length == 0 ? 0 : long.Parse(fracText.PadRight(9, '0'), CultureInfo.InvariantCulture);
                return checked(totalSeconds * 1_000_000_000L + ns);
            }
            long us = fracText.Length == 0 ? 0 : long.Parse(fracText.PadRight(6, '0'), CultureInfo.InvariantCulture);
            return checked(totalSeconds * 1_000_000L + us);
        }
        catch (OverflowException ex)
        {
            throw new InvalidDataException("Iceberg timestamp default overflows 64-bit representation.", ex);
        }
    }

    private static InvalidDataException Error(IcebergType type) =>
        new($"JSON default value does not match Iceberg type '{type}'.");
}
