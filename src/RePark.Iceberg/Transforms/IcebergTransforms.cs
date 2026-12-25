using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.RegularExpressions;

namespace QEngine.Iceberg;

/// <summary>
/// Iceberg v2 primitive transforms. Null inputs produce null. Source values use the same CLR and
/// epoch-day/microsecond representations as <see cref="IcebergSingleValue"/>. Integer truncation
/// preserves the Java implementation's signed wraparound at the minimum representable value.
/// </summary>
public static class IcebergTransforms
{
    public static object? Apply(string transform, string sourceType, object? value)
    {
        ArgumentNullException.ThrowIfNull(transform);
        var type = IcebergPrimitiveType.Parse(sourceType);
        switch (transform)
        {
            case "identity":
                if (value is not null) _ = IcebergSingleValue.Encode(type, value);
                return value;
            case "void": return null;
            case "year": return Temporal(type, value, "year");
            case "month": return Temporal(type, value, "month");
            case "day": return Temporal(type, value, "day");
            case "hour": return Temporal(type, value, "hour");
        }
        var match = Regex.Match(transform, @"^(bucket|truncate)\[([0-9]+)\]$", RegexOptions.CultureInvariant);
        if (!match.Success || !int.TryParse(match.Groups[2].Value, CultureInfo.InvariantCulture, out var parameter))
            throw new NotSupportedException($"Unsupported Iceberg transform '{transform}'.");
        return match.Groups[1].Value == "bucket" ? Bucket(type, value, parameter) : Truncate(type, value, parameter);
    }

    public static int? Bucket(string sourceType, object? value, int buckets) => Bucket(IcebergPrimitiveType.Parse(sourceType), value, buckets);

    private static int? Bucket(IcebergPrimitiveType type, object? value, int buckets)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(buckets);
        ValidateBucketType(type);
        return value is null ? null : (BucketHash(type, value) & int.MaxValue) % buckets;
    }

    /// <summary>32-bit Murmur3 x86 hash with seed zero, before masking the sign bit for bucket assignment.</summary>
    public static int BucketHash(string sourceType, object value) => BucketHash(IcebergPrimitiveType.Parse(sourceType), value);

    private static int BucketHash(IcebergPrimitiveType type, object value)
    {
        ArgumentNullException.ThrowIfNull(value);
        ValidateBucketType(type);
        if (type.Name is "int" or "date")
        {
            // Iceberg hashes int/date by sign-extending to long, to preserve int -> long promotions.
            Span<byte> encoded = stackalloc byte[8];
            BinaryPrimitives.WriteInt64LittleEndian(encoded, IcebergSingleValue.IntValue(value));
            return Murmur3(encoded);
        }
        return Murmur3(IcebergSingleValue.Encode(type, value));
    }

    public static object? Truncate(string sourceType, object? value, int width) => Truncate(IcebergPrimitiveType.Parse(sourceType), value, width);

    private static object? Truncate(IcebergPrimitiveType type, object? value, int width)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(width);
        if (type.Precision.HasValue)
        {
            if (value is null) return null;
            var number = IcebergSingleValue.DecimalValue(type, value);
            var remainder = number.UnscaledValue % width;
            if (remainder.Sign < 0) remainder += width;
            return new IcebergDecimal(number.UnscaledValue - remainder, number.Scale);
        }
        if (type.Name is not ("int" or "long" or "string" or "binary"))
            throw new NotSupportedException($"Truncate does not support Iceberg type '{type}'.");
        if (value is null) return null;
        switch (type.Name)
        {
            case "int":
            {
                var number = IcebergSingleValue.IntValue(value);
                var remainder = number % width;
                if (remainder < 0) remainder += width;
                return unchecked(number - remainder);
            }
            case "long":
            {
                var number = IcebergSingleValue.LongValue(value);
                var remainder = number % width;
                if (remainder < 0) remainder += width;
                return unchecked(number - remainder);
            }
            case "string":
            {
                if (value is not string text) throw new ArgumentException("Expected a CLR string value.", nameof(value));
                _ = IcebergSingleValue.Encode(type, text); // Reject malformed UTF-16 instead of substituting invalid characters.
                var position = 0;
                var count = 0;
                foreach (var rune in text.EnumerateRunes())
                {
                    if (count++ == width) break;
                    position += rune.Utf16SequenceLength;
                }
                return text[..position];
            }
            default:
            {
                var bytes = IcebergSingleValue.Bytes(value);
                return bytes[..Math.Min(width, bytes.Length)];
            }
        }
    }

    public static int? Year(string sourceType, object? value) => Temporal(IcebergPrimitiveType.Parse(sourceType), value, "year");
    public static int? Month(string sourceType, object? value) => Temporal(IcebergPrimitiveType.Parse(sourceType), value, "month");
    public static int? Day(string sourceType, object? value) => Temporal(IcebergPrimitiveType.Parse(sourceType), value, "day");
    public static int? Hour(string sourceType, object? value) => Temporal(IcebergPrimitiveType.Parse(sourceType), value, "hour");

    private static int? Temporal(IcebergPrimitiveType type, object? value, string transform)
    {
        if (type.Name is not ("date" or "timestamp" or "timestamptz" or "timestamp_ns" or "timestamptz_ns") || transform == "hour" && type.Name == "date")
            throw new NotSupportedException($"Transform '{transform}' does not support Iceberg type '{type}'.");
        if (value is null) return null;
        bool nanos = type.Name is "timestamp_ns" or "timestamptz_ns";
        long dayDivisor = nanos ? 86_400_000_000_000L : 86_400_000_000L;
        long hourDivisor = nanos ? 3_600_000_000_000L : 3_600_000_000L;
        var days = type.Name == "date" ? IcebergSingleValue.IntValue(value) : FloorDivide(IcebergSingleValue.LongValue(value), dayDivisor);
        if (transform == "day") return checked((int)days);
        if (transform == "hour") return unchecked((int)FloorDivide(IcebergSingleValue.LongValue(value), hourDivisor));
        var (year, month) = CivilYearMonth(days);
        return transform == "year" ? checked((int)(year - 1970)) : checked((int)((year - 1970) * 12 + month - 1));
    }

    private static long FloorDivide(long value, long divisor)
    {
        var quotient = value / divisor;
        return value % divisor < 0 ? quotient - 1 : quotient;
    }

    // Gregorian conversion over the full Iceberg day range, without DateTime's 1..9999 year limitation.
    private static (long Year, long Month) CivilYearMonth(long days)
    {
        var adjusted = days + 719468;
        var era = FloorDivide(adjusted, 146097);
        var dayOfEra = adjusted - era * 146097;
        var yearOfEra = (dayOfEra - dayOfEra / 1460 + dayOfEra / 36524 - dayOfEra / 146096) / 365;
        var year = yearOfEra + era * 400;
        var dayOfYear = dayOfEra - (365 * yearOfEra + yearOfEra / 4 - yearOfEra / 100);
        var monthPosition = (5 * dayOfYear + 2) / 153;
        var month = monthPosition + (monthPosition < 10 ? 3 : -9);
        if (month <= 2) year++;
        return (year, month);
    }

    private static void ValidateBucketType(IcebergPrimitiveType type)
    {
        if (!type.Precision.HasValue && !type.Length.HasValue && type.Name is not ("int" or "long" or "date" or "time" or "timestamp" or "timestamptz" or "timestamp_ns" or "timestamptz_ns" or "string" or "uuid" or "binary"))
            throw new NotSupportedException($"Bucket does not support Iceberg type '{type}'.");
    }

    private static int Murmur3(ReadOnlySpan<byte> data)
    {
        const uint c1 = 0xcc9e2d51;
        const uint c2 = 0x1b873593;
        uint hash = 0;
        var alignedLength = data.Length & ~3;
        for (var index = 0; index < alignedLength; index += 4)
        {
            var block = BinaryPrimitives.ReadUInt32LittleEndian(data[index..]);
            block *= c1;
            block = BitOperations.RotateLeft(block, 15);
            block *= c2;
            hash ^= block;
            hash = BitOperations.RotateLeft(hash, 13);
            hash = hash * 5 + 0xe6546b64;
        }
        uint tail = 0;
        for (var index = data.Length - 1; index >= alignedLength; index--)
            tail = (tail << 8) | data[index];
        if (data.Length != alignedLength)
        {
            tail *= c1;
            tail = BitOperations.RotateLeft(tail, 15);
            tail *= c2;
            hash ^= tail;
        }
        hash ^= (uint)data.Length;
        hash ^= hash >> 16;
        hash *= 0x85ebca6b;
        hash ^= hash >> 13;
        hash *= 0xc2b2ae35;
        hash ^= hash >> 16;
        return unchecked((int)hash);
    }
}
