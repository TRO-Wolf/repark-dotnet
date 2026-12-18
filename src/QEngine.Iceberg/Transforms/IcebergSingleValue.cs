using System.Buffers.Binary;
using System.Numerics;
using System.Text;

namespace QEngine.Iceberg;

/// <summary>
/// Iceberg Appendix D primitive binary serialization. Dates use int epoch days; time and timestamps
/// use long microseconds. Local timestamps are wall-clock microseconds and never undergo zone conversion.
/// Decimal values use <see cref="IcebergDecimal"/> or an exactly representable CLR decimal.
/// </summary>
public static class IcebergSingleValue
{
    private static readonly UTF8Encoding Utf8 = new(false, true);

    public static byte[] Encode(string sourceType, object value) => Encode(IcebergPrimitiveType.Parse(sourceType), value);

    public static byte[] Encode(IcebergPrimitiveType type, object value)
    {
        ArgumentNullException.ThrowIfNull(type);
        ArgumentNullException.ThrowIfNull(value);
        if (type.Precision.HasValue) return DecimalValue(type, value).UnscaledValue.ToByteArray(isUnsigned: false, isBigEndian: true);
        if (type.Length.HasValue)
        {
            var bytes = Bytes(value);
            if (bytes.Length != type.Length.Value) throw new ArgumentException("Fixed value length does not match its Iceberg type.", nameof(value));
            return bytes;
        }
        var result = new byte[type.Name is "boolean" ? 1 : type.Name is "int" or "date" or "float" ? 4 : 8];
        switch (type.Name)
        {
            case "boolean": result[0] = value is bool boolean ? (byte)(boolean ? 1 : 0) : throw WrongValue(type); break;
            case "int": case "date": BinaryPrimitives.WriteInt32LittleEndian(result, IntValue(value)); break;
            case "long": case "timestamp": case "timestamptz": case "timestamp_ns": case "timestamptz_ns":
                BinaryPrimitives.WriteInt64LittleEndian(result, LongValue(value)); break;
            case "time":
            {
                var time = LongValue(value);
                if (time is < 0 or >= 86_400_000_000) throw new ArgumentOutOfRangeException(nameof(value), "Time must be microseconds within a day.");
                BinaryPrimitives.WriteInt64LittleEndian(result, time);
                break;
            }
            case "float":
                if (value is not float single) throw WrongValue(type);
                BinaryPrimitives.WriteInt32LittleEndian(result, float.IsNaN(single) ? 0x7fc00000 : BitConverter.SingleToInt32Bits(single));
                break;
            case "double":
                if (value is not double number) throw WrongValue(type);
                BinaryPrimitives.WriteInt64LittleEndian(result, double.IsNaN(number) ? 0x7ff8000000000000 : BitConverter.DoubleToInt64Bits(number));
                break;
            case "string": return value is string text ? Utf8.GetBytes(text) : throw WrongValue(type);
            case "uuid": return value is Guid guid ? guid.ToByteArray(bigEndian: true) : throw WrongValue(type);
            case "binary": case "variant": case "geometry": case "geography": return Bytes(value);
            default:
                if (type.Name.StartsWith("geometry(", StringComparison.Ordinal) || type.Name.StartsWith("geography(", StringComparison.Ordinal))
                    return Bytes(value);
                throw new NotSupportedException($"Unsupported single-value type '{type}'.");
        }
        return result;
    }

    public static object Decode(string sourceType, ReadOnlySpan<byte> bytes) => Decode(IcebergPrimitiveType.Parse(sourceType), bytes);

    public static object Decode(IcebergPrimitiveType type, ReadOnlySpan<byte> bytes)
    {
        ArgumentNullException.ThrowIfNull(type);
        if (type.Precision.HasValue)
        {
            if (bytes.IsEmpty) throw new InvalidDataException("An Iceberg decimal encoding cannot be empty.");
            var value = new IcebergDecimal(new BigInteger(bytes, isUnsigned: false, isBigEndian: true), type.Scale!.Value);
            return DecimalValue(type, value);
        }
        if (type.Length.HasValue)
        {
            RequireSize(bytes, type.Length.Value);
            return bytes.ToArray();
        }
        switch (type.Name)
        {
            case "boolean": RequireSize(bytes, 1); return bytes[0] != 0;
            case "int": case "date": RequireSize(bytes, 4); return BinaryPrimitives.ReadInt32LittleEndian(bytes);
            case "long": case "timestamp": case "timestamptz": case "timestamp_ns": case "timestamptz_ns":
                RequireSize(bytes, 8); return BinaryPrimitives.ReadInt64LittleEndian(bytes);
            case "time":
                RequireSize(bytes, 8);
                var time = BinaryPrimitives.ReadInt64LittleEndian(bytes);
                if (time is < 0 or >= 86_400_000_000) throw new InvalidDataException("Invalid Iceberg time encoding.");
                return time;
            case "float": RequireSize(bytes, 4); return BitConverter.Int32BitsToSingle(BinaryPrimitives.ReadInt32LittleEndian(bytes));
            case "double": RequireSize(bytes, 8); return BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(bytes));
            case "string":
                try { return Utf8.GetString(bytes); }
                catch (DecoderFallbackException ex) { throw new InvalidDataException("Invalid UTF-8 Iceberg value.", ex); }
            case "uuid": RequireSize(bytes, 16); return new Guid(bytes, bigEndian: true);
            case "binary": case "variant": case "geometry": case "geography": return bytes.ToArray();
            default:
                if (type.Name.StartsWith("geometry(", StringComparison.Ordinal) || type.Name.StartsWith("geography(", StringComparison.Ordinal))
                    return bytes.ToArray();
                throw new NotSupportedException($"Unsupported single-value type '{type}'.");
        }
    }

    internal static int IntValue(object value) => value is int number ? number : throw new ArgumentException("Expected a CLR int value.", nameof(value));
    internal static long LongValue(object value) => value switch
    {
        int integer => integer,
        long number => number,
        _ => throw new ArgumentException("Expected a CLR long or int value.", nameof(value))
    };
    internal static IcebergDecimal DecimalValue(IcebergPrimitiveType type, object value)
    {
        var number = value switch
        {
            IcebergDecimal exact => exact,
            decimal clr => IcebergDecimal.Parse(clr.ToString(System.Globalization.CultureInfo.InvariantCulture)),
            _ => throw WrongValue(type)
        };
        if (number.Scale != type.Scale) throw new ArgumentException("Decimal scale must match the Iceberg source type exactly.", nameof(value));
        if (BigInteger.Abs(number.UnscaledValue) >= BigInteger.Pow(10, type.Precision!.Value))
            throw new ArgumentOutOfRangeException(nameof(value), "Decimal value exceeds the Iceberg type precision.");
        return number;
    }
    internal static byte[] Bytes(object value) => value switch
    {
        byte[] bytes => bytes.ToArray(),
        ReadOnlyMemory<byte> bytes => bytes.ToArray(),
        Memory<byte> bytes => bytes.ToArray(),
        _ => throw new ArgumentException("Expected a binary byte array or memory value.", nameof(value))
    };
    private static ArgumentException WrongValue(IcebergPrimitiveType type) => new($"Value does not match Iceberg type '{type}'.", "value");
    private static void RequireSize(ReadOnlySpan<byte> bytes, int size)
    {
        if (bytes.Length != size) throw new InvalidDataException($"Iceberg value requires exactly {size} bytes; received {bytes.Length}.");
    }
}
