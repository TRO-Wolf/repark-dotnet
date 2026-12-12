using System.Buffers.Binary;
using System.Text;

namespace QEngine.Iceberg;

internal sealed class AvroBinaryDecoder(byte[] data, IcebergManifestReadOptions options, CancellationToken cancellationToken)
{
    private static readonly UTF8Encoding Utf8 = new(false, true);
    public int Position { get; private set; }
    public int Remaining => data.Length - Position;

    public object? Read(AvroSchema schema, int depth = 0)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (depth >= options.MaxSchemaDepth) throw new InvalidDataException("Avro datum nesting exceeds its limit.");
        switch (schema.Kind)
        {
            case "null": return null;
            case "boolean":
                byte boolean = Byte();
                return boolean <= 1 ? boolean == 1 : throw new InvalidDataException("Invalid Avro boolean.");
            case "int":
                long integer = Long();
                return integer is >= int.MinValue and <= int.MaxValue ? (int)integer : throw new InvalidDataException("Avro int overflow.");
            case "long": return Long();
            case "float": return BitConverter.Int32BitsToSingle(BinaryPrimitives.ReadInt32LittleEndian(Bytes(4)));
            case "double": return BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(Bytes(8)));
            case "bytes": return Bytes(ValueLength()).ToArray();
            case "string": return String();
            case "fixed":
                if (schema.Size > options.MaxValueBytes) throw new InvalidDataException("Avro fixed value exceeds its limit.");
                return Bytes(schema.Size).ToArray();
            case "enum":
                long symbol = Long();
                return symbol >= 0 && symbol < schema.Symbols.Length ? schema.Symbols[symbol] : throw new InvalidDataException("Invalid Avro enum index.");
            case "union":
                long branch = Long();
                if (branch < 0 || branch >= schema.Branches.Count) throw new InvalidDataException("Invalid Avro union branch.");
                return Read(schema.Branches[(int)branch], depth + 1);
            case "record":
                var values = new object?[schema.Fields.Count];
                for (int i = 0; i < values.Length; ++i) values[i] = Read(schema.Fields[i].Schema, depth + 1);
                return new AvroRecord(schema, values);
            case "array":
                List<object?> items = [];
                ReadCollection(() => items.Add(Read(schema.Items!, depth + 1)));
                return items;
            case "map":
                Dictionary<string, object?> map = new(StringComparer.Ordinal);
                ReadCollection(() =>
                {
                    string key = String();
                    if (!map.TryAdd(key, Read(schema.Items!, depth + 1))) throw new InvalidDataException("Duplicate Avro map key.");
                });
                return map;
            default: throw new NotSupportedException($"Unsupported Avro type '{schema.Kind}'.");
        }
    }

    private void ReadCollection(Action readItem)
    {
        long total = 0;
        for (long count = Long(); count != 0; count = Long())
        {
            int end = -1;
            if (count < 0)
            {
                if (count == long.MinValue) throw new InvalidDataException("Invalid Avro collection count.");
                count = -count;
                long blockSize = Long();
                if (blockSize < 0 || blockSize > Remaining) throw new InvalidDataException("Invalid Avro collection block size.");
                end = Position + (int)blockSize;
            }
            if (count > options.MaxCollectionItems - total) throw new InvalidDataException("Avro collection exceeds its item limit.");
            total += count;
            for (long i = 0; i < count; ++i) readItem();
            if (end >= 0 && Position != end) throw new InvalidDataException("Avro collection block size mismatch.");
        }
    }

    public long Long()
    {
        ulong value = 0;
        for (int shift = 0; shift < 70; shift += 7)
        {
            byte next = Byte();
            if (shift == 63 && (next & 0xfe) != 0) throw new InvalidDataException("Avro integer overflow.");
            value |= (ulong)(next & 0x7f) << shift;
            if ((next & 0x80) == 0) return (long)(value >> 1) ^ -((long)value & 1);
        }
        throw new InvalidDataException("Invalid Avro integer.");
    }

    private int ValueLength()
    {
        long size = Long();
        if (size < 0 || size > options.MaxValueBytes || size > Remaining) throw new InvalidDataException("Avro value length exceeds its limit or available data.");
        return (int)size;
    }

    private string String()
    {
        try { return Utf8.GetString(Bytes(ValueLength())); }
        catch (DecoderFallbackException error) { throw new InvalidDataException("Invalid Avro UTF-8 string.", error); }
    }

    private byte Byte() => Position < data.Length ? data[Position++] : throw new InvalidDataException("Truncated Avro datum.");
    private ReadOnlySpan<byte> Bytes(int count)
    {
        if (count > Remaining) throw new InvalidDataException("Truncated Avro datum.");
        var bytes = data.AsSpan(Position, count);
        Position += count;
        return bytes;
    }
}
