using System.Buffers.Binary;
using System.Text;

namespace QEngine.Iceberg;

internal sealed class AvroBinaryEncoder(Stream output, IcebergManifestReadOptions limits, CancellationToken cancellationToken)
{
    private static readonly UTF8Encoding Utf8 = new(false, true);

    public void Write(AvroSchema schema, object? value, int depth = 0)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (depth >= limits.MaxSchemaDepth) throw new InvalidDataException("Avro datum nesting exceeds its limit.");
        switch (schema.Kind)
        {
            case "null":
                if (value is not null) throw Invalid("null");
                break;
            case "boolean": output.WriteByte(value is bool boolean ? (byte)(boolean ? 1 : 0) : throw Invalid("boolean")); break;
            case "int": Long(value is int integer ? integer : throw Invalid("int")); break;
            case "long": Long(value is long longValue ? longValue : value is int small ? small : throw Invalid("long")); break;
            case "float":
            {
                Span<byte> buffer = stackalloc byte[4];
                BinaryPrimitives.WriteInt32LittleEndian(buffer, BitConverter.SingleToInt32Bits(value is float floatValue ? floatValue : throw Invalid("float")));
                output.Write(buffer);
                break;
            }
            case "double":
            {
                Span<byte> buffer = stackalloc byte[8];
                BinaryPrimitives.WriteInt64LittleEndian(buffer, BitConverter.DoubleToInt64Bits(value is double doubleValue ? doubleValue : throw Invalid("double")));
                output.Write(buffer);
                break;
            }
            case "string": String(value as string ?? throw Invalid("string")); break;
            case "bytes": Blob(value as byte[] ?? throw Invalid("bytes")); break;
            case "fixed":
                if (value is not byte[] bytes || bytes.Length != schema.Size || bytes.Length > limits.MaxValueBytes) throw Invalid("fixed");
                output.Write(bytes);
                break;
            case "union":
                // Iceberg's generated optional fields consistently use [null, value].
                int branch = value is null ? 0 : 1;
                if (schema.Branches.Count != 2 || schema.Branches[0].Kind != "null") throw Invalid("optional union");
                Long(branch);
                Write(schema.Branches[branch], value, depth + 1);
                break;
            case "record":
                if (value is not AvroRecord record || record.Values.Length != schema.Fields.Count) throw Invalid("record");
                for (int i = 0; i < schema.Fields.Count; ++i) Write(schema.Fields[i].Schema, record.Values[i], depth + 1);
                break;
            case "array":
                if (value is not List<object?> items || items.Count > limits.MaxCollectionItems) throw Invalid("array");
                if (items.Count > 0)
                {
                    Long(items.Count);
                    foreach (var item in items) Write(schema.Items!, item, depth + 1);
                }
                Long(0);
                break;
            default: throw new NotSupportedException($"Unsupported Avro writer type '{schema.Kind}'.");
        }
    }

    public void String(string value)
    {
        int length;
        try { length = Utf8.GetByteCount(value); }
        catch (EncoderFallbackException error) { throw new InvalidDataException("Invalid UTF-16 in Avro string.", error); }
        if (length > limits.MaxValueBytes) throw new InvalidDataException("Avro string exceeds its byte limit.");
        Long(length);
        output.Write(Utf8.GetBytes(value));
    }

    public void Blob(byte[] value)
    {
        if (value.Length > limits.MaxValueBytes) throw new InvalidDataException("Avro bytes exceed their limit.");
        Long(value.Length);
        output.Write(value);
    }

    public void Long(long value)
    {
        ulong encoded = (ulong)((value << 1) ^ (value >> 63));
        while (encoded >= 128) { output.WriteByte((byte)(encoded | 128)); encoded >>= 7; }
        output.WriteByte((byte)encoded);
    }

    private static InvalidDataException Invalid(string type) => new($"Invalid Avro {type} value.");
}

internal sealed class BoundedAvroBuffer(int maxBytes) : MemoryStream
{
    public override void Write(byte[] buffer, int offset, int count) { Check(count); base.Write(buffer, offset, count); }
    public override void Write(ReadOnlySpan<byte> buffer) { Check(buffer.Length); base.Write(buffer); }
    public override void WriteByte(byte value) { Check(1); base.WriteByte(value); }
    private void Check(int count)
    {
        if (count > maxBytes - Length) throw new InvalidDataException("Avro buffered block or record exceeds its limit.");
    }
}
