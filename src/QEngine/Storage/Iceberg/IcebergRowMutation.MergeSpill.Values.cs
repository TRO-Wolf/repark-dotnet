using System.Buffers.Binary;
using Apache.Arrow.Types;

namespace QEngine;

public static partial class IcebergRowMutation
{
    internal sealed partial class MergeSpill
    {
        private static int EncodedSize(object?[] values, IArrowType[] types)
        {
            if (values.Length != types.Length) throw new ArgumentException("MERGE spill value width differs from its schema.");
            long size = values.Length;
            for (int i = 0; i < values.Length; i++)
            {
                if (values[i] is not { } value) continue;
                size = checked(size + (types[i] switch
                {
                    Int32Type or Date32Type or FloatType => 4L,
                    Int64Type or TimestampType or DoubleType => 8L,
                    BooleanType => 1L,
                    Decimal128Type => 16L,
                    StringType => checked(4L + 2L * ((string)value).Length),
                    BinaryType => checked(4L + ((byte[])value).Length),
                    _ => throw new NotSupportedException($"Unsupported MERGE spill type '{types[i].Name}'.")
                }));
            }
            if (size > int.MaxValue) throw new StateLimitException("MERGE spill row exceeds its maximum encoded size.");
            return (int)size;
        }

        private static byte[] Encode(object?[] values, IArrowType[] types, int size)
        {
            var result = new byte[size];
            int offset = 0;
            for (int i = 0; i < values.Length; i++)
            {
                if (values[i] is not { } value) { offset++; continue; }
                result[offset++] = 1;
                var span = result.AsSpan(offset);
                switch (types[i])
                {
                    case Int32Type or Date32Type:
                        BinaryPrimitives.WriteInt32LittleEndian(span, (int)value); offset += 4; break;
                    case Int64Type or TimestampType:
                        BinaryPrimitives.WriteInt64LittleEndian(span, (long)value); offset += 8; break;
                    case FloatType:
                        BinaryPrimitives.WriteInt32LittleEndian(span, BitConverter.SingleToInt32Bits((float)value)); offset += 4; break;
                    case DoubleType:
                        BinaryPrimitives.WriteInt64LittleEndian(span, BitConverter.DoubleToInt64Bits((double)value)); offset += 8; break;
                    case BooleanType:
                        result[offset++] = (bool)value ? (byte)1 : (byte)0; break;
                    case Decimal128Type:
                        BinaryPrimitives.WriteInt128LittleEndian(span, (Int128)value); offset += 16; break;
                    case StringType:
                        var text = (string)value;
                        BinaryPrimitives.WriteInt32LittleEndian(span, text.Length); offset += 4;
                        foreach (char character in text)
                        {
                            BinaryPrimitives.WriteUInt16LittleEndian(result.AsSpan(offset), character); offset += 2;
                        }
                        break;
                    case BinaryType:
                        var bytes = (byte[])value;
                        BinaryPrimitives.WriteInt32LittleEndian(span, bytes.Length); offset += 4;
                        bytes.CopyTo(result.AsSpan(offset)); offset += bytes.Length;
                        break;
                    default: throw new NotSupportedException($"Unsupported MERGE spill type '{types[i].Name}'.");
                }
            }
            return result;
        }

        private static object?[] Decode(byte[] bytes, IArrowType[] types)
        {
            var values = new object?[types.Length];
            int offset = 0;
            for (int i = 0; i < types.Length; i++)
            {
                if (bytes[offset++] == 0) continue;
                var span = bytes.AsSpan(offset);
                switch (types[i])
                {
                    case Int32Type or Date32Type:
                        values[i] = BinaryPrimitives.ReadInt32LittleEndian(span); offset += 4; break;
                    case Int64Type or TimestampType:
                        values[i] = BinaryPrimitives.ReadInt64LittleEndian(span); offset += 8; break;
                    case FloatType:
                        values[i] = BitConverter.Int32BitsToSingle(BinaryPrimitives.ReadInt32LittleEndian(span)); offset += 4; break;
                    case DoubleType:
                        values[i] = BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(span)); offset += 8; break;
                    case BooleanType:
                        values[i] = bytes[offset++] != 0; break;
                    case Decimal128Type:
                        values[i] = BinaryPrimitives.ReadInt128LittleEndian(span); offset += 16; break;
                    case StringType:
                        int chars = BinaryPrimitives.ReadInt32LittleEndian(span); offset += 4;
                        values[i] = string.Create(chars, (Bytes: bytes, Offset: offset), static (text, state) =>
                        {
                            for (int c = 0; c < text.Length; c++)
                                text[c] = (char)BinaryPrimitives.ReadUInt16LittleEndian(state.Bytes.AsSpan(state.Offset + 2 * c));
                        });
                        offset += checked(2 * chars);
                        break;
                    case BinaryType:
                        int length = BinaryPrimitives.ReadInt32LittleEndian(span); offset += 4;
                        values[i] = bytes.AsSpan(offset, length).ToArray(); offset += length;
                        break;
                    default: throw new InvalidDataException($"Unsupported MERGE spill type '{types[i].Name}'.");
                }
            }
            return values;
        }
    }
}
