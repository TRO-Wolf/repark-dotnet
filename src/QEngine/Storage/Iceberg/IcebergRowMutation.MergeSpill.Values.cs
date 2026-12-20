using System.Buffers.Binary;
using System.Runtime.InteropServices;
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
                if (values[i] is { } value) size = checked(size + EncodedValueSize(value, types[i]));
            if (size > int.MaxValue) throw new StateLimitException("MERGE spill row exceeds its maximum encoded size.");
            return (int)size;
        }

        private static long EncodedValueSize(object value, IArrowType type) => type switch
        {
            Int8Type => 1L,
            Int16Type => 2L,
            Int32Type or Date32Type or FloatType => 4L,
            Int64Type or TimestampType or DoubleType => 8L,
            BooleanType => 1L,
            Decimal128Type => 16L,
            StringType => checked(4L + 2L * ((string)value).Length),
            BinaryType or FixedSizeBinaryType => checked(4L + ((byte[])value).Length),
            StructType st => EncodedStructSize((object?[])value, st),
            ListType lt => EncodedListSize((object?[])value, lt.ValueDataType),
            MapType mt => EncodedListSize((object?[])value, mt.KeyValueType),
            _ => throw new NotSupportedException($"Unsupported MERGE spill type '{type.Name}'.")
        };

        private static long EncodedStructSize(object?[] fields, StructType st)
        {
            long size = st.Fields.Count;
            for (int i = 0; i < st.Fields.Count; i++)
                if (fields[i] is { } v) size = checked(size + EncodedValueSize(v, st.Fields[i].DataType));
            return size;
        }

        private static long EncodedListSize(object?[] items, IArrowType elemType)
        {
            long size = checked(4L + items.Length);
            foreach (var item in items)
                if (item is { } v) size = checked(size + EncodedValueSize(v, elemType));
            return size;
        }

        private static byte[] Encode(object?[] values, IArrowType[] types, int size)
        {
            var result = new byte[size];
            int offset = 0;
            for (int i = 0; i < values.Length; i++)
            {
                if (values[i] is not { } value) { offset++; continue; }
                result[offset++] = 1;
                EncodeValue(result, ref offset, value, types[i]);
            }
            return result;
        }

        private static void EncodeValue(byte[] result, ref int offset, object value, IArrowType type)
        {
            var span = result.AsSpan(offset);
            switch (type)
            {
                case Int8Type:
                    result[offset++] = unchecked((byte)(sbyte)value); break;
                case Int16Type:
                    BinaryPrimitives.WriteInt16LittleEndian(span, (short)value); offset += 2; break;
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
                {
                    var text = (string)value;
                    BinaryPrimitives.WriteInt32LittleEndian(span, text.Length); offset += 4;
                    if (BitConverter.IsLittleEndian)
                    {
                        MemoryMarshal.AsBytes(text.AsSpan()).CopyTo(result.AsSpan(offset));
                        offset += text.Length * 2;
                    }
                    else
                    {
                        foreach (char character in text)
                        {
                            BinaryPrimitives.WriteUInt16LittleEndian(result.AsSpan(offset), character); offset += 2;
                        }
                    }
                    break;
                }
                case BinaryType or FixedSizeBinaryType:
                    var bytes = (byte[])value;
                    BinaryPrimitives.WriteInt32LittleEndian(span, bytes.Length); offset += 4;
                    bytes.CopyTo(result.AsSpan(offset)); offset += bytes.Length;
                    break;
                case StructType st:
                    var fields = (object?[])value;
                    for (int i = 0; i < st.Fields.Count; i++)
                    {
                        if (fields[i] is not { } fv) { offset++; continue; }
                        result[offset++] = 1;
                        EncodeValue(result, ref offset, fv, st.Fields[i].DataType);
                    }
                    break;
                case ListType lt:
                    EncodeList(result, ref offset, (object?[])value, lt.ValueDataType);
                    break;
                case MapType mt:
                    EncodeList(result, ref offset, (object?[])value, mt.KeyValueType);
                    break;
                default: throw new NotSupportedException($"Unsupported MERGE spill type '{type.Name}'.");
            }
        }

        private static void EncodeList(byte[] result, ref int offset, object?[] items, IArrowType elemType)
        {
            BinaryPrimitives.WriteInt32LittleEndian(result.AsSpan(offset), items.Length); offset += 4;
            foreach (var item in items)
            {
                if (item is not { } iv) { offset++; continue; }
                result[offset++] = 1;
                EncodeValue(result, ref offset, iv, elemType);
            }
        }

        private static object?[] Decode(byte[] bytes, IArrowType[] types)
        {
            var values = new object?[types.Length];
            int offset = 0;
            for (int i = 0; i < types.Length; i++)
            {
                if (bytes[offset++] == 0) continue;
                values[i] = DecodeValue(bytes, ref offset, types[i]);
            }
            return values;
        }

        private static object? DecodeValue(byte[] bytes, ref int offset, IArrowType type)
        {
            var span = bytes.AsSpan(offset);
            switch (type)
            {
                case Int8Type:
                    return unchecked((sbyte)bytes[offset++]);
                case Int16Type:
                    offset += 2; return BinaryPrimitives.ReadInt16LittleEndian(span);
                case Int32Type or Date32Type:
                    offset += 4; return BinaryPrimitives.ReadInt32LittleEndian(span);
                case Int64Type or TimestampType:
                    offset += 8; return BinaryPrimitives.ReadInt64LittleEndian(span);
                case FloatType:
                    offset += 4; return BitConverter.Int32BitsToSingle(BinaryPrimitives.ReadInt32LittleEndian(span));
                case DoubleType:
                    offset += 8; return BitConverter.Int64BitsToDouble(BinaryPrimitives.ReadInt64LittleEndian(span));
                case BooleanType:
                    return bytes[offset++] != 0;
                case Decimal128Type:
                    offset += 16; return BinaryPrimitives.ReadInt128LittleEndian(span);
                case StringType:
                {
                    int chars = BinaryPrimitives.ReadInt32LittleEndian(span); offset += 4;
                    string str = BitConverter.IsLittleEndian
                        ? new string(MemoryMarshal.Cast<byte, char>(bytes.AsSpan(offset, chars * 2)))
                        : string.Create(chars, (Bytes: bytes, Offset: offset), static (text, state) =>
                        {
                            for (int c = 0; c < text.Length; c++)
                                text[c] = (char)BinaryPrimitives.ReadUInt16LittleEndian(state.Bytes.AsSpan(state.Offset + 2 * c));
                        });
                    offset += checked(2 * chars);
                    return str;
                }
                case BinaryType or FixedSizeBinaryType:
                {
                    int length = BinaryPrimitives.ReadInt32LittleEndian(span); offset += 4;
                    byte[] copy = bytes.AsSpan(offset, length).ToArray(); offset += length;
                    return copy;
                }
                case StructType st:
                {
                    var fields = new object?[st.Fields.Count];
                    for (int i = 0; i < st.Fields.Count; i++)
                    {
                        if (bytes[offset++] == 0) continue;
                        fields[i] = DecodeValue(bytes, ref offset, st.Fields[i].DataType);
                    }
                    return fields;
                }
                case ListType lt:
                    return DecodeList(bytes, ref offset, lt.ValueDataType);
                case MapType mt:
                    return DecodeList(bytes, ref offset, mt.KeyValueType);
                default: throw new InvalidDataException($"Unsupported MERGE spill type '{type.Name}'.");
            }
        }

        private static object?[] DecodeList(byte[] bytes, ref int offset, IArrowType elemType)
        {
            int count = BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(offset)); offset += 4;
            var items = new object?[count];
            for (int i = 0; i < count; i++)
            {
                if (bytes[offset++] == 0) continue;
                items[i] = DecodeValue(bytes, ref offset, elemType);
            }
            return items;
        }
    }
}
