using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

public static partial class IcebergDataWriter
{
    // Struct children must mask absent parents before reading source values. Build
    // owned Arrow buffers directly: boxing each cell or decoding/re-encoding text
    // adds substantial allocation, and hidden invalid UTF-8 must never be decoded.
    private static IArrowArray NormalizeMaskedPrimitive(Binding binding, IArrowArray? source, int offset, int length,
        bool[] parents, CancellationToken token, int[]? indices)
    {
        if (binding.Arrow.DataType is NullType)
            return new NullArray(length);
        if (binding.Arrow.DataType is StringType or BinaryType)
            return NormalizeMaskedVariable(binding, source as BinaryArray, offset, length, parents, token, indices);
        if (binding.Iceberg.Type.Name == "variant" && binding.Arrow.DataType is StructType variantOut)
        {
            var metaBuilder = new BinaryArray.Builder();
            var valBuilder = new BinaryArray.Builder();
            var varValidity = new ArrowBuffer.BitmapBuilder();
            varValidity.Reserve(length);
            int varNulls = 0;
            ReadOnlySpan<byte> emptyMeta = [0x01, 0x00, 0x00];
            var srcStruct = source as StructArray;
            var srcBin = source as BinaryArray;
            int metaIdx = srcStruct is not null ? ((StructType)srcStruct.Data.DataType).GetFieldIndex("metadata", StringComparer.Ordinal) : -1;
            int valIdx = srcStruct is not null ? ((StructType)srcStruct.Data.DataType).GetFieldIndex("value", StringComparer.Ordinal) : -1;
            for (int row = 0; row < length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                int inputRow = indices is null ? offset + row : indices[row];
                if (MaskedPrimitivePresent(binding, source, inputRow, parents[row]))
                {
                    varValidity.Append(true);
                    if (srcStruct is not null)
                    {
                        metaBuilder.Append(((BinaryArray)srcStruct.Fields[metaIdx]).GetBytes(inputRow));
                        valBuilder.Append(((BinaryArray)srcStruct.Fields[valIdx]).GetBytes(inputRow));
                    }
                    else
                    {
                        metaBuilder.Append(emptyMeta);
                        valBuilder.Append(srcBin!.GetBytes(inputRow));
                    }
                }
                else
                {
                    varNulls++;
                    varValidity.Append(false);
                    metaBuilder.Append(emptyMeta);
                    valBuilder.Append(ReadOnlySpan<byte>.Empty);
                }
            }
            return new StructArray(variantOut, length, [metaBuilder.Build(), valBuilder.Build()],
                varNulls == 0 ? ArrowBuffer.Empty : varValidity.Build(), varNulls);
        }

        int width = binding.Arrow.DataType switch
        {
            BooleanType => 0,
            Int32Type or Date32Type or FloatType => 4,
            Int64Type or Time64Type or TimestampType or DoubleType => 8,
            Decimal128Type => 16,
            FixedSizeBinaryType fb => fb.ByteWidth,
            _ => throw new NotSupportedException($"Unsupported Iceberg primitive '{binding.Arrow.DataType.Name}'.")
        };
        var bytes = new byte[width == 0 ? BitmapLength(length) : checked(length * width)];
        byte[]? validity = binding.Iceberg.Required ? null : new byte[BitmapLength(length)];
        var input = source is null or NullArray ? default : source.Data.Buffers[1].Span;
        bool widenInteger = source is Int32Array && binding.Arrow.DataType is Int64Type;
        bool widenFloat = source is FloatArray && binding.Arrow.DataType is DoubleType;
        int nulls = 0;
        for (int row = 0; row < length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            int inputRow = indices is null ? offset + row : indices[row];
            bool present = MaskedPrimitivePresent(binding, source, inputRow, parents[row]);
            if (!present)
            {
                // Required children get nonnull zero/false storage below an absent
                // optional parent; its parent bitmap keeps those defaults hidden.
                if (validity is not null) nulls++;
                continue;
            }
            if (validity is not null) validity[row >> 3] |= (byte)(1 << (row & 7));
            int physicalRow = checked(source!.Offset + inputRow);
            if (width == 0)
            {
                if (BitUtility.GetBit(input, physicalRow)) bytes[row >> 3] |= (byte)(1 << (row & 7));
            }
            else if (widenInteger)
                MemoryMarshal.Cast<byte, long>(bytes)[row] = MemoryMarshal.Cast<byte, int>(input)[physicalRow];
            else if (widenFloat)
                MemoryMarshal.Cast<byte, double>(bytes)[row] = MemoryMarshal.Cast<byte, float>(input)[physicalRow];
            else input.Slice(checked(physicalRow * width), width).CopyTo(bytes.AsSpan(row * width, width));
        }
        return ArrowArrayFactory.BuildArray(new ArrayData(binding.Arrow.DataType, length, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), new ArrowBuffer(bytes)]));
    }

    private static IArrowArray NormalizeMaskedVariable(Binding binding, BinaryArray? source, int offset, int length,
        bool[] parents, CancellationToken token, int[]? indices)
    {
        var offsets = new byte[checked((length + 1) * sizeof(int))];
        var ranges = MemoryMarshal.Cast<byte, int>(offsets);
        byte[]? validity = binding.Iceberg.Required ? null : new byte[BitmapLength(length)];
        int size = 0, nulls = 0;
        for (int row = 0; row < length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            int inputRow = indices is null ? offset + row : indices[row];
            if (MaskedPrimitivePresent(binding, source, inputRow, parents[row]))
            {
                var value = source!.GetBytes(inputRow);
                if (source is StringArray)
                    try { _ = MetricsUtf8.GetCharCount(value); }
                    catch (System.Text.DecoderFallbackException error)
                    { throw new InvalidDataException("Iceberg string contains invalid UTF-8.", error); }
                size = checked(size + value.Length);
                if (validity is not null) validity[row >> 3] |= (byte)(1 << (row & 7));
            }
            else if (validity is not null) nulls++;
            ranges[row + 1] = size;
        }
        var bytes = new byte[size];
        for (int row = 0; row < length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            int first = ranges[row], count = ranges[row + 1] - first;
            // Hidden and null values have zero length, including any malformed input
            // offsets or payload that would only be reachable through those slots.
            if (count != 0)
                source!.GetBytes(indices is null ? offset + row : indices[row]).CopyTo(bytes.AsSpan(first, count));
        }
        return ArrowArrayFactory.BuildArray(new ArrayData(binding.Arrow.DataType, length, nulls, 0,
            [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(validity!), new ArrowBuffer(offsets), new ArrowBuffer(bytes)]));
    }

    private static bool MaskedPrimitivePresent(Binding binding, IArrowArray? source, int row, bool parent)
    {
        bool present = parent && source is not null and not NullArray && source.IsValid(row);
        if (parent && binding.Iceberg.Required && !present) throw RequiredNull(binding);
        return present;
    }

    private static int BitmapLength(int length) => checked((int)((length + 7L) / 8));
}
