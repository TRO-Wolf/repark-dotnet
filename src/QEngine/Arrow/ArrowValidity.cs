using System.Buffers.Binary;
using System.Numerics;
using Apache.Arrow;

namespace QEngine;

// Arrow validity is indexed independently of value buffers and of other arrays'
// validity. Keep that distinction when combining sliced struct ancestors.
internal static class ArrowValidity
{
    private readonly record struct Mask(ReadOnlyMemory<byte> Bytes, int Offset);

    internal static ArrowBuffer Intersect(ReadOnlySpan<IArrowArray> sources, int length, int offset,
        CancellationToken token, out int nullCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(length);
        ArgumentOutOfRangeException.ThrowIfNegative(offset);
        token.ThrowIfCancellationRequested();
        var masks = new Mask[sources.Length];
        int count = 0;
        bool allNull = false;
        foreach (var source in sources)
        {
            if (length > source.Length) throw new ArgumentOutOfRangeException(nameof(length));
            ArgumentOutOfRangeException.ThrowIfNegative(source.Offset);
            int nulls = source.NullCount;
            if (nulls == 0) continue;
            if (nulls == source.Length)
            {
                allNull = true;
                continue;
            }
            var bytes = source.Data.Buffers[0].Memory;
            if (((long)source.Offset + length + 7) / 8 > bytes.Length)
                throw new ArgumentException("Arrow validity bitmap does not cover the requested rows.", nameof(sources));
            masks[count++] = new(bytes, source.Offset);
        }

        nullCount = 0;
        if (length == 0 || count == 0 && !allNull) return ArrowBuffer.Empty;
        var bitmap = new byte[checked((int)(((long)offset + length + 7) / 8))];
        if (allNull)
        {
            nullCount = length;
            return new ArrowBuffer(bitmap);
        }

        int present = 0;
        for (int row = 0; row < length;)
        {
            if ((row & 1023) < 64) token.ThrowIfCancellationRequested();
            // Align the destination once so full words can be written directly.
            int shift = (int)(((long)offset + row) & 7);
            int take = Math.Min(length - row, shift == 0 ? 64 : 8 - shift);
            ulong bits = ulong.MaxValue >> (64 - take);
            for (int i = 0; i < count; i++)
                bits &= Read(masks[i].Bytes.Span, (long)masks[i].Offset + row, take);
            present += BitOperations.PopCount(bits);
            int index = (int)(((long)offset + row) >> 3);
            if (take == 64) BinaryPrimitives.WriteUInt64LittleEndian(bitmap.AsSpan(index), bits);
            else if (shift != 0) bitmap[index] = (byte)(bits << shift);
            else
                for (int i = 0; i < (take + 7) / 8; i++) bitmap[index + i] = (byte)(bits >> (8 * i));
            row += take;
        }
        nullCount = length - present;
        return nullCount == 0 ? ArrowBuffer.Empty : new ArrowBuffer(bitmap);
    }

    private static ulong Read(ReadOnlySpan<byte> bitmap, long offset, int length)
    {
        int shift = (int)(offset & 7);
        var bytes = bitmap.Slice((int)(offset >> 3), (shift + length + 7) / 8);
        ulong bits = 0;
        if (bytes.Length >= sizeof(ulong))
        {
            bits = BinaryPrimitives.ReadUInt64LittleEndian(bytes) >> shift;
            if (bytes.Length > sizeof(ulong)) bits |= (ulong)bytes[sizeof(ulong)] << (64 - shift);
        }
        else
        {
            for (int i = 0; i < bytes.Length; i++) bits |= (ulong)bytes[i] << (8 * i);
            bits >>= shift;
        }
        return bits & (ulong.MaxValue >> (64 - length));
    }
}
