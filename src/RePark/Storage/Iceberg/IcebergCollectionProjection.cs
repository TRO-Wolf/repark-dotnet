using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

// Rebase collection offsets and project only the referenced child window. A
// sliced list's child is not sliced with its parent, unlike a StructArray's fields.
internal static class IcebergCollectionProjection
{
    internal static IArrowArray Project(IArrowArray source, IArrowType target,
        Func<IArrowArray, int, IArrowArray> projectChild, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        IArrowArray values = source switch
        {
            MapArray map => map.KeyValues,
            ListArray list => list.Values,
            LargeListArray list => list.Values,
            FixedSizeListArray list => list.Values,
            _ => throw new InvalidDataException("Incompatible physical Iceberg collection array.")
        };
        var offsets = new ArrowBuffer.Builder<int>();
        offsets.Reserve(checked(source.Length + 1));
        long first = Offset(source, 0), previous = first;
        if (first < 0 || first > values.Length) throw BadOffsets();
        offsets.Append(0);
        for (int row = 1; row <= source.Length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            long next = Offset(source, row);
            if (next < previous || next > values.Length || next - first > int.MaxValue) throw BadOffsets();
            offsets.Append(checked((int)(next - first)));
            previous = next;
        }
        int start = checked((int)first), length = checked((int)(previous - first));
        ArrowBuffer offsetBuffer = offsets.Build();
        ArrowBuffer validity = ArrowBuffer.Empty;
        IArrowArray? child = null;
        try
        {
            validity = ArrowValidity.Intersect([source], source.Length, 0, token, out int nulls);
            if (target is ListType)
            {
                if (source is MapArray) throw new InvalidDataException("An Iceberg list cannot read a physical map.");
                using var window = ArrowArrayFactory.SliceShared(values, start, length);
                child = projectChild(window, 0);
                return new ListArray(target, source.Length, offsetBuffer, child, validity, nulls);
            }
            if (target is not MapType mapType || values is not StructArray entries || source is not MapArray)
                throw new InvalidDataException("An Iceberg map requires a physical map.");
            var children = new List<IArrowArray>(2);
            try
            {
                for (int index = 0; index < 2; index++)
                {
                    using var window = ArrowArrayFactory.SliceShared(entries.Fields[index], start, length);
                    children.Add(projectChild(window, index));
                }
                if (children[0].NullCount != 0)
                    throw new InvalidDataException("Iceberg map keys must not contain null values.");
                child = new StructArray(mapType.KeyValueType, length, children, ArrowBuffer.Empty);
            }
            catch
            {
                foreach (var field in children) field.Dispose();
                throw;
            }
            return new MapArray(mapType, source.Length, offsetBuffer, (StructArray)child, validity, nulls);
        }
        catch
        {
            offsetBuffer.Dispose();
            validity.Dispose();
            child?.Dispose();
            throw;
        }
    }

    private static long Offset(IArrowArray source, int row)
    {
        int index = checked(source.Offset + row);
        if (source.Data.DataType is FixedSizeListType fixedList)
            return checked((long)index * fixedList.ListSize);
        if (source.Data.Buffers.Length < 2) throw BadOffsets();
        if (source is LargeListArray)
        {
            var offsets = MemoryMarshal.Cast<byte, long>(source.Data.Buffers[1].Span);
            return index < offsets.Length ? offsets[index] : throw BadOffsets();
        }
        var values = MemoryMarshal.Cast<byte, int>(source.Data.Buffers[1].Span);
        return index < values.Length ? values[index] : throw BadOffsets();
    }

    private static InvalidDataException BadOffsets() => new("Invalid physical Iceberg collection offsets.");
}
