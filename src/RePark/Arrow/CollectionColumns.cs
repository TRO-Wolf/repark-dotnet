using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

// Collections are ordered payloads, including map entry order and duplicate keys.
// The materialized form is an object[] of elements (map elements are key/value structs).
internal static class CollectionColumns
{
    internal static ListArray Gather(ListArray source, ReadOnlySpan<int> rows, CancellationToken token)
        // ListArray.Values is the complete unsliced child. MapArray hides that
        // property with its value column, so keep the static ListArray type here.
        => Gather(source, source.Data.DataType, source.Values, rows, token);

    internal static ListArray GatherElements(ListArray source, ListType type, IArrowArray values,
        ReadOnlySpan<int> rows, CancellationToken token) => Gather(source, type, values, rows, token);

    private static ListArray Gather(ListArray source, IArrowType type, IArrowArray values,
        ReadOnlySpan<int> rows, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var offsets = new ArrowBuffer.Builder<int>();
        var validity = new ArrowBuffer.BitmapBuilder();
        offsets.Reserve(checked(rows.Length + 1));
        validity.Reserve(rows.Length);
        offsets.Append(0);
        var inputOffsets = source.ValueOffsets;
        int count = 0;
        for (int i = 0; i < rows.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            int row = rows[i];
            bool valid = row >= 0 && source.IsValid(row);
            validity.Append(valid);
            if (valid) count = checked(count + inputOffsets[row + 1] - inputOffsets[row]);
            offsets.Append(count);
        }
        var elements = new int[count];
        int next = 0;
        for (int i = 0; i < rows.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            int row = rows[i];
            if (row < 0 || source.IsNull(row)) continue;
            for (int element = inputOffsets[row]; element < inputOffsets[row + 1]; element++)
            {
                if ((next & 1023) == 0) token.ThrowIfCancellationRequested();
                elements[next++] = element;
            }
        }
        return Finish(type, rows.Length, ArrowValues.Gather(values, elements, token),
            offsets, validity);
    }

    internal static object? ReadPayload(ListArray source, int row)
    {
        if (source.IsNull(row)) return null;
        var offsets = source.ValueOffsets;
        int first = offsets[row], length = offsets[row + 1] - first;
        var elements = new object?[length];
        for (int i = 0; i < length; i++) elements[i] = StructColumns.ReadPayload(source.Values, first + i);
        return elements;
    }

    internal static ListArray Build(IArrowType type, IEnumerable<object?> values)
    {
        var offsets = new ArrowBuffer.Builder<int>();
        var validity = new ArrowBuffer.BitmapBuilder();
        var elements = new List<object?>();
        offsets.Append(0);
        int count = 0;
        foreach (var value in values)
        {
            var row = (object?[]?)value;
            validity.Append(row is not null);
            if (row is not null) elements.AddRange(row);
            offsets.Append(elements.Count);
            count = checked(count + 1);
        }
        var elementType = type switch
        {
            ListType list => list.ValueDataType,
            MapType map => map.KeyValueType,
            _ => throw new NotSupportedException($"Unsupported collection type '{type.Name}'.")
        };
        return Finish(type, count, ArrowValues.Build(elementType, elements), offsets, validity);
    }

    private static ListArray Finish(IArrowType type, int count, IArrowArray values,
        ArrowBuffer.Builder<int> offsets, ArrowBuffer.BitmapBuilder validity)
    {
        ArrowBuffer offsetBuffer = default, bitmap = default;
        try
        {
            offsetBuffer = offsets.Build();
            int nulls = validity.UnsetBitCount;
            bitmap = nulls == 0 ? ArrowBuffer.Empty : validity.Build();
            return type is MapType
                ? new MapArray(type, count, offsetBuffer, values, bitmap, nulls)
                : new ListArray(type, count, offsetBuffer, values, bitmap, nulls);
        }
        catch
        {
            values.Dispose();
            offsetBuffer.Dispose();
            bitmap.Dispose();
            throw;
        }
    }
}
