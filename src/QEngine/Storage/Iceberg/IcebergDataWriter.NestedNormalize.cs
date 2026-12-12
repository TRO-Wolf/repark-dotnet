using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

public static partial class IcebergDataWriter
{
    private static IArrowArray NormalizeNested(Binding binding, IArrowArray? source, int offset, int length,
        bool[]? parents, CancellationToken token, int[]? indices = null)
    {
        token.ThrowIfCancellationRequested();
        if (binding.Children is null) return NormalizeNestedPrimitive(binding, source, offset, length, parents, token, indices);
        var present = new bool[length];
        var validity = new ArrowBuffer.BitmapBuilder();
        validity.Reserve(length);
        for (int row = 0; row < length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            bool parent = parents is null || parents[row];
            present[row] = parent && source is not null and not NullArray && source.IsValid(indices is null ? offset + row : indices[row]);
            if (parent && binding.Iceberg.Required && !present[row]) throw RequiredNull(binding);
            // Arrow's Parquet bridge requires nonnull storage for a required child,
            // including the child slots hidden beneath an absent optional struct.
            validity.Append(binding.Iceberg.Required || present[row]);
        }
        return binding.Arrow.DataType is StructType
            ? NormalizeStruct(binding, source as StructArray, offset, length, present, validity, token, indices)
            : NormalizeCollection(binding, source as ListArray, offset, length, present, validity, token, indices);
    }

    private static IArrowArray NormalizeNestedPrimitive(Binding binding, IArrowArray? source, int offset, int length,
        bool[]? parents, CancellationToken token, int[]? indices)
    {
        if (parents is null)
        {
            if (binding.Iceberg.Required)
                for (int row = 0; row < length; row++)
                {
                    if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                    if (source is null or NullArray || source.IsNull(indices is null ? offset + row : indices[row])) throw RequiredNull(binding);
                }
            if (indices is not null && source is not null and not NullArray)
            {
                using var gathered = ArrowValues.Gather(source, indices, token);
                return NormalizePrimitive(gathered, binding.Arrow.DataType, 0, length);
            }
            return NormalizePrimitive(source, binding.Arrow.DataType, offset, length);
        }
        return NormalizeMaskedPrimitive(binding, source, offset, length, parents, token, indices);
    }

    private static StructArray NormalizeStruct(Binding binding, StructArray? source, int offset, int length,
        bool[] present, ArrowBuffer.BitmapBuilder validity, CancellationToken token, int[]? indices)
    {
        var children = new List<IArrowArray>(binding.Children!.Length);
        ArrowBuffer bitmap = default;
        try
        {
            foreach (var child in binding.Children)
                children.Add(NormalizeNested(child, source is null || child.Ordinal < 0 ? null : source.Fields[child.Ordinal],
                    offset, length, present, token, indices));
            int nulls = validity.UnsetBitCount;
            bitmap = nulls == 0 ? ArrowBuffer.Empty : validity.Build();
            return new StructArray(binding.Arrow.DataType, length, children, bitmap, nulls);
        }
        catch
        {
            foreach (var child in children) child.Dispose();
            bitmap.Dispose();
            throw;
        }
    }

    private static ListArray NormalizeCollection(Binding binding, ListArray? source, int offset, int length,
        bool[] present, ArrowBuffer.BitmapBuilder validity, CancellationToken token, int[]? indices)
    {
        var offsets = new ArrowBuffer.Builder<int>();
        offsets.Reserve(checked(length + 1));
        offsets.Append(0);
        // A normal slice (including empty/null rows with no payload) covers
        // one consecutive range of child values. Preserve that range directly.
        int start = 0, count = 0;
        bool contiguous = true;
        for (int row = 0; row < length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            if (present[row])
            {
                var inputOffsets = source!.ValueOffsets;
                int inputRow = indices is null ? offset + row : indices[row];
                int first = inputOffsets[inputRow], end = inputOffsets[inputRow + 1];
                if (first < 0 || end < first || end > source.Values.Length)
                    throw new InvalidDataException("Iceberg collection offsets do not cover valid child values.");
                if (first != end)
                {
                    if (count == 0) start = first;
                    else if (first != (long)start + count) contiguous = false;
                    count = checked(count + (end - first));
                }
            }
            offsets.Append(count);
        }
        // Hidden child slots, reordered rows and repeated indices can introduce
        // gaps. Allocate exactly once after measuring the visible values.
        int[]? selected = null;
        if (!contiguous)
        {
            selected = new int[count];
            int next = 0;
            var inputOffsets = source!.ValueOffsets;
            for (int row = 0; row < length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                if (!present[row]) continue;
                int inputRow = indices is null ? offset + row : indices[row];
                for (int element = inputOffsets[inputRow]; element < inputOffsets[inputRow + 1]; element++)
                {
                    if ((next & 1023) == 0) token.ThrowIfCancellationRequested();
                    selected[next++] = element;
                }
            }
            start = 0;
        }
        IArrowArray? values = null;
        ArrowBuffer offsetBuffer = default, bitmap = default;
        try
        {
            values = binding.Arrow.DataType is MapType map
                ? NormalizeMapValues(binding, map, source?.Values as StructArray, start, count, selected, token)
                : NormalizeNested(binding.Children![0], source?.Values, start, count, null, token, selected);
            offsetBuffer = offsets.Build();
            if (binding.Arrow.DataType is MapType) ValidateMapKeys((StructArray)values, offsetBuffer, length, token);
            int nulls = validity.UnsetBitCount;
            bitmap = nulls == 0 ? ArrowBuffer.Empty : validity.Build();
            return binding.Arrow.DataType is MapType
                ? new MapArray(binding.Arrow.DataType, length, offsetBuffer, values, bitmap, nulls)
                : new ListArray(binding.Arrow.DataType, length, offsetBuffer, values, bitmap, nulls);
        }
        catch
        {
            values?.Dispose();
            offsetBuffer.Dispose();
            bitmap.Dispose();
            throw;
        }
    }

    private static StructArray NormalizeMapValues(Binding binding, MapType type, StructArray? source,
        int start, int count, int[]? indices, CancellationToken token)
    {
        for (int row = 0; row < count; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            if (source is null || source.IsNull(indices is null ? start + row : indices[row]))
                throw new InvalidDataException("Iceberg maps cannot contain null entries.");
        }
        var children = new List<IArrowArray>(2);
        try
        {
            for (int index = 0; index < 2; index++)
                children.Add(NormalizeNested(binding.Children![index], source?.Fields[index], start, count, null, token, indices));
            return new StructArray(type.KeyValueType, count, children, ArrowBuffer.Empty);
        }
        catch
        {
            foreach (var child in children) child.Dispose();
            throw;
        }
    }

    private static InvalidDataException RequiredNull(Binding binding) =>
        new($"Required Iceberg field '{binding.Iceberg.Name}' (ID {binding.Iceberg.Id}) contains null under a present parent.");
}
