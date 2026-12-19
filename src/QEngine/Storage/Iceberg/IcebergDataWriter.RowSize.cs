using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergDataWriter
{
    // A row group is bounded before normalization or partition gathering can allocate
    // child buffers. Keep the primitive quota unchanged, including its per-value framing.
    private static long PrimitiveBytes(Binding binding, IArrowArray? array, int row, IcebergDataWriteOptions options)
    {
        if (array is null || array.IsNull(row)) return 8L;
        int size;
        if (array is StructArray varStruct && binding.Iceberg.Type.Name == "variant")
        {
            var meta = (BinaryArray)varStruct.Fields[0];
            var val = (BinaryArray)varStruct.Fields[1];
            size = checked((meta.IsNull(row) ? 0 : meta.GetBytes(row).Length) +
                           (val.IsNull(row) ? 0 : val.GetBytes(row).Length));
        }
        else if (array is BinaryArray data)
            size = data.GetBytes(row).Length;
        else if (array is Decimal128Array)
            size = 16;
        else if (array is FixedSizeBinaryArray fb)
            size = ((FixedSizeBinaryType)fb.Data.DataType).ByteWidth;
        else if (array is NullArray)
            size = 0;
        else
            size = binding.Arrow.DataType is Decimal128Type ? 16 : 8;
        if (size > options.MaxValueBytes)
            throw new InvalidDataException("Iceberg input value exceeds the writer's value size limit.");
        return size + 8L;
    }

    private static long NestedBytes(Binding binding, IArrowArray? array, int row, IcebergDataWriteOptions options,
        CancellationToken token)
    {
        if (binding.Iceberg.Type is IcebergPrimitiveType)
            return PrimitiveBytes(binding, array, row, options);

        long size = 8;
        bool present = array is not null && !array.IsNull(row);
        if (binding.Iceberg.Type is IcebergStructType)
        {
            // Null parents still have child slots in Arrow. Ignore their hidden input
            // values, including variable-length bytes that won't reach the writer.
            var fields = present ? ((StructArray)array!).Fields : null;
            foreach (var child in binding.Children!)
            {
                var values = child.Ordinal < 0 ? null : fields?[child.Ordinal];
                size = checked(size + NestedBytes(child, values, row, options, token));
            }
            return size;
        }
        if (!present) return size;

        var list = (ListArray)array!;
        var offsets = list.ValueOffsets;
        int start = offsets[row], end = offsets[row + 1];
        if (start < 0 || end < start || end > list.Values.Length)
            throw new InvalidDataException("Invalid Iceberg collection offsets.");
        var children = binding.Children!;
        var entries = (list as MapArray)?.KeyValues.Fields;
        for (int i = start; i < end; i++)
        {
            if (((i - start) & 1023) == 0) token.ThrowIfCancellationRequested();
            size = checked(size + NestedBytes(children[0], entries?[0] ?? list.Values, i, options, token));
            if (entries is not null)
                size = checked(size + NestedBytes(children[1], entries[1], i, options, token));
            if (size > options.RowGroupBytes)
                throw new InvalidDataException("Iceberg input row exceeds the writer's row-group byte limit.");
        }
        return size;
    }
}
