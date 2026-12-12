using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

// Structs can be transported as payloads. They do not acquire scalar comparison
// or key semantics just because a sort needs to carry them alongside its keys.
internal static class StructColumns
{
    internal static StructArray Gather(StructArray source, ReadOnlySpan<int> rows, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var validity = new ArrowBuffer.BitmapBuilder();
        if (source.NullCount != 0 || rows.Contains(-1))
        {
            validity.Reserve(rows.Length);
            for (int i = 0; i < rows.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                validity.Append(rows[i] >= 0 && source.IsValid(rows[i]));
            }
        }

        var children = new List<IArrowArray>(source.Fields.Count);
        try
        {
            // Apache.Arrow exposes child arrays already sliced to the parent's window.
            foreach (var child in source.Fields)
                children.Add(ArrowValues.Gather(child, rows, token));
            return Finish(source.Data.DataType, rows.Length, children, validity);
        }
        catch
        {
            foreach (var child in children) child.Dispose();
            throw;
        }
    }

    internal static object? ReadPayload(IArrowArray source, int row)
    {
        if (source is ListArray list) return CollectionColumns.ReadPayload(list, row);
        if (source is not StructArray structure) return ArrowValues.Get(source, row);
        if (structure.IsNull(row)) return null;
        var values = new object?[structure.Fields.Count];
        for (int i = 0; i < values.Length; i++)
            values[i] = ReadPayload(structure.Fields[i], row);
        return values;
    }

    internal static StructArray Build(StructType type, IEnumerable<object?> values)
    {
        var rows = values.Cast<object?[]?>().ToArray();
        var validity = new ArrowBuffer.BitmapBuilder();
        validity.Reserve(rows.Length);
        foreach (var row in rows) validity.Append(row is not null);
        var children = new List<IArrowArray>(type.Fields.Count);
        try
        {
            for (int i = 0; i < type.Fields.Count; i++)
            {
                int index = i;
                children.Add(ArrowValues.Build(type.Fields[i].DataType, rows.Select(row => row?[index])));
            }
            return Finish(type, rows.Length, children, validity);
        }
        catch
        {
            foreach (var child in children) child.Dispose();
            throw;
        }
    }

    private static StructArray Finish(IArrowType type, int count, List<IArrowArray> children,
        ArrowBuffer.BitmapBuilder validity)
    {
        int nulls = validity.UnsetBitCount;
        var bitmap = nulls == 0 ? ArrowBuffer.Empty : validity.Build();
        try { return new StructArray(type, count, children, bitmap, nulls); }
        catch
        {
            bitmap.Dispose();
            throw;
        }
    }
}
