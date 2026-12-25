using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergDataWriter
{
    private static Binding[] BindFields(IReadOnlyList<Field>? input, IReadOnlyList<IcebergNestedField> target,
        IcebergSchema schema, bool root, int depth)
    {
        if (depth > 32) throw new NotSupportedException("Iceberg writer schema exceeds the supported nesting limit.");
        // Keep one ordinal index per struct level. BY NAME and WriterV2 can submit
        // arbitrary column order without a separate projection or repeated linear scans.
        Dictionary<string, int>? ordinals = null;
        if (input is not null)
        {
            ordinals = new(input.Count, StringComparer.Ordinal);
            for (int index = 0; index < input.Count; index++)
                if (!ordinals.TryAdd(input[index].Name, index))
                    throw new ArgumentException("Input has duplicate field names.", nameof(input));
            if (target.Count(field => ordinals.ContainsKey(field.Name)) != input.Count)
                throw new ArgumentException("Input contains a field absent from the Iceberg schema.", nameof(input));
        }
        return target.Select(field =>
        {
            int ordinal = ordinals?.GetValueOrDefault(field.Name, -1) ?? -1;
            if (root && ordinal < 0 && field.Required && !HasNonNullWriteDefault(field))
                throw new ArgumentException($"Missing required Iceberg field '{field.Name}'.", nameof(input));
            return BindField(field, ordinal < 0 ? null : input![ordinal], ordinal, schema, root, depth);
        }).ToArray();
    }

    private static bool HasNonNullWriteDefault(IcebergNestedField field) =>
        field.WriteDefault is { } wd && IcebergDefaultValues.Decode(field.Type, wd) is not null;

    private static Binding BindField(IcebergNestedField field, Field? input, int ordinal, IcebergSchema schema,
        bool root, int depth)
    {
        if (depth > 32) throw new NotSupportedException("Iceberg writer schema exceeds the supported nesting limit.");
        var source = input?.DataType;
        bool absent = source is null or NullType;
        Binding[]? children = null;
        IArrowType type;
        switch (field.Type)
        {
            case IcebergStructType structure:
                if (structure.Fields.Count == 0)
                    throw new NotSupportedException("Writing empty Iceberg structs is not supported by Parquet.");
                if (!absent && source is not StructType) throw TypeMismatch(field);
                children = BindFields((source as StructType)?.Fields, structure.Fields, schema, false, depth + 1);
                type = new StructType(children.Select(child => child.Arrow).ToArray());
                break;
            case IcebergListType list:
                if (!absent && source is not ListType) throw TypeMismatch(field);
                children = [BindField(schema.FindField(list.ElementId)!, (source as ListType)?.ValueField, 0, schema, false, depth + 1)];
                type = new ListType(children[0].Arrow);
                break;
            case IcebergMapType map:
                if (map.KeyType is not IcebergPrimitiveType)
                    throw new NotSupportedException("Writing Iceberg maps with complex keys is not supported.");
                if (!absent && source is not MapType) throw TypeMismatch(field);
                var sourceMap = source as MapType;
                if (sourceMap?.KeyField.IsNullable == true)
                    throw new ArgumentException("Iceberg map keys must be required.", nameof(input));
                children = [BindField(schema.FindField(map.KeyId)!, sourceMap?.KeyField, 0, schema, false, depth + 1),
                    BindField(schema.FindField(map.ValueId)!, sourceMap?.ValueField, 1, schema, false, depth + 1)];
                type = new MapType(children[0].Arrow, children[1].Arrow, false);
                break;
            default:
                type = ToArrowType(field.Type);
                if (source is not null && !Compatible(source, type, root && field.Required, field.Type.Name)) throw TypeMismatch(field);
                break;
        }
        if (root && source is NullType && field.Required) throw TypeMismatch(field);
        var meta = new Dictionary<string, string> { ["PARQUET:field_id"] = field.Id.ToString(CultureInfo.InvariantCulture) };
        if (field.Type.Name is "uuid" or "variant" or "unknown") meta["ICEBERG:type"] = field.Type.Name;
        var arrow = new Field(field.Name, type, !field.Required, meta);
        return new Binding(field, arrow, ordinal, children);
    }

    private static ArgumentException TypeMismatch(IcebergNestedField field) =>
        new($"Input type does not match Iceberg field '{field.Name}'.", "input");
}
