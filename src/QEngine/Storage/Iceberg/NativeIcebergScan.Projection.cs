using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

internal static partial class NativeIcebergScan
{
    private sealed record FieldProjection(Field Field, int Ordinal, FieldProjection[]? Children = null,
        bool HasInitialDefault = false, object? InitialDefaultValue = null);

    private static long ProjectionFieldCount(IEnumerable<IcebergNestedField> fields) =>
        fields.Sum(field => 1L + NestedCount(field.Type));

    private static long NestedCount(IcebergType type) => type switch
    {
        IcebergStructType structure => ProjectionFieldCount(structure.Fields),
        IcebergListType list => 1L + NestedCount(list.ElementType),
        IcebergMapType map => 2L + NestedCount(map.KeyType) + NestedCount(map.ValueType),
        _ => 0
    };

    private static FieldProjection[] BindProjections(IcebergNestedField[] logical, Schema schema,
        Dictionary<int, Field> physical, Schema scan)
    {
        var parents = new Dictionary<int, int?>();
        foreach (var field in physical.Values) Index(field, null);
        return logical.Select((field, index) =>
        {
            var expected = schema.GetFieldByIndex(index);
            ValidateParent(expected, null);
            int ordinal = physical.TryGetValue(field.Id, out var actual)
                ? scan.GetFieldIndex(actual.Name, StringComparer.Ordinal) : -1;
            bool hasDefault = field.InitialDefault.HasValue;
            object? defaultVal = hasDefault ? ToArrowDefault(field.Type, IcebergDefaultValues.Decode(field.Type, field.InitialDefault!.Value), expected.DataType) : null;
            return BindField(expected, ordinal < 0 ? null : scan.GetFieldByIndex(ordinal), ordinal, field.Type, hasDefault, defaultVal);
        }).ToArray();

        void Index(Field field, int? parent)
        {
            if (!TryProjectionFieldId(field, out int id)) return;
            if (!parents.TryAdd(id, parent)) throw new InvalidDataException("Duplicate Iceberg field ID.");
            foreach (var child in NestedFields(field.DataType)) Index(child, id);
        }

        void ValidateParent(Field field, int? expectedParent)
        {
            if (!TryProjectionFieldId(field, out int id)) return;
            if (parents.TryGetValue(id, out int? actualParent) && actualParent != expectedParent)
                throw new InvalidDataException($"Iceberg field '{field.Name}' has changed its parent field ID.");
            foreach (var child in NestedFields(field.DataType)) ValidateParent(child, id);
        }
    }

    private static IEnumerable<Field> NestedFields(IArrowType type) => type switch
    {
        StructType structure => structure.Fields,
        MapType map => [map.KeyField, map.ValueField],
        ListType list => [list.ValueField],
        LargeListType large => [large.ValueField],
        FixedSizeListType fixedList => [fixedList.ValueField],
        _ => []
    };

    private static bool TryProjectionFieldId(Field field, out int id)
    {
        if (field.Metadata is not null && field.Metadata.TryGetValue("PARQUET:field_id", out var value) &&
            int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out id) && id > 0)
            return true;
        id = -1;
        return false;
    }

    private static int ProjectionFieldId(Field field) =>
        TryProjectionFieldId(field, out int id)
            ? id
            : throw new InvalidDataException($"Missing or invalid Iceberg field ID for '{field.Name}'.");

    private static FieldProjection BindField(Field expected, Field? actual, int ordinal,
        IcebergType? icebergType = null, bool hasInitialDefault = false, object? initialDefaultValue = null)
    {
        if (actual is null)
        {
            if (!expected.IsNullable && !(hasInitialDefault && initialDefaultValue is not null))
                throw new InvalidDataException($"Missing required Iceberg field '{expected.Name}'.");
            return new(expected, -1, null, hasInitialDefault, initialDefaultValue);
        }
        if (ProjectionFieldId(expected) != ProjectionFieldId(actual))
            throw new InvalidDataException($"Unexpected Iceberg field ID for '{expected.Name}'.");
        if (!expected.IsNullable && actual.IsNullable)
            throw new InvalidDataException($"Iceberg required field '{expected.Name}' is nullable.");
        if (expected.DataType is ListType list)
        {
            var element = actual.DataType switch
            {
                ListType physical => physical.ValueField,
                LargeListType physical => physical.ValueField,
                FixedSizeListType physical => physical.ValueField,
                _ => throw new InvalidDataException($"Incompatible physical type for Iceberg field '{expected.Name}'.")
            };
            return new(expected, ordinal, [BindField(list.ValueField, element, 0, (icebergType as IcebergListType)?.ElementType)]);
        }
        if (expected.DataType is MapType map)
        {
            if (actual.DataType is not MapType physical || physical.KeyField.IsNullable)
                throw new InvalidDataException($"Incompatible physical map or nullable key for Iceberg field '{expected.Name}'.");
            var iceMap = icebergType as IcebergMapType;
            return new(expected, ordinal, [BindField(map.KeyField, physical.KeyField, 0, iceMap?.KeyType),
                BindField(map.ValueField, physical.ValueField, 1, iceMap?.ValueType)]);
        }
        if (expected.DataType is StructType structure)
        {
            if (icebergType?.Name == "variant")
            {
                if (actual.DataType is StructType physicalVar &&
                    physicalVar.Fields.Count == 2 &&
                    physicalVar.Fields.Any(f => f.Name == "metadata" && f.DataType is BinaryType) &&
                    physicalVar.Fields.Any(f => f.Name == "value" && f.DataType is BinaryType))
                    return new(expected, ordinal);
                if (actual.DataType is BinaryType)
                    return new(expected, ordinal);
                throw new InvalidDataException($"Incompatible physical type for Iceberg variant field '{expected.Name}'.");
            }
            if (actual.DataType is not StructType physical)
                throw new InvalidDataException($"Incompatible physical type for Iceberg field '{expected.Name}'.");
            var children = new Dictionary<int, (Field field, int index)>();
            for (int i = 0; i < physical.Fields.Count; i++)
                if (TryProjectionFieldId(physical.Fields[i], out int cid))
                    children[cid] = (physical.Fields[i], i);
            var icebergFields = (icebergType as IcebergStructType)?.Fields.ToDictionary(f => f.Id);
            return new(expected, ordinal, structure.Fields.Select(field =>
            {
                int id = ProjectionFieldId(field);
                IcebergNestedField? iceChild = icebergFields is not null && icebergFields.TryGetValue(id, out var f) ? f : null;
                bool hasDef = iceChild?.InitialDefault.HasValue == true;
                object? defVal = hasDef ? ToArrowDefault(iceChild!.Type, IcebergDefaultValues.Decode(iceChild.Type, iceChild.InitialDefault!.Value), field.DataType) : null;
                return children.TryGetValue(id, out var child)
                    ? BindField(field, child.field, child.index, iceChild?.Type, hasDef, defVal)
                    : BindField(field, null, -1, iceChild?.Type, hasDef, defVal);
            }).ToArray());
        }
        if (!ArrowValues.SameType(expected.DataType, actual.DataType) &&
            !(actual.DataType is Int32Type && expected.DataType is Int64Type) &&
            !(actual.DataType is FloatType && expected.DataType is DoubleType) &&
            !(actual.DataType is Decimal128Type a && expected.DataType is Decimal128Type b &&
                a.Scale == b.Scale && a.Precision <= b.Precision))
            throw new InvalidDataException($"Incompatible physical type for Iceberg field '{expected.Name}'.");
        return new(expected, ordinal);
    }

    private static IArrowArray ProjectField(FieldProjection projection, IArrowArray? source, int length,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var type = projection.Field.DataType;
        if (source is null)
            return projection.HasInitialDefault && projection.InitialDefaultValue is not null
                ? ConstantField(type, projection.InitialDefaultValue, length, token)
                : MissingField(type, length, token);
        if (projection.Children is null && type is StructType variantOut &&
            projection.Field.Metadata?.GetValueOrDefault("ICEBERG:type") == "variant")
        {
            if (source is StructArray varStruct)
            {
                int metaIdx = ((StructType)varStruct.Data.DataType).GetFieldIndex("metadata", StringComparer.Ordinal);
                int valIdx = ((StructType)varStruct.Data.DataType).GetFieldIndex("value", StringComparer.Ordinal);
                var metaCol = ArrowArrayFactory.SliceShared(varStruct.Fields[metaIdx], 0, length);
                var valCol = ArrowArrayFactory.SliceShared(varStruct.Fields[valIdx], 0, length);
                return new StructArray(variantOut, length, [metaCol, valCol], StructValidity(varStruct, token), varStruct.NullCount);
            }
            if (source is BinaryArray legacyBin)
                return WrapBinaryAsVariant(legacyBin, variantOut, length, token);
        }
        if (projection.Children is not null && type is ListType or MapType)
            return IcebergCollectionProjection.Project(source, type, (child, index) =>
                ProjectField(projection.Children[index], child, child.Length, token), token);
        if (projection.Children is not null && source is StructArray structure && type is StructType output)
        {
            var children = new List<IArrowArray>(projection.Children.Length);
            try
            {
                foreach (var child in projection.Children)
                    children.Add(ProjectField(child, child.Ordinal < 0 ? null : structure.Fields[child.Ordinal], length, token));
                return new StructArray(output, length, children, StructValidity(structure, token), structure.NullCount);
            }
            catch
            {
                foreach (var child in children) child.Dispose();
                throw;
            }
        }
        if (source is Int32Array ints && type is Int64Type)
        {
            var builder = new Int64Array.Builder();
            builder.Reserve(length);
            for (int row = 0; row < length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                if (ints.GetValue(row) is int value) builder.Append(value);
                else builder.AppendNull();
            }
            return builder.Build();
        }
        if (source is FloatArray floats && type is DoubleType)
            return ArrowValues.Build(type, Enumerable.Range(0, length).Select(row =>
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                return floats.GetValue(row) is float value ? (object?)(double)value : null;
            }));
        if (source is Decimal128Array decimals && type is Decimal128Type && !ArrowValues.SameType(source.Data.DataType, type))
            return ArrowValues.Build(type, Enumerable.Range(0, length).Select(row =>
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                return (object?)DecimalMath.Read(decimals, row);
            }));
        return ArrowArrayFactory.SliceShared(source, 0, length);
    }

    // Child arrays of a sliced StructArray already carry the parent's offset.
    // Copy only its validity so the projected parent starts at offset zero without slicing its children again.
    private static ArrowBuffer StructValidity(StructArray source, CancellationToken token)
    {
        return ArrowValidity.Intersect([source], source.Length, 0, token, out _);
    }

    private static IArrowArray MissingField(IArrowType type, int length, CancellationToken token)
    {
        if (type is not StructType structure)
            return ArrowValues.Build(type, MissingValues(length, token));
        var children = new List<IArrowArray>(structure.Fields.Count);
        try
        {
            foreach (var child in structure.Fields)
            {
                token.ThrowIfCancellationRequested();
                children.Add(MissingField(child.DataType, length, token));
            }
            return new StructArray(structure, length, children,
                new ArrowBuffer(new byte[(int)(((long)length + 7) / 8)]), length);
        }
        catch
        {
            foreach (var child in children) child.Dispose();
            throw;
        }
    }

    internal static object? ToArrowDefault(IcebergType type, object? decoded, IArrowType? arrowType = null)
    {
        if (decoded is null) return null;
        if (type is IcebergStructType st && decoded is IReadOnlyDictionary<int, object?> dict)
        {
            if (arrowType is StructType arrowStruct)
            {
                var byId = st.Fields.ToDictionary(f => f.Id);
                var result = new object?[arrowStruct.Fields.Count];
                for (int i = 0; i < arrowStruct.Fields.Count; i++)
                {
                    var af = arrowStruct.Fields[i];
                    var f = af.Metadata is not null && af.Metadata.TryGetValue("PARQUET:field_id", out var rawId) &&
                        int.TryParse(rawId, NumberStyles.None, CultureInfo.InvariantCulture, out int fid) &&
                        byId.TryGetValue(fid, out var foundById)
                        ? foundById
                        : st.Fields.First(x => x.Name == af.Name);
                    result[i] = dict.TryGetValue(f.Id, out var rawVal)
                        ? ToArrowDefault(f.Type, rawVal, af.DataType)
                        : f.InitialDefault.HasValue
                            ? ToArrowDefault(f.Type, IcebergDefaultValues.Decode(f.Type, f.InitialDefault.Value), af.DataType)
                            : null;
                }
                return result;
            }
            var fullResult = new object?[st.Fields.Count];
            for (int i = 0; i < st.Fields.Count; i++)
            {
                var f = st.Fields[i];
                fullResult[i] = dict.TryGetValue(f.Id, out var rawVal)
                    ? ToArrowDefault(f.Type, rawVal)
                    : f.InitialDefault.HasValue
                        ? ToArrowDefault(f.Type, IcebergDefaultValues.Decode(f.Type, f.InitialDefault.Value))
                        : null;
            }
            return fullResult;
        }
        if (type is IcebergListType lt && decoded is IReadOnlyList<object?> list)
        {
            var elemArrow = (arrowType as ListType)?.ValueDataType;
            var arr = new object?[list.Count];
            for (int i = 0; i < list.Count; i++)
                arr[i] = ToArrowDefault(lt.ElementType, list[i], elemArrow);
            return arr;
        }
        if (type is IcebergMapType mt && decoded is IReadOnlyList<(object Key, object? Value)> pairs)
        {
            var mapArrow = arrowType as MapType;
            var arr = new object?[pairs.Count];
            for (int i = 0; i < pairs.Count; i++)
                arr[i] = new object?[]
                {
                    ToArrowDefault(mt.KeyType, pairs[i].Key, mapArrow?.KeyField.DataType),
                    ToArrowDefault(mt.ValueType, pairs[i].Value, mapArrow?.ValueField.DataType)
                };
            return arr;
        }
        if (decoded is IcebergDecimal dec) return (Int128)dec.UnscaledValue;
        if (decoded is Guid guid) return arrowType is FixedSizeBinaryType ? guid.ToByteArray(bigEndian: true) : guid.ToString("D");
        return decoded;
    }

    private static readonly byte[] EmptyVariantMetadata = [0x01, 0x00, 0x00];

    private static StructArray WrapBinaryAsVariant(BinaryArray source, StructType variantType, int length, CancellationToken token)
    {
        var metaBuilder = new BinaryArray.Builder();
        var valBuilder = new BinaryArray.Builder();
        var validity = new ArrowBuffer.BitmapBuilder();
        validity.Reserve(length);
        int nulls = 0;
        for (int row = 0; row < length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            if (source.IsNull(row))
            {
                nulls++;
                validity.Append(false);
                metaBuilder.Append(EmptyVariantMetadata);
                valBuilder.Append(ReadOnlySpan<byte>.Empty);
            }
            else
            {
                validity.Append(true);
                metaBuilder.Append(EmptyVariantMetadata);
                valBuilder.Append(source.GetBytes(row));
            }
        }
        var bitmap = nulls == 0 ? ArrowBuffer.Empty : validity.Build();
        return new StructArray(variantType, length, [metaBuilder.Build(), valBuilder.Build()], bitmap, nulls);
    }

    private static IArrowArray ConstantField(IArrowType type, object value, int length, CancellationToken token) =>
        ArrowValues.Build(type, RepeatedValues(value, length, token));

    private static IEnumerable<object?> RepeatedValues(object value, int length, CancellationToken token)
    {
        for (int row = 0; row < length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            yield return value;
        }
    }

    private static IEnumerable<object?> MissingValues(int length, CancellationToken token)
    {
        for (int row = 0; row < length; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            yield return null;
        }
    }
}
