using System.Linq.Expressions;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    // A selected value stays in its source Arrow array. Keeping its physical row
    // lets another lookup or getField descend without materializing the collection.
    private Expr? Location { get; init; }
    private readonly record struct ArrowLocation(IArrowArray? Array, int Index, IArrowArray? CollectionValues = null);
    private sealed record MapChildren(IArrowArray Keys, IArrowArray Values);
    private static readonly ConditionalWeakTable<MapArray, MapChildren> MapChildViews = new();

    // Arrow's map key/value getters wrap StructArray.Fields on every access.
    // Borrow those children once per array without retaining the source owner.
    private static MapChildren ChildrenOf(MapArray map) => MapChildViews.GetValue(map, static source =>
    {
        var fields = source.KeyValues.Fields;
        return new(fields[0], fields[1]);
    });

    private static Expr LocationOf(ScalarExpression expression)
    {
        if (expression.Location is { } location) return location;
        Expr array = expression.Path is { } path
            ? Expr.Call(Expr.Constant(path), nameof(StructPath.Resolve), null, Batch, Row)
            : expression.Column >= 0
                ? Expr.Call(Batch, ColumnAt, Expr.Constant(expression.Column))
                : throw new ArgumentException("Collection lookup requires an Arrow collection expression.");
        return Expr.Call(typeof(ScalarExpression), nameof(Locate), null, array, Row);
    }

    private static ArrowLocation Locate(IArrowArray? array, int index) =>
        array is null || array.IsNull(index) ? default : new(array, index);

    private static ScalarExpression Located(IArrowType type, Expr location, bool nullable, bool allowStruct)
    {
        if (!allowStruct && ArrowValues.IsNested(type))
            throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        if (!allowStruct && type is FloatType)
            throw new NotSupportedException("Float32 scalar operations are not supported.");
        var selected = Expr.Variable(typeof(ArrowLocation), "selected");
        var array = Expr.Property(selected, nameof(ArrowLocation.Array));
        var index = Expr.Property(selected, nameof(ArrowLocation.Index));
        Expr value = ArrowValues.IsNested(type) ? array : ReadColumn(type, array, index);
        var body = Expr.Block([selected], Expr.Assign(selected, location),
            Expr.Condition(Expr.ReferenceEqual(array, Expr.Constant(null)), Expr.Default(value.Type), value));
        return new ScalarExpression(type, body, nullable) { Location = location };
    }

    private static ScalarExpression BindCollectionLookup(JsonElement node, Schema schema, string op, bool allowStruct)
    {
        var parent = BindCore(node.GetProperty("arg"), schema, allowStruct: true);
        var keyNode = node.GetProperty("key");
        if (op == "getItem" && parent.Type is StructType)
        {
            if (!keyNode.TryGetProperty("lit", out var literal) || literal.ValueKind != JsonValueKind.String)
                throw new ArgumentException("Struct getItem requires a literal string field name.");
            return BindStructField(parent, literal.GetString(), allowStruct);
        }
        var key = BindCore(keyNode, schema, allowStruct: true);
        if (ArrowValues.IsNested(key.Type))
            throw new NotSupportedException("Collection lookup keys must be scalar.");
        if (parent.Type is MapType map && op != "get")
        {
            var mapKey = map.KeyField.DataType;
            bool integers = mapKey is Int32Type or Int64Type && key.Type is Int32Type or Int64Type;
            bool floating = mapKey is FloatType or DoubleType && key.Type is FloatType or DoubleType;
            if (ArrowValues.IsNested(mapKey) || !ArrowValues.IsSupported(mapKey) ||
                key.Type is not NullType && !integers && !floating && !ArrowValues.SameType(mapKey, key.Type))
                throw new ArgumentException($"Map lookup key '{key.Type.Name}' does not match '{mapKey.Name}'.");
            Expr value = integers ? Coerce(key, Int64Type.Default)
                : floating ? Expr.Convert(key.Body, typeof(double?)) : key.Body;
            if (mapKey is StringType && key.Body is ConstantExpression { Value: string text })
                value = Expr.Constant(Encoding.UTF8.GetBytes(text));
            // Borrow source-backed keys directly from Arrow. Reading their scalar
            // Body would decode UTF-8 (or copy binary), then allocate the bytes
            // again for every row. Composed scalar keys still evaluate normally.
            var lookup = mapKey is StringType or BinaryType &&
                (key.Location is not null || key.Column >= 0 || key.Path is not null)
                ? Expr.Call(typeof(ScalarExpression), nameof(MapLookupBuffer), null,
                    LocationOf(parent), LocationOf(key))
                : value is ConstantExpression { Value: byte[] }
                    ? Expr.Call(typeof(ScalarExpression), nameof(MapLookupBytes), null, LocationOf(parent), value)
                    : Expr.Call(typeof(ScalarExpression), nameof(MapLookup), null,
                        LocationOf(parent), Expr.Convert(value, typeof(object)));
            var result = Located(map.ValueField.DataType, lookup, nullable: true, allowStruct);
            if (parent.Column >= 0 && mapKey is StringType or BinaryType &&
                (key.Column >= 0 || value is ConstantExpression { Value: byte[] }))
                result = result with { LookupProjection = new(parent.Column, key.Column,
                    (value as ConstantExpression)?.Value as byte[], null, op) };
            return result;
        }
        if (parent.Type is not ListType list)
            throw new ArgumentException($"{op} requires an array{(op == "get" ? "" : " or map")} operand.");
        if (key.Type is not (Int32Type or Int64Type or NullType))
            throw new ArgumentException("Array lookup requires an integral index.");
        var index = Coerce(key, Int64Type.Default);
        var arrayLookup = Expr.Call(typeof(ScalarExpression), nameof(ArrayLookup), null,
            LocationOf(parent), index, Expr.Constant(op));
        var arrayResult = Located(list.ValueDataType, arrayLookup, nullable: true, allowStruct);
        if (parent.Column >= 0)
            arrayResult = arrayResult with { LookupProjection = new(parent.Column, -1, null, index, op) };
        return arrayResult;
    }

    private static ArrowLocation ArrayLookup(ArrowLocation parent, long? key, string op)
    {
        if (parent.Array is null || !key.HasValue) return default;
        var array = (ListArray)parent.Array;
        var offsets = array.ValueOffsets;
        int start = offsets[parent.Index], length = offsets[parent.Index + 1] - start;
        long index = key.Value;
        if (op is "element_at" or "try_element_at")
        {
            if (index == 0) throw new ArgumentOutOfRangeException(nameof(key), "Array element_at index must not be zero.");
            index = index > 0 ? index - 1 : length + index;
        }
        if (index < 0 || index >= length)
        {
            if (op is "get" or "try_element_at") return default;
            throw new ArgumentOutOfRangeException(nameof(key), "Array lookup index is out of bounds.");
        }
        return Locate(parent.CollectionValues ?? array.Values, checked(start + (int)index));
    }

    private static ArrowLocation MapLookup(ArrowLocation parent, object? key)
    {
        if (parent.Array is null || key is null) return default;
        var map = (MapArray)parent.Array;
        var children = ChildrenOf(map);
        var keys = children.Keys;
        if (key is string text && keys is BinaryArray) return MapLookupBytes(parent, Encoding.UTF8.GetBytes(text));
        if (key is byte[] bytes && keys is BinaryArray) return MapLookupBytes(parent, bytes);
        var offsets = map.ValueOffsets;
        var cancellation = QueryResources.CurrentCancellation;
        for (int entry = offsets[parent.Index]; entry < offsets[parent.Index + 1]; entry++)
        {
            if ((entry & 1023) == 0) cancellation.ThrowIfCancellationRequested();
            if (MapKeyEquals(keys, entry, key)) return Locate(children.Values, entry);
        }
        return default;
    }

    private static ArrowLocation MapLookupBuffer(ArrowLocation parent, ArrowLocation key) =>
        parent.Array is null || key.Array is null ? default
            : MapLookupBytesCore(parent, ((BinaryArray)key.Array).GetBytes(key.Index));

    private static ArrowLocation MapLookupBytes(ArrowLocation parent, byte[] key) =>
        parent.Array is null ? default : MapLookupBytesCore(parent, key);

    private static ArrowLocation MapLookupBytesCore(ArrowLocation parent, ReadOnlySpan<byte> key)
    {
        var map = (MapArray)parent.Array!;
        var children = ChildrenOf(map);
        var keys = (BinaryArray)children.Keys;
        var offsets = map.ValueOffsets;
        int end = offsets[parent.Index + 1];
        var cancellation = QueryResources.CurrentCancellation;
        for (int entry = offsets[parent.Index]; entry < end; entry++)
        {
            if ((entry & 1023) == 0) cancellation.ThrowIfCancellationRequested();
            if (keys.IsValid(entry) && keys.GetBytes(entry).SequenceEqual(key))
                return Locate(children.Values, entry);
        }
        return default;
    }

    private static bool MapKeyEquals(IArrowArray keys, int index, object key) => !keys.IsNull(index) && (keys switch
    {
        Int32Array a => a.GetValue(index) == (long)key,
        Int64Array a => a.GetValue(index) == (long)key,
        FloatArray a => a.GetValue(index) is { } value && ArrowValues.CompareDouble(value, (double)key) == 0,
        DoubleArray a => a.GetValue(index) is { } value && ArrowValues.CompareDouble(value, (double)key) == 0,
        StringArray a => key is byte[] value && a.GetBytes(index).SequenceEqual(value),
        BinaryArray a => key is byte[] value && a.GetBytes(index).SequenceEqual(value),
        Decimal128Array a => Equals(ArrowValues.Get(a, index), key),
        FixedSizeBinaryArray a => key is byte[] value && a.GetBytes(index).SequenceEqual(value),
        _ => ArrowValues.ValueEquals(ArrowValues.Get(keys, index), key)
    });

    private static ArrowLocation StructLookup(ArrowLocation parent, int field) =>
        parent.Array is StructArray structure ? Locate(structure.Fields[field], parent.Index) : default;

    private static object? ReadLocationPayload(IArrowArray array, IArrowArray? collectionValues, int index)
    {
        if (collectionValues is not null && array is ListArray list)
        {
            if (list.IsNull(index)) return null;
            var offsets = list.ValueOffsets;
            int start = offsets[index], length = offsets[index + 1] - start;
            var items = new object?[length];
            for (int i = 0; i < length; i++)
                items[i] = StructColumns.ReadPayload(collectionValues, start + i);
            return items;
        }
        return StructColumns.ReadPayload(array, index);
    }

    private Func<RecordBatch, CancellationToken, IArrowArray> CompileLocationProjection()
    {
        var locate = Expr.Lambda<Func<RecordBatch, int, ArrowLocation>>(Location!, Batch, Row).Compile();
        return (batch, token) =>
        {
            token.ThrowIfCancellationRequested();
            var rows = new int[batch.Length];
            IArrowArray? source = null;
            IArrowArray? values = null;
            object?[]? materialized = null;
            for (int row = 0; row < rows.Length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                var selected = locate(batch, row);
                if (materialized is not null)
                {
                    materialized[row] = selected.Array is null
                        ? null
                        : ReadLocationPayload(selected.Array, selected.CollectionValues, selected.Index);
                    continue;
                }
                if (selected.Array is not null)
                {
                    if (source is null)
                    {
                        source = selected.Array;
                        values = selected.CollectionValues;
                    }
                    else if (!ReferenceEquals(source, selected.Array) || !ReferenceEquals(values, selected.CollectionValues))
                    {
                        materialized = new object?[batch.Length];
                        for (int prev = 0; prev < row; prev++)
                            materialized[prev] = rows[prev] < 0 ? null : ReadLocationPayload(source, values, rows[prev]);
                        materialized[row] = ReadLocationPayload(selected.Array, selected.CollectionValues, selected.Index);
                        continue;
                    }
                }
                rows[row] = selected.Array is null ? -1 : selected.Index;
            }
            if (materialized is not null) return ArrowValues.Build(Type, materialized);
            return source is null ? ArrowValues.Build(Type, Enumerable.Repeat<object?>(null, batch.Length))
                : values is not null ? CollectionColumns.GatherElements((ListArray)source, (ListType)Type, values, rows, token)
                : ArrowValues.Gather(source, rows, token);
        };
    }
}
