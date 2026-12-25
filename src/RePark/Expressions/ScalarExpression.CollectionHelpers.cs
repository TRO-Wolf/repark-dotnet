using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace QEngine;

internal sealed partial record ScalarExpression
{
    private static ScalarExpression BindCollectionHelper(JsonElement node, Schema schema, string op, bool allowStruct)
    {
        var argument = BindCore(node.GetProperty("arg"), schema, allowStruct: true);
        if (op is "size" or "cardinality" or "array_size")
        {
            if (argument.Type is NullType)
                return new(Int32Type.Default, Expr.Constant(null, typeof(int?)), true);
            if (argument.Type is not (ListType or MapType) || op == "array_size" && argument.Type is MapType)
                throw new ArgumentException($"{op} requires an array{(op == "array_size" ? "" : " or map")} operand.");
            return new(Int32Type.Default,
                Expr.Call(typeof(ScalarExpression), nameof(CollectionSize), null, LocationOf(argument)), argument.Nullable);
        }

        if (argument.Type is NullType)
            return Located(new ListType(new Field("element", NullType.Default, true)),
                Expr.Default(typeof(ArrowLocation)), nullable: true, allowStruct);
        if (argument.Type is not MapType map)
            throw new ArgumentException($"{op} requires a map operand.");
        bool keys = op == "map_keys";
        var field = keys ? map.KeyField : map.ValueField;
        // Spark exposes containsNull=true for both map helper arrays, including
        // maps whose key or value fields are required.
        var type = new ListType(new Field("element", field.DataType, true));
        var location = Expr.Call(typeof(ScalarExpression), nameof(MapElements), null,
            LocationOf(argument), Expr.Constant(keys));
        return Located(type, location, argument.Nullable, allowStruct);
    }

    private static int? CollectionSize(ArrowLocation location)
    {
        if (location.Array is not ListArray array) return null;
        var offsets = array.ValueOffsets;
        return offsets[location.Index + 1] - offsets[location.Index];
    }

    // The view carries the map's offsets and validity with its selected Arrow
    // child. A following lookup reads that child directly; only a projection
    // gathers it into a standalone typed list with independent ownership.
    private static ArrowLocation MapElements(ArrowLocation parent, bool keys)
    {
        if (parent.Array is not MapArray map) return default;
        var children = ChildrenOf(map);
        return new(map, parent.Index, keys ? children.Keys : children.Values);
    }
}
