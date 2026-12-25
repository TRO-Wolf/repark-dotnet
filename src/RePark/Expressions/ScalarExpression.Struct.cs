using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    private StructPath? Path { get; init; }
    private Expr? StructPayload { get; init; }
    private bool RetainsInputBuffers { get; init; }
    internal bool SharesInputBuffers => Column >= 0 || Path is not null || RetainsInputBuffers;

    private static ScalarExpression BindStructField(JsonElement node, Schema schema, bool allowStruct)
    {
        var parent = BindCore(node.GetProperty("arg"), schema, allowStruct: true);
        return BindStructField(parent, node.GetProperty("field").GetString(), allowStruct);
    }

    private static ScalarExpression BindStructField(ScalarExpression parent, string? name, bool allowStruct)
    {
        if (parent.Type is not StructType structure ||
            !(parent.SharesInputBuffers || parent.Location is not null || parent.StructPayload is not null))
            throw new ArgumentException("getField requires a struct column.");
        int index = -1;
        for (int i = 0; i < structure.Fields.Count; i++)
        {
            if (structure.Fields[i].Name != name) continue;
            if (index >= 0) throw new ArgumentException($"Ambiguous struct field '{name}'.");
            index = i;
        }
        if (index < 0) throw new ArgumentException($"Unknown struct field '{name}'.");
        var field = structure.Fields[index];
        if (!allowStruct && ArrowValues.IsNested(field.DataType))
            throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        if (!allowStruct && field.DataType is FloatType)
            throw new NotSupportedException("Float32 scalar operations are not supported.");
        if (parent.Location is not null)
            return Located(field.DataType, Expr.Call(typeof(ScalarExpression), nameof(StructLookup), null,
                LocationOf(parent), Expr.Constant(index)), parent.Nullable || field.IsNullable, allowStruct);
        if (!parent.SharesInputBuffers && parent.StructPayload is not null)
        {
            if (field.DataType is StructType)
            {
                var childStruct = Expr.Call(typeof(ScalarExpression), nameof(ReadPayloadStructField), null,
                    parent.StructPayload, Expr.Constant(index));
                return new ScalarExpression(field.DataType, childStruct, parent.Nullable || field.IsNullable)
                {
                    StructPayload = childStruct
                };
            }
            if (ArrowValues.IsNested(field.DataType))
                throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
            var clr = ClrNullableType(field.DataType);
            var read = Expr.Call(typeof(ScalarExpression), nameof(ReadPayloadScalarField), [clr],
                parent.StructPayload, Expr.Constant(index));
            return new ScalarExpression(field.DataType, read, parent.Nullable || field.IsNullable);
        }
        var path = parent.Path is { } previous
            ? new StructPath(previous.Root, [.. previous.Ordinals, index])
            : new StructPath(parent.Column, [index]);

        // Predicates and composed expressions need a typed nullable scalar.
        // Direct projections instead share the selected child's Arrow buffers.
        var array = Expr.Variable(typeof(IArrowArray), "child");
        var resolve = Expr.Call(Expr.Constant(path), nameof(StructPath.Resolve), null, Batch, Row);
        Expr value = ArrowValues.IsNested(field.DataType) ? array : ReadColumn(field.DataType, array);
        var body = Expr.Block([array], Expr.Assign(array, resolve),
            Expr.Condition(Expr.ReferenceEqual(array, Expr.Constant(null)), Expr.Default(value.Type), value));
        return new ScalarExpression(field.DataType, body, parent.Nullable || field.IsNullable) { Path = path };
    }

    private sealed record StructPath(int Root, int[] Ordinals)
    {
        public IArrowArray? Resolve(RecordBatch batch, int row)
        {
            var array = batch.Column(Root);
            foreach (int index in Ordinals)
            {
                if (array.IsNull(row)) return null;
                array = ((StructArray)array).Fields[index];
            }
            return array.IsNull(row) ? null : array;
        }

        internal IArrowArray Project(RecordBatch batch, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            var leaf = batch.Column(Root);
            IArrowArray[]? sources = null;
            int count = 0;
            foreach (int index in Ordinals)
            {
                if (leaf.NullCount != 0)
                {
                    sources ??= new IArrowArray[Ordinals.Length + 1];
                    sources[count++] = leaf;
                }
                leaf = ((StructArray)leaf).Fields[index];
            }
            if (sources is null || leaf.NullCount == leaf.Length)
                return ArrowArrayFactory.SliceShared(leaf, 0, batch.Length);
            if (leaf.NullCount != 0) sources[count++] = leaf;

            // A null parent masks all descendants even if their physical bytes
            // are non-null. Keep offsets and value buffers, replacing only validity.
            var data = leaf.Data;
            var buffers = new ArrowBuffer[data.Buffers.Length];
            var children = new ArrayData[data.Children?.Length ?? 0];
            try
            {
                buffers[0] = ArrowValidity.Intersect(sources.AsSpan(0, count), batch.Length, data.Offset, token, out int nulls);
                for (int i = 1; i < buffers.Length; i++) buffers[i] = data.Buffers[i].Retain();
                for (int i = 0; i < children.Length; i++) children[i] = data.Children![i].Retain();
                return ArrowArrayFactory.BuildArray(new ArrayData(data.DataType, batch.Length, nulls,
                    data.Offset, buffers, children));
            }
            catch
            {
                foreach (var buffer in buffers) buffer.Dispose();
                foreach (var child in children) child?.Dispose();
                throw;
            }
        }
    }

    private static bool ContainsFloat(IArrowType type) => type switch
    {
        FloatType => true,
        StructType structure => structure.Fields.Any(field => ContainsFloat(field.DataType)),
        _ => false
    };

    private static void CheckComparableStructType(StructType structure)
    {
        if (!ArrowValues.IsKeySupported(structure))
            throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        if (ContainsFloat(structure))
            throw new NotSupportedException("Float32 scalar operations are not supported.");
    }

    private static void CheckComparableStructPair(StructType left, StructType right)
    {
        CheckComparableStructType(left);
        CheckComparableStructType(right);
        if (left.Fields.Count != right.Fields.Count)
            throw new ArgumentException($"Incompatible struct types '{left.Name}' and '{right.Name}'.");
        for (int i = 0; i < left.Fields.Count; i++)
            CheckComparableFieldTypes(left.Fields[i].DataType, right.Fields[i].DataType);
    }

    private static void CheckComparableFieldTypes(IArrowType a, IArrowType b)
    {
        if (ArrowValues.SameType(a, b) || a is NullType || b is NullType) return;
        if (a is StructType sa && b is StructType sb)
        {
            CheckComparableStructPair(sa, sb);
            return;
        }
        if ((IsNumber(a) || a is Decimal128Type) && (IsNumber(b) || b is Decimal128Type)) return;
        if (a is TimestampType ta && b is TimestampType tb && ta.IsTimeZoneAware == tb.IsTimeZoneAware) return;
        throw new ArgumentException($"Incompatible struct field types '{a.Name}' and '{b.Name}'.");
    }

    private static StructType CommonStructType(StructType left, StructType right, string function)
    {
        CheckComparableStructPair(left, right);
        var fields = new Field[left.Fields.Count];
        for (int i = 0; i < fields.Length; i++)
        {
            var lf = left.Fields[i];
            var rf = right.Fields[i];
            fields[i] = new Field(lf.Name, CommonValueType(lf.DataType, rf.DataType, function),
                lf.IsNullable || rf.IsNullable, lf.Metadata);
        }
        return new StructType(fields);
    }

    private static Expr StructPayloadExpr(ScalarExpression expr)
    {
        if (expr.Type is NullType) return Expr.Constant(null, typeof(object?[]));
        if (expr.StructPayload is not null) return expr.StructPayload;
        if (expr.Location is not null)
            return Expr.Call(typeof(ScalarExpression), nameof(ReadLocatedStruct), null, expr.Location);
        if (expr.Path is not null)
            return Expr.Call(typeof(ScalarExpression), nameof(ReadPathStruct), null, Expr.Constant(expr.Path), Batch, Row);
        if (expr.Column >= 0)
            return Expr.Call(typeof(ScalarExpression), nameof(ReadColumnStruct), null, Batch, Expr.Constant(expr.Column), Row);
        throw new ArgumentException("Expected a struct expression.");
    }

    private static Expr CoerceStructPayloadExpr(ScalarExpression expr, StructType target)
    {
        if (expr.Type is NullType) return Expr.Constant(null, typeof(object?[]));
        var payload = StructPayloadExpr(expr);
        if (ArrowValues.SameKeyType(expr.Type, target)) return payload;
        return Expr.Call(typeof(ScalarExpression), nameof(CoerceStructValue), null,
            payload, Expr.Constant((StructType)expr.Type), Expr.Constant(target));
    }

    private static object?[]? CoerceStructValue(object?[]? values, StructType source, StructType target)
    {
        if (values is null) return null;
        var result = new object?[values.Length];
        for (int i = 0; i < values.Length; i++)
            result[i] = CoerceFieldValue(values[i], source.Fields[i].DataType, target.Fields[i].DataType);
        return result;
    }

    private static object? CoerceFieldValue(object? value, IArrowType source, IArrowType target)
    {
        if (value is null || ArrowValues.SameType(source, target)) return value;
        if (source is StructType sa && target is StructType sb)
            return CoerceStructValue((object?[])value, sa, sb);
        return ConvertValue<object>(value, source, target, tolerant: false);
    }

    private static object?[]? ReadPayloadStructField(object?[]? payload, int index) =>
        payload is null ? null : (object?[]?)payload[index];

    private static T ReadPayloadScalarField<T>(object?[]? payload, int index) =>
        payload is null || payload[index] is null ? default! : (T)payload[index]!;

    private static object?[]? ReadColumnStruct(RecordBatch batch, int column, int row) =>
        (object?[]?)StructColumns.ReadPayload(batch.Column(column), row);

    private static object?[]? ReadPathStruct(StructPath path, RecordBatch batch, int row) =>
        path.Resolve(batch, row) is { } array ? (object?[]?)StructColumns.ReadPayload(array, row) : null;

    private static object?[]? ReadLocatedStruct(ArrowLocation loc) =>
        loc.Array is null ? null : (object?[]?)StructColumns.ReadPayload(loc.Array, loc.Index);

    private static object?[] ReadConstructedStruct(Func<RecordBatch, int, object?>[] readers, RecordBatch batch, int row)
    {
        var values = new object?[readers.Length];
        for (int i = 0; i < readers.Length; i++) values[i] = readers[i](batch, row);
        return values;
    }

    private static ScalarExpression BindStructComparison(string? op, ScalarExpression left, ScalarExpression right)
    {
        if (left.Type is not (StructType or NullType) || right.Type is not (StructType or NullType))
        {
            if (left.Type is ListType or MapType or LargeListType or FixedSizeListType ||
                right.Type is ListType or MapType or LargeListType or FixedSizeListType)
                throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
            throw new ArgumentException($"Incompatible scalar types '{left.Type.Name}' and '{right.Type.Name}'.");
        }
        _ = Comparison(op);
        if (left.Type is StructType ls && right.Type is StructType rs)
        {
            CheckComparableStructPair(ls, rs);
            var order = Expr.Call(typeof(ScalarExpression), nameof(CompareStructPayloads), null,
                StructPayloadExpr(left), StructPayloadExpr(right), Expr.Constant(ls), Expr.Constant(rs));
            return CompareOrder(op, order, left.Nullable || right.Nullable);
        }
        if (left.Type is StructType onlyLeft) CheckComparableStructType(onlyLeft);
        if (right.Type is StructType onlyRight) CheckComparableStructType(onlyRight);
        return new(BooleanType.Default, Expr.Constant(null, typeof(bool?)), true);
    }

    private static ScalarExpression BindStructDistinctComparison(bool distinct, ScalarExpression left, ScalarExpression right)
    {
        if (left.Type is not (StructType or NullType) || right.Type is not (StructType or NullType))
        {
            if (left.Type is ListType or MapType or LargeListType or FixedSizeListType ||
                right.Type is ListType or MapType or LargeListType or FixedSizeListType)
                throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
            throw new ArgumentException($"Incompatible scalar types '{left.Type.Name}' and '{right.Type.Name}'.");
        }
        if (left.Type is StructType ls && right.Type is StructType rs)
        {
            CheckComparableStructPair(ls, rs);
            var body = Expr.Call(typeof(ScalarExpression), nameof(CompareStructDistinct), null,
                StructPayloadExpr(left), StructPayloadExpr(right), Expr.Constant(ls), Expr.Constant(rs), Expr.Constant(distinct));
            return new(BooleanType.Default, body, false);
        }
        if (left.Type is StructType onlyLeft) CheckComparableStructType(onlyLeft);
        if (right.Type is StructType onlyRight) CheckComparableStructType(onlyRight);
        var present = left.Type is StructType ? StructPayloadExpr(left) : StructPayloadExpr(right);
        Expr isNull = Expr.ReferenceEqual(present, Expr.Constant(null, typeof(object?[])));
        Expr res = distinct ? Expr.Not(isNull) : isNull;
        return new(BooleanType.Default, Expr.Convert(res, typeof(bool?)), false);
    }

    private static bool? CompareStructDistinct(object?[]? left, object?[]? right, StructType leftType, StructType rightType, bool distinct)
    {
        if (left is null && right is null) return !distinct;
        if (left is null || right is null) return distinct;
        int cmp = CompareStructFields(left, leftType, right, rightType);
        return distinct ? cmp != 0 : cmp == 0;
    }

    private static int? CompareStructPayloads(object?[]? left, object?[]? right, StructType leftType, StructType rightType) =>
        left is null || right is null ? null : CompareStructFields(left, leftType, right, rightType);

    private static int CompareStructFields(object?[] left, StructType leftType, object?[] right, StructType rightType)
    {
        for (int i = 0; i < left.Length; i++)
        {
            var a = left[i];
            var b = right[i];
            if (a is null && b is null) continue;
            if (a is null) return -1;
            if (b is null) return 1;
            int cmp = CompareTypedField(a, leftType.Fields[i].DataType, b, rightType.Fields[i].DataType);
            if (cmp != 0) return cmp;
        }
        return 0;
    }

    private static int CompareTypedField(object a, IArrowType aType, object b, IArrowType bType)
    {
        if (aType is StructType sa && bType is StructType sb)
            return CompareStructFields((object?[])a, sa, (object?[])b, sb);
        if (aType is TimestampType ta && bType is TimestampType tb)
            return ((Int128)(long)a * Nanoseconds(ta.Unit)).CompareTo((Int128)(long)b * Nanoseconds(tb.Unit));
        if (aType is DoubleType || bType is DoubleType)
            return ArrowValues.CompareDouble(ToDouble(a, aType), ToDouble(b, bType));
        if (aType is Decimal128Type || bType is Decimal128Type)
        {
            Int128 lc = aType is Decimal128Type ? (Int128)a : Convert.ToInt64(a);
            int ls = aType is Decimal128Type ld ? ld.Scale : 0;
            Int128 rc = bType is Decimal128Type ? (Int128)b : Convert.ToInt64(b);
            int rs = bType is Decimal128Type rd ? rd.Scale : 0;
            return DecimalMath.Compare(lc, ls, rc, rs)!.Value;
        }
        return ArrowValues.Compare(a, b);
    }
}
