using System.Linq.Expressions;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace RePark;

internal sealed partial record ScalarExpression
{
    private static ScalarExpression BindNullIf(ScalarExpression left, ScalarExpression right)
    {
        var equal = BindBinary("eq", left, right);
        if (left.Type is NullType)
        {
            var target = right.Type is NullType ? NullType.Default : right.Type;
            var body = Expr.Default(ClrNullableType(target));
            return target is StructType
                ? new(target, body, true) { StructPayload = body }
                : new(target, body, true);
        }
        if (left.Type is StructType)
        {
            var nullBody = Expr.Constant(null, typeof(object?[]));
            var nullResult = new ScalarExpression(left.Type, nullBody, true) { StructPayload = nullBody };
            return Conditional(equal, nullResult, left);
        }
        var scalarNull = new ScalarExpression(left.Type, Expr.Default(left.Body.Type), true);
        return Conditional(equal, scalarNull, left);
    }

    private static ScalarExpression BindIfNull(ScalarExpression[] args, string op)
    {
        if (args.Length != 2) throw new ArgumentException($"{op.ToUpperInvariant()} requires two arguments.");
        return Coalesce(args);
    }

    private static Type ClrNullableType(IArrowType type) => type switch
    {
        Int32Type or Date32Type => typeof(int?),
        Int64Type or TimestampType => typeof(long?),
        FloatType => typeof(float?),
        DoubleType => typeof(double?),
        BooleanType => typeof(bool?),
        StringType => typeof(string),
        BinaryType => typeof(byte[]),
        Decimal128Type => typeof(Int128?),
        FixedSizeBinaryType => typeof(byte[]),
        StructType => typeof(object?[]),
        _ => typeof(object)
    };

    private static ScalarExpression BindStructConstructor(JsonElement node, Schema schema, bool allowStruct)
    {
        if (!allowStruct) throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        var argNodes = node.GetProperty("args").EnumerateArray().ToArray();
        if (argNodes.Length == 0) throw new ArgumentException("STRUCT requires at least one argument.");
        string?[]? explicitNames = null;
        if (node.TryGetProperty("names", out var namesEl))
            explicitNames = namesEl.EnumerateArray().Select(n => n.ValueKind == JsonValueKind.String ? n.GetString() : null).ToArray();

        var children = new ScalarExpression[argNodes.Length];
        var fields = new Field[argNodes.Length];
        var used = new HashSet<string>(StringComparer.Ordinal);
        for (int i = 0; i < argNodes.Length; i++)
        {
            children[i] = BindCore(argNodes[i], schema, allowStruct: true);
            string fieldName = explicitNames is not null && i < explicitNames.Length && !string.IsNullOrEmpty(explicitNames[i])
                ? explicitNames[i]!
                : argNodes[i].TryGetProperty("col", out var colEl) && colEl.ValueKind == JsonValueKind.String
                    ? colEl.GetString()!
                    : $"col{i + 1}";
            if (!used.Add(fieldName)) throw new ArgumentException($"Duplicate struct field '{fieldName}'.");
            fields[i] = new Field(fieldName, children[i].Type, children[i].Nullable);
        }
        return MakeStructExpression(new StructType(fields), children, allowStruct);
    }

    private static ScalarExpression BindNamedStructConstructor(JsonElement node, Schema schema, bool allowStruct)
    {
        if (!allowStruct) throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        var argNodes = node.GetProperty("args").EnumerateArray().ToArray();
        if (argNodes.Length < 2 || (argNodes.Length & 1) != 0)
            throw new ArgumentException("NAMED_STRUCT requires an even positive number of name/value arguments.");
        int count = argNodes.Length / 2;
        var children = new ScalarExpression[count];
        var fields = new Field[count];
        var used = new HashSet<string>(StringComparer.Ordinal);
        for (int i = 0; i < count; i++)
        {
            var keyNode = argNodes[2 * i];
            if (!keyNode.TryGetProperty("lit", out var lit) || lit.ValueKind != JsonValueKind.String)
                throw new ArgumentException("NAMED_STRUCT field names must be non-null string literals.");
            string fieldName = lit.GetString()!;
            if (!used.Add(fieldName)) throw new ArgumentException($"Duplicate struct field '{fieldName}'.");
            children[i] = BindCore(argNodes[2 * i + 1], schema, allowStruct: true);
            fields[i] = new Field(fieldName, children[i].Type, children[i].Nullable);
        }
        return MakeStructExpression(new StructType(fields), children, allowStruct);
    }

    private static ScalarExpression MakeStructExpression(StructType structType, ScalarExpression[] children, bool allowStruct)
    {
        var projections = children.Select(c => c.CompileProjection()).ToArray();
        var rowReaders = children.Select(CompileRowPayloadReader).ToArray();
        var location = Expr.Call(typeof(ScalarExpression), nameof(BuildSingleRowStruct), null,
            Expr.Constant(structType), Expr.Constant(rowReaders), Batch, Row);
        var expr = Located(structType, location, nullable: false, allowStruct);
        return expr with
        {
            StructPayload = Expr.Call(typeof(ScalarExpression), nameof(ReadConstructedStruct), null,
                Expr.Constant(rowReaders), Batch, Row),
            RetainsInputBuffers = children.Any(c => c.SharesInputBuffers),
            CustomProjection = (batch, token) =>
            {
                token.ThrowIfCancellationRequested();
                var built = new List<IArrowArray>(projections.Length);
                try
                {
                    foreach (var project in projections)
                        built.Add(project(batch, token));
                    return new StructArray(structType, batch.Length, built, ArrowBuffer.Empty, 0);
                }
                catch
                {
                    foreach (var arr in built) arr.Dispose();
                    throw;
                }
            }
        };
    }

    private static ArrowLocation BuildSingleRowStruct(StructType structType,
        Func<RecordBatch, int, object?>[] readers, RecordBatch batch, int row)
    {
        var values = new object?[readers.Length];
        for (int i = 0; i < readers.Length; i++) values[i] = readers[i](batch, row);
        return new ArrowLocation(StructColumns.Build(structType, [values]), 0);
    }

    private static ScalarExpression BindArrayConstructor(JsonElement node, Schema schema, bool allowStruct)
    {
        if (!allowStruct) throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        var argNodes = node.GetProperty("args").EnumerateArray().ToArray();
        if (argNodes.Length == 0)
        {
            var emptyType = new ListType(new Field("element", NullType.Default, true));
            var emptyLoc = Expr.Call(typeof(ScalarExpression), nameof(BuildEmptyList), null, Expr.Constant(emptyType));
            return Located(emptyType, emptyLoc, nullable: false, allowStruct) with
            {
                CustomProjection = (batch, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    var offsets = new ArrowBuffer.Builder<int>(batch.Length + 1);
                    for (int i = 0; i <= batch.Length; i++) offsets.Append(0);
                    return new ListArray(emptyType, batch.Length, offsets.Build(), new NullArray(0), ArrowBuffer.Empty, 0);
                }
            };
        }

        var rawArgs = argNodes.Select(a => BindCore(a, schema, allowStruct: true)).ToArray();
        var common = ResolveCollectionElementType(rawArgs, "ARRAY");
        var aligned = rawArgs.Select(a => CoerceCollectionElement(a, common)).ToArray();
        bool elemNullable = aligned.Any(a => a.Nullable);
        var listType = new ListType(new Field("element", common, elemNullable));
        var projections = aligned.Select(a => a.CompileProjection()).ToArray();
        var rowReaders = aligned.Select(CompileRowPayloadReader).ToArray();
        var location = Expr.Call(typeof(ScalarExpression), nameof(BuildSingleRowList), null,
            Expr.Constant(listType), Expr.Constant(rowReaders), Batch, Row);
        return Located(listType, location, nullable: false, allowStruct) with
        {
            CustomProjection = (batch, token) =>
            {
                token.ThrowIfCancellationRequested();
                var cols = new List<IArrowArray>(projections.Length);
                try
                {
                    foreach (var project in projections) cols.Add(project(batch, token));
                    int k = cols.Count;
                    var offsets = new ArrowBuffer.Builder<int>(batch.Length + 1);
                    offsets.Append(0);
                    int total = 0;
                    var flat = new List<object?>(checked(batch.Length * k));
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        for (int c = 0; c < k; c++) flat.Add(StructColumns.ReadPayload(cols[c], row));
                        total = checked(total + k);
                        offsets.Append(total);
                    }
                    var values = ArrowValues.Build(common, flat);
                    return new ListArray(listType, batch.Length, offsets.Build(), values, ArrowBuffer.Empty, 0);
                }
                finally
                {
                    foreach (var arr in cols) arr.Dispose();
                }
            }
        };
    }

    private static ArrowLocation BuildEmptyList(ListType listType)
    {
        var offsets = new ArrowBuffer.Builder<int>(2);
        offsets.Append(0);
        offsets.Append(0);
        return new ArrowLocation(new ListArray(listType, 1, offsets.Build(), new NullArray(0), ArrowBuffer.Empty, 0), 0);
    }

    private static ArrowLocation BuildSingleRowList(ListType listType,
        Func<RecordBatch, int, object?>[] readers, RecordBatch batch, int row)
    {
        var values = new object?[readers.Length];
        for (int i = 0; i < readers.Length; i++) values[i] = readers[i](batch, row);
        return new ArrowLocation(CollectionColumns.Build(listType, [values]), 0);
    }

    private static ScalarExpression BindMapConstructor(JsonElement node, Schema schema, bool allowStruct)
    {
        if (!allowStruct) throw new NotSupportedException("Struct/list/map scalar operations are not supported.");
        var argNodes = node.GetProperty("args").EnumerateArray().ToArray();
        if ((argNodes.Length & 1) != 0)
            throw new ArgumentException("CREATE_MAP requires an even number of key/value arguments.");
        int pairs = argNodes.Length / 2;
        if (pairs == 0)
        {
            var emptyMapType = new MapType(
                new Field("key", StringType.Default, false),
                new Field("value", NullType.Default, true),
                false);
            var emptyLoc = Expr.Call(typeof(ScalarExpression), nameof(BuildEmptyMap), null, Expr.Constant(emptyMapType));
            return Located(emptyMapType, emptyLoc, nullable: false, allowStruct) with
            {
                CustomProjection = (batch, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    var offsets = new ArrowBuffer.Builder<int>(batch.Length + 1);
                    for (int i = 0; i <= batch.Length; i++) offsets.Append(0);
                    var emptyEntries = ArrowValues.Build(emptyMapType.KeyValueType, []);
                    return new MapArray(emptyMapType, batch.Length, offsets.Build(), emptyEntries, ArrowBuffer.Empty, 0);
                }
            };
        }

        var rawKeys = new ScalarExpression[pairs];
        var rawVals = new ScalarExpression[pairs];
        for (int i = 0; i < pairs; i++)
        {
            rawKeys[i] = BindCore(argNodes[2 * i], schema, allowStruct: false);
            if (ArrowValues.IsNested(rawKeys[i].Type))
                throw new NotSupportedException("Map keys must be scalar.");
            rawVals[i] = BindCore(argNodes[2 * i + 1], schema, allowStruct: true);
        }
        var keyType = ResolveCollectionElementType(rawKeys, "CREATE_MAP key");
        if (keyType is NullType) throw new ArgumentException("Map key cannot be null.");
        var valType = ResolveCollectionElementType(rawVals, "CREATE_MAP value");
        var alignedKeys = rawKeys.Select(k => CoerceCollectionElement(k, keyType)).ToArray();
        var alignedVals = rawVals.Select(v => CoerceCollectionElement(v, valType)).ToArray();
        var mapType = new MapType(
            new Field("key", keyType, false),
            new Field("value", valType, alignedVals.Any(v => v.Nullable)),
            false);

        var keyProjs = alignedKeys.Select(k => k.CompileProjection()).ToArray();
        var valProjs = alignedVals.Select(v => v.CompileProjection()).ToArray();
        var keyReaders = alignedKeys.Select(CompileRowPayloadReader).ToArray();
        var valReaders = alignedVals.Select(CompileRowPayloadReader).ToArray();
        var location = Expr.Call(typeof(ScalarExpression), nameof(BuildSingleRowMap), null,
            Expr.Constant(mapType), Expr.Constant(keyReaders), Expr.Constant(valReaders), Batch, Row);

        return Located(mapType, location, nullable: false, allowStruct) with
        {
            CustomProjection = (batch, token) =>
            {
                token.ThrowIfCancellationRequested();
                var keyCols = new List<IArrowArray>(pairs);
                var valCols = new List<IArrowArray>(pairs);
                try
                {
                    foreach (var p in keyProjs) keyCols.Add(p(batch, token));
                    foreach (var p in valProjs) valCols.Add(p(batch, token));
                    var offsets = new ArrowBuffer.Builder<int>(batch.Length + 1);
                    offsets.Append(0);
                    int total = 0;
                    var flatKeys = new List<object?>(checked(batch.Length * pairs));
                    var flatVals = new List<object?>(checked(batch.Length * pairs));
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        int rowStart = flatKeys.Count;
                        for (int p = 0; p < pairs; p++)
                        {
                            var k = ArrowValues.Get(keyCols[p], row)
                                ?? throw new ArgumentException("Map key cannot be null.");
                            for (int prev = rowStart; prev < flatKeys.Count; prev++)
                                if (ArrowValues.Compare(k, flatKeys[prev]!) == 0)
                                    throw new ArgumentException($"Duplicate map key '{k}'.");
                            flatKeys.Add(k);
                            flatVals.Add(StructColumns.ReadPayload(valCols[p], row));
                        }
                        total = checked(total + pairs);
                        offsets.Append(total);
                    }
                    var kArr = ArrowValues.Build(keyType, flatKeys);
                    var vArr = ArrowValues.Build(valType, flatVals);
                    var entries = new StructArray(mapType.KeyValueType, total, [kArr, vArr], ArrowBuffer.Empty, 0);
                    return new MapArray(mapType, batch.Length, offsets.Build(), entries, ArrowBuffer.Empty, 0);
                }
                finally
                {
                    foreach (var a in keyCols) a.Dispose();
                    foreach (var a in valCols) a.Dispose();
                }
            }
        };
    }

    private static ArrowLocation BuildEmptyMap(MapType mapType)
    {
        var offsets = new ArrowBuffer.Builder<int>(2);
        offsets.Append(0);
        offsets.Append(0);
        var entries = ArrowValues.Build(mapType.KeyValueType, []);
        return new ArrowLocation(new MapArray(mapType, 1, offsets.Build(), entries, ArrowBuffer.Empty, 0), 0);
    }

    private static ArrowLocation BuildSingleRowMap(MapType mapType,
        Func<RecordBatch, int, object?>[] keyReaders, Func<RecordBatch, int, object?>[] valReaders,
        RecordBatch batch, int row)
    {
        int pairs = keyReaders.Length;
        var entries = new object?[pairs];
        var seenKeys = new object[pairs];
        for (int i = 0; i < pairs; i++)
        {
            var k = keyReaders[i](batch, row) ?? throw new ArgumentException("Map key cannot be null.");
            for (int prev = 0; prev < i; prev++)
                if (ArrowValues.Compare(k, seenKeys[prev]) == 0)
                    throw new ArgumentException($"Duplicate map key '{k}'.");
            seenKeys[i] = k;
            entries[i] = new object?[] { k, valReaders[i](batch, row) };
        }
        return new ArrowLocation(CollectionColumns.Build(mapType, [entries]), 0);
    }

    private static IArrowType ResolveCollectionElementType(ScalarExpression[] args, string label)
    {
        IArrowType common = NullType.Default;
        foreach (var arg in args)
        {
            if (arg.Type is NullType) continue;
            if (common is NullType) { common = arg.Type; continue; }
            if (ArrowValues.SameType(common, arg.Type)) continue;
            if (common is StructType cs && arg.Type is StructType rs)
            {
                common = CommonStructType(cs, rs, label);
                continue;
            }
            if (ArrowValues.IsNested(common) || ArrowValues.IsNested(arg.Type))
                throw new ArgumentException($"{label} elements have incompatible nested types '{common.Name}' and '{arg.Type.Name}'.");
            if (common is Decimal128Type ld && arg.Type is Decimal128Type rd)
            {
                int scale = Math.Max(ld.Scale, rd.Scale);
                int integral = Math.Max(ld.Precision - ld.Scale, rd.Precision - rd.Scale);
                common = new Decimal128Type(Math.Min(38, integral + scale), scale);
            }
            else if (common is Decimal128Type d1 && arg.Type is Int32Type or Int64Type)
            {
                int intDigits = arg.Type is Int32Type ? 10 : 20;
                common = new Decimal128Type(Math.Min(38, Math.Max(d1.Precision - d1.Scale, intDigits) + d1.Scale), d1.Scale);
            }
            else if (arg.Type is Decimal128Type d2 && common is Int32Type or Int64Type)
            {
                int intDigits = common is Int32Type ? 10 : 20;
                common = new Decimal128Type(Math.Min(38, Math.Max(d2.Precision - d2.Scale, intDigits) + d2.Scale), d2.Scale);
            }
            else if ((common is Decimal128Type && arg.Type is FloatType or DoubleType) || (arg.Type is Decimal128Type && common is FloatType or DoubleType))
            {
                common = DoubleType.Default;
            }
            else
            {
                common = CommonType(common, arg.Type);
            }
        }
        return common;
    }

    private static ScalarExpression CoerceCollectionElement(ScalarExpression expr, IArrowType target)
    {
        if (ArrowValues.SameType(expr.Type, target)) return expr;
        if (target is StructType targetStruct && expr.Type is StructType)
        {
            var body = CoerceStructPayloadExpr(expr, targetStruct);
            return new(targetStruct, body, expr.Nullable) { StructPayload = body };
        }
        if (ArrowValues.IsNested(target))
        {
            if (expr.Type is NullType)
                return Located(target, Expr.Default(typeof(ArrowLocation)), true, allowStruct: true);
            throw new ArgumentException($"Cannot coerce '{expr.Type.Name}' to '{target.Name}'.");
        }
        return Cast(expr, target, tolerant: false);
    }

    private static Func<RecordBatch, int, object?> CompileRowPayloadReader(ScalarExpression expr)
    {
        if (expr.StructPayload is not null)
            return Expr.Lambda<Func<RecordBatch, int, object?>>(Expr.Convert(expr.StructPayload, typeof(object)), Batch, Row).Compile();
        if (ArrowValues.IsNested(expr.Type))
        {
            var locate = Expr.Lambda<Func<RecordBatch, int, ArrowLocation>>(LocationOf(expr), Batch, Row).Compile();
            return (batch, row) =>
            {
                var loc = locate(batch, row);
                return loc.Array is null ? null : StructColumns.ReadPayload(loc.Array, loc.Index);
            };
        }
        return Expr.Lambda<Func<RecordBatch, int, object?>>(Expr.Convert(expr.Body, typeof(object)), Batch, Row).Compile();
    }
}
