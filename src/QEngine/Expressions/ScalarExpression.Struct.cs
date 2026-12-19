using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Expr = System.Linq.Expressions.Expression;

namespace QEngine;

internal sealed partial record ScalarExpression
{
    private StructPath? Path { get; init; }
    private bool RetainsInputBuffers { get; init; }
    internal bool SharesInputBuffers => Column >= 0 || Path is not null || RetainsInputBuffers;

    private static ScalarExpression BindStructField(JsonElement node, Schema schema, bool allowStruct)
    {
        var parent = BindCore(node.GetProperty("arg"), schema, allowStruct: true);
        return BindStructField(parent, node.GetProperty("field").GetString(), allowStruct);
    }

    private static ScalarExpression BindStructField(ScalarExpression parent, string? name, bool allowStruct)
    {
        if (parent.Type is not StructType structure || !(parent.SharesInputBuffers || parent.Location is not null))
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
}
