using System.Text.Json;
using System.Text.Json.Nodes;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

public static partial class QueryEngine
{
    private static bool IsGenerator(JsonElement expression) => expression.ValueKind == JsonValueKind.Object &&
        expression.TryGetProperty("op", out var op) && op.ValueKind == JsonValueKind.String &&
        op.GetString() is "explode" or "explode_outer" or "posexplode" or "posexplode_outer" or "inline" or "inline_outer";

    internal static bool ContainsGenerator(JsonElement expression) => expression.ValueKind switch
    {
        JsonValueKind.Object => IsGenerator(expression) || expression.EnumerateObject().Any(p => ContainsGenerator(p.Value)),
        JsonValueKind.Array => expression.EnumerateArray().Any(ContainsGenerator),
        _ => false
    };

    private static Relation WithGeneratedColumn(Relation input, string name, JsonElement expression, EngineOptions options)
    {
        var shape = BindGenerator(expression, input.Schema);
        if (shape.Fields.Length != 1)
            throw new ArgumentException("withColumn requires a generator with exactly one output.");
        var generated = JsonNode.Parse(expression.GetRawText())!.AsObject();
        generated["aliases"] = new JsonArray(name);
        var replacement = new JsonObject { ["name"] = name, ["expr"] = generated };
        var columns = new JsonArray();
        foreach (var field in input.Schema.FieldsList)
            columns.Add(field.Name == name ? replacement : NamedColumn(field.Name));
        if (replacement.Parent is null) columns.Add(replacement);
        return Project(input, JsonSerializer.SerializeToElement(columns), options);
    }

    private sealed record GeneratorShape(ScalarExpression Collection, bool Outer, bool Positional, bool Inline, Field[] Fields);

    private static GeneratorShape BindGenerator(JsonElement node, Schema schema)
    {
        if (node.EnumerateObject().Any(p => p.Name is not ("op" or "arg" or "aliases")) ||
            !node.TryGetProperty("arg", out var argument))
            throw new ArgumentException("A generator requires an arg expression and optional aliases.");
        if (ContainsGenerator(argument)) throw new ArgumentException("Generators cannot be nested.");
        var collection = ScalarExpression.BindCore(argument, schema, allowStruct: true);
        string op = node.GetProperty("op").GetString()!;
        bool outer = op.EndsWith("_outer", StringComparison.Ordinal);
        bool positional = op.StartsWith("posexplode", StringComparison.Ordinal);
        bool inline = op.StartsWith("inline", StringComparison.Ordinal);
        Field[] children;
        string[] names;
        if (inline)
        {
            if (collection.Type is not ListType { ValueDataType: StructType structure } list)
                throw new ArgumentException("inline and inline_outer require an array of structs.");
            children = structure.Fields.Select(field => new Field(field.Name, field.DataType,
                outer || list.ValueField.IsNullable || field.IsNullable, field.Metadata)).ToArray();
            names = children.Select(field => field.Name).ToArray();
        }
        else
        {
            if (collection.Type is not (ListType or MapType))
                throw new ArgumentException("explode and posexplode generators require an array or map operand.");
            children = collection.Type is ListType list ? [list.ValueField]
                : [((MapType)collection.Type).KeyField, ((MapType)collection.Type).ValueField];
            names = children.Length == 1 ? ["col"] : ["key", "value"];
            children = children.Select((field, i) => new Field(names[i], field.DataType,
                outer || field.IsNullable, field.Metadata)).ToArray();
            if (positional)
            {
                children = [new Field("pos", Int32Type.Default, outer), ..children];
                names = ["pos", ..names];
            }
        }
        if (node.TryGetProperty("aliases", out var aliases))
        {
            if (aliases.ValueKind != JsonValueKind.Array || aliases.GetArrayLength() != children.Length ||
                aliases.EnumerateArray().Any(alias => alias.ValueKind != JsonValueKind.String || string.IsNullOrEmpty(alias.GetString())))
                throw new ArgumentException($"This generator requires {children.Length} nonempty string aliases.");
            names = aliases.EnumerateArray().Select(alias => alias.GetString()!).ToArray();
        }
        var fields = children.Select((field, i) => new Field(names[i], field.DataType, field.IsNullable, field.Metadata)).ToArray();
        EnsureUnique(fields);
        return new(collection, outer, positional, inline, fields);
    }

    // Input rows and collection entries have separate bounded index buffers. In
    // particular, one very large collection never creates a collection-sized
    // row map or an object[] representation of its contents.
    private static Relation GenerateProjection(Relation input, JsonElement columns, EngineOptions options)
    {
        var fields = new List<Field>();
        var expressions = new List<ScalarExpression>();
        var outputs = new List<(int Expression, int Child)>();
        int generator = -1;
        GeneratorShape? shape = null;
        foreach (var column in columns.EnumerateArray())
        {
            var node = column.GetProperty("expr");
            if (!IsGenerator(node))
            {
                if (ContainsGenerator(node))
                    throw new ArgumentException("A generator must be a top-level SELECT projection.");
                string name = column.GetProperty("name").GetString() ?? throw new ArgumentException("Expected a projection name.");
                var scalar = ScalarExpression.BindCore(node, input.Schema, allowStruct: true);
                var metadata = scalar.Column >= 0 ? input.Schema[scalar.Column].Metadata : null;
                fields.Add(new Field(name, scalar.Type, scalar.Nullable, metadata));
                outputs.Add((expressions.Count, 0));
                expressions.Add(scalar);
                continue;
            }

            if (generator >= 0) throw new ArgumentException("Only one generator is supported per SELECT projection.");
            shape = BindGenerator(node, input.Schema);
            generator = expressions.Count;
            expressions.Add(shape.Collection);
            for (int i = 0; i < shape.Fields.Length; i++)
            {
                fields.Add(shape.Fields[i]);
                int child = shape.Inline ? 4 + i : shape.Positional && i == 0 ? -1
                    : shape.Collection.Type is ListType ? 1 : 2 + i - (shape.Positional ? 1 : 0);
                outputs.Add((generator, child));
            }
        }
        EnsureUnique(fields);
        var schema = new Schema(fields, null);
        var compute = expressions.Select(expression => expression.CompileProjection()).ToArray();
        var evaluatedSchema = shape!.Inline ? new Schema([
            new Field("collection", shape.Collection.Type, shape.Collection.Nullable)], null) : null;
        // Expansion duplicates ordinary columns and changes cardinality. Neither
        // source uniqueness, exact estimates nor key ranges survive that change.
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            using var memory = QueryResources.Current.MemoryAccount("Generator projection");
            memory.Reserve(checked(64L + 2L * sizeof(int) * options.BatchSize));
            var rows = new int[options.BatchSize];
            var entries = new int[options.BatchSize];
            foreach (var batch in input.Read(token))
            {
                BatchOwner? sourceOwner = null;
                try
                {
                    var arrays = new List<IArrowArray>(compute.Length);
                    BatchOwner? evaluatedOwner = null;
                    try
                    {
                        foreach (var evaluate in compute) arrays.Add(evaluate(batch, token));
                        var collection = (ListArray)arrays[generator];
                        // Map key/value getters wrap their child arrays. Borrow
                        // those children once rather than allocating per entry.
                        var mapFields = collection is MapArray map ? map.KeyValues.Fields : null;
                        var structure = shape!.Inline ? (StructArray)collection.Values : null;
                        var outputArrays = outputs.Select(output => output.Child switch
                        {
                            1 => collection.Values,
                            2 => mapFields![0],
                            3 => mapFields![1],
                            -1 => null,
                            >= 4 => structure!.Fields[output.Child - 4],
                            _ => arrays[output.Expression]
                        }).ToArray();
                        int count = 0;
                        long payloadBytes = 0;
                        long targetBytes = Math.Max(1, options.MaxMemoryBytes / 16);
                        for (int row = 0; row < batch.Length; row++)
                        {
                            token.ThrowIfCancellationRequested();
                            int first = collection.IsNull(row) ? 0 : collection.ValueOffsets[row];
                            int last = collection.IsNull(row) ? 0 : collection.ValueOffsets[row + 1];
                            if (first == last && !shape.Outer) continue;
                            // A SELECT * can repeat a large collection for every
                            // entry. Size neighboring payloads once per input row
                            // and flush early, permitting one oversized row.
                            long ordinaryBytes = RetainedSize.ReferenceArray(fields.Count);
                            for (int i = 0; i < outputs.Count; i++)
                                if (outputs[i].Child == 0)
                                    ordinaryBytes = checked(ordinaryBytes + RetainedSize.Value(outputArrays[i]!, row, token));
                            int entry = first == last ? -1 : first;
                            do
                            {
                                if ((count & 1023) == 0) token.ThrowIfCancellationRequested();
                                long rowBytes = ordinaryBytes;
                                for (int i = 0; i < outputs.Count; i++)
                                    if (outputs[i].Child > 0 && entry >= 0 && (structure is null || structure.IsValid(entry)))
                                        rowBytes = checked(rowBytes + RetainedSize.Value(outputArrays[i]!, entry, token));
                                if (count != 0 && rowBytes > targetBytes - payloadBytes)
                                {
                                    yield return Flush(count); count = 0; payloadBytes = 0;
                                }
                                rows[count] = row;
                                entries[count++] = structure is not null && entry >= 0 && structure.IsNull(entry) ? -1 : entry;
                                payloadBytes = checked(payloadBytes + rowBytes);
                                if (count == rows.Length) { yield return Flush(count); count = 0; payloadBytes = 0; }
                                if (entry < 0) break;
                                entry++;
                            } while (entry < last);
                        }
                        if (count != 0) yield return Flush(count);

                        RecordBatch Flush(int length)
                        {
                            // Check once for all inline fields. A null struct or
                            // an outer placeholder has entry -1 and must gather
                            // so non-null child payload cannot escape its mask.
                            bool contiguous = shape.Inline && entries[0] >= 0;
                            for (int i = 1; contiguous && i < length; i++)
                            {
                                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                                contiguous = entries[i] == entries[0] + i;
                            }
                            // Allocate owners only when a view is actually used.
                            // Only the collection lends buffers to an inline view.
                            // Ordinary outputs gather their own buffers; retaining
                            // their evaluated arrays would pin unrelated payloads.
                            // Materialized collections also need no IPC backing.
                            if (contiguous && evaluatedOwner is null)
                            {
                                if (shape.Collection.SharesInputBuffers)
                                    sourceOwner = new BatchOwner(batch);
                                evaluatedOwner = new BatchOwner(sourceOwner is null
                                    ? new RecordBatch(evaluatedSchema!, [collection], batch.Length)
                                    : sourceOwner.View(evaluatedSchema!, [collection], batch.Length));
                            }
                            return BatchViews.Build(schema, length, i =>
                            {
                                if (outputs[i].Child == -1)
                                    return BuildGeneratorPositions(collection, rows.AsSpan(0, length), entries.AsSpan(0, length), token);
                                if (contiguous && outputs[i].Child >= 4)
                                    return ArrowArrayFactory.SliceShared(outputArrays[i]!, entries[0], length);
                                return ArrowValues.Gather(outputArrays[i]!,
                                    (outputs[i].Child == 0 ? rows : entries).AsSpan(0, length), token);
                            }, contiguous ? evaluatedOwner : null);
                        }
                    }
                    finally
                    {
                        if (evaluatedOwner is not null) evaluatedOwner.Dispose();
                        for (int i = 0; i < arrays.Count; i++)
                            if (evaluatedOwner is null || i != generator) arrays[i].Dispose();
                    }
                }
                finally
                {
                    if (sourceOwner is null) batch.Dispose();
                    else sourceOwner.Dispose();
                }
            }
        }
    }

    // Positions already have a bounded row/entry selection. Write their final
    // Arrow buffer directly instead of growing and copying a builder's storage.
    internal static Int32Array BuildGeneratorPositions(ListArray collection, ReadOnlySpan<int> rows,
        ReadOnlySpan<int> entries, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        byte[] bytes = new byte[checked(entries.Length * sizeof(int))];
        var values = MemoryMarshal.Cast<byte, int>(bytes.AsSpan());
        var offsets = collection.ValueOffsets;
        byte[]? validity = null;
        int nulls = 0;
        for (int i = 0; i < entries.Length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            if (entries[i] >= 0) values[i] = entries[i] - offsets[rows[i]];
            else
            {
                if (validity is null)
                {
                    validity = new byte[(int)(((long)entries.Length + 7) / 8)];
                    validity.AsSpan().Fill(byte.MaxValue);
                }
                validity[i >> 3] &= (byte)~(1 << (i & 7));
                nulls++;
            }
        }
        return new Int32Array(new ArrowBuffer(bytes), validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity),
            entries.Length, nulls, 0);
    }
}
