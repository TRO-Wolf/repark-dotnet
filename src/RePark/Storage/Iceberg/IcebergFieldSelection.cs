using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using RePark.Iceberg;

namespace RePark;

/// <summary>Exact struct and collection-value paths required by a consumer and its residual filters.</summary>
internal sealed class IcebergFieldSelection
{
    internal sealed class Node
    {
        public bool Whole { get; set; }
        public Dictionary<string, Node> Children { get; } = new(StringComparer.Ordinal);
        public Dictionary<string, Node> Brackets { get; } = new(StringComparer.Ordinal);
        public Node? Element { get; set; }

        public Node Child(string name)
        {
            if (!Children.TryGetValue(name, out var child)) Children.Add(name, child = new());
            return child;
        }

        public Node Bracket(string name)
        {
            if (!Brackets.TryGetValue(name, out var child)) Brackets.Add(name, child = new());
            return child;
        }

        public static Node Merge(IEnumerable<Node> nodes)
        {
            var result = new Node();
            foreach (var node in nodes)
            {
                result.Whole |= node.Whole;
                foreach (var (name, child) in node.Children)
                    result.Children[name] = result.Children.TryGetValue(name, out var previous) ? Merge([previous, child]) : child;
                foreach (var (name, child) in node.Brackets)
                    result.Brackets[name] = result.Brackets.TryGetValue(name, out var previous) ? Merge([previous, child]) : child;
                if (node.Element is { } element)
                    result.Element = result.Element is { } previous ? Merge([previous, element]) : element;
            }
            return result;
        }

        public Dictionary<string, Node> StructChildren()
        {
            if (Element is not null) throw new ArgumentException("Collection lookup requires an array or map column.");
            return Children.Keys.Concat(Brackets.Keys).Distinct(StringComparer.Ordinal).ToDictionary(name => name,
                name => Merge(new[] { Children.GetValueOrDefault(name), Brackets.GetValueOrDefault(name) }.OfType<Node>()),
                StringComparer.Ordinal);
        }

        public Node CollectionElement(bool map)
        {
            if (Children.Count != 0 || !map && Brackets.Count != 0)
                throw new ArgumentException("Invalid field access on a collection column.");
            return Merge(Brackets.Values.Concat(Element is { } element ? [element] : []));
        }
    }

    private readonly Node root = new();
    private readonly HashSet<string> declared = new(StringComparer.Ordinal);
    private bool hasPath;
    private HashSet<string> generated = new(StringComparer.Ordinal);
    private Schema? validatedParquetSchema;

    internal IReadOnlyDictionary<string, Node> Roots => root.Children;
    internal bool HasNestedPaths => hasPath;
    internal bool CollectExpression(JsonElement expression) => Collect(expression);
    internal void ValidateParquetAgainst(Schema schema) => validatedParquetSchema = schema;

    // Carry an output subtree through a total alias or collection lookup. Keys
    // still bind against the input, independently of the projected value path.
    internal bool RequireExpression(JsonElement expression, Node requested)
    {
        if (expression.TryGetProperty("col", out var column))
        {
            string name = column.GetString() ?? throw new ArgumentException("Expected a column name.");
            root.Children[name] = root.Children.TryGetValue(name, out var previous)
                ? Node.Merge([previous, requested]) : requested;
            hasPath |= !requested.Whole;
            return true;
        }
        if (!IsAccess(expression)) return Collect(expression);
        var parent = new Node();
        string? operation = expression.GetProperty("op").GetString();
        if (operation == "getField") parent.Children.Add(expression.GetProperty("field").GetString()!, requested);
        else
        {
            var key = expression.GetProperty("key");
            if (!Collect(key)) return false;
            if (operation == "getItem" && key.TryGetProperty("lit", out var literal) && literal.ValueKind == JsonValueKind.String)
                parent.Brackets.Add(literal.GetString()!, requested);
            else parent.Element = requested;
        }
        hasPath = true;
        return RequireExpression(expression.GetProperty("arg"), parent);
    }

    // The Python columns= option adds a name-only project. It can be crossed
    // only when every outer reference is still in scope. Never cross aliases,
    // computed expressions, stars, or a boundary that could hide a bad name.
    internal static IcebergFieldSelection? TryPlan(JsonElement consumer, ref JsonElement input, Stack<JsonElement> filters,
        HashSet<string>? generated = null)
    {
        var selection = new IcebergFieldSelection();
        if (consumer.GetProperty("op").GetString() == "project")
        {
            if (generated is not null) selection.generated = generated;
            else if (!QueryEngine.TryProjectionGeneratedNames(consumer.GetProperty("columns"), out selection.generated)) return null;
            foreach (var column in consumer.GetProperty("columns").EnumerateArray())
            {
                if (!column.TryGetProperty("expr", out var expression) || !selection.Collect(expression)) return null;
            }
        }
        else
        {
            foreach (var key in consumer.GetProperty("keys").EnumerateArray()) selection.AddRoot(key);
            foreach (var metric in consumer.GetProperty("metrics").EnumerateArray())
            {
                if (metric.TryGetProperty("column", out var column)) selection.AddRoot(column);
                if (metric.TryGetProperty("orderBy", out var order)) selection.AddRoot(order);
                if (metric.TryGetProperty("expr", out var expr) && !selection.Collect(expr)) return null;
                if (metric.TryGetProperty("orderExpr", out var value) && !selection.Collect(value)) return null;
            }
        }
        foreach (var filter in filters)
            if (!selection.Collect(filter)) return null;

        var source = input;
        var innerFilters = new List<JsonElement>();
        while (source.GetProperty("op").GetString() == "project")
        {
            var names = new HashSet<string>(StringComparer.Ordinal);
            foreach (var column in source.GetProperty("columns").EnumerateArray())
            {
                if (!column.TryGetProperty("expr", out var expr) || expr.GetPropertyCount() != 1 ||
                    !expr.TryGetProperty("col", out var col) || col.GetString() is not { } name ||
                    column.GetProperty("name").GetString() != name || !names.Add(name)) return null;
            }
            if (!names.IsSupersetOf(selection.root.Children.Keys) || !names.IsSupersetOf(selection.declared)) return null;
            selection.declared.UnionWith(names);
            source = source.GetProperty("input");
            while (source.GetProperty("op").GetString() == "filter")
            {
                var filter = source.GetProperty("predicate");
                if (!selection.Collect(filter)) return null;
                innerFilters.Add(filter);
                source = source.GetProperty("input");
            }
        }
        if (!selection.hasPath || source.GetProperty("op").GetString() is not ("iceberg" or "parquet" or "snapshot")) return null;
        if (source.TryGetProperty("iceberg", out _)) return null;
        foreach (var filter in innerFilters) filters.Push(filter);
        input = source;
        return selection;
    }

    internal static IReadOnlySet<int>? FilterFieldIds(IcebergSchema schema, JsonElement? predicate)
    {
        if (predicate is not { } expression) return null;
        var selection = new IcebergFieldSelection();
        return selection.Collect(expression) && selection.hasPath ? selection.Resolve(schema) : null;
    }

    private void AddRoot(JsonElement name) =>
        root.Child(name.GetString() ?? throw new ArgumentException("Expected a column name.")).Whole = true;

    private static bool IsAccess(JsonElement expr) =>
        expr.TryGetProperty("op", out var op) && op.GetString() is "getField" or "getItem" or "get" or "element_at" or "try_element_at";

    private bool Collect(JsonElement expr)
    {
        if (expr.ValueKind == JsonValueKind.Array) return expr.EnumerateArray().All(Collect);
        if (expr.ValueKind != JsonValueKind.Object) return true;
        if (expr.TryGetProperty("window", out var window))
        {
            if (window.TryGetProperty("column", out var value)) AddWindowRoot(value);
            if (window.TryGetProperty("columns", out var multiCols))
                foreach (var c in multiCols.EnumerateArray()) AddWindowRoot(c);
            foreach (var key in window.GetProperty("partition").EnumerateArray()) AddWindowRoot(key);
            foreach (var key in window.GetProperty("order").EnumerateArray()) AddWindowRoot(key.GetProperty("column"));
            // Defaults are normally literals; collect them conservatively too.
            foreach (var property in window.EnumerateObject())
                if (!Collect(property.Value)) return false;
            return true;
        }
        if (IsAccess(expr))
        {
            var path = new Stack<(string Kind, string? Name)>();
            do
            {
                string? operation = expr.GetProperty("op").GetString();
                if (operation == "getField")
                    path.Push(("field", expr.GetProperty("field").GetString() ?? throw new ArgumentException("Missing struct field name.")));
                else
                {
                    var key = expr.GetProperty("key");
                    if (!Collect(key)) return false;
                    // String brackets can name a struct field or a map entry.
                    // Resolve that distinction against the pinned schema.
                    if (operation == "getItem" && key.TryGetProperty("lit", out var lit) && lit.ValueKind == JsonValueKind.String)
                        path.Push(("bracket", lit.GetString()!));
                    else path.Push(("element", null));
                }
                expr = expr.GetProperty("arg");
            } while (IsAccess(expr));
            if (!expr.TryGetProperty("col", out var source) || source.GetString() is not { } name) return false;
            var node = root.Child(name);
            foreach (var segment in path) node = segment.Kind switch
            {
                "field" => node.Child(segment.Name!),
                "bracket" => node.Bracket(segment.Name!),
                _ => node.Element ??= new()
            };
            node.Whole = true;
            hasPath = true;
            return true;
        }
        if (expr.TryGetProperty("col", out var column)) AddRoot(column);
        foreach (var property in expr.EnumerateObject())
            if (!Collect(property.Value)) return false;
        return true;

        void AddWindowRoot(JsonElement value)
        {
            if (!generated.Contains(value.GetString()!)) AddRoot(value);
        }
    }

    // Preserve exact name segments: dotted field names are never split here.
    // Lookups may narrow a struct value inside a list or map. Whole collection
    // references (including generator arguments) retain every descendant.
    internal Schema SelectParquet(Schema schema)
    {
        if (validatedParquetSchema is { } expected)
        {
            var required = expected.FieldsList.Select(field => field.Name).ToHashSet(StringComparer.Ordinal);
            if (!QueryEngine.SchemaMatches(expected, new Schema(schema.FieldsList.Where(field => required.Contains(field.Name)), schema.Metadata)))
                throw new InvalidDataException("Parquet schema changed while binding intermediate projections.");
        }
        var names = schema.FieldsList.Select(field => field.Name).ToHashSet(StringComparer.Ordinal);
        if (!declared.IsSubsetOf(names))
            throw new ArgumentException("Unknown Parquet field in projection or filter.");
        return new Schema(schema.FieldsList.Select(field => root.Children.TryGetValue(field.Name, out var node)
            ? Select(field, node) : field), schema.Metadata);

        static Field Select(Field field, Node node)
        {
            if (node.Whole) return field;
            if (field.DataType is ListType list)
                return new Field(field.Name, new ListType(Select(list.ValueField, node.CollectionElement(false))),
                    field.IsNullable, field.Metadata);
            if (field.DataType is MapType map)
                return new Field(field.Name, new MapType(map.KeyField, Select(map.ValueField, node.CollectionElement(true)), map.KeySorted),
                    field.IsNullable, field.Metadata);
            if (field.DataType is not StructType structure)
                throw new ArgumentException("getField requires a struct column.");
            var selected = node.StructChildren();
            var children = new List<Field>();
            foreach (var name in selected.Keys)
                if (!structure.Fields.Any(child => child.Name == name))
                    throw new ArgumentException($"Unknown struct field '{name}'.");
            foreach (var child in structure.Fields)
                if (selected.TryGetValue(child.Name, out var next)) children.Add(Select(child, next));
            return new Field(field.Name, new StructType(children), field.IsNullable, field.Metadata);
        }
    }

    internal IReadOnlySet<int>? Resolve(IcebergSchema schema)
    {
        if (declared.Count != 0 && !declared.IsSubsetOf(schema.Fields.Select(field => field.Name)))
            throw new ArgumentException("Unknown Iceberg field in projection or filter.");
        var ids = new HashSet<int>();
        foreach (var field in schema.Fields)
            if (root.Children.TryGetValue(field.Name, out var node) && !node.Whole) Visit(field.Id, field.Type, node);
        return ids.Count == 0 ? null : ids;

        void Visit(int id, IcebergType type, Node node)
        {
            ids.Add(id);
            if (type is IcebergListType list)
            {
                Visit(list.ElementId, list.ElementType,
                    node.Whole ? node : node.CollectionElement(false));
                return;
            }
            if (type is IcebergMapType map)
            {
                Visit(map.KeyId, map.KeyType, new Node { Whole = true });
                Visit(map.ValueId, map.ValueType,
                    node.Whole ? node : node.CollectionElement(true));
                return;
            }
            if (type is not IcebergStructType structure)
            {
                if (!node.Whole) throw new ArgumentException("getField requires a struct column.");
                return;
            }
            if (node.Whole)
            {
                foreach (var child in structure.Fields) Visit(child.Id, child.Type, node);
                return;
            }
            foreach (var (name, next) in node.StructChildren())
            {
                var child = structure.Fields.FirstOrDefault(f => f.Name == name)
                    ?? throw new ArgumentException($"Unknown struct field '{name}'.");
                Visit(child.Id, child.Type, next);
            }
        }
    }
}
