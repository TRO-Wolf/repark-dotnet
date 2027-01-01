using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

public sealed class StateLimitException(string message) : InvalidOperationException(message);

internal static partial class RelationalOps
{
    internal static Relation Bind(JsonElement node, Func<JsonElement, Relation> bind, EngineOptions options)
    {
        return RequiredText(node.GetProperty("op")) switch
        {
            "aggregate" => Aggregate(node, bind(node.GetProperty("input")), options),
            "maskedAggregate" => MaskedAggregate(node, bind(node.GetProperty("input")), options),
            "sort" => Sort(node, bind(node.GetProperty("input")), options),
            "union" => Union(bind(node.GetProperty("left")), bind(node.GetProperty("right"))),
            "intersect" or "except" => SetOperation(node, bind(node.GetProperty("left")), bind(node.GetProperty("right")), options),
            var op => throw new ArgumentException($"Unknown relational operator '{op}'.")
        };
    }

    private static string RequiredText(JsonElement element)
    {
        if (element.ValueKind != JsonValueKind.String || string.IsNullOrEmpty(element.GetString()))
            throw new ArgumentException("Expected a nonempty string.");
        return element.GetString()!;
    }

    private static int Resolve(Schema schema, string name)
    {
        int index = schema.GetFieldIndex(name, StringComparer.Ordinal);
        return index >= 0 ? index : throw new ArgumentException($"Unknown column '{name}'.");
    }

    private static int[] KeyColumns(Schema schema, JsonElement keys)
    {
        var columns = keys.EnumerateArray().Select(k => Resolve(schema, RequiredText(k))).ToArray();
        if (columns.Distinct().Count() != columns.Length)
            throw new ArgumentException("Each key column must appear only once.");
        if (columns.Any(column => !ArrowValues.IsKeySupported(schema[column].DataType)))
            throw new NotSupportedException("List/map key operations are not supported.");
        return columns;
    }

    private static Schema OutputSchema(IEnumerable<Field> fields)
    {
        var result = fields.ToArray();
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var field in result)
            if (!names.Add(field.Name))
                throw new ArgumentException($"Duplicate output column '{field.Name}'.");
        return new Schema(result, null);
    }

    private static void GuardState(string op, long retained, EngineOptions options)
    {
        if (retained > options.MaxStateRows)
            throw new StateLimitException($"{op} exceeded maxStateRows ({options.MaxStateRows}).");
    }

    private static RecordBatch BuildBatch(Schema schema, int count, Func<int, int, object?> value) =>
        BatchViews.Build(schema, count, col => ArrowValues.Build(schema[col].DataType,
            Enumerable.Range(0, count).Select(row => value(col, row))));

    private static Relation Union(Relation left, Relation right)
    {
        if (left.Schema.FieldsList.Count != right.Schema.FieldsList.Count)
            throw new ArgumentException("Union inputs must have the same number of columns.");

        var fields = left.Schema.FieldsList.Select((field, i) =>
        {
            var other = right.Schema[i];
            if (!ArrowValues.SameKeyType(field.DataType, other.DataType))
                throw new ArgumentException($"Union types differ at column {i + 1}.");
            var mergedType = ArrowValues.MergeNullable(field.DataType, other.DataType);
            return new Field(field.Name, mergedType, field.IsNullable || other.IsNullable, field.Metadata);
        });
        var schema = OutputSchema(fields);
        return new Relation(schema, ct => ReadUnion(ct));

        IEnumerable<RecordBatch> ReadUnion(CancellationToken ct)
        {
            foreach (var input in new[] { left, right })
            {
                foreach (var batch in input.Read(ct))
                    yield return BatchViews.Rename(batch, schema);
            }
        }
    }

    // The common single-column key has no backing array. .NET scalar equality
    // groups NaNs together and treats signed zeros as the same key.
    private readonly struct GroupKey : IEquatable<GroupKey>
    {
        private readonly object? first;
        private readonly object?[]? rest;
        internal bool HasNull { get; }

        private GroupKey(object? first, object?[]? rest, bool hasNull)
        {
            this.first = first;
            this.rest = rest;
            HasNull = hasNull;
        }

        public object? this[int index] => index == 0 ? first : rest![index - 1];

        internal long PayloadBytes
        {
            get
            {
                long bytes = RetainedSize.Scalar(first);
                if (rest is null) return bytes;
                return bytes + RetainedSize.Row(rest);
            }
        }

        internal static GroupKey TextInteger(string text, object number) => new(text, [number], false);

        internal static GroupKey Read(RecordBatch batch, int row, int[] columns)
        {
            var first = StructColumns.ReadPayload(batch.Column(columns[0]), row);
            if (columns.Length == 1)
                return new GroupKey(first, null, first is null);

            var rest = new object?[columns.Length - 1];
            bool hasNull = first is null;
            for (int i = 1; i < columns.Length; i++)
            {
                rest[i - 1] = StructColumns.ReadPayload(batch.Column(columns[i]), row);
                hasNull |= rest[i - 1] is null;
            }
            return new GroupKey(first, rest, hasNull);
        }

        public bool Equals(GroupKey other)
        {
            if (!ArrowValues.ValueEquals(first, other.first)) return false;
            if (rest is null) return other.rest is null;
            if (other.rest is null || rest.Length != other.rest.Length) return false;
            for (int i = 0; i < rest.Length; i++)
                if (!ArrowValues.ValueEquals(rest[i], other.rest[i])) return false;
            return true;
        }

        public override bool Equals(object? obj) => obj is GroupKey key && Equals(key);

        public override int GetHashCode()
        {
            if (rest is null)
                return ArrowValues.ValueHashCode(first);
            var hash = new HashCode();
            hash.Add(ArrowValues.ValueHashCode(first));
            foreach (object? value in rest)
                hash.Add(ArrowValues.ValueHashCode(value));
            return hash.ToHashCode();
        }
    }

    private readonly record struct RowRef(RecordBatch Batch, int Index, int Ordinal = 0)
    {
        internal object? Get(int column) => StructColumns.ReadPayload(Batch.Column(column), Index);
    }
}
