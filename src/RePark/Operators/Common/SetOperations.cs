using System.Runtime.InteropServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private static Relation SetOperation(JsonElement node, Relation left, Relation right, EngineOptions options)
    {
        bool intersect = node.GetProperty("op").GetString() == "intersect";
        bool all = false;
        if (node.TryGetProperty("all", out var multiplicity))
        {
            if (multiplicity.ValueKind is not (JsonValueKind.True or JsonValueKind.False))
                throw new ArgumentException("Set operation all must be a boolean.");
            all = multiplicity.GetBoolean();
        }
        string operation = intersect ? "INTERSECT" : "EXCEPT";
        if (left.Schema.FieldsList.Count != right.Schema.FieldsList.Count)
            throw new ArgumentException($"{operation} inputs must have the same number of columns.");
        int width = left.Schema.FieldsList.Count;
        var fields = new Field[width];
        var taggedFields = new List<Field>(width + 1);
        for (int column = 0; column < width; column++)
        {
            var field = left.Schema[column];
            var other = right.Schema[column];
            if (!ArrowValues.SameKeyType(field.DataType, other.DataType))
                throw new ArgumentException($"{operation} types differ at column {column + 1}.");
            var mergedType = ArrowValues.MergeNullable(field.DataType, other.DataType);
            fields[column] = new(field.Name, mergedType,
                intersect ? field.IsNullable && other.IsNullable : field.IsNullable, field.Metadata);
            taggedFields.Add(new(field.Name, mergedType, field.IsNullable || other.IsNullable, field.Metadata));
        }
        var schema = OutputSchema(fields);
        string marker = "__set_left";
        while (taggedFields.Any(field => field.Name == marker)) marker += "_";
        taggedFields.Add(new(marker, BooleanType.Default, false));
        var taggedSchema = OutputSchema(taggedFields);
        var ordering = Enumerable.Range(0, width).Select(column => new SortKey(column, false)).ToArray();
        var tagged = new Relation(taggedSchema, TaggedRows);
        var sorted = Sort(tagged, ordering, options);
        return new Relation(schema, Read);

        // Sort stability puts every right occurrence before the matching left
        // occurrences, even across spill runs. A group needs only one retained
        // tuple and a count, rather than a hash entry for each distinct value.
        IEnumerable<RecordBatch> TaggedRows(CancellationToken token)
        {
            using var memory = QueryResources.Current.MemoryAccount("Set operation input tags");
            foreach (bool fromLeft in new[] { false, true })
                foreach (var batch in (fromLeft ? left : right).Read(token))
                {
                    using var owner = new BatchOwner(batch);
                    token.ThrowIfCancellationRequested();
                    long bytes = 256 + 2 * ((batch.Length + 7L) / 8);
                    memory.Reserve(bytes);
                    IArrowArray? tag = null;
                    try
                    {
                        var builder = new BooleanArray.Builder();
                        builder.Reserve(batch.Length);
                        for (int row = 0; row < batch.Length; row++)
                        {
                            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                            builder.Append(fromLeft);
                        }
                        tag = builder.Build();
                        var taggedBatch = BatchViews.Build(taggedSchema, batch.Length, column =>
                        {
                            if (column < width) return StructColumns.Retype(batch.Column(column), taggedSchema[column].DataType);
                            var result = tag!;
                            tag = null;
                            return result;
                        }, owner);
                        yield return taggedBatch;
                    }
                    finally
                    {
                        tag?.Dispose();
                        memory.Release(bytes);
                    }
                }
        }

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var memory = QueryResources.Current.MemoryAccount("Set operation current tuple");
            using var output = new SetOperationOutput(schema, options, token);
            object?[]? current = null;
            long currentBytes = 0, rightCount = 0;
            bool emitted = false;
            foreach (var batch in sorted.Read(token))
                using (batch)
                {
                    var origin = (BooleanArray)batch.Column(width);
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        if (current is null || !SetTupleEquals(current, batch, row))
                        {
                            long nextBytes = SetTupleBytes(batch, row, width);
                            // Reserve both tuples during replacement; no borrowed
                            // Arrow frame or string survives the reader advance.
                            memory.Reserve(nextBytes);
                            current = CopySetTuple(batch, row, width);
                            memory.Release(currentBytes);
                            currentBytes = nextBytes;
                            rightCount = 0;
                            emitted = false;
                        }
                        if (origin.GetValue(row) == false)
                        {
                            rightCount = checked(rightCount + 1);
                            continue;
                        }
                        bool select;
                        if (all)
                        {
                            bool matched = rightCount != 0;
                            if (matched) rightCount--;
                            select = intersect == matched;
                        }
                        else
                        {
                            select = !emitted && intersect == (rightCount != 0);
                            if (select) emitted = true;
                        }
                        if (select && output.Append(batch, row) is { } ready) yield return ready;
                    }
                    if (output.Drain(batch) is { } last) yield return last;
                }
        }
    }

    private static long SetTupleBytes(RecordBatch batch, int row, int width)
    {
        long bytes = RetainedSize.ReferenceArray(width);
        for (int column = 0; column < width; column++)
            bytes = checked(bytes + RetainedSize.Value(batch.Column(column), row));
        return bytes;
    }

    private static object?[] CopySetTuple(RecordBatch batch, int row, int width)
    {
        var values = new object?[width];
        for (int column = 0; column < width; column++)
        {
            var array = batch.Column(column);
            values[column] = array.IsNull(row) ? null : array is StringArray text
                ? text.GetBytes(row).ToArray()
                : StructColumns.ReadPayload(array, row);
        }
        return values;
    }

    private static bool SetTupleEquals(object?[] values, RecordBatch batch, int row)
    {
        for (int column = 0; column < values.Length; column++)
        {
            var array = batch.Column(column);
            var value = values[column];
            if (value is null)
            {
                if (!array.IsNull(row)) return false;
            }
            else if (array.IsNull(row)) return false;
            else if (array is StringArray text)
            {
                if (!text.GetBytes(row).SequenceEqual((byte[])value)) return false;
            }
            else if (array is BinaryArray bin)
            {
                if (!bin.GetBytes(row).SequenceEqual((byte[])value)) return false;
            }
            else if (!ArrowValues.ValueEquals(value, StructColumns.ReadPayload(array, row))) return false;
        }
        return true;
    }

    // Gather selected left payloads before advancing a sorted cursor. Returned
    // batches own their buffers and survive cancellation or early termination.
    private sealed class SetOperationOutput(Schema schema, EngineOptions options, CancellationToken token) : IDisposable
    {
        private readonly ResourceAccount memory = QueryResources.Current.MemoryAccount("Set operation output");
        private List<int> rows = [];

        internal RecordBatch? Append(RecordBatch batch, int row)
        {
            long bytes = RetainedSize.Row(batch, row);
            long target = Math.Clamp((memory.HeldBytes + memory.AvailableBytes) / 8, 1, 1024 * 1024);
            RecordBatch? ready = null;
            if (rows.Count != 0 && (rows.Count == options.BatchSize || bytes > target - memory.HeldBytes))
                ready = Drain(batch);
            try
            {
                memory.Reserve(bytes);
                if (rows.Count == rows.Capacity)
                {
                    int capacity = (int)Math.Min(options.BatchSize, Math.Max(4, rows.Capacity * 2L));
                    memory.Reserve(4L * (capacity - rows.Capacity) + (rows.Capacity == 0 ? 48 : 0));
                    rows.Capacity = capacity;
                }
                rows.Add(row);
                return ready;
            }
            catch { ready?.Dispose(); throw; }
        }

        internal RecordBatch? Drain(RecordBatch batch)
        {
            if (rows.Count == 0) return null;
            token.ThrowIfCancellationRequested();
            memory.Reserve(256 + 192L * schema.FieldsList.Count + FrameRowBytes(memory.HeldBytes));
            var result = BatchViews.Build(schema, rows.Count,
                column => ArrowValues.Gather(batch.Column(column), CollectionsMarshal.AsSpan(rows), token));
            rows = [];
            memory.Release(memory.HeldBytes);
            return result;
        }

        public void Dispose() => memory.Dispose();
    }
}
