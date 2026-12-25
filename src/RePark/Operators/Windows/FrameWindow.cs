using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    private sealed record FrameSpec(Metric Metric, bool Range, long Lower, long Upper);

    private static FrameSpec BindFrame(JsonElement spec, Schema schema, SortKey[] order, string name)
    {
        string fn = RequiredText(spec.GetProperty("fn"));
        int column = spec.TryGetProperty("column", out var field) ? Resolve(schema, RequiredText(field)) : -1;
        if (spec.TryGetProperty("expr", out _) || spec.TryGetProperty("orderBy", out _))
            throw new ArgumentException("Aggregate windows require named columns.");
        var metric = BindMetric(JsonSerializer.SerializeToElement(new { fn, name }), schema, column, -1);
        bool range = true;
        long lower = long.MinValue, upper = order.Length == 0 ? long.MaxValue : 0;
        if (spec.TryGetProperty("frame", out var frame))
        {
            if (order.Length == 0)
                throw new ArgumentException("Explicit window frames require ORDER BY.");
            range = RequiredText(frame.GetProperty("unit")) switch
            {
                "rows" => false, "range" => true,
                _ => throw new ArgumentException("Expected ROWS or RANGE window frame.")
            };
            lower = frame.GetProperty("start").GetInt64();
            upper = frame.GetProperty("end").GetInt64();
            if (lower > upper || lower == long.MaxValue || upper == long.MinValue)
                throw new ArgumentException("Invalid window frame bounds.");
        }
        if (range && (lower is not (long.MinValue or 0) || upper is not (0 or long.MaxValue)) &&
            (order.Length != 1 || schema[order[0].Column].DataType is not (Int32Type or Int64Type)))
            throw new NotSupportedException("Offset RANGE requires one integer ordering column.");
        return new(metric, range, lower, upper);
    }

    private static Relation FrameWindow(Relation input, WindowGroup group, EngineOptions options, bool sorted)
    {
        SortKey[] sortKeys = [.. group.Partition.Select(key => new SortKey(key, false)), .. group.Order];
        var source = sorted || sortKeys.Length == 0 ? input : Sort(input, sortKeys, options);
        var schema = new Schema(input.Schema.FieldsList.Concat(group.Frames.Select(f => f.Metric.Output)),
            input.Schema.Metadata);
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var memory = QueryResources.Current.MemoryAccount("Aggregate window");
            var rows = new List<object?[]>();
            foreach (var batch in source.Read(token))
            {
                using (batch)
                {
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        if (rows.Count != 0 && !SamePartition(batch, row, rows[0]))
                        {
                            foreach (var result in Emit(rows, token)) yield return result;
                            rows = [];
                            memory.Release(memory.HeldBytes);
                        }
                        GuardState("Aggregate window", rows.Count + 1L, options);
                        // Row references, per-frame result and extrema queue, and fixed cursor state.
                        memory.Reserve(RetainedSize.Row(batch, row) + 48L + group.Frames.Count *
                            (64L + (rows.Count == 0 ? 1024L : 0)));
                        var values = new object?[batch.ColumnCount + group.Frames.Count];
                        for (int i = 0; i < batch.ColumnCount; i++) values[i] = StructColumns.ReadPayload(batch.Column(i), row);
                        rows.Add(values);
                    }
                }
            }
            if (rows.Count > 0)
                foreach (var result in Emit(rows, token)) yield return result;
        }

        bool SamePartition(RecordBatch batch, int row, object?[] first)
        {
            foreach (int key in group.Partition)
                if (!ArrowValues.ValueEquals(first[key], StructColumns.ReadPayload(batch.Column(key), row))) return false;
            return true;
        }

        IEnumerable<RecordBatch> Emit(List<object?[]> rows, CancellationToken token)
        {
            int column = input.Schema.FieldsList.Count;
            foreach (var spec in group.Frames)
            {
                var cursor = new FrameCursor(rows, group.Order, spec, token);
                for (int i = 0; i < rows.Count; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    rows[i][column] = cursor.Next(i);
                }
                column++;
            }
            // An extremum may reference one large string thousands of times.
            // Charge every copy while constructing Arrow output, then transfer
            // ownership to the consumer without holding scratch across a yield.
            using var scratch = QueryResources.Current.MemoryAccount("Aggregate window output");
            for (int start = 0; start < rows.Count;)
            {
                token.ThrowIfCancellationRequested();
                long bytes = 1024 + 256L * schema.FieldsList.Count;
                int length = 0;
                while (length < options.BatchSize && length < rows.Count - start)
                {
                    if ((length & 1023) == 0) token.ThrowIfCancellationRequested();
                    var values = rows[start + length];
                    long next = checked(bytes + 64L * values.Length);
                    foreach (var value in values)
                    {
                        if (value is string text) next = checked(next + 3L * Encoding.UTF8.GetByteCount(text));
                        else if (value is byte[] or object?[]) next = checked(next + 2L * RetainedSize.Scalar(value));
                    }
                    if (length > 0 && next > scratch.AvailableBytes) break;
                    bytes = next;
                    length++;
                }
                scratch.Reserve(bytes);
                RecordBatch output;
                try { output = BuildBatch(schema, length, (col, row) => rows[start + row][col]); }
                finally { scratch.Release(bytes); }
                start += length;
                yield return output;
            }
        }
    }
}
