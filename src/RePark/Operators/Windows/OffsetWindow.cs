using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed record OffsetWindowSpec(int Column, long Delta, object? Default, string Name);

    private static object? OffsetWindowDefault(JsonElement spec, Field field)
    {
        if (!spec.TryGetProperty("default", out var literal)) return null;
        if (literal.ValueKind != JsonValueKind.Object || !literal.TryGetProperty("lit", out _) ||
            literal.EnumerateObject().Count() != 1)
            throw new ArgumentException("An offset window default must be a literal expression.");
        var empty = new Schema([], null);
        var expression = ScalarExpression.Bind(literal, empty);
        if (expression.Type is NullType) return null;
        if (field.DataType is NullType) throw new ArgumentException("A null-typed window column requires a null default.");
        bool same = ArrowValues.SameType(expression.Type, field.DataType);
        if (!same)
        {
            string target = field.DataType switch
            {
                Int32Type => "int", Int64Type => "long", FloatType => "float", DoubleType => "double", BooleanType => "boolean",
                StringType => "string", BinaryType => "binary", Decimal128Type => "decimal", Date32Type => "date",
                TimestampType timestamp => timestamp.IsTimeZoneAware ? "timestamp" : "timestamp_ntz",
                _ => throw new NotSupportedException("Unsupported offset window column type.")
            };
            var cast = new JsonObject { ["op"] = "cast", ["arg"] = JsonNode.Parse(literal.GetRawText()), ["type"] = target };
            if (field.DataType is Decimal128Type type)
            {
                cast["precision"] = type.Precision;
                cast["scale"] = type.Scale;
            }
            // Keep a typed timestamp's full resolution instead of casting it
            // through microseconds and losing sub-microsecond default values.
            if (expression.Type is not TimestampType || field.DataType is not TimestampType)
                expression = ScalarExpression.Bind(JsonSerializer.SerializeToElement(cast), empty);
        }
        using var input = new RecordBatch(empty, [], 1);
        using var result = expression.CompileProjection()(input, CancellationToken.None);
        object? value = ArrowValues.Get(result, 0);
        if (!same && value is long epoch && expression.Type is TimestampType from && field.DataType is TimestampType to)
            return checked((long)((Int128)epoch * OffsetTimestampFactor(from.Unit) / OffsetTimestampFactor(to.Unit)));
        return value;
    }

    private static long OffsetTimestampFactor(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => 1_000_000_000, TimeUnit.Millisecond => 1_000_000,
        TimeUnit.Microsecond => 1000, TimeUnit.Nanosecond => 1,
        _ => throw new ArgumentException("Unknown timestamp resolution.")
    };

    private static Relation OffsetWindow(Relation input, WindowGroup group, EngineOptions options)
    {
        var partitionOrder = group.Partition.Select(column => new SortKey(column, false)).ToArray();
        var peerColumns = group.PeerColumns();
        var sorted = Sort(input, [..partitionOrder, ..group.Order], options);
        var ranks = group.Outputs.ToArray();
        var offsets = group.Offsets.ToArray();
        var schema = new Schema(input.Schema.FieldsList.Concat(ranks.Select(metric =>
            new Field(metric.Value, Int32Type.Default, false))).Concat(offsets.Select(metric =>
        {
            var source = input.Schema[metric.Column];
            return new Field(metric.Name, source.DataType,
                source.IsNullable || metric.Delta != 0 && metric.Default is null, source.Metadata);
        })), input.Schema.Metadata);
        long lag = Math.Max(0, -offsets.Min(metric => metric.Delta));
        long lead = Math.Max(0, offsets.Max(metric => metric.Delta));
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var memory = QueryResources.Current.MemoryAccount("Offset window");
            using var buffer = new OffsetWindowBuffer(memory, options.MaxStateRows);
            var completed = new List<object?[]>();
            long completedBytes = 0, keyBytes = 0;
            long seen = -1, next = 0, position = 0, rank = 0, dense = 0;
            GroupKey previousPartition = default, previousPeer = default;
            foreach (var batch in sorted.Read(token))
            {
                using (batch)
                {
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        bool newPartition, newPeer;
                        if (row == 0)
                        {
                            newPartition = position == 0 || group.Partition.Length > 0 &&
                                !GroupKey.Read(batch, row, group.Partition).Equals(previousPartition);
                            newPeer = newPartition || peerColumns is not null &&
                                !GroupKey.Read(batch, row, peerColumns).Equals(previousPeer);
                        }
                        else
                        {
                            var previous = new RowRef(batch, row - 1);
                            var current = new RowRef(batch, row);
                            newPartition = CompareRows(previous, current, partitionOrder) != 0;
                            newPeer = newPartition || peerColumns is not null && CompareRows(previous, current, group.Order) != 0;
                        }
                        if (newPartition)
                        {
                            foreach (var result in Drain(endOfPartition: true)) yield return result;
                            buffer.Clear();
                            seen = -1;
                            next = 0;
                        }
                        position = newPartition ? 1 : checked(position + 1);
                        if (newPeer) { rank = position; dense = newPartition ? 1 : checked(dense + 1); }
                        var values = new object?[input.Schema.FieldsList.Count + ranks.Length];
                        for (int column = 0; column < input.Schema.FieldsList.Count; column++)
                            values[column] = StructColumns.ReadPayload(batch.Column(column), row);
                        for (int metric = 0; metric < ranks.Length; metric++)
                            values[input.Schema.FieldsList.Count + metric] = checked((int)(ranks[metric].Key switch
                            { Ranking.RowNumber => position, Ranking.Rank => rank, _ => dense }));
                        long bytes = checked(48 + RetainedSize.Row(values));
                        if (completed.Count > 0 && (buffer.Count + completed.Count >= options.MaxStateRows ||
                            bytes > memory.AvailableBytes)) yield return Flush();
                        GuardState("Offset window", (long)buffer.Count + completed.Count + 1, options);
                        buffer.Add(checked(++seen), values, bytes);
                        foreach (var result in Drain(endOfPartition: false)) yield return result;
                    }
                    if (batch.Length > 0)
                    {
                        previousPartition = group.Partition.Length == 0 ? default : GroupKey.Read(batch, batch.Length - 1, group.Partition);
                        previousPeer = peerColumns is null ? default : GroupKey.Read(batch, batch.Length - 1, peerColumns);
                        long bytes = checked(previousPartition.PayloadBytes + previousPeer.PayloadBytes);
                        if (completed.Count > 0 && bytes > keyBytes + memory.AvailableBytes) yield return Flush();
                        memory.Replace(keyBytes, bytes);
                        keyBytes = bytes;
                    }
                }
                // Release completed rows before the sort refills its next page.
                if (completed.Count > 0) yield return Flush();
            }
            foreach (var result in Drain(endOfPartition: true)) yield return result;
            if (completed.Count > 0) yield return Flush();

            IEnumerable<RecordBatch> Drain(bool endOfPartition)
            {
                while (next <= seen && (endOfPartition || next <= seen - lead))
                {
                    token.ThrowIfCancellationRequested();
                    var source = buffer.Get(next);
                    var values = new object?[schema.FieldsList.Count];
                    source.CopyTo(values, 0);
                    for (int metric = 0; metric < offsets.Length; metric++)
                    {
                        var spec = offsets[metric];
                        long target = checked(next + spec.Delta);
                        values[source.Length + metric] = target < 0 || target > seen
                            ? spec.Default : buffer.Get(target)[spec.Column];
                    }
                    next = checked(next + 1);
                    buffer.DiscardBefore(Math.Max(0, next - lag));
                    long bytes = checked(32 + RetainedSize.Row(values));
                    if (completed.Count > 0 && ((long)buffer.Count + completed.Count >= options.MaxStateRows ||
                        bytes > memory.AvailableBytes)) yield return Flush();
                    GuardState("Offset window", (long)buffer.Count + completed.Count + 1, options);
                    memory.Reserve(bytes);
                    completedBytes = checked(completedBytes + bytes);
                    completed.Add(values);
                    long targetBytes = (memory.HeldBytes + memory.AvailableBytes) / 16;
                    if (completed.Count >= options.BatchSize || (long)buffer.Count + completed.Count >= options.MaxStateRows ||
                        completedBytes >= targetBytes) yield return Flush();
                }
            }

            RecordBatch Flush()
            {
                token.ThrowIfCancellationRequested();
                long bytes = checked(1024L + schema.FieldsList.Count * 256L + completedBytes);
                memory.Reserve(bytes);
                try { return BuildBatch(schema, completed.Count, (column, row) => completed[row][column]); }
                finally
                {
                    memory.Release(bytes + completedBytes);
                    completedBytes = 0;
                    completed.Clear();
                }
            }
        }
    }
}
