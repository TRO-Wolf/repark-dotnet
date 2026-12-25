using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    // One validity mask leaves all 64 key bits available and avoids padding
    // two separate nullable longs in every dictionary and state entry.
    private readonly record struct DecimalPairKey(long Left, long Right, byte Valid)
    {
        internal DecimalPairKey(long? first, long? second) : this(first.GetValueOrDefault(), second.GetValueOrDefault(),
            (byte)((first.HasValue ? 1 : 0) | (second.HasValue ? 2 : 0))) { }

        internal long? First => (Valid & 1) != 0 ? Left : null;
        internal long? Second => (Valid & 2) != 0 ? Right : null;

        // Match the generic GroupKey charge so typed admission freezes at
        // the same boundary, even with a mix of null and non-null keys.
        internal long PayloadBytes => RetainedSize.ReferenceArray(1) +
            ((Valid & 1) != 0 ? RetainedSize.BoxedPrimitiveBytes : 0) +
            ((Valid & 2) != 0 ? RetainedSize.BoxedPrimitiveBytes : 0);
    }

    private struct PairDecimalGroup(DecimalPairKey key)
    {
        internal readonly DecimalPairKey Key = key;
        internal Accumulator Sum;
    }

    // Keep both nullable integers inline. Pages preserve first occurrence
    // across batches without relying on dictionary enumeration order.
    private static Relation IntegerPairDecimalGroups(Relation input, int[] keys, Metric metric,
        Schema schema, EngineOptions options)
    {
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Hash aggregate");
            var index = new Dictionary<DecimalPairKey, int>();
            var groups = new GroupPages<PairDecimalGroup>();
            long fixedBytes = GroupStateBytes(1);
            foreach (var batch in input.Read(ct))
            {
                using (batch)
                {
                    var first = batch.Column(keys[0]);
                    var second = batch.Column(keys[1]);
                    var values = (Decimal128Array)batch.Column(metric.Input);
                    var coefficients = values.NullCount == 0
                        ? values.Data.Buffers[1].Memory.Slice(values.Offset * 16, values.Length * 16)
                        : default;
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                        var key = new DecimalPairKey(IntegerKey(first, row), IntegerKey(second, row));
                        if (!index.TryGetValue(key, out int slot))
                        {
                            slot = groups.Count;
                            GuardState("Hash aggregate", slot + 1L, options);
                            memory.Reserve(fixedBytes + key.PayloadBytes);
                            index.Add(key, slot);
                            groups.Append(new(key));
                        }
                        if (coefficients.IsEmpty) groups[slot].Sum.Add(metric, batch, row, memory);
                        else groups[slot].Sum.AddPresent(coefficients.Span, row, memory);
                    }
                    QueryResources.Current.RecordPairDecimalGroups(batch.Length);
                }
            }

            for (int start = 0; start < groups.Count;)
            {
                ct.ThrowIfCancellationRequested();
                int size = Math.Min(options.BatchSize, groups.Count - start);
                yield return BatchViews.Build(schema, size, column =>
                    BuildPairColumn(groups, start, size, schema, column, metric, ct));
                start += size;
            }
        }
    }

    private static IEnumerable<RecordBatch> EmitDecimalPairStates(Dictionary<DecimalPairKey, Accumulator[]> groups,
        Metric metric, Schema schema, int batchSize, CancellationToken ct)
    {
        bool firstWide = schema[0].DataType is Int64Type;
        bool secondWide = schema[1].DataType is Int64Type;
        foreach (var chunk in groups.Chunk(batchSize))
        {
            ct.ThrowIfCancellationRequested();
            yield return BuildBatch(schema, chunk.Length, (column, row) => column switch
            {
                0 => BoxKey(chunk[row].Key.First, firstWide),
                1 => BoxKey(chunk[row].Key.Second, secondWide),
                _ => chunk[row].Value[0].Finish(metric)
            });
        }

        static object? BoxKey(long? key, bool wide) => wide ? (object?)key : (int?)key;
    }

    private static IArrowArray BuildPairColumn(GroupPages<PairDecimalGroup> groups, int start, int size,
        Schema schema, int column, Metric metric, CancellationToken ct)
    {
        if (column == 2)
        {
            var output = new Decimal128Array.Builder((Decimal128Type)metric.Output.DataType);
            output.Reserve(size);
            for (int i = 0; i < size; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                groups[start + i].Sum.AppendDecimalSum(metric, output);
            }
            return output.Build();
        }

        bool narrow = schema[column].DataType is Int32Type;
        var ints = narrow ? new Int32Array.Builder() : null;
        var longs = narrow ? null : new Int64Array.Builder();
        ints?.Reserve(size);
        longs?.Reserve(size);
        for (int i = 0; i < size; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            var value = column == 0 ? groups[start + i].Key.First : groups[start + i].Key.Second;
            if (narrow) ints!.Append((int?)value);
            else longs!.Append(value);
        }
        return narrow ? ints!.Build() : longs!.Build();
    }
}
