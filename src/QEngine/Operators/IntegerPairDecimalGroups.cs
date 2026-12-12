using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    private readonly record struct DecimalPairKey(long? First, long? Second);

    private struct PairDecimalGroup(DecimalPairKey key)
    {
        internal readonly DecimalPairKey Key = key;
        internal Accumulator Sum;
    }

    // Keep both nullable integers inline. The list preserves first occurrence
    // across batches without relying on dictionary enumeration order.
    private static Relation IntegerPairDecimalGroups(Relation input, int[] keys, Metric metric,
        Schema schema, EngineOptions options)
    {
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Hash aggregate");
            var index = new Dictionary<DecimalPairKey, int>();
            var groups = new List<PairDecimalGroup>();
            long fixedBytes = GroupStateBytes(1) + RetainedSize.ReferenceArray(1);
            foreach (var batch in input.Read(ct))
            {
                using (batch)
                {
                    var first = batch.Column(keys[0]);
                    var second = batch.Column(keys[1]);
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                        var key = new DecimalPairKey(IntegerKey(first, row), IntegerKey(second, row));
                        if (!index.TryGetValue(key, out int slot))
                        {
                            slot = groups.Count;
                            GuardState("Hash aggregate", slot + 1L, options);
                            // Preserve the generic GroupKey budget, including
                            // its per-component charge for non-null integers.
                            memory.Reserve(fixedBytes + (key.First.HasValue ? 24 : 0) + (key.Second.HasValue ? 24 : 0));
                            index.Add(key, slot);
                            groups.Add(new(key));
                        }
                        CollectionsMarshal.AsSpan(groups)[slot].Sum.Add(metric, batch, row, memory);
                    }
                    QueryResources.Current.RecordPairDecimalGroups(batch.Length);
                }
            }

            for (int start = 0; start < groups.Count;)
            {
                ct.ThrowIfCancellationRequested();
                int size = Math.Min(options.BatchSize, groups.Count - start);
                yield return BatchViews.Build(schema, size, column =>
                    BuildPairColumn(CollectionsMarshal.AsSpan(groups).Slice(start, size), schema, column, metric, ct));
                start += size;
            }
        }
    }

    private static IArrowArray BuildPairColumn(ReadOnlySpan<PairDecimalGroup> groups, Schema schema,
        int column, Metric metric, CancellationToken ct)
    {
        if (column == 2)
        {
            var output = new Decimal128Array.Builder((Decimal128Type)metric.Output.DataType);
            output.Reserve(groups.Length);
            for (int i = 0; i < groups.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                groups[i].Sum.AppendDecimalSum(metric, output);
            }
            return output.Build();
        }

        bool narrow = schema[column].DataType is Int32Type;
        var ints = narrow ? new Int32Array.Builder() : null;
        var longs = narrow ? null : new Int64Array.Builder();
        ints?.Reserve(groups.Length);
        longs?.Reserve(groups.Length);
        for (int i = 0; i < groups.Length; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            var value = column == 0 ? groups[i].Key.First : groups[i].Key.Second;
            if (narrow) ints!.Append((int?)value);
            else longs!.Append(value);
        }
        return narrow ? ints!.Build() : longs!.Build();
    }
}
