using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // The ordinary DISTINCT -> COUNT pipeline retains boxed complete tuples,
    // emits them as Arrow, and hashes the grouping columns again. Keep integer
    // tuples inline and increment their group's count only on first admission.
    // State remains bounded by distinct tuples, rather than input row count.
    private static Relation HashIntegerDistinctCount(Relation input, int[] groupKeys, Schema output,
        EngineOptions options, CountCondition? condition = null, int[]? outputKeys = null,
        bool? clusteredEligible = null)
    {
        outputKeys ??= groupKeys;
        bool first = groupKeys.Contains(0), second = groupKeys.Contains(1);
        return new Relation(output, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var resources = QueryResources.Current;
            long inputRows = 0, uniqueRows = 0;
            try
            {
                foreach (var range in DistinctRanges(input, groupKeys[0], options, ct))
                    foreach (var batch in ReadRange(range, ct)) yield return batch;
            }
            finally { resources.RecordDistinctCount(inputRows, uniqueRows); }

            IEnumerable<RecordBatch> ReadRange(Relation range, CancellationToken token)
            {
                using var memory = resources.MemoryAccount("Integer distinct count");
                memory.Reserve(256);
                if (options.ClusteredDistinctCount && groupKeys.Length == 1 &&
                    (clusteredEligible ?? output.FieldsList.Count == 2))
                {
                    using var counts = new IntegerPairCounts(memory, options);
                    long rangeRows = 0;
                    foreach (var batch in range.Read(token))
                    {
                        using (batch)
                        {
                            counts.Add(batch, groupKeys[0], token);
                            inputRows = checked(inputRows + batch.Length);
                            resources.RecordTypedDistinctCount(batch.Length);
                            rangeRows += batch.Length;
                        }
                    }
                    if (counts.Ordered) resources.RecordClusteredDistinctCount(rangeRows);
                    uniqueRows = checked(uniqueRows + counts.Distinct);
                    foreach (var result in counts.Emit(output, options.BatchSize, token, condition))
                        yield return result;
                    yield break;
                }
                var tuples = new HashSet<IntegerPairSort.Pair>();
                var groups = new Dictionary<IntegerGroup, long>();
                foreach (var batch in range.Read(token))
                {
                    using (batch)
                    {
                        ct.ThrowIfCancellationRequested();
                        var left = batch.Column(0);
                        var right = batch.Column(1);
                        for (int row = 0; row < batch.Length; row++)
                        {
                            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                            var pair = new IntegerPairSort.Pair(IntegerGroup.Read(left, row).Value,
                                IntegerGroup.Read(right, row).Value);
                            if (tuples.Contains(pair)) continue;
                            GuardState("Integer distinct count", tuples.Count + 1L, options);
                            // Inline pair, entry metadata and buckets, including
                            // both old and new arrays during a hash table resize.
                            memory.Reserve(144);
                            tuples.Add(pair);
                            uniqueRows = checked(uniqueRows + 1);
                            if (first && second) continue;
                            var key = new IntegerGroup(first ? pair.Key : pair.Value);
                            if (groups.TryGetValue(key, out long count)) groups[key] = checked(count + 1);
                            else
                            {
                                GuardState("Integer distinct count", groups.Count + 1L, options);
                                memory.Reserve(112);
                                groups.Add(key, 1);
                            }
                        }
                        inputRows = checked(inputRows + batch.Length);
                        resources.RecordTypedDistinctCount(batch.Length);
                    }
                }

                // Alias projections and repeated counts can make the output much
                // wider than the two stored columns. Bound both the chunk array
                // and the Arrow builders before allocating either.
                int rows = first && second ? tuples.Count : groups.Count;
                if (rows == 0) yield break;
                if (condition is not null && first && second)
                {
                    bool accepted = condition.Matches(1);
                    resources.RecordFilteredDistinctCount(rows, accepted ? 0 : rows);
                    if (!accepted) yield break;
                }
                long fixedBytes = 256L + output.FieldsList.Count * 256L;
                long rowBytes = 64L + output.FieldsList.Count * 32L;
                int capacity = (int)Math.Min(Math.Min(rows, options.BatchSize),
                    Math.Max(1L, (memory.AvailableBytes - fixedBytes) / rowBytes));
                memory.Reserve(checked(fixedBytes + capacity * rowBytes));
                if (first && second)
                {
                    foreach (var chunk in tuples.Chunk(capacity))
                    {
                        ct.ThrowIfCancellationRequested();
                        yield return BuildBatch(output, chunk.Length, (column, row) => column < outputKeys.Length
                            ? Box(outputKeys[column] == 0 ? chunk[row].Key : chunk[row].Value, column)
                            : 1L);
                    }
                }
                else
                {
                    var selected = condition is null ? groups : groups.Where(group => Accept(group.Value));
                    foreach (var chunk in selected.Chunk(capacity))
                    {
                        ct.ThrowIfCancellationRequested();
                        yield return BuildBatch(output, chunk.Length, (column, row) => column < outputKeys.Length
                            ? Box(chunk[row].Key.Value, column)
                            : chunk[row].Value);
                    }
                }

                bool Accept(long count)
                {
                    token.ThrowIfCancellationRequested();
                    bool accepted = condition!.Matches(count);
                    resources.RecordFilteredDistinctCount(1, accepted ? 0 : 1);
                    return accepted;
                }
            }
        }

        object? Box(long? value, int column) => value is not long number ? null
            : output[column].DataType is Int32Type ? (object)checked((int)number) : number;
    }
}
