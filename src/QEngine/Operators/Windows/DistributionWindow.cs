using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    private enum DistributionKind { Ntile, PercentRank, CumeDist }
    private sealed record DistributionSpec(DistributionKind Kind, int Buckets, string Name);

    private static Relation DistributionWindow(Relation input, WindowGroup group, EngineOptions options, bool alreadySorted)
    {
        var partitionOrder = group.Partition.Select(i => new SortKey(i, false)).ToArray();
        var sorted = alreadySorted ? input : Sort(input, [.. partitionOrder, .. group.Order], options);
        var specs = group.Distributions.ToArray();
        var schema = new Schema(input.Schema.FieldsList.Concat(specs.Select(spec =>
            new Field(spec.Name, spec.Kind == DistributionKind.Ntile ? (IArrowType)Int32Type.Default : DoubleType.Default, false))),
            input.Schema.Metadata);
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var memory = QueryResources.Current.MemoryAccount("Distribution window");
            var storage = new RetainedSize.BatchTracker();
            var partitionBatches = new List<RecordBatch>();
            long partitionRows = 0;
            GroupKey currentPartition = default;
            try
            {
                foreach (var batch in sorted.Read(token))
                {
                    using var owner = new BatchOwner(batch);
                    if (batch.Length == 0) continue;
                    int row = 0;
                    while (row < batch.Length)
                    {
                        token.ThrowIfCancellationRequested();
                        int runEnd = group.Partition.Length == 0 ? batch.Length : FindPartitionRunEnd(batch, row, partitionOrder, token);
                        bool startsNew = partitionRows > 0 && group.Partition.Length > 0 &&
                            (row > 0 || !GroupKey.Read(batch, 0, group.Partition).Equals(currentPartition));
                        if (startsNew)
                        {
                            foreach (var output in FlushPartition(partitionBatches, partitionRows, group.Order, specs, schema, token))
                                yield return output;
                            ResetPartition(partitionBatches, ref storage, ref partitionRows, memory);
                        }

                        var slice = owner.Slice(row, runEnd - row);
                        try
                        {
                            long nextRows = checked(partitionRows + slice.Length);
                            GuardState("Distribution window", nextRows, options);
                            long added = storage.Add(slice) + 16L;
                            if (partitionRows == 0 && group.Partition.Length > 0)
                            {
                                currentPartition = GroupKey.Read(slice, 0, group.Partition);
                                added += currentPartition.PayloadBytes;
                            }
                            memory.Reserve(added);
                            partitionBatches.Add(slice);
                            partitionRows = nextRows;
                        }
                        catch
                        {
                            slice.Dispose();
                            throw;
                        }
                        row = runEnd;
                    }
                }

                if (partitionRows > 0)
                {
                    foreach (var output in FlushPartition(partitionBatches, partitionRows, group.Order, specs, schema, token))
                        yield return output;
                    ResetPartition(partitionBatches, ref storage, ref partitionRows, memory);
                }
            }
            finally
            {
                foreach (var batch in partitionBatches) batch?.Dispose();
                partitionBatches.Clear();
            }
        }
    }

    private static int FindPartitionRunEnd(RecordBatch batch, int start, SortKey[] partitionOrder, CancellationToken token)
    {
        var anchor = new RowRef(batch, start);
        int end = start + 1;
        while (end < batch.Length)
        {
            if ((end & 1023) == 0) token.ThrowIfCancellationRequested();
            if (CompareRows(anchor, new RowRef(batch, end), partitionOrder) != 0) break;
            end++;
        }
        return end;
    }

    private static void ResetPartition(List<RecordBatch> batches, ref RetainedSize.BatchTracker storage,
        ref long rows, ResourceAccount memory)
    {
        foreach (var batch in batches) batch?.Dispose();
        batches.Clear();
        storage = new RetainedSize.BatchTracker();
        rows = 0;
        memory.Release(memory.HeldBytes);
    }

    private static IEnumerable<RecordBatch> FlushPartition(List<RecordBatch> batches, long totalRows,
        SortKey[] order, DistributionSpec[] specs, Schema schema, CancellationToken token)
    {
        bool needsPeers = specs.Any(s => s.Kind is DistributionKind.PercentRank or DistributionKind.CumeDist);
        long rowIndex = 0;
        long currentRank = 1;
        long peerEnd = 0;
        int lookBatch = 0;
        int lookRow = 0;

        for (int b = 0; b < batches.Count; b++)
        {
            var batch = batches[b];
            using var owner = new BatchOwner(batch);
            batches[b] = null!;
            var intBuilders = new Int32Array.Builder?[specs.Length];
            var doubleBuilders = new DoubleArray.Builder?[specs.Length];
            for (int s = 0; s < specs.Length; s++)
            {
                if (specs[s].Kind == DistributionKind.Ntile)
                    intBuilders[s] = new Int32Array.Builder().Reserve(batch.Length);
                else
                    doubleBuilders[s] = new DoubleArray.Builder().Reserve(batch.Length);
            }

            for (int r = 0; r < batch.Length; r++)
            {
                if ((r & 1023) == 0) token.ThrowIfCancellationRequested();
                if (needsPeers && rowIndex == peerEnd)
                {
                    currentRank = rowIndex + 1;
                    var anchor = new RowRef(batch, r);
                    lookBatch = b;
                    lookRow = r + 1;
                    peerEnd = rowIndex + 1;
                    while (lookBatch < batches.Count)
                    {
                        var candidateBatch = lookBatch == b ? batch : batches[lookBatch];
                        if (lookRow >= candidateBatch.Length)
                        {
                            lookBatch++;
                            lookRow = 0;
                            continue;
                        }
                        if ((peerEnd & 1023) == 0) token.ThrowIfCancellationRequested();
                        if (CompareRows(anchor, new RowRef(candidateBatch, lookRow), order) != 0) break;
                        peerEnd++;
                        lookRow++;
                    }
                }

                for (int s = 0; s < specs.Length; s++)
                {
                    var spec = specs[s];
                    switch (spec.Kind)
                    {
                        case DistributionKind.Ntile:
                            intBuilders[s]!.Append(ComputeNtile(rowIndex, totalRows, spec.Buckets));
                            break;
                        case DistributionKind.PercentRank:
                            doubleBuilders[s]!.Append(totalRows == 1 ? 0.0 : (currentRank - 1.0) / (totalRows - 1.0));
                            break;
                        case DistributionKind.CumeDist:
                            doubleBuilders[s]!.Append(peerEnd / (double)totalRows);
                            break;
                    }
                }
                rowIndex++;
            }

            var built = new IArrowArray[specs.Length];
            for (int s = 0; s < specs.Length; s++)
                built[s] = intBuilders[s] is not null ? intBuilders[s]!.Build() : doubleBuilders[s]!.Build();

            yield return BatchViews.Build(schema, batch.Length, index => index < batch.ColumnCount
                ? ArrowArrayFactory.SliceShared(batch.Column(index), 0, batch.Length)
                : built[index - batch.ColumnCount], owner);
        }
    }

    private static int ComputeNtile(long rowIndex, long totalRows, int buckets)
    {
        long baseSize = totalRows / buckets;
        long remainder = totalRows % buckets;
        long largePrefix = remainder * (baseSize + 1);
        if (rowIndex < largePrefix)
            return checked((int)(rowIndex / (baseSize + 1)) + 1);
        return checked((int)(remainder + (rowIndex - largePrefix) / baseSize) + 1);
    }
}
