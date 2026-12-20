using Apache.Arrow;

namespace QEngine;

public static partial class IcebergRowMutation
{
    private static IEnumerable<RecordBatch> MergeRows(Relation target, Schema outputSchema, int userWidth, BoundSqlMerge actions, MergeIndex index,
        MergeChanges changes, bool insert, EngineOptions options, int seqCol, CancellationToken token)
    {
        int limit = Math.Min(options.BatchSize, 4096);
        foreach (var batch in target.Read(token))
        {
            using var owner = new BatchOwner(batch);
            using var scan = QueryResources.Current.MemoryAccount("MERGE target");
            scan.Reserve(new RetainedSize.BatchTracker().Add(batch));
            int window;
            for (int start = 0; start < batch.Length; start += window)
            {
                token.ThrowIfCancellationRequested();
                window = Math.Min(limit, batch.Length - start);
                using var memory = QueryResources.Current.MemoryAccount("MERGE matches");
                if (index.IsResident)
                {
                    memory.Reserve(window * 8L);
                    var slots = new MergeMatchSlot[window];
                    System.Array.Fill(slots, new MergeMatchSlot(-1, -1));
                    int matched = 0;
                    actions.Begin(memory, token);
                    using (IcebergMergeDiagnostics.Measure("probe-window"))
                    {
                        for (int i = 0; i < window; i++)
                        {
                            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                            if (actions.TargetOnFilter is not null && actions.TargetOnFilter(batch, start + i) != true)
                                continue;
                            if (index.TryMatchResident(batch, actions.TargetKeys, start + i, out var slot) && !index.ProbeOnly)
                            {
                                slots[i] = slot;
                                matched++;
                            }
                        }
                    }
                    if (index.ProbeOnly && !actions.HasNotMatchedBySource) continue;
                    changes.Scanned = checked(changes.Scanned + window);
                    if (matched == 0 && !actions.HasNotMatchedBySource)
                    {
                        yield return seqCol >= 0
                            ? BatchViews.Build(outputSchema, window, c => ArrowArrayFactory.SliceShared(batch.Column(c), start, window), owner)
                            : owner.Slice(start, window);
                        continue;
                    }
                    using var original = owner.Slice(start, window);
                    var output = ApplyMergeBatchResident(outputSchema, userWidth, original, slots, index, actions, changes, memory, seqCol, token);
                    if (output is not null) yield return output;
                    continue;
                }
                memory.Reserve(RetainedSize.ReferenceArray(window));
                var pairs = new MergeInput?[window];
                int spilledMatched = 0;
                actions.Begin(memory, token);
                index.BeginProbeWindow(memory);
                using (IcebergMergeDiagnostics.Measure("probe-window"))
                try
                {
                    for (int i = 0; i < window; i++)
                    {
                        token.ThrowIfCancellationRequested();
                        if (actions.TargetOnFilter is not null && actions.TargetOnFilter(batch, start + i) != true)
                            continue;
                        var source = index.Match(batch, actions.TargetKeys, start + i, memory);
                        if (source is not null && !index.ProbeOnly)
                        {
                            index.ReserveMatch(memory, checked(3 * RetainedSize.Row(source.Values)));
                            pairs[i] = source;
                            spilledMatched++;
                        }
                        // Wide source payloads and repeated target keys can exhaust a fixed window.
                        if (memory.HeldBytes > memory.AvailableBytes / 4) window = i + 1;
                    }
                }
                finally { index.EndProbeWindow(); }
                // An insert-only MERGE without NOT MATCHED BY SOURCE probes keys but never replaces an existing data file.
                if (index.ProbeOnly && !actions.HasNotMatchedBySource) continue;
                changes.Scanned = checked(changes.Scanned + window);
                if (spilledMatched == 0 && !actions.HasNotMatchedBySource)
                {
                    yield return seqCol >= 0
                        ? BatchViews.Build(outputSchema, window, c => ArrowArrayFactory.SliceShared(batch.Column(c), start, window), owner)
                        : owner.Slice(start, window);
                    continue;
                }
                using var originalSpilled = owner.Slice(start, window);
                if (pairs.Length != window) System.Array.Resize(ref pairs, window);
                var spilledOutput = ApplyMergeBatch(outputSchema, userWidth, originalSpilled, pairs, actions, changes, memory, seqCol, token);
                if (spilledOutput is not null) yield return spilledOutput;
            }
        }

        // Only after the last target row is it safe to classify a source row as unmatched.
        if (!insert) yield break;
        if (index.IsResident)
        {
            foreach (var slots in index.ResidentUnmatchedBatches(limit, token))
            {
                token.ThrowIfCancellationRequested();
                using var memory = QueryResources.Current.MemoryAccount("MERGE inserts");
                memory.Reserve(slots.Length * 8L);
                var output = ApplyMergeBatchResident(outputSchema, userWidth, null, slots, index, actions, changes, memory, seqCol, token);
                if (output is not null) yield return output;
            }
            yield break;
        }
        foreach (var rows in IndexBatches(index, limit, token))
        {
            token.ThrowIfCancellationRequested();
            using var memory = QueryResources.Current.MemoryAccount("MERGE inserts");
            memory.Reserve(RetainedSize.ReferenceArray(rows.Length));
            var output = ApplyMergeBatch(outputSchema, userWidth, null, rows, actions, changes, memory, seqCol, token);
            if (output is not null) yield return output;
        }
    }

    // Reserve decoded rows while pulling them from disk, before accumulating a batch.
    private static IEnumerable<MergeInput[]> IndexBatches(MergeIndex index, int limit, CancellationToken token)
    {
        using var reader = index.Unmatched(token).GetEnumerator();
        while (reader.MoveNext())
        {
            using var memory = QueryResources.Current.MemoryAccount("MERGE unmatched rows");
            var rows = new List<MergeInput>();
            do
            {
                memory.Reserve(checked(64 + 3 * RetainedSize.Row(reader.Current.Values)));
                rows.Add(reader.Current);
            } while (rows.Count < limit && memory.HeldBytes < memory.AvailableBytes / 3 && reader.MoveNext());
            yield return rows.ToArray();
        }
    }

    private static RecordBatch? ApplyMergeBatchResident(Schema target, int userWidth, RecordBatch? original, MergeMatchSlot[] slots,
        MergeIndex index, BoundSqlMerge actions, MergeChanges changes, ResourceAccount memory, int seqCol, CancellationToken token)
    {
        int width = target.FieldsList.Count;
        int count = slots.Length;
        memory.Reserve(checked(64L * actions.JoinedSchema.FieldsList.Count * count + count * 8L));
        using var joined = BatchViews.Build(actions.JoinedSchema, count, column =>
        {
            if (column < userWidth)
            {
                if (original is not null)
                    return ArrowArrayFactory.SliceShared(original.Column(column), 0, count);
                return ArrowValues.Build(actions.JoinedSchema.GetFieldByIndex(column).DataType, Enumerable.Repeat<object?>(null, count));
            }
            return index.GatherResidentColumn(column - userWidth, slots, token);
        });
        actions.Begin(memory, token);
        var output = new List<object?[]>(count);
        for (int row = 0; row < count; row++)
        {
            if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
            if (original is not null) memory.Reserve(checked(4 * RetainedSize.Row(original, row)));
            var values = original is null ? new object?[width] : ReadValues(original, row);
            string action = slots[row].BatchIdx >= 0
                ? actions.Apply(joined, row, original is not null, values)
                : (original is not null && actions.HasNotMatchedBySource
                    ? actions.ApplyNotMatchedBySource(joined, row, values)
                    : "keep");
            switch (action)
            {
                case "delete" when original is not null: changes.Deleted++; continue;
                case "update" when original is not null:
                    changes.Updated++;
                    if (seqCol >= 0) values[seqCol] = null;
                    break;
                case "insert" when original is null:
                    changes.Inserted++;
                    if (seqCol >= 0) values[seqCol] = null;
                    break;
                case "keep" when original is null: continue;
                case "keep": break;
                default: throw new InvalidDataException("Invalid bound MERGE action.");
            }
            for (int c = 0; c < width; c++)
                if (values[c] is null && !target.GetFieldByIndex(c).IsNullable)
                    throw new ArgumentException($"MERGE produced NULL for required column '{target.GetFieldByIndex(c).Name}'.");
            output.Add(values);
        }
        return output.Count == 0 ? null : BatchViews.Build(target, output.Count, column =>
            ArrowValues.Build(target.GetFieldByIndex(column).DataType, output.Select(row => row[column])));
    }

    private static RecordBatch? ApplyMergeBatch(Schema target, int userWidth, RecordBatch? original, MergeInput?[] pairs,
        BoundSqlMerge actions, MergeChanges changes, ResourceAccount memory, int seqCol, CancellationToken token)
    {
        int width = target.FieldsList.Count;
        int count = pairs.Length;
        memory.Reserve(checked(64L * actions.JoinedSchema.FieldsList.Count * count + RetainedSize.ReferenceArray(count)));
        using var joined = BatchViews.Build(actions.JoinedSchema, count, column =>
        {
            if (column < userWidth && original is not null)
                return ArrowArrayFactory.SliceShared(original.Column(column), 0, count);
            var type = actions.JoinedSchema.GetFieldByIndex(column).DataType;
            return ArrowValues.Build(type, column < userWidth ? Enumerable.Repeat<object?>(null, count) :
                pairs.Select(pair => pair?.Values[column - userWidth]));
        });
        actions.Begin(memory, token);
        var output = new List<object?[]>(count);
        for (int row = 0; row < count; row++)
        {
            token.ThrowIfCancellationRequested();
            if (original is not null) memory.Reserve(checked(4 * RetainedSize.Row(original, row)));
            var values = original is null ? new object?[width] : ReadValues(original, row);
            string action = pairs[row] is not null
                ? actions.Apply(joined, row, original is not null, values)
                : (original is not null && actions.HasNotMatchedBySource
                    ? actions.ApplyNotMatchedBySource(joined, row, values)
                    : "keep");
            switch (action)
            {
                case "delete" when original is not null: changes.Deleted++; continue;
                case "update" when original is not null:
                    changes.Updated++;
                    if (seqCol >= 0) values[seqCol] = null;
                    break;
                case "insert" when original is null:
                    changes.Inserted++;
                    if (seqCol >= 0) values[seqCol] = null;
                    break;
                case "keep" when original is null: continue;
                case "keep": break;
                default: throw new InvalidDataException("Invalid bound MERGE action.");
            }
            for (int c = 0; c < width; c++)
                if (values[c] is null && !target.GetFieldByIndex(c).IsNullable)
                    throw new ArgumentException($"MERGE produced NULL for required column '{target.GetFieldByIndex(c).Name}'.");
            output.Add(values);
        }
        return output.Count == 0 ? null : BatchViews.Build(target, output.Count, column =>
            ArrowValues.Build(target.GetFieldByIndex(column).DataType, output.Select(row => row[column])));
    }
}
