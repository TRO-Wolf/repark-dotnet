using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    private static Relation RightOuterJoin(Relation left, Relation right, int[] leftKeys, int[] rightKeys,
        EngineOptions options)
    {
        for (int i = 0; i < leftKeys.Length; i++)
            if (!ArrowValues.SameKeyType(left.Schema[leftKeys[i]].DataType, right.Schema[rightKeys[i]].DataType))
                throw new ArgumentException($"Join key '{left.Schema[leftKeys[i]].Name}' has different input types.");

        // Validate logical output column names before executing the symmetric left join.
        var rightNonKeys = Enumerable.Range(0, right.Schema.FieldsList.Count).Except(rightKeys).ToArray();
        var leftKeyPos = new Dictionary<int, int>();
        for (int i = 0; i < leftKeys.Length; i++) leftKeyPos[leftKeys[i]] = i;

        var leftNonKeyOrder = new Dictionary<int, int>();
        int nextNonKey = 0;
        for (int i = 0; i < left.Schema.FieldsList.Count; i++)
            if (!leftKeyPos.ContainsKey(i)) leftNonKeyOrder[i] = nextNonKey++;

        var outputFields = new List<Field>(left.Schema.FieldsList.Count + rightNonKeys.Length);
        var sourceIndexes = new int[left.Schema.FieldsList.Count + rightNonKeys.Length];
        int rightWidth = right.Schema.FieldsList.Count;
        int outCol = 0;
        for (int i = 0; i < left.Schema.FieldsList.Count; i++)
        {
            var field = left.Schema[i];
            if (leftKeyPos.TryGetValue(i, out int keyOrdinal))
            {
                int rk = rightKeys[keyOrdinal];
                outputFields.Add(new Field(field.Name, right.Schema[rk].DataType, right.Schema[rk].IsNullable, field.Metadata));
                sourceIndexes[outCol++] = rk;
            }
            else
            {
                outputFields.Add(new Field(field.Name, field.DataType, true, field.Metadata));
                sourceIndexes[outCol++] = rightWidth + leftNonKeyOrder[i];
            }
        }
        foreach (int rk in rightNonKeys)
        {
            outputFields.Add(right.Schema[rk]);
            sourceIndexes[outCol++] = rk;
        }
        var schema = OutputSchema(outputFields);

        // Execute right LEFT JOIN left so existing spill and memory bounds apply unchanged.
        var swapped = PhysicalJoin(right, left, rightKeys, leftKeys, JoinMode.Left, options, null);
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            foreach (var batch in swapped.Read(ct))
            {
                using var owner = new BatchOwner(batch);
                ct.ThrowIfCancellationRequested();
                yield return BatchViews.Build(schema, batch.Length,
                    col => ArrowArrayFactory.SliceShared(batch.Column(sourceIndexes[col]), 0, batch.Length), owner);
            }
        }
    }

    private static Relation FullOuterJoin(Relation left, Relation right, int[] leftKeys, int[] rightKeys,
        EngineOptions options)
    {
        for (int i = 0; i < leftKeys.Length; i++)
            if (!ArrowValues.SameKeyType(left.Schema[leftKeys[i]].DataType, right.Schema[rightKeys[i]].DataType))
                throw new ArgumentException($"Join key '{left.Schema[leftKeys[i]].Name}' has different input types.");

        var rightNonKeys = Enumerable.Range(0, right.Schema.FieldsList.Count).Except(rightKeys).ToArray();
        var leftKeyToRightKey = new int[left.Schema.FieldsList.Count];
        System.Array.Fill(leftKeyToRightKey, -1);
        for (int i = 0; i < leftKeys.Length; i++) leftKeyToRightKey[leftKeys[i]] = rightKeys[i];

        var outputFields = new List<Field>(left.Schema.FieldsList.Count + rightNonKeys.Length);
        for (int i = 0; i < left.Schema.FieldsList.Count; i++)
        {
            var field = left.Schema[i];
            int rk = leftKeyToRightKey[i];
            bool nullable = rk >= 0 ? field.IsNullable || right.Schema[rk].IsNullable : true;
            var type = rk >= 0 ? ArrowValues.MergeNullable(field.DataType, right.Schema[rk].DataType) : field.DataType;
            outputFields.Add(new Field(field.Name, type, nullable, field.Metadata));
        }
        foreach (int rk in rightNonKeys)
        {
            var field = right.Schema[rk];
            outputFields.Add(new Field(field.Name, field.DataType, true, field.Metadata));
        }
        var schema = OutputSchema(outputFields);

        if (options.SpillDirectory is not null)
            return new Relation(schema, ct => PartitionedFullOuterJoin(left, right, leftKeys, rightKeys,
                leftKeyToRightKey, rightNonKeys, schema, options, ct));

        return new Relation(schema, ct => HashFullOuterJoin(left, right, leftKeys, rightKeys,
            leftKeyToRightKey, rightNonKeys, schema, options, ct));
    }

    private static IEnumerable<RecordBatch> HashFullOuterJoin(Relation left, Relation right, int[] leftKeys,
        int[] rightKeys, int[] leftKeyToRightKey, int[] rightNonKeys, Schema schema, EngineOptions options,
        CancellationToken ct)
    {
        var resources = QueryResources.Current;
        using var memory = resources.MemoryAccount("Full outer join");
        var storage = new RetainedSize.BatchTracker();
        var batches = new List<RecordBatch>();
        var matchedFlags = new List<bool[]>();
        var lookup = new Dictionary<GroupKey, List<(int Batch, int Row)>>();
        int leftWidth = left.Schema.FieldsList.Count;
        try
        {
            long buildRows = 0;
            foreach (var batch in right.Read(ct))
            {
                if (batch.Length == 0)
                {
                    batch.Dispose();
                    continue;
                }
                int batchIndex = batches.Count;
                bool[] flags;
                try
                {
                    buildRows += batch.Length;
                    GuardState("Full outer join build", buildRows, options);
                    flags = new bool[batch.Length];
                    memory.Reserve(storage.Add(batch) + 16L + batch.Length + 32L);
                    batches.Add(batch);
                    matchedFlags.Add(flags);
                }
                catch
                {
                    batch.Dispose();
                    throw;
                }
                for (int r = 0; r < batch.Length; r++)
                {
                    if ((r & 1023) == 0) ct.ThrowIfCancellationRequested();
                    var key = GroupKey.Read(batch, r, rightKeys);
                    if (key.HasNull) continue;
                    if (!lookup.TryGetValue(key, out var list))
                    {
                        memory.Reserve(JoinPlanner.KeyBytes + key.PayloadBytes + 64L);
                        list = [];
                        lookup.Add(key, list);
                    }
                    memory.Reserve(16L);
                    list.Add((batchIndex, r));
                }
            }

            var probeRows = new List<int>();
            var buildMatches = new List<RowRef?>();
            foreach (var batch in left.Read(ct))
            {
                using var owner = new BatchOwner(batch);
                for (int r = 0; r < batch.Length; r++)
                {
                    if ((r & 1023) == 0) ct.ThrowIfCancellationRequested();
                    var key = GroupKey.Read(batch, r, leftKeys);
                    if (!key.HasNull && lookup.TryGetValue(key, out var matches))
                    {
                        foreach (var (bi, ri) in matches)
                        {
                            matchedFlags[bi][ri] = true;
                            probeRows.Add(r);
                            buildMatches.Add(new RowRef(batches[bi], ri));
                            if (probeRows.Count == options.BatchSize)
                                yield return EmitProbe(owner);
                        }
                    }
                    else
                    {
                        probeRows.Add(r);
                        buildMatches.Add(null);
                        if (probeRows.Count == options.BatchSize)
                            yield return EmitProbe(owner);
                    }
                }
                if (probeRows.Count > 0) yield return EmitProbe(owner);
            }

            var unmatched = new List<RowRef?>();
            for (int bi = 0; bi < batches.Count; bi++)
            {
                var batch = batches[bi];
                var flags = matchedFlags[bi];
                for (int ri = 0; ri < batch.Length; ri++)
                {
                    if ((ri & 1023) == 0) ct.ThrowIfCancellationRequested();
                    if (flags[ri]) continue;
                    unmatched.Add(new RowRef(batch, ri));
                    if (unmatched.Count == options.BatchSize)
                        yield return EmitUnmatchedRight(unmatched);
                }
            }
            if (unmatched.Count > 0) yield return EmitUnmatchedRight(unmatched);

            RecordBatch EmitProbe(BatchOwner owner)
            {
                ct.ThrowIfCancellationRequested();
                var result = BatchViews.Build(schema, probeRows.Count, column => column >= leftWidth
                    ? GatherJoinBuild(schema[column].DataType, buildMatches, rightNonKeys[column - leftWidth], ct)
                    : ArrowValues.Gather(owner.Batch.Column(column), CollectionsMarshal.AsSpan(probeRows), ct));
                probeRows.Clear();
                buildMatches.Clear();
                return result;
            }
        }
        finally
        {
            foreach (var batch in batches) batch.Dispose();
        }

        RecordBatch EmitUnmatchedRight(List<RowRef?> unmatched)
        {
            ct.ThrowIfCancellationRequested();
            int count = unmatched.Count;
            var result = BatchViews.Build(schema, count, column =>
            {
                if (column >= leftWidth)
                    return GatherJoinBuild(schema[column].DataType, unmatched, rightNonKeys[column - leftWidth], ct);
                int rk = leftKeyToRightKey[column];
                if (rk >= 0)
                    return GatherJoinBuild(schema[column].DataType, unmatched, rk, ct);
                return NullColumn(schema[column].DataType, count, ct);
            });
            unmatched.Clear();
            return result;
        }
    }

    private static IEnumerable<RecordBatch> PartitionedFullOuterJoin(Relation left, Relation right, int[] leftKeys,
        int[] rightKeys, int[] leftKeyToRightKey, int[] rightNonKeys, Schema schema, EngineOptions options,
        CancellationToken ct)
    {
        JoinPartitionLayout layout = default;
        using var build = new JoinPartitions(right.Schema, options, layout, forceSpill: false);
        build.Stage(right, rightKeys, keepNulls: true, ct);
        if (!build.Spilled)
        {
            var resident = new Relation(right.Schema, _ => InMemoryBatches(build.InMemoryRows, right.Schema, options.BatchSize, ct));
            foreach (var batch in HashFullOuterJoin(left, resident, leftKeys, rightKeys,
                leftKeyToRightKey, rightNonKeys, schema, options, ct))
                yield return batch;
            yield break;
        }

        using var probe = new JoinPartitions(left.Schema, options, layout, forceSpill: true);
        probe.Stage(left, leftKeys, keepNulls: true, ct);
        int leftWidth = left.Schema.FieldsList.Count;
        for (int part = 0; part < layout.Count; part++)
        {
            ct.ThrowIfCancellationRequested();
            var leftRun = probe.Runs[part];
            var rightRun = build.Runs[part];
            if (leftRun is null && rightRun is null) continue;
            if (rightRun is null)
            {
                foreach (var batch in ReadRunBatches(leftRun!, ct))
                {
                    using var owner = new BatchOwner(batch);
                    yield return BatchViews.Build(schema, batch.Length, column => column < leftWidth
                        ? ArrowArrayFactory.SliceShared(batch.Column(column), 0, batch.Length)
                        : NullColumn(schema[column].DataType, batch.Length, ct), owner);
                }
                continue;
            }
            if (leftRun is null)
            {
                foreach (var batch in ReadRunBatches(rightRun, ct))
                {
                    using var owner = new BatchOwner(batch);
                    yield return BatchViews.Build(schema, batch.Length, column =>
                    {
                        if (column >= leftWidth)
                            return ArrowArrayFactory.SliceShared(batch.Column(rightNonKeys[column - leftWidth]), 0, batch.Length);
                        int rk = leftKeyToRightKey[column];
                        return rk >= 0
                            ? ArrowArrayFactory.SliceShared(batch.Column(rk), 0, batch.Length)
                            : NullColumn(schema[column].DataType, batch.Length, ct);
                    }, owner);
                }
                continue;
            }
            var leftPart = new Relation(left.Schema, token => ReadRunBatches(leftRun, token));
            var rightPart = new Relation(right.Schema, token => ReadRunBatches(rightRun, token));
            foreach (var batch in HashFullOuterJoin(leftPart, rightPart, leftKeys, rightKeys,
                leftKeyToRightKey, rightNonKeys, schema, options, ct))
                yield return batch;
        }
    }

    private static IEnumerable<RecordBatch> ReadRunBatches(SortRun run, CancellationToken ct)
    {
        using var reader = OpenRun(run);
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            var batch = reader.ReadNextRecordBatch();
            if (batch is null) yield break;
            yield return batch;
        }
    }

    private static IEnumerable<RecordBatch> InMemoryBatches(IEnumerable<JoinRow> rows, Schema schema, int batchSize,
        CancellationToken ct)
    {
        var buffer = new List<object?[]>();
        foreach (var row in rows)
        {
            ct.ThrowIfCancellationRequested();
            buffer.Add(row.Values);
            if (buffer.Count == batchSize)
            {
                yield return BuildBatch(schema, buffer.Count, (col, r) => buffer[r][col]);
                buffer.Clear();
            }
        }
        if (buffer.Count > 0)
            yield return BuildBatch(schema, buffer.Count, (col, r) => buffer[r][col]);
    }

    private static IArrowArray NullColumn(IArrowType type, int count, CancellationToken ct) =>
        GatherJoinBuild(type, Enumerable.Repeat<RowRef?>(null, count).ToList(), 0, ct);

    private static Relation CrossJoin(Relation left, Relation right, EngineOptions options)
    {
        var schema = OutputSchema(left.Schema.FieldsList.Concat(right.Schema.FieldsList));
        int leftWidth = left.Schema.FieldsList.Count;
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Cross join");
            var storage = new RetainedSize.BatchTracker();
            var rightBatches = new List<RecordBatch>();
            try
            {
                long buildRows = 0;
                foreach (var batch in right.Read(ct))
                {
                    if (batch.Length == 0)
                    {
                        batch.Dispose();
                        continue;
                    }
                    try
                    {
                        buildRows += batch.Length;
                        GuardState("Cross join build", buildRows, options);
                        memory.Reserve(storage.Add(batch) + 16L);
                        rightBatches.Add(batch);
                    }
                    catch
                    {
                        batch.Dispose();
                        throw;
                    }
                }
                if (buildRows == 0) yield break;

                var leftRows = new List<int>();
                var rightMatches = new List<RowRef?>();
                foreach (var batch in left.Read(ct))
                {
                    using var owner = new BatchOwner(batch);
                    for (int lr = 0; lr < batch.Length; lr++)
                    {
                        foreach (var rb in rightBatches)
                        {
                            for (int rr = 0; rr < rb.Length; rr++)
                            {
                                if ((leftRows.Count & 1023) == 0) ct.ThrowIfCancellationRequested();
                                leftRows.Add(lr);
                                rightMatches.Add(new RowRef(rb, rr));
                                if (leftRows.Count == options.BatchSize)
                                    yield return Emit(owner);
                            }
                        }
                    }
                    if (leftRows.Count > 0) yield return Emit(owner);
                }

                RecordBatch Emit(BatchOwner owner)
                {
                    ct.ThrowIfCancellationRequested();
                    var result = BatchViews.Build(schema, leftRows.Count, column => column < leftWidth
                        ? ArrowValues.Gather(owner.Batch.Column(column), CollectionsMarshal.AsSpan(leftRows), ct)
                        : GatherJoinBuild(schema[column].DataType, rightMatches, column - leftWidth, ct));
                    leftRows.Clear();
                    rightMatches.Clear();
                    return result;
                }
            }
            finally
            {
                foreach (var batch in rightBatches) batch.Dispose();
            }
        }
    }
}
