using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class IntegerPairSort
    {
        private sealed class ClusteredPairSpill(SpillWorkspace files) : IDisposable
        {
            private SpillWorkspace.RunWriter? writer;
            private Schema? schema;
            internal bool Active => writer is not null;

            internal bool TryAppend(Schema physical, IEnumerable<SortPage> pages)
            {
                // The physical widths of an open Arrow IPC stream are fixed.
                // A change of width starts a separate, normally merged run.
                if (schema is not null && (schema[0].DataType.TypeId != physical[0].DataType.TypeId ||
                    schema[1].DataType.TypeId != physical[1].DataType.TypeId)) return false;
                schema ??= physical;
                writer ??= files.BeginRun(schema);
                foreach (var page in pages)
                    using (page.Batch) writer.Append(page);
                return true;
            }

            internal SortRun Complete()
            {
                using var pending = writer!;
                writer = null;
                return pending.Complete();
            }

            internal IEnumerable<RecordBatch> Replay(SortRun run, ResourceAccount memory,
                IntegerDistinctCountReducer reducer, CancellationToken token)
            {
                var resources = QueryResources.Current;
                memory.Reserve(run.MaxFrameBytes);
                try
                {
                    // Two Int32 columns use eight bytes per row plus validity
                    // and padding. Even with pool rounding the IPC body fits
                    // PageBytes. Keep exact allocations for wider frames.
                    using var stream = schema![0].DataType is Int32Type && schema[1].DataType is Int32Type
                        ? new ArrowStreamReader(OpenRunFile(run), PooledArrowAllocator.Shared)
                        : OpenRun(run);
                    while (true)
                    {
                        token.ThrowIfCancellationRequested();
                        using var batch = stream.ReadNextRecordBatch();
                        if (batch is null) yield break;
                        resources.RecordReplayedPairRows(batch.Length);
                        // Keep completed groups until full. The reader holds one
                        // charged page and the caller flushes the final range.
                        foreach (var output in reducer.ReadSortedBatch(batch, token, flushCompleted: false))
                            yield return output;
                    }
                }
                finally { memory.Release(run.MaxFrameBytes); }
            }

            public void Dispose() => writer?.Dispose();
        }

        // Only complete first-key groups enter the stream. The final group
        // stays at the front of the next buffer, so the existing clustered
        // check also verifies order across input batches and spill boundaries.
        private bool TrySpillGroups(ClusteredPairSpill spill, Pair[] pairs, ref int count,
            int pageRows, ResourceAccount memory, bool final)
        {
            int end = count;
            if (!final)
            {
                // Keep at least half the buffer available for new rows.
                // A single very large group belongs in the general merge.
                if (!BufferFits(memory, pairs.Length, options)) return false;
                while (end > 0 && pairs[end - 1].SameKey(pairs[count - 1]))
                {
                    if ((end & 1023) == 0) token.ThrowIfCancellationRequested();
                    if (--end < (count + 1) / 2) return false;
                }
            }

            var schema = RunSchema(pairs, end);
            if (!spill.TryAppend(schema, SortedPages(end))) return false;
            var resources = QueryResources.Current;
            resources.RecordClusteredPairSort(end);
            if (schema != input.Schema) resources.RecordNarrowedPairSpill(end);
            count -= end;
            if (count > 0) pairs.AsSpan(end, count).CopyTo(pairs);
            return true;

            IEnumerable<SortPage> SortedPages(int length)
            {
                SortClustered(pairs, length, token);
                // TryAppend writes and disposes each batch before advancing.
                // No result or merge cursor can retain these two columns.
                bool reuse = schema[0].DataType is Int32Type && schema[1].DataType is Int32Type;
                foreach (var page in Pages(pairs, length, pageRows, memory, schema, reuse)) yield return page;
            }
        }
    }
}
