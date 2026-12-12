using System.Runtime.InteropServices;
using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    // A skew block owns scalar probe rows, while each replayed build frame stays
    // in Arrow. Keep build positions until the frame is drained, then gather the
    // payload directly instead of materializing a scalar build row per match.
    private sealed class JoinReplayOutput(Schema schema, int[] rightColumns, EngineOptions options,
        CancellationToken token) : IDisposable
    {
        private readonly ResourceAccount memory = QueryResources.Current.MemoryAccount("Join replay output buffer");
        private List<JoinRow> probes = [];
        private List<int> builds = [];

        internal RecordBatch? Append(BatchOwner owner, int row, JoinRow probe)
        {
            token.ThrowIfCancellationRequested();
            long bytes = checked(RetainedSize.Row(probe.Values) + RetainedSize.Row(owner.Batch, row) + 32);
            long target = Math.Clamp((memory.HeldBytes + memory.AvailableBytes) / 8, 1, 1024 * 1024);
            RecordBatch? ready = null;
            if (probes.Count != 0 && (probes.Count >= options.BatchSize || bytes > target - memory.HeldBytes))
                ready = Drain(owner);
            try
            {
                memory.Reserve(bytes);
                if (probes.Count == probes.Capacity)
                {
                    int capacity = (int)Math.Min(options.BatchSize, Math.Max(4, probes.Capacity * 2L));
                    memory.Reserve(12L * (capacity - probes.Capacity) + (probes.Capacity == 0 ? 112 : 0));
                    probes.Capacity = builds.Capacity = capacity;
                }
                probes.Add(probe);
                builds.Add(row);
                return ready;
            }
            catch { ready?.Dispose(); throw; }
        }

        internal RecordBatch? Drain(BatchOwner owner)
        {
            if (probes.Count == 0) return null;
            token.ThrowIfCancellationRequested();
            memory.Reserve(256 + 192L * schema.FieldsList.Count + FrameRowBytes(memory.HeldBytes));
            int leftWidth = probes[0].Values.Length;
            var batch = BatchViews.Build(schema, probes.Count, column => column < leftWidth
                ? ArrowValues.Build(schema[column].DataType, probes.Select(row => row.Values[column]))
                : ArrowValues.Gather(owner.Batch.Column(rightColumns[column - leftWidth]),
                    CollectionsMarshal.AsSpan(builds), token));
            probes = [];
            builds = [];
            memory.Release(memory.HeldBytes);
            return batch;
        }

        public void Dispose() => memory.Dispose();
    }
}
