using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    // The build and probe share this decision for the entire join. A cost
    // estimate can change routing, never replay admission or the row limit.
    private readonly struct JoinPartitionLayout(bool expanded)
    {
        private const int Standard = 8;
        private const int Expanded = 16;
        private const int SampleRows = 512;
        private const long ExtraDescriptors = 2L * (Expanded - Standard) * 1024;

        internal int Count => expanded ? Expanded : Standard;

        // Consecutive groups of integers can have identical low bits. Use
        // the high four bits of a multiplicative hash for the larger layout.
        internal int Partition(int hash) => expanded
            ? (int)(unchecked((uint)hash * 0x9E3779B9u) >> 28)
            : hash & (Standard - 1);

        internal static JoinPartitionLayout Choose(RecordBatch batch, int[] keys, int payload,
            long rows, EngineOptions options, ResourceAccount memory, CancellationToken ct)
        {
            // Only target the interval where eight partitions cannot hold
            // the build and sixteen could admit the fixed-width index.
            if (!options.BatchJoinProbe || batch.Length < SampleRows ||
                rows > Expanded * (long)options.MaxStateRows)
                return default;
            long perPartition = (rows + Expanded - 1) / Expanded;
            if (perPartition < MinPayloadIndexRows ||
                perPartition > PayloadIndexLimit(batch.Schema[payload].DataType, keys.Length)) return default;

            var reader = new JoinPartitions.PartitionKeyReader(batch, keys);
            if (!reader.IsInteger) return default;
            foreach (int key in keys)
                if (batch.Column(key).NullCount != 0) return default;

            // The prefix can be released before replay. Only predict a memory
            // miss if eight partitions cannot fit even with those bytes back.
            long rowBytes = JoinRowBytes(RetainedSize.Row(batch, 0), reader.Read(0).PayloadBytes) + ReplayEntryBytes;
            long standardRows = (rows + Standard - 1) / Standard;
            bool rowLimited = keys.Length == 1 && standardRows > options.MaxStateRows;
            if (!rowLimited && standardRows * rowBytes <= (memory.AvailableBytes + memory.HeldBytes) / 3)
                return default;

            // Budget for the larger layout while the prefix is still charged
            // and allow a full 1 MiB page per side.
            long available = memory.AvailableBytes - ExtraDescriptors - (2L << 20);
            if (perPartition * rowBytes > available / 3) return default;

            // A concentrated prefix is a reason to avoid extra writers.
            // Later skew is still handled by bounded block replay.
            ct.ThrowIfCancellationRequested();
            var layout = new JoinPartitionLayout(true);
            Span<int> buckets = stackalloc int[Expanded];
            buckets.Clear();
            for (int i = 0; i < SampleRows; i++)
            {
                int hash = reader.Read(i).Hash;
                if (++buckets[layout.Partition(hash)] > 2 * SampleRows / Expanded) return default;
            }

            // The caller's prefix account outlives both sets of partitions.
            return memory.TryReserve(ExtraDescriptors) ? layout : default;
        }
    }
}
