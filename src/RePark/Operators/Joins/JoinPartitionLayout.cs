using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // The build and probe share this decision for the entire join. A cost
    // estimate can change routing, never replay admission or the row limit.
    private readonly struct JoinPartitionLayout(int count)
    {
        private const int Standard = 8;
        private const int Expanded = 16;
        private const int Large = 32;
        private const int MinLargePartitionRows = 16_384;
        private const int SampleRows = 512;

        internal int Count => count == 0 ? Standard : count;

        // Consecutive groups of integers can have identical low bits. Use
        // the high bits of a multiplicative hash for larger layouts.
        internal int Partition(int hash) => count != 0
            ? (int)(unchecked((uint)hash * 0x9E3779B9u) >> (count == Large ? 27 : 28))
            : hash & (Standard - 1);

        internal static JoinPartitionLayout Choose(RecordBatch batch, int[] keys, int payload,
            long rows, EngineOptions options, ResourceAccount memory, CancellationToken ct)
        {
            if (!options.BatchJoinProbe || batch.Length < SampleRows) return default;
            int partitions = Expanded;
            if (rows > Expanded * (long)options.MaxStateRows)
            {
                // A large integer-to-date lookup would otherwise reread
                // the probe in blocks. Only pay for another 32 writers
                // across both sides when there is enough work per partition.
                if (keys.Length != 1 || batch.Schema[payload].DataType is not Date32Type ||
                    rows <= Large * MinLargePartitionRows || rows > Large * (long)options.MaxStateRows) return default;
                partitions = Large;
            }
            long perPartition = (rows + partitions - 1) / partitions;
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
            long extraDescriptors = 2L * (partitions - Standard) * 1024;
            long available = memory.AvailableBytes - extraDescriptors - (2L << 20);
            if (perPartition * rowBytes > available / 3) return default;

            // A concentrated prefix is a reason to avoid extra writers.
            // Later skew is still handled by bounded block replay.
            ct.ThrowIfCancellationRequested();
            var layout = new JoinPartitionLayout(partitions);
            Span<int> buckets = stackalloc int[partitions];
            buckets.Clear();
            for (int i = 0; i < SampleRows; i++)
            {
                int hash = reader.Read(i).Hash;
                if (++buckets[layout.Partition(hash)] > 2 * SampleRows / partitions) return default;
            }

            // The caller's prefix account outlives both sets of partitions.
            return memory.TryReserve(extraDescriptors) ? layout : default;
        }
    }
}
