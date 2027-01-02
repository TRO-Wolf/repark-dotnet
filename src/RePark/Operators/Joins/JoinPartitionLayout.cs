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
        private const int Intermediate = 24;
        private const int Large = 32;
        private const int MinLargePartitionRows = 16_384;
        private const int SampleRows = 512;

        internal int Count => count == 0 ? Standard : count;

        internal bool IsLargeDateLookup => count is Intermediate or Large;

        // Scale the mixed hash into [0, count). This is the same high-bit
        // routing for 16 and 32, and does not require a power of two.
        internal int Partition(int hash)
        {
            if (count == 0) return hash & (Standard - 1);
            uint mixed = unchecked((uint)hash * 0x9E3779B9u);
            return (int)(((ulong)mixed * (uint)count) >> 32);
        }

        internal static JoinPartitionLayout Choose(RecordBatch batch, int[] keys, int payload,
            long rows, EngineOptions options, ResourceAccount memory, CancellationToken ct)
        {
            if (!options.BatchJoinProbe || batch.Length < SampleRows) return default;
            bool large = rows > Expanded * (long)options.MaxStateRows;
            if (large && (keys.Length != 1 || batch.Schema[payload].DataType is not Date32Type ||
                rows <= Large * MinLargePartitionRows || rows > Large * (long)options.MaxStateRows))
                return default;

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

            int limit = PayloadIndexLimit(batch.Schema[payload].DataType, keys.Length);
            if (!large) return TryLayout(Expanded);

            // Avoid sixteen writers across the build and probe when an
            // average bucket leaves at least 1/32 of the row cap free.
            // Keep the existing 32-way choice if memory or skew rules it out.
            if (rows <= Intermediate * (long)options.MaxStateRows * 31 / 32)
            {
                var layout = TryLayout(Intermediate);
                if (layout.Count == Intermediate) return layout;
            }
            return TryLayout(Large);

            JoinPartitionLayout TryLayout(int partitions)
            {
                long perPartition = (rows + partitions - 1) / partitions;
                if (perPartition < MinPayloadIndexRows || perPartition > limit) return default;

                // Leave a 1 MiB page per side while the prefix is charged.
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
}
