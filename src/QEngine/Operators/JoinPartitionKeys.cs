using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    private sealed partial class JoinPartitions
    {
        private readonly record struct PartitionKey(int Hash, bool HasNull, long PayloadBytes);

        // Spilled rows only need a partition, a filter hash and a replay charge.
        // Equality still uses the complete key during replay. The hash and charge
        // must match the GroupKey retained before the first spill in this batch.
        private readonly struct PartitionKeyReader
        {
            private readonly RecordBatch batch;
            private readonly int[] keys;
            private readonly IArrowArray first;
            private readonly IArrowArray? second;
            internal bool IsInteger { get; }

            internal PartitionKeyReader(RecordBatch batch, int[] keys)
            {
                this.batch = batch;
                this.keys = keys;
                first = batch.Column(keys[0]);
                second = keys.Length == 2 ? batch.Column(keys[1]) : null;
                IsInteger = keys.Length <= 2 && first is Int32Array or Int64Array
                    && second is null or Int32Array or Int64Array;
            }

            internal PartitionKey Read(int row)
            {
                if (!IsInteger)
                {
                    var key = GroupKey.Read(batch, row, keys);
                    return new(key.GetHashCode(), key.HasNull, key.PayloadBytes);
                }

                int? a = IntegerHash(first, row);
                int bytes = a.HasValue ? RetainedSize.BoxedPrimitiveBytes : 0;
                if (second is null) return new(a.GetValueOrDefault(), !a.HasValue, bytes);

                int? b = IntegerHash(second, row);
                if (b.HasValue) bytes += RetainedSize.BoxedPrimitiveBytes;
                var hash = new HashCode();
                hash.Add(a.GetValueOrDefault());
                hash.Add(b.GetValueOrDefault());
                return new(hash.ToHashCode(), !a.HasValue || !b.HasValue, bytes + RetainedSize.ReferenceArray(1));
            }

            // Keep signed Int32 in its original width. Widening a negative value
            // changes its hash. Null contributes zero but still affects the charge.
            private static int? IntegerHash(IArrowArray array, int row) => array is Int32Array ints
                ? ints.GetValue(row) : ((Int64Array)array).GetValue(row)?.GetHashCode();
        }
    }
}
