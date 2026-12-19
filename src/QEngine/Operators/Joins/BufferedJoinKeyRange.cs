using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    // A left join reserves a row for every input, but only one hash entry
    // per distinct, non-null key. This bound is only used during admission.
    private sealed class BufferedJoinKeyRange(int column, ResourceAccount memory, CancellationToken ct)
    {
        private long lower = long.MaxValue, upper = long.MinValue;
        private long first, last;
        private ulong[]? present;
        private int gaps;
        private long charge;

        internal bool Fits(long rows, long room, LinkedList<(RecordBatch Batch, long Charge)> prefix,
            IArrowArray incoming)
        {
            long rowBytes = checked(rows * JoinPlanner.RowBytes);
            if (rowBytes > room) return false;
            if (upper < lower) IncludePrefix(prefix);
            Include(incoming);

            // After the first scan no future batch can shrink this interval.
            // Widen before subtracting so even the full Int64 domain is safe.
            Int128 width = upper < lower ? 0 : (Int128)upper - lower + 1;
            if (IndexBytes() <= room) return true;
            // Bound scratch to two bits per observed row (rounded up
            // to whole words) and at most 128 KiB of bitmap payload.
            if (present is not null || width > 2 * (Int128)rows || width > (1 << 20)) return false;

            // Count holes in this window once. Later batches can fill them.
            // Any extension outside it is still charged as fully populated.
            int words = ((int)width + 63) / 64;
            long bytes = 24L + words * 8L;
            if (bytes > room - rowBytes || !memory.TryReserve(bytes)) return false;
            charge = bytes;
            first = lower;
            last = upper;
            gaps = (int)width;
            present = new ulong[words];
            IncludePrefix(prefix);
            Include(incoming);
            return IndexBytes() <= room - bytes;

            long IndexBytes()
            {
                long keys = (long)Int128.Min(rows, width - gaps);
                return checked(rowBytes + keys * HashKeyBytes<long>());
            }
        }

        internal void Release()
        {
            present = null;
            memory.Release(charge);
        }

        private void IncludePrefix(LinkedList<(RecordBatch Batch, long Charge)> prefix)
        {
            foreach (var page in prefix) Include(page.Batch.Column(column));
        }

        private void Include(IArrowArray keys)
        {
            if (keys is Int32Array ints) IncludeValues(ints);
            else IncludeValues((Int64Array)keys);
        }

        private void IncludeValues<T>(PrimitiveArray<T> keys) where T : unmanaged, System.Numerics.IBinaryInteger<T>
        {
            var values = keys.Values;
            bool nullable = keys.NullCount != 0;
            for (int i = 0; i < keys.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (nullable && keys.IsNull(i)) continue;
                long value = long.CreateChecked(values[i]);
                lower = Math.Min(lower, value);
                upper = Math.Max(upper, value);
                if (gaps == 0 || value < first || value > last) continue;
                int offset = (int)(value - first);
                ref ulong word = ref present![offset >> 6];
                ulong mask = 1UL << (offset & 63);
                if ((word & mask) == 0)
                {
                    word |= mask;
                    gaps--;
                }
            }
        }
    }
}
