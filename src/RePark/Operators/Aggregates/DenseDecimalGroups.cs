using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // A dense range can justify direct addressing even when a dictionary for
    // all groups would exceed the adaptive budget. Both metrics have the same
    // validity and use one exact total and one count per key.
    private readonly record struct DecimalGroupRange(long Start, int Width, int Sum)
    {
        internal int Slots => Width + 1; // null is independent of every signed key

        internal static DecimalGroupRange? TryReserve(IArrowArray sample, Metric[] metrics,
            EngineOptions options, ResourceAccount memory, long budget, CancellationToken token)
        {
            const int rows = 4096;
            if (!options.FuseMultiAggregate || !options.BatchDecimalExpressions ||
                metrics.Length != 2 || metrics[0].Input != metrics[1].Input || sample.Length < rows)
                return null;
            int sum = metrics[0].Kind == AggregateKind.Sum ? 0 : 1;
            if (metrics[sum] is not { Kind: AggregateKind.Sum, DecimalInput: not null } ||
                metrics[1 - sum].Kind != AggregateKind.Count) return null;

            long min = long.MaxValue, max = long.MinValue;
            for (int i = 0; i < rows; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (IntegerGroup.Read(sample, i).Value is not long key) continue;
                min = Math.Min(min, key);
                max = Math.Max(max, key);
            }
            int limit = Math.Min(262144, options.MaxStateRows / 2);
            Int128 span = (Int128)max - min + 1;
            // A range beyond the usual half-budget requires the same evidence
            // of reuse and coverage as an expanded resident hash table.
            bool expanded = span >= limit;
            if (expanded) limit = RepeatedGroupLimit(options.MaxStateRows);
            if (span <= rows || span >= limit) return null;

            // Require nonadjacent hits and enough distinct sample keys to
            // rule out a few hot keys with an isolated outlier. At most 32 KiB.
            Span<ulong> seen = stackalloc ulong[((int)span + 63) / 64];
            seen.Clear();
            int hits = 0, distinct = 0, previous = -1;
            for (int i = 0; i < rows; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (IntegerGroup.Read(sample, i).Value is not long key) continue;
                int slot = (int)(key - min);
                if (previous == slot) continue;
                previous = slot;
                ref ulong word = ref seen[slot >> 6];
                ulong bit = 1UL << (slot & 63);
                if ((word & bit) == 0) { word |= bit; distinct++; }
                else hits++;
            }
            if (expanded && !HasRepeatedGroups(rows, (int)span, hits, distinct)) return null;
            if (hits < rows / 256 || distinct * 64 < span) return null;

            // Cover unsampled edges when possible. An unseen key outside the
            // interval always goes to ordered reduction, even on its first row.
            int pad = Math.Min((int)span / 128, (limit - 1 - (int)span) / 2);
            long first = (long)Int128.Max(long.MinValue, (Int128)min - pad);
            long last = (long)Int128.Min(long.MaxValue, (Int128)max + pad);
            var range = new DecimalGroupRange(first, checked((int)(last - first + 1)), sum);
            long bytes = 1024L + (long)range.Slots * (Unsafe.SizeOf<DecimalReduction.Total>() + sizeof(long) + sizeof(int))
                + sizeof(int) * Math.Min(options.BatchSize, rows);
            return bytes <= budget && memory.TryReserve(bytes) ? range : null;
        }
    }

    private static IEnumerable<RecordBatch> DenseDecimalGroups(Relation input, int key, DecimalGroupRange range,
        Metric[] metrics, Schema output, EngineOptions options,
        Func<Relation, EngineOptions, CancellationToken, IEnumerable<RecordBatch>> ordered, CancellationToken ct)
    {
        var totals = new DecimalReduction.Total[range.Slots];
        var counts = new long[range.Slots];
        System.Array.Fill(counts, -1L); // zero means present with only null values
        var order = new int[range.Slots];
        var misses = new int[Math.Min(options.BatchSize, 4096)];
        int groups = 0;
        var metric = metrics[range.Sum];
        var limits = options with { MaxStateRows = options.MaxStateRows - range.Slots };
        foreach (var batch in ordered(new Relation(input.Schema, SelectOverflow), limits, ct))
            yield return batch;

        for (int start = 0; start < groups;)
        {
            ct.ThrowIfCancellationRequested();
            int length = Math.Min(options.BatchSize, groups - start);
            yield return BuildDenseDecimalBatch(output, metric, range, order.AsSpan(start, length), totals, counts, ct);
            start += length;
        }

        IEnumerable<RecordBatch> SelectOverflow(CancellationToken token)
        {
            long resident = 0, overflow = 0;
            foreach (var batch in input.Read(token))
            {
                using var owner = new BatchOwner(batch);
                var keys = batch.Column(key);
                var amounts = (Decimal128Array)batch.Column(metric.Input);
                for (int start = 0; start < batch.Length;)
                {
                    int length = Math.Min(misses.Length, batch.Length - start);
                    int count = keys is Int32Array ints ? Reduce(ints, amounts, start, length, token)
                        : Reduce((Int64Array)keys, amounts, start, length, token);
                    resident += length - count;
                    overflow += count;
                    if (count > 0)
                        yield return misses[count - 1] - misses[0] == count - 1
                            ? owner.Slice(misses[0], count)
                            : BatchViews.Build(input.Schema, count,
                                c => ArrowValues.Gather(batch.Column(c), misses.AsSpan(0, count), token));
                    start += length;
                }
            }
            QueryResources.Current.RecordAggregation(groups, resident, overflow);
        }

        // A single resident reduction can revisit this loop hundreds of
        // thousands of times before the first output batch.
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        int Reduce<T>(PrimitiveArray<T> column, Decimal128Array amounts, int start, int length,
            CancellationToken token) where T : unmanaged, IBinaryInteger<T>
        {
            var keys = column.Values;
            var values = amounts.Data.Buffers[1].Span.Slice(amounts.Offset * 16, amounts.Length * 16);
            bool nullableKeys = column.NullCount != 0, nullableValues = amounts.NullCount != 0;
            int count = 0;
            for (int row = start; row < start + length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                int slot = range.Width;
                if (!nullableKeys || !column.IsNull(row))
                {
                    ulong offset = unchecked((ulong)(long.CreateChecked(keys[row]) - range.Start));
                    if (offset >= (ulong)range.Width) { misses[count++] = row; continue; }
                    slot = (int)offset;
                }
                ref long present = ref counts[slot];
                if (present < 0) { order[groups++] = slot; present = 0; }
                if (nullableValues && amounts.IsNull(row)) continue;
                present = checked(present + 1);
                totals[slot].Add(BinaryPrimitives.ReadInt128LittleEndian(values.Slice(row * 16, 16)));
            }
            return count;
        }
    }

    // The null key can have a sum. A non-null key with only null amounts
    // has a null sum and a valid count of zero. Keep the two masks independent.
    private static RecordBatch BuildDenseDecimalBatch(Schema schema, Metric metric, DecimalGroupRange range,
        ReadOnlySpan<int> order, DecimalReduction.Total[] totals, long[] counts, CancellationToken ct)
    {
        int length = order.Length;
        bool narrow = schema[0].DataType is Int32Type;
        var type = (Decimal128Type)metric.Output.DataType;
        var keys = new byte[length * (narrow ? sizeof(int) : sizeof(long))];
        var sums = new byte[length * 16];
        var present = new byte[length * sizeof(long)];
        var keyBits = new byte[(length + 7) / 8];
        var sumBits = new byte[keyBits.Length];
        int keyNulls = 0, sumNulls = 0;
        var sizes = MemoryMarshal.Cast<byte, long>(present.AsSpan());
        for (int i = 0; i < length; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            int slot = order[i];
            byte bit = (byte)(1 << (i & 7));
            if (slot == range.Width) keyNulls++;
            else
            {
                keyBits[i >> 3] |= bit;
                long value = range.Start + slot;
                if (narrow) MemoryMarshal.Cast<byte, int>(keys.AsSpan())[i] = checked((int)value);
                else MemoryMarshal.Cast<byte, long>(keys.AsSpan())[i] = value;
            }
            sizes[i] = counts[slot];
            if (sizes[i] == 0) { sumNulls++; continue; }
            sumBits[i >> 3] |= bit;
            Int128 total = totals[slot].FinishSum(metric.DecimalInput!, type);
            BinaryPrimitives.WriteInt128LittleEndian(sums.AsSpan(i * 16), total);
        }

        var columns = new IArrowArray[3];
        var keyMask = keyNulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(keyBits);
        var sumMask = sumNulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(sumBits);
        columns[0] = narrow
            ? new Int32Array(new ArrowBuffer(keys), keyMask, length, keyNulls, 0)
            : new Int64Array(new ArrowBuffer(keys), keyMask, length, keyNulls, 0);
        columns[1 + range.Sum] = new Decimal128Array(
            new ArrayData(type, length, sumNulls, 0, [sumMask, new ArrowBuffer(sums)]));
        columns[2 - range.Sum] = new Int64Array(new ArrowBuffer(present), ArrowBuffer.Empty, length, 0, 0);
        return new RecordBatch(schema, columns, length);
    }
}
