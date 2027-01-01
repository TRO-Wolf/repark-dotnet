using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class DecimalGroupRuns
    {
        // Private IPC stores exact unscaled coefficients. A null low limb
        // denotes an all-null group. Avoid declaring an intermediate as a
        // Decimal128: even valid sums can exceed 38 digits before cancellation.
        private readonly Schema compact = PhysicalSchema(input.Schema, countColumn != 0, wide: false, compact: true);
        private readonly Schema compactKeys = PhysicalSchema(input.Schema, countColumn != 0,
            wide: false, compact: true, smallKeys: true);
        private readonly Schema? byteCounts = countColumn == 0 ? null : PhysicalSchema(input.Schema,
            withCount: true, wide: false, compact: true, smallKeys: true, byteCounts: true);
        private readonly Schema narrow = PhysicalSchema(input.Schema, countColumn != 0, wide: false);
        private readonly Schema wide = PhysicalSchema(input.Schema, countColumn != 0, wide: true);

        private static Schema PhysicalSchema(Schema input, bool withCount, bool wide,
            bool compact = false, bool smallKeys = false, bool byteCounts = false)
        {
            IArrowType limb = compact ? Int32Type.Default : Int64Type.Default;
            var fields = new List<Field>
            {
                new("left", smallKeys ? Int32Type.Default : input[0].DataType, true),
                // Single-key runs use the second IPC column for the number of
                // non-null amounts, leaving the coefficient layout unchanged.
                withCount ? new("count", byteCounts ? UInt8Type.Default : limb, false)
                    : new("right", smallKeys ? Int32Type.Default : input[1].DataType, true),
                new("low", limb, true)
            };
            if (wide)
            {
                fields.Add(new Field("middle", Int64Type.Default, false));
                fields.Add(new Field("high", Int64Type.Default, false));
            }
            return new Schema(fields, null);
        }

        private readonly record struct DecimalRun(SortRun File, Bounds? Range);
        private readonly record struct Bounds(long Minimum, long Maximum, long MaximumCount, bool KeysFitInt32);

        // Include zero for keys absent from a run. Keep the count bound
        // separately too, since large sums can come from few non-null values.
        // No bound means a wide run.
        private Bounds? MeasureBounds(GroupSum[] rows, int count)
        {
            long min = 0, max = 0, maxCount = 0;
            bool smallKeys = true;
            for (int i = 0; i < count; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                // Nulls have their own validity bits and a zero payload.
                ref readonly var key = ref rows[i].Key;
                smallKeys &= key.Left is >= int.MinValue and <= int.MaxValue &&
                    key.Right is >= int.MinValue and <= int.MaxValue;
                ref var total = ref rows[i].Total;
                if (!total.IsInt128 || total.Low < long.MinValue || total.Low > long.MaxValue) return null;
                min = Math.Min(min, (long)total.Low);
                max = Math.Max(max, (long)total.Low);
                maxCount = Math.Max(maxCount, rows[i].Present);
            }
            return new(min, Math.Max(max, maxCount), maxCount, smallKeys);
        }

        // A sorted run contributes at most one partial for any given key.
        // Sum its extrema before opening the writer, without rereading any page.
        private static Bounds? MergeBounds(List<DecimalRun> runs)
        {
            Int128 min = 0, max = 0, maxCount = 0;
            bool smallKeys = true;
            foreach (var run in runs)
            {
                if (run.Range is not { } bounds) return null;
                smallKeys &= bounds.KeysFitInt32;
                min += bounds.Minimum;
                max += bounds.Maximum;
                maxCount += bounds.MaximumCount;
            }
            if (min < long.MinValue || max > long.MaxValue) return null;
            return new((long)min, (long)max, (long)maxCount, smallKeys);
        }

        private Schema SpillSchema(Bounds? bounds) => bounds switch
        {
            null => wide,
            { Minimum: >= int.MinValue, Maximum: <= int.MaxValue, KeysFitInt32: true,
                MaximumCount: <= byte.MaxValue } when byteCounts is not null => byteCounts,
            { Minimum: >= int.MinValue, Maximum: <= int.MaxValue } range =>
                range.KeysFitInt32 ? compactKeys : compact,
            _ => narrow
        };

        // Select typed column readers once per spill page instead of
        // repeating interface lookups and type checks on every merged row.
        private sealed class RunCursor : IDisposable
        {
            private readonly SortCursor cursor;
            private readonly bool withCount;
            internal int Index;
            internal int Length;
            internal bool HasBatch => Length > 0;

            private Int32Array? left32;
            private Int64Array? left64;
            private bool leftNoNulls;

            private Int32Array? right32;
            private Int64Array? right64;
            private bool rightNoNulls;

            private UInt8Array? count8;
            private Int32Array? count32;
            private Int64Array? count64;

            private Int32Array? low32;
            private Int64Array? low64;
            private bool lowNoNulls;

            private Int64Array? mid64;
            private Int64Array? high64;

            internal RunCursor(SortRun run, ResourceAccount memory, bool withCount)
            {
                // Even the widest IPC page has at most five 8-byte values
                // per row plus validity. Rounded bodies fit the 96-byte
                // charge, including the double-length 9-byte count pages.
                cursor = new SortCursor(run, memory, poolFrames: true);
                this.withCount = withCount;
            }

            internal void Load(CancellationToken ct)
            {
                ClearColumns();
                do
                {
                    cursor.Load(ct);
                } while (cursor.Batch is { Length: 0 });
                if (cursor.Batch is not { } batch) return;

                Index = 0;
                Length = batch.Length;
                var col0 = batch.Column(0);
                left32 = col0 as Int32Array;
                left64 = left32 is null ? (Int64Array)col0 : null;
                leftNoNulls = col0.NullCount == 0;

                var col1 = batch.Column(1);
                if (withCount)
                {
                    count8 = col1 as UInt8Array;
                    count32 = col1 as Int32Array;
                    count64 = count8 is null && count32 is null ? (Int64Array)col1 : null;
                }
                else
                {
                    right32 = col1 as Int32Array;
                    right64 = right32 is null ? (Int64Array)col1 : null;
                    rightNoNulls = col1.NullCount == 0;
                }

                var col2 = batch.Column(2);
                low32 = col2 as Int32Array;
                low64 = low32 is null ? (Int64Array)col2 : null;
                lowNoNulls = col2.NullCount == 0;

                if (batch.ColumnCount > 3)
                {
                    mid64 = (Int64Array)batch.Column(3);
                    high64 = (Int64Array)batch.Column(4);
                }
            }

            // Each run has one immutable physical schema and sorts null keys
            // first. A non-null first page therefore excludes null keys later.
            internal bool CanMergeRange => left32 is not null && leftNoNulls && low32 is not null &&
                (count8 is not null || count32 is not null);

            [MethodImpl(MethodImplOptions.AggressiveOptimization)]
            internal long AddRange(long first, Span<RangeTotal> slots, CancellationToken token)
            {
                while (HasBatch)
                {
                    var keys = left32!.Values;
                    var amounts = low32!.Values;
                    var small = count8 is null ? default : count8.Values;
                    var counts = count32 is null ? default : count32.Values;
                    for (; Index < Length; Index++)
                    {
                        long key = keys[Index];
                        long offset = key - first;
                        if (offset >= slots.Length) return key;
                        ref var total = ref slots[(int)offset];
                        int count = small.IsEmpty ? counts[Index] : small[Index];
                        total.CountPlusOne = Math.Max(total.CountPlusOne, 1L) + count;
                        // A zero count represents a null subtotal. Ignore its
                        // physical payload, just as the general merge does.
                        if (count != 0) total.Sum += amounts[Index];
                    }
                    Load(token);
                }
                return long.MaxValue;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal byte ReadSingleKey(out long key)
            {
                int idx = Index;
                if (leftNoNulls)
                {
                    key = left32 is not null ? left32.Values[idx] : left64!.Values[idx];
                    return 2;
                }
                long? value = left32 is not null ? left32.GetValue(idx) : left64!.GetValue(idx);
                if (value is long present)
                {
                    key = present;
                    return 2;
                }
                key = 0;
                return 1;
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal DecimalPairKey ReadPairKey()
            {
                int idx = Index;
                if (leftNoNulls && rightNoNulls)
                {
                    long l = left32 is not null ? left32.Values[idx] : left64!.Values[idx];
                    long r = right32 is not null ? right32.Values[idx] : right64!.Values[idx];
                    return new DecimalPairKey(l, r, 3);
                }
                long? left = leftNoNulls
                    ? (left32 is not null ? left32.Values[idx] : left64!.Values[idx])
                    : (left32 is not null ? left32.GetValue(idx) : left64!.GetValue(idx));
                long? right = rightNoNulls
                    ? (right32 is not null ? right32.Values[idx] : right64!.Values[idx])
                    : (right32 is not null ? right32.GetValue(idx) : right64!.GetValue(idx));
                return new DecimalPairKey(left, right);
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            internal void AddPartial(ref GroupSum group, ref long fastSum, ref bool usedTotal)
            {
                int idx = Index;
                if (low32 is not null)
                {
                    int amount;
                    if (lowNoNulls) amount = low32.Values[idx];
                    else if (low32.GetValue(idx) is int present) amount = present;
                    else return;
                    if (withCount)
                    {
                        int count = count8 is null ? count32!.Values[idx] : count8.Values[idx];
                        group.Present = checked(group.Present + count);
                    }
                    else group.Present = 1;
                    fastSum += amount;
                    return;
                }
                long low;
                if (lowNoNulls) low = low64!.Values[idx];
                else if (low64!.GetValue(idx) is long present) low = present;
                else return;
                if (withCount) group.Present = checked(group.Present + count64!.Values[idx]);
                else group.Present = 1;
                usedTotal = true;
                if (mid64 is null) group.Total.Add(low);
                else group.Total.Add(new DecimalReduction.Total(
                    ((Int128)mid64.Values[idx] << 64) | unchecked((ulong)low), high64!.Values[idx]));
            }

            private void ClearColumns()
            {
                Index = 0;
                Length = 0;
                left32 = null;
                left64 = null;
                leftNoNulls = false;
                right32 = null;
                right64 = null;
                rightNoNulls = false;
                count8 = null;
                count32 = null;
                count64 = null;
                low32 = null;
                low64 = null;
                lowNoNulls = false;
                mid64 = null;
                high64 = null;
            }

            public void Dispose()
            {
                ClearColumns();
                cursor.Dispose();
            }
        }

        private IEnumerable<SortPage> Pages(GroupSum[] rows, int count, int pageRows,
            Schema schema, ResourceAccount memory)
        {
            for (int start = 0; start < count; start += pageRows)
            {
                token.ThrowIfCancellationRequested();
                int length = Math.Min(pageRows, count - start);
                // Charge both the builders and the owned Arrow output frame.
                // A 4,096-row byte-count page uses at most a 64 KiB rental
                // plus two validity maps. The 192 KiB payload allowance also
                // covers its Arrow frame. Keep the full charge on short pages.
                long bytes = 2048L + 96L * (ReferenceEquals(schema, byteCounts)
                    ? Math.Min(length, MaxSpillPageRows) : length);
                memory.Reserve(bytes);
                byte[]? payload = null;
                try
                {
                    // Only the synchronous IPC writer can borrow a pooled
                    // payload. Output pages may escape this iterator.
                    RecordBatch batch;
                    if (ReferenceEquals(schema, byteCounts))
                    {
                        payload = ArrayPool<byte>.Shared.Rent(checked((2 * sizeof(int) + 1) * length));
                        batch = BuildByteCountPage(rows.AsSpan(start, length), schema, payload);
                    }
                    else
                    {
                        if (ReferenceEquals(schema, compactKeys))
                        {
                            int size = checked(3 * sizeof(int) * length);
                            payload = ArrayPool<byte>.Shared.Rent(size);
                            payload.AsSpan(0, size).Clear(); // Keep null payloads zero.
                        }
                        batch = BatchViews.Build(schema, length, column =>
                            BuildColumn(rows, start, length, schema, column, payload));
                    }
                    yield return new SortPage(batch, bytes);
                }
                finally
                {
                    if (payload is not null) ArrayPool<byte>.Shared.Return(payload);
                    memory.Release(bytes);
                }
            }
        }

        // Visit the row buffer once. Keep the Int32 columns aligned, and
        // overwrite every byte exposed to the writer, including null slots.
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private RecordBatch BuildByteCountPage(ReadOnlySpan<GroupSum> rows, Schema schema, byte[] payload)
        {
            int length = rows.Length;
            int size = length * sizeof(int);
            var keyData = payload.AsMemory(0, size);
            var sumData = payload.AsMemory(size, size);
            var countData = payload.AsMemory(2 * size, length);
            var keys = MemoryMarshal.Cast<byte, int>(keyData.Span);
            var sums = MemoryMarshal.Cast<byte, int>(sumData.Span);
            var counts = countData.Span;
            byte[]? keyValid = null, sumValid = null;
            int nullKeys = 0, nullSums = 0;
            for (int i = 0; i < length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                ref readonly var group = ref rows[i];
                if ((group.Key.Valid & 1) == 0)
                {
                    keyValid ??= InitValidity(length, i);
                    nullKeys++;
                    keys[i] = 0;
                }
                else
                {
                    if (keyValid is not null) SetBit(keyValid, i);
                    keys[i] = checked((int)group.Key.Left);
                }
                counts[i] = checked((byte)group.Present);
                if (group.Present == 0)
                {
                    sumValid ??= InitValidity(length, i);
                    nullSums++;
                    sums[i] = 0;
                }
                else
                {
                    if (sumValid is not null) SetBit(sumValid, i);
                    sums[i] = checked((int)group.Total.Low);
                }
            }
            return BatchViews.Build(schema, length, column => column switch
            {
                0 => new Int32Array(new ArrowBuffer(keyData),
                    keyValid is null ? ArrowBuffer.Empty : new ArrowBuffer(keyValid), length, nullKeys, 0),
                1 => new UInt8Array(new ArrowBuffer(countData), ArrowBuffer.Empty, length, 0, 0),
                _ => new Int32Array(new ArrowBuffer(sumData),
                    sumValid is null ? ArrowBuffer.Empty : new ArrowBuffer(sumValid), length, nullSums, 0)
            });
        }

        private IArrowArray BuildColumn(GroupSum[] rows, int start, int length, Schema schema, int column,
            byte[]? payload)
        {
            if (schema[column].DataType is Decimal128Type target)
                return BuildDecimalColumn(rows, start, length, target);

            bool count = WithCount && column == (ReferenceEquals(schema, output) ? countColumn : 1);
            int kind = count ? 5 : column;
            return schema[column].DataType is Int32Type
                ? BuildInt32Column(rows, start, length, kind, payload, column)
                : BuildInt64Column(rows, start, length, kind);
        }

        private IArrowArray BuildDecimalColumn(GroupSum[] rows, int start, int length, Decimal128Type target)
        {
            int scale = ((Decimal128Type)input.Schema[AmountColumn].DataType).Scale;
            if (BitConverter.IsLittleEndian)
            {
                byte[] values = new byte[checked(length * 16)];
                var dst = MemoryMarshal.Cast<byte, Int128>(values.AsSpan());
                Int128 limit = scale == target.Scale ? DecimalMath.PowerOfTen(target.Precision) : 0;
                byte[]? validity = null;
                int nullCount = 0;
                for (int i = 0; i < length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    ref readonly var group = ref rows[start + i];
                    if (group.Present == 0)
                    {
                        validity ??= InitValidity(length, i);
                        nullCount++;
                    }
                    else
                    {
                        if (validity is not null) SetBit(validity, i);
                        dst[i] = limit != 0 && group.Total.IsInt128 &&
                            group.Total.Low > -limit && group.Total.Low < limit
                            ? group.Total.Low
                            : group.Total.IsInt128
                                ? DecimalMath.FinishInt128(group.Total.Low, scale, target, 1)
                                : DecimalMath.Finish(group.Total.ToBigInteger(), scale, target, 1);
                    }
                }
                return new Decimal128Array(new ArrayData(target, length, nullCount, 0,
                    [validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity), new ArrowBuffer(values)]));
            }

            var sums = new Decimal128Array.Builder(target);
            sums.Reserve(length);
            for (int i = start; i < start + length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                ref var group = ref rows[i];
                if (group.Present == 0) sums.AppendNull();
                else DecimalMath.Append(sums, group.Total.IsInt128
                    ? DecimalMath.FinishInt128(group.Total.Low, scale, target, 1)
                    : DecimalMath.Finish(group.Total.ToBigInteger(), scale, target, 1));
            }
            return sums.Build();
        }

        private IArrowArray BuildInt32Column(GroupSum[] rows, int start, int length, int kind,
            byte[]? payload, int column)
        {
            int size = checked(length * sizeof(int));
            Memory<byte> data = payload is null ? new byte[size] : payload.AsMemory(column * size, size);
            var dst = MemoryMarshal.Cast<byte, int>(data.Span);
            byte[]? validity = null;
            int nullCount = 0;
            switch (kind)
            {
                case 0:
                    for (int i = 0; i < length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        ref readonly var key = ref rows[start + i].Key;
                        if ((key.Valid & 1) == 0) { validity ??= InitValidity(length, i); nullCount++; }
                        else { if (validity is not null) SetBit(validity, i); dst[i] = checked((int)key.Left); }
                    }
                    break;
                case 1:
                    for (int i = 0; i < length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        ref readonly var key = ref rows[start + i].Key;
                        if ((key.Valid & 2) == 0) { validity ??= InitValidity(length, i); nullCount++; }
                        else { if (validity is not null) SetBit(validity, i); dst[i] = checked((int)key.Right); }
                    }
                    break;
                case 2:
                    for (int i = 0; i < length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        ref readonly var group = ref rows[start + i];
                        if (group.Present == 0) { validity ??= InitValidity(length, i); nullCount++; }
                        else
                        {
                            if (validity is not null) SetBit(validity, i);
                            dst[i] = checked((int)group.Total.Low);
                        }
                    }
                    break;
                case 5:
                    for (int i = 0; i < length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        dst[i] = checked((int)rows[start + i].Present);
                    }
                    break;
                default:
                    throw new InvalidOperationException($"Unexpected Int32 decimal spill column {kind}.");
            }
            return new Int32Array(new ArrowBuffer(data),
                validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity), length, nullCount, 0);
        }

        private IArrowArray BuildInt64Column(GroupSum[] rows, int start, int length, int kind)
        {
            byte[] data = new byte[checked(length * sizeof(long))];
            var dst = MemoryMarshal.Cast<byte, long>(data.AsSpan());
            byte[]? validity = null;
            int nullCount = 0;
            switch (kind)
            {
                case 0:
                    for (int i = 0; i < length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        ref readonly var key = ref rows[start + i].Key;
                        if ((key.Valid & 1) == 0) { validity ??= InitValidity(length, i); nullCount++; }
                        else { if (validity is not null) SetBit(validity, i); dst[i] = key.Left; }
                    }
                    break;
                case 1:
                    for (int i = 0; i < length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        ref readonly var key = ref rows[start + i].Key;
                        if ((key.Valid & 2) == 0) { validity ??= InitValidity(length, i); nullCount++; }
                        else { if (validity is not null) SetBit(validity, i); dst[i] = key.Right; }
                    }
                    break;
                case 2:
                    for (int i = 0; i < length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        ref readonly var group = ref rows[start + i];
                        if (group.Present == 0) { validity ??= InitValidity(length, i); nullCount++; }
                        else
                        {
                            if (validity is not null) SetBit(validity, i);
                            dst[i] = unchecked((long)group.Total.Low);
                        }
                    }
                    break;
                case 3:
                    for (int i = 0; i < length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        dst[i] = unchecked((long)(rows[start + i].Total.Low >> 64));
                    }
                    break;
                case 4:
                    for (int i = 0; i < length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        dst[i] = rows[start + i].Total.High;
                    }
                    break;
                default:
                    for (int i = 0; i < length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        dst[i] = rows[start + i].Present;
                    }
                    break;
            }
            return new Int64Array(new ArrowBuffer(data),
                validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity), length, nullCount, 0);
        }

        private static byte[] InitValidity(int length, int validPrefix)
        {
            var bitmap = new byte[(length + 7) >> 3];
            int fullBytes = validPrefix >> 3;
            if (fullBytes > 0) bitmap.AsSpan(0, fullBytes).Fill(0xFF);
            int remainder = validPrefix & 7;
            if (remainder > 0) bitmap[fullBytes] = (byte)((1 << remainder) - 1);
            return bitmap;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void SetBit(byte[] bitmap, int index) =>
            bitmap[index >> 3] |= (byte)(1 << (index & 7));
    }
}
