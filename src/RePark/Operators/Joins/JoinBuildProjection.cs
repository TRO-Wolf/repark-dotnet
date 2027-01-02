using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    // A small build batch is commonly revisited for every probe row. Cache its
    // column and copy into exactly sized output buffers, with no scalar boxing
    // or per-value Arrow builder calls. The output owns every copied byte.
    private static IArrowArray GatherJoinFixed<T>(List<RowRef?> rows, int column, CancellationToken ct,
        Func<ArrowBuffer, ArrowBuffer, int, int, IArrowArray> build) where T : unmanaged
    {
        ct.ThrowIfCancellationRequested();
        var data = new byte[checked(rows.Count * Unsafe.SizeOf<T>())];
        var selected = MemoryMarshal.Cast<byte, T>(data.AsSpan());
        byte[]? validity = null;
        int nulls = 0, offset = 0;
        bool nullable = false, allNull = false;
        RecordBatch? source = null;
        ReadOnlySpan<T> values = default;
        ReadOnlySpan<byte> bitmap = default;
        for (int i = 0; i < rows.Count; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            if (rows[i] is { } row)
            {
                if (!ReferenceEquals(source, row.Batch))
                {
                    source = row.Batch;
                    var array = source.Column(column);
                    offset = array.Offset;
                    nullable = array.NullCount != 0;
                    allNull = array.NullCount == array.Length;
                    bitmap = array.Data.Buffers[0].Span;
                    values = allNull ? default
                        : MemoryMarshal.Cast<byte, T>(array.Data.Buffers[1].Span).Slice(offset, array.Length);
                }
                if (!allNull && (!nullable || BitUtility.GetBit(bitmap, offset + row.Index)))
                {
                    selected[i] = values[row.Index];
                    if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
                    continue;
                }
            }
            // Allocate a bitmap only after encountering an actual output null.
            // Every preceding output was valid, including across source batches.
            if (validity is null)
            {
                validity = new byte[(int)(((long)rows.Count + 7) / 8)];
                validity.AsSpan(0, i >> 3).Fill(byte.MaxValue);
                validity[i >> 3] = (byte)((1 << (i & 7)) - 1);
            }
            nulls++;
        }
        return build(new ArrowBuffer(data), validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity),
            rows.Count, nulls);
    }

    // Let the published ReadyToRun worker use its compiled int and long
    // gathers. Forcing optimized JIT here compiles both on the first join.
    private static IArrowArray GatherJoinFixedIds<T>(List<RecordBatch> batches, PooledPages<BuildRowEntry> entries,
        ReadOnlySpan<int> matchIds, int column, CancellationToken ct,
        Func<ArrowBuffer, ArrowBuffer, int, int, IArrowArray> build) where T : unmanaged
    {
        ct.ThrowIfCancellationRequested();
        int count = matchIds.Length;
        var data = new byte[checked(count * Unsafe.SizeOf<T>())];
        var selected = MemoryMarshal.Cast<byte, T>(data.AsSpan());
        byte[]? validity = null;
        int nulls = 0;

        if (batches.Count == 1)
        {
            var array = batches[0].Column(column);
            int offset = array.Offset;
            bool nullable = array.NullCount != 0;
            bool allNull = array.NullCount == array.Length;
            ReadOnlySpan<byte> bitmap = array.Data.Buffers[0].Span;
            ReadOnlySpan<T> values = allNull ? default
                : MemoryMarshal.Cast<byte, T>(array.Data.Buffers[1].Span).Slice(offset, array.Length);

            if (!nullable && !allNull)
            {
                for (int i = 0; i < count; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    int id = matchIds[i];
                    if (id >= 0)
                    {
                        selected[i] = values[entries[id].Row];
                        if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
                        continue;
                    }
                    if (validity is null)
                    {
                        validity = new byte[(int)(((long)count + 7) / 8)];
                        validity.AsSpan(0, i >> 3).Fill(byte.MaxValue);
                        validity[i >> 3] = (byte)((1 << (i & 7)) - 1);
                    }
                    nulls++;
                }
            }
            else
            {
                for (int i = 0; i < count; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    int id = matchIds[i];
                    if (id >= 0)
                    {
                        int row = entries[id].Row;
                        if (!allNull && (!nullable || BitUtility.GetBit(bitmap, offset + row)))
                        {
                            selected[i] = values[row];
                            if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
                            continue;
                        }
                    }
                    if (validity is null)
                    {
                        validity = new byte[(int)(((long)count + 7) / 8)];
                        validity.AsSpan(0, i >> 3).Fill(byte.MaxValue);
                        validity[i >> 3] = (byte)((1 << (i & 7)) - 1);
                    }
                    nulls++;
                }
            }
            return build(new ArrowBuffer(data), validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity),
                count, nulls);
        }

        int sourceIdx = -1, srcOffset = 0;
        bool srcNullable = false, srcAllNull = false;
        ReadOnlySpan<T> srcValues = default;
        ReadOnlySpan<byte> srcBitmap = default;
        for (int i = 0; i < count; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            int id = matchIds[i];
            if (id >= 0)
            {
                ref readonly var entry = ref entries[id];
                if (entry.Batch != sourceIdx)
                {
                    sourceIdx = entry.Batch;
                    var array = batches[sourceIdx].Column(column);
                    srcOffset = array.Offset;
                    srcNullable = array.NullCount != 0;
                    srcAllNull = array.NullCount == array.Length;
                    srcBitmap = array.Data.Buffers[0].Span;
                    srcValues = srcAllNull ? default
                        : MemoryMarshal.Cast<byte, T>(array.Data.Buffers[1].Span).Slice(srcOffset, array.Length);
                }
                if (!srcAllNull && (!srcNullable || BitUtility.GetBit(srcBitmap, srcOffset + entry.Row)))
                {
                    selected[i] = srcValues[entry.Row];
                    if (validity is not null) validity[i >> 3] |= (byte)(1 << (i & 7));
                    continue;
                }
            }
            if (validity is null)
            {
                validity = new byte[(int)(((long)count + 7) / 8)];
                validity.AsSpan(0, i >> 3).Fill(byte.MaxValue);
                validity[i >> 3] = (byte)((1 << (i & 7)) - 1);
            }
            nulls++;
        }
        return build(new ArrowBuffer(data), validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity),
            count, nulls);
    }
}
