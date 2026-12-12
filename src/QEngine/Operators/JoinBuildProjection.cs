using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;

namespace QEngine;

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
}
