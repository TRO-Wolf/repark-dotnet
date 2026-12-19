using System.Numerics;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Arrays;

namespace QEngine;

// The local operator budget uses deterministic 64-bit CLR size estimates.
// It accounts owned state independently of the runtime's GC and allocator timings.
internal static class RetainedSize
{
    internal const int BoxedPrimitiveBytes = 24;
    internal static long ReferenceArray(int length) => 24L + 8L * length;
    private static long StringSize(int chars) => (24L + 2L * chars + 7) & ~7L;

    internal static long Scalar(object? value) => value switch
    {
        null => 0,
        Int128 => 32,
        System.Numerics.BigInteger n => 56L + ((n.GetByteCount() + 7L) & ~7L),
        string s => StringSize(s.Length),
        object?[] fields => Row(fields),
        byte[] b => 24L + ((b.Length + 7L) & ~7L),
        _ => BoxedPrimitiveBytes
    };

    // Only reuse a row charge when every column contributes the same size.
    internal static long? FixedRowBytes(RecordBatch batch)
    {
        if (batch.Length == 0) return null;
        for (int c = 0; c < batch.ColumnCount; c++)
        {
            var column = batch.Column(c);
            if (column is not (Int32Array or Int64Array or FloatArray or DoubleArray or BooleanArray
                or Date32Array or Time64Array or TimestampArray or Decimal128Array) || column.NullCount != 0)
                return null;
        }
        return Row(batch, 0);
    }

    internal static long Row(RecordBatch batch, int row)
    {
        long size = ReferenceArray(batch.ColumnCount);
        for (int c = 0; c < batch.ColumnCount; c++)
            size = checked(size + Value(batch.Column(c), row));
        return size;
    }

    // Precomputes non-null fixed column charges once per batch without retaining array references.
    internal readonly struct RowSizer
    {
        private readonly long fixedBytes;
        private readonly ulong variableMask;
        private readonly bool fallback;

        private RowSizer(long fixedBytes, ulong variableMask, bool fallback)
        {
            this.fixedBytes = fixedBytes;
            this.variableMask = variableMask;
            this.fallback = fallback;
        }

        internal static RowSizer Create(RecordBatch batch)
        {
            int count = batch.ColumnCount;
            if (count > 64) return new(0, 0, true);
            long fixedBytes = ReferenceArray(count);
            ulong variableMask = 0;
            for (int c = 0; c < count; c++)
            {
                var column = batch.Column(c);
                if (column.NullCount == 0)
                {
                    if (column is Int32Array or Int64Array or FloatArray or DoubleArray or BooleanArray
                        or Date32Array or Time64Array or TimestampArray)
                    {
                        fixedBytes = checked(fixedBytes + BoxedPrimitiveBytes);
                        continue;
                    }
                    if (column is Decimal128Array)
                    {
                        fixedBytes = checked(fixedBytes + 32);
                        continue;
                    }
                }
                variableMask |= 1UL << c;
            }
            return new(fixedBytes, variableMask, false);
        }

        internal long Row(RecordBatch batch, int row)
        {
            if (fallback) return RetainedSize.Row(batch, row);
            long size = fixedBytes;
            ulong mask = variableMask;
            while (mask != 0)
            {
                int c = BitOperations.TrailingZeroCount(mask);
                size = checked(size + Value(batch.Column(c), row));
                mask &= mask - 1;
            }
            return size;
        }
    }

    internal static long Value(IArrowArray column, int row, CancellationToken token = default)
    {
        if (column.IsNull(row)) return 0;
        if (column is StructArray structure)
        {
            long size = ReferenceArray(structure.Fields.Count);
            foreach (var child in structure.Fields)
                size = checked(size + Value(child, row, token));
            return size;
        }
        if (column is ListArray list)
        {
            var offsets = list.ValueOffsets;
            long size = ReferenceArray(offsets[row + 1] - offsets[row]);
            for (int i = offsets[row]; i < offsets[row + 1]; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                size = checked(size + Value(list.Values, i, token));
            }
            return size;
        }
        return column switch
        {
            StringArray text => StringSize(Encoding.UTF8.GetCharCount(text.GetBytes(row))),
            BinaryArray bytes => 24L + ((bytes.GetBytes(row).Length + 7L) & ~7L),
            Decimal128Array => 32,
            FixedSizeBinaryArray fb => 24L + ((fb.GetBytes(row).Length + 7L) & ~7L),
            _ => BoxedPrimitiveBytes
        };
    }

    internal static long Row(object?[] row)
    {
        long bytes = ReferenceArray(row.Length);
        foreach (var value in row) bytes += Scalar(value);
        return bytes;
    }

    // The join retains many projected/sliced views. Walk their parents so even
    // projected-away columns pinned by IPC backing memory are accounted. Equal
    // memory regions and repeated parent batches are charged once per tracker.
    internal sealed class BatchTracker
    {
        private readonly HashSet<RecordBatch> batches = new(ReferenceEqualityComparer.Instance);
        private readonly HashSet<ReadOnlyMemory<byte>> buffers = [];

        internal long Add(RecordBatch batch)
        {
            long added = 0;
            for (RecordBatch? current = batch; current is not null && batches.Add(current);
                 current = (current as ISourceView)?.Source)
            {
                added += 192L + 160L * current.ColumnCount; // batch, arrays, reference list, tracking entries
                foreach (var array in current.Arrays)
                    added = checked(added + AddBuffers(array.Data));
            }
            return added;
        }

        private long AddBuffers(ArrayData data)
        {
            long added = 0;
            foreach (var buffer in data.Buffers)
                if (buffer.Length > 0 && buffers.Add(buffer.Memory))
                    added += 64L + ((buffer.Length + 7L) & ~7L);
            if (data.Children is not null)
                foreach (var child in data.Children)
                    added = checked(added + 160L + AddBuffers(child));
            return added;
        }
    }
}

internal interface ISourceView
{
    RecordBatch? Source { get; }
}
