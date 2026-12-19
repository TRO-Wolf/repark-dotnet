using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

public static partial class IcebergDataWriter
{
    // Value equality here matches the canonical Iceberg encoding, including signed zero,
    // one NaN representation and a null marker distinct from every valid numeric value.
    private readonly record struct PrimitivePartitionKey(bool Valid, long Bits)
    {
        internal static PrimitivePartitionKey Read(IArrowArray array, int row)
        {
            if (array.IsNull(row)) return default;
            return new(true, array switch
            {
                Int32Array value => value.GetValue(row)!.Value,
                Int64Array value => value.GetValue(row)!.Value,
                Date32Array value => value.GetValue(row)!.Value,
                Time64Array value => value.GetValue(row)!.Value,
                TimestampArray value => value.GetValue(row)!.Value,
                BooleanArray value => value.GetValue(row)!.Value ? 1 : 0,
                FloatArray value => float.IsNaN(value.GetValue(row)!.Value) ? 0x7fc00000 : BitConverter.SingleToInt32Bits(value.GetValue(row)!.Value),
                DoubleArray value => double.IsNaN(value.GetValue(row)!.Value) ? 0x7ff8000000000000 : BitConverter.DoubleToInt64Bits(value.GetValue(row)!.Value),
                _ => throw new InvalidOperationException("Unexpected primitive partition source.")
            });
        }
    }

    // Supported schemas accumulate directly into owned, geometrically grown buffers.
    // This avoids retaining one RecordBatch and its array/buffer objects per partition
    // per input chunk. UTF-8 offsets and data have independent capacity growth.
    private sealed class CompactPartitionBuffer
    {
        private readonly int[] _widths;
        private readonly byte[][] _values;
        private readonly byte[][] _validity;
        private readonly byte[][] _offsets;
        private readonly int[] _valueBytes;
        private readonly int[] _nulls;
        private int _rows;

        internal CompactPartitionBuffer(int[] widths, int rows, int maxRows, int[] addedBytes, CompactPartitionBuffer? previous)
        {
            _widths = widths;
            Capacity = RowCapacity(rows, maxRows, previous);
            _values = new byte[widths.Length][];
            _validity = new byte[widths.Length][];
            _offsets = new byte[widths.Length][];
            _valueBytes = new int[widths.Length];
            _nulls = new int[widths.Length];
            for (var column = 0; column < widths.Length; column++)
            {
                _values[column] = new byte[widths[column] < 0 ? ValueCapacity(column, addedBytes, previous) :
                    widths[column] == 0 ? (int)((Capacity + 7L) / 8) : checked(Capacity * widths[column])];
                _validity[column] = new byte[(int)((Capacity + 7L) / 8)];
                _offsets[column] = widths[column] < 0 ? new byte[checked((Capacity + 1) * sizeof(int))] : [];
                if (previous is null) continue;
                previous._values[column].CopyTo(_values[column], 0);
                previous._validity[column].CopyTo(_validity[column], 0);
                previous._offsets[column].CopyTo(_offsets[column], 0);
                _valueBytes[column] = previous._valueBytes[column];
                _nulls[column] = previous._nulls[column];
            }
            _rows = previous?._rows ?? 0;
        }

        internal int Capacity { get; }

        internal static int[] Widths(Schema schema)
        {
            var widths = new int[schema.FieldsList.Count];
            for (var column = 0; column < widths.Length; column++)
            {
                widths[column] = schema.GetFieldByIndex(column).DataType switch
                {
                    BooleanType => 0,
                    Int32Type or FloatType or Date32Type => 4,
                    Int64Type or DoubleType or Time64Type or TimestampType => 8,
                    Decimal128Type => 16,
                    StringType or BinaryType => -1,
                    _ => throw new NotSupportedException("Unsupported Iceberg partition buffer type.")
                };
            }
            return widths;
        }

        // One validity byte per capacity row is deliberately more than a packed bitmap.
        // The fixed overhead covers the owner, column arrays, byte-array headers and the
        // transient Arrow batch/array wrappers used to write without copying the data.
        // Charge reserved UTF-8 capacity too, including the final offset. Growth charges
        // the entire new owner before releasing the old owner or copying any bytes.
        internal static long Allocation(int[] widths, int rows, int maxRows, int[] addedBytes, CompactPartitionBuffer? previous)
        {
            var grow = previous is null || previous.Capacity < rows;
            for (var column = 0; column < widths.Length && !grow; column++)
                grow = widths[column] < 0 && addedBytes[column] > previous!._values[column].Length - previous._valueBytes[column];
            if (!grow) return 0;
            var capacity = RowCapacity(rows, maxRows, previous);
            long cost = 512L + 256L * widths.Length;
            for (var column = 0; column < widths.Length; column++)
                cost = checked(cost + (widths[column] < 0
                    ? 4L * (capacity + 1L) + capacity + ValueCapacity(column, addedBytes, previous)
                    : capacity * (Math.Max(1L, widths[column]) + 1)));
            return cost;
        }

        private static int RowCapacity(int rows, int maxRows, CompactPartitionBuffer? previous)
        {
            var capacity = previous?.Capacity ?? Math.Min(16, maxRows);
            while (capacity < rows) capacity = (int)Math.Min(maxRows, capacity * 2L);
            return capacity;
        }

        private static int ValueCapacity(int column, int[] addedBytes, CompactPartitionBuffer? previous)
        {
            var required = checked((previous?._valueBytes[column] ?? 0) + addedBytes[column]);
            if (required > System.Array.MaxLength) throw new InvalidDataException("Iceberg variable-width row group exceeds the Arrow buffer size limit.");
            var capacity = previous?._values[column].Length ?? 0;
            if (required == 0) return capacity;
            capacity = Math.Max(16, capacity);
            while (capacity < required) capacity = (int)Math.Min(System.Array.MaxLength, capacity * 2L);
            return capacity;
        }

        internal static void Measure(RecordBatch batch, int[] widths, ReadOnlySpan<int> indices, int[] addedBytes, CancellationToken token)
        {
            for (var column = 0; column < widths.Length; column++)
            {
                addedBytes[column] = 0;
                if (widths[column] >= 0) continue;
                var array = (BinaryArray)batch.Column(column);
                for (var row = 0; row < indices.Length; row++)
                {
                    if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                    if (!array.IsNull(indices[row]))
                        addedBytes[column] = checked(addedBytes[column] + array.GetBytes(indices[row]).Length);
                }
            }
        }

        internal void Append(RecordBatch batch, ReadOnlySpan<int> indices, CancellationToken token)
        {
            for (var column = 0; column < _widths.Length; column++)
            {
                token.ThrowIfCancellationRequested();
                var array = batch.Column(column);
                if (_widths[column] < 0)
                {
                    AppendVariable((BinaryArray)array, column, indices, token);
                    continue;
                }
                var allNull = array.NullCount == array.Length;
                if (!allNull)
                {
                    switch (_widths[column])
                    {
                        case 4: Copy<int>(array, indices, _values[column], token); break;
                        case 8: Copy<long>(array, indices, _values[column], token); break;
                        case 16: Copy<Int128>(array, indices, _values[column], token); break;
                        default:
                            var source = array.Data.Buffers[1].Span;
                            for (var row = 0; row < indices.Length; row++)
                            {
                                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                                if (BitUtility.GetBit(source, array.Offset + indices[row]))
                                    _values[column][(_rows + row) >> 3] |= (byte)(1 << ((_rows + row) & 7));
                            }
                            break;
                    }
                }
                var validity = array.Data.Buffers[0].Span;
                for (var row = 0; row < indices.Length; row++)
                {
                    if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                    if (!allNull && (array.NullCount == 0 || BitUtility.GetBit(validity, array.Offset + indices[row])))
                        _validity[column][(_rows + row) >> 3] |= (byte)(1 << ((_rows + row) & 7));
                    else _nulls[column]++;
                }
            }
            _rows += indices.Length;
        }

        private void AppendVariable(BinaryArray array, int column, ReadOnlySpan<int> indices, CancellationToken token)
        {
            var offsets = MemoryMarshal.Cast<byte, int>(_offsets[column].AsSpan());
            var size = _valueBytes[column];
            for (var row = 0; row < indices.Length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                if (!array.IsNull(indices[row]))
                {
                    var bytes = array.GetBytes(indices[row]);
                    bytes.CopyTo(_values[column].AsSpan(size));
                    size += bytes.Length;
                    _validity[column][(_rows + row) >> 3] |= (byte)(1 << ((_rows + row) & 7));
                }
                else _nulls[column]++;
                offsets[_rows + row + 1] = size;
            }
            _valueBytes[column] = size;
        }

        private void Copy<T>(IArrowArray array, ReadOnlySpan<int> indices, byte[] destination, CancellationToken token) where T : unmanaged
        {
            var source = MemoryMarshal.Cast<byte, T>(array.Data.Buffers[1].Span).Slice(array.Offset, array.Length);
            var selected = MemoryMarshal.Cast<byte, T>(destination.AsSpan()).Slice(_rows);
            for (var row = 0; row < indices.Length; row++)
            {
                if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                selected[row] = source[indices[row]];
            }
        }

        internal RecordBatch Batch(Schema schema) => BatchViews.Build(schema, _rows, column =>
            ArrowArrayFactory.BuildArray(new ArrayData(schema.GetFieldByIndex(column).DataType, _rows, _nulls[column], 0,
                _widths[column] < 0
                    ? [_nulls[column] == 0 ? ArrowBuffer.Empty : new ArrowBuffer(_validity[column]), new ArrowBuffer(_offsets[column]), new ArrowBuffer(_values[column])]
                    : [_nulls[column] == 0 ? ArrowBuffer.Empty : new ArrowBuffer(_validity[column]), new ArrowBuffer(_values[column])])));
    }
}
