using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp;

namespace RePark;

// Physical reads avoid materializing Arrow buffers for rejected payload values.
// Nearby selections share one read; long gaps use the native page-aware Skip.
internal abstract class ParquetSelectedColumn : IDisposable
{
    internal abstract long Position { get; }
    internal abstract IArrowArray Read(long offset, ReadOnlySpan<int> rows, CancellationToken token);
    public abstract void Dispose();

    internal static bool Supports(Field field, ColumnDescriptor descriptor)
    {
        if (descriptor.MaxRepetitionLevel != 0 || descriptor.MaxDefinitionLevel > 1) return false;
        using (var path = descriptor.Path)
            if (path.ToDotVector() is not [var name] || name != field.Name) return false;
        return (field.DataType, descriptor.PhysicalType) switch
        {
            (Int32Type or Date32Type, PhysicalType.Int32) => true,
            (Int64Type or TimestampType, PhysicalType.Int64) => true,
            (FloatType, PhysicalType.Float) => true,
            (DoubleType, PhysicalType.Double) => true,
            (BooleanType, PhysicalType.Boolean) => true,
            (StringType, PhysicalType.ByteArray) => true,
            (Decimal128Type, PhysicalType.Int32 or PhysicalType.Int64 or PhysicalType.ByteArray) => true,
            (Decimal128Type, PhysicalType.FixedLenByteArray) => descriptor.TypeLength is >= 1 and <= 16,
            _ => false
        };
    }

    internal static ParquetSelectedColumn Create(Field field, ColumnReader reader, int capacity, int coalesceGap = 32)
    {
        try
        {
            if (BitConverter.IsLittleEndian)
            {
                switch (field.DataType)
                {
                    case Int32Type:
                        return new DirectPrimitiveSelectedColumn<int>((ColumnReader<int>)reader, capacity, coalesceGap,
                            static (v, b, n, nulls) => new Int32Array(v, b, n, nulls, 0));
                    case Int64Type:
                        return new DirectPrimitiveSelectedColumn<long>((ColumnReader<long>)reader, capacity, coalesceGap,
                            static (v, b, n, nulls) => new Int64Array(v, b, n, nulls, 0));
                    case FloatType:
                        return new DirectPrimitiveSelectedColumn<float>((ColumnReader<float>)reader, capacity, coalesceGap,
                            static (v, b, n, nulls) => new FloatArray(v, b, n, nulls, 0));
                    case DoubleType:
                        return new DirectPrimitiveSelectedColumn<double>((ColumnReader<double>)reader, capacity, coalesceGap,
                            static (v, b, n, nulls) => new DoubleArray(v, b, n, nulls, 0));
                    case Date32Type:
                        return new DirectPrimitiveSelectedColumn<int>((ColumnReader<int>)reader, capacity, coalesceGap,
                            static (v, b, n, nulls) => new Date32Array(v, b, n, nulls, 0));
                    case TimestampType ts:
                        return new DirectPrimitiveSelectedColumn<long>((ColumnReader<long>)reader, capacity, coalesceGap,
                            (v, b, n, nulls) => new TimestampArray(ts, v, b, n, nulls, 0));
                    case Decimal128Type dec:
                        return DirectDecimal(reader, dec, capacity, coalesceGap);
                }
            }
            return field.DataType switch
            {
                Int32Type => New<int>(reader, capacity, coalesceGap, () => Numbers<int, Int32Array, Int32Array.Builder>(new())),
                Int64Type => New<long>(reader, capacity, coalesceGap, () => Numbers<long, Int64Array, Int64Array.Builder>(new())),
                FloatType => New<float>(reader, capacity, coalesceGap, () => Numbers<float, FloatArray, FloatArray.Builder>(new())),
                DoubleType => New<double>(reader, capacity, coalesceGap, () => Numbers<double, DoubleArray, DoubleArray.Builder>(new())),
                BooleanType => New<bool>(reader, capacity, coalesceGap, () => Numbers<bool, BooleanArray, BooleanArray.Builder>(new())),
                Date32Type => New<int>(reader, capacity, coalesceGap, () => Numbers<int, Date32Array, ArrowValues.RawDateBuilder>(new())),
                TimestampType type => New<long>(reader, capacity, coalesceGap, () => Numbers<long, TimestampArray, TimestampBuilder>(new(type))),
                StringType => New<ByteArray>(reader, capacity, coalesceGap, Strings),
                Decimal128Type type => Decimal(reader, type, capacity, coalesceGap),
                _ => throw new NotSupportedException("Unsupported selected Parquet column.")
            };
        }
        catch { reader.Dispose(); throw; }
    }

    private sealed record Appender<T>(Action<T> Value, Action Null, Func<IArrowArray> Build);

    private static Appender<T> Numbers<T, TArray, TBuilder>(TBuilder builder)
        where T : struct where TArray : IArrowArray
        where TBuilder : IArrowArrayBuilder<T, TArray, TBuilder> =>
        new(value => builder.Append(value), () => builder.AppendNull(), () => builder.Build(null));

    private sealed class TimestampBuilder(TimestampType type)
        : PrimitiveArrayBuilder<long, TimestampArray, TimestampBuilder>
    {
        protected override TimestampArray Build(ArrowBuffer values, ArrowBuffer validity, int length, int nulls, int offset) =>
            new(type, values, validity, length, nulls, offset);
    }

    private static unsafe Appender<ByteArray> Strings()
    {
        var builder = new StringArray.Builder();
        // Copy bytes while the native read buffer is alive, preserving invalid
        // UTF-8 exactly as the ordinary Arrow decoder does.
        return new(value => builder.Append(new ReadOnlySpan<byte>(value.Pointer.ToPointer(), value.Length)),
            () => builder.AppendNull(), () => builder.Build());
    }

    private static ParquetSelectedColumn Decimal(ColumnReader reader, Decimal128Type type, int capacity, int coalesceGap)
    {
        int width = reader.ColumnDescriptor.TypeLength;
        return reader.Type switch
        {
            PhysicalType.Int32 => New<int>(reader, capacity, coalesceGap, () => Decimals<int>(type, value => value)),
            PhysicalType.Int64 => New<long>(reader, capacity, coalesceGap, () => Decimals<long>(type, value => value)),
            PhysicalType.ByteArray => New<ByteArray>(reader, capacity, coalesceGap,
                () => Decimals<ByteArray>(type, value => DecimalBytes(value.Pointer, value.Length))),
            PhysicalType.FixedLenByteArray => New<FixedLenByteArray>(reader, capacity, coalesceGap,
                () => Decimals<FixedLenByteArray>(type, value => DecimalBytes(value.Pointer, width))),
            _ => throw new NotSupportedException("Unsupported Parquet decimal storage.")
        };
    }

    private static ParquetSelectedColumn DirectDecimal(ColumnReader reader, Decimal128Type type, int capacity, int coalesceGap)
    {
        int width = reader.ColumnDescriptor.TypeLength;
        return reader.Type switch
        {
            PhysicalType.Int32 => new DirectDecimalSelectedColumn<int>((ColumnReader<int>)reader, type, capacity, coalesceGap, width),
            PhysicalType.Int64 => new DirectDecimalSelectedColumn<long>((ColumnReader<long>)reader, type, capacity, coalesceGap, width),
            PhysicalType.ByteArray => new DirectDecimalSelectedColumn<ByteArray>((ColumnReader<ByteArray>)reader, type, capacity, coalesceGap, width),
            PhysicalType.FixedLenByteArray => new DirectDecimalSelectedColumn<FixedLenByteArray>((ColumnReader<FixedLenByteArray>)reader, type, capacity, coalesceGap, width),
            _ => throw new NotSupportedException("Unsupported Parquet decimal storage.")
        };
    }

    private static Appender<T> Decimals<T>(Decimal128Type type, Func<T, Int128> convert)
    {
        var builder = new Decimal128Array.Builder(type);
        return new(value => DecimalMath.Append(builder, convert(value)),
            () => builder.AppendNull(), () => builder.Build());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static unsafe Int128 DecimalBytes(IntPtr pointer, int length)
    {
        if (length is < 1 or > 16) throw new InvalidDataException("Invalid Parquet decimal width.");
        // Parquet decimals are signed big-endian; Arrow decimals are little-endian.
        var source = new ReadOnlySpan<byte>(pointer.ToPointer(), length);
        if (length == 16)
            return BinaryPrimitives.ReadInt128BigEndian(source);
        if (length == 8)
            return BinaryPrimitives.ReadInt64BigEndian(source);
        Span<byte> bytes = stackalloc byte[16];
        bytes.Fill(source[0] >= 128 ? (byte)255 : (byte)0);
        source.CopyTo(bytes[(16 - length)..]);
        return BinaryPrimitives.ReadInt128BigEndian(bytes);
    }

    private static ParquetSelectedColumn New<T>(ColumnReader reader, int capacity, int coalesceGap, Func<Appender<T>> create)
        where T : unmanaged => new SelectedColumn<T>((ColumnReader<T>)reader, capacity, coalesceGap, create);

    private sealed class DirectPrimitiveSelectedColumn<T> : ParquetSelectedColumn where T : unmanaged
    {
        private readonly ColumnReader<T> reader;
        private readonly T[] values;
        private readonly short[] levels;
        private readonly short definition;
        private readonly int coalesceGap;
        private readonly Func<ArrowBuffer, ArrowBuffer, int, int, IArrowArray> build;
        private long position;

        internal DirectPrimitiveSelectedColumn(ColumnReader<T> reader, int capacity, int coalesceGap,
            Func<ArrowBuffer, ArrowBuffer, int, int, IArrowArray> build)
        {
            this.reader = reader;
            this.coalesceGap = coalesceGap;
            this.build = build;
            definition = reader.ColumnDescriptor.MaxDefinitionLevel;
            values = new T[capacity];
            levels = definition == 0 ? [] : new short[capacity];
        }

        internal override long Position => position;

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal override IArrowArray Read(long offset, ReadOnlySpan<int> rows, CancellationToken token)
        {
            int count = rows.Length;
            var data = new byte[checked(count * Unsafe.SizeOf<T>())];
            var dst = MemoryMarshal.Cast<byte, T>(data.AsSpan());
            byte[]? validity = null;
            int nulls = 0;
            int selected = 0;
            while (selected < count)
            {
                token.ThrowIfCancellationRequested();
                long start = offset + rows[selected];
                if (start < position) throw new InvalidDataException("Parquet payload selection moved backwards.");
                long skip = start - position;
                while (skip > 0)
                {
                    token.ThrowIfCancellationRequested();
                    long skipped = reader.Skip(skip);
                    if (skipped <= 0 || skipped > skip) throw new InvalidDataException("Incomplete Parquet payload skip.");
                    position += skipped;
                    skip -= skipped;
                    QueryResources.Current.RecordParquetLateSkip(skipped);
                }
                int end = selected + 1;
                while (end < count && rows[end] - rows[end - 1] <= coalesceGap) end++;
                long limit = offset + rows[end - 1] + 1;
                while (position < limit)
                {
                    token.ThrowIfCancellationRequested();
                    int length = (int)Math.Min(values.Length, limit - position);
                    long read = reader.ReadBatch(length, levels, Span<short>.Empty, values, out long actualValues);
                    if (read <= 0 || read > length || actualValues < 0 || actualValues > read)
                        throw new InvalidDataException("Incomplete Parquet payload read.");
                    if (definition == 0)
                    {
                        if (actualValues != read) throw new InvalidDataException("Invalid Parquet payload definition levels.");
                        long chunkEnd = position + read;
                        while (selected < end)
                        {
                            long target = offset + rows[selected];
                            if (target >= chunkEnd) break;
                            dst[selected] = values[(int)(target - position)];
                            selected++;
                        }
                    }
                    else
                    {
                        int value = 0;
                        for (int row = 0; row < read; row++)
                        {
                            bool valid = levels[row] == definition;
                            if (selected < end && position + row == offset + rows[selected])
                            {
                                if (valid)
                                {
                                    dst[selected] = values[value];
                                    if (validity is not null) validity[selected >> 3] |= (byte)(1 << (selected & 7));
                                }
                                else
                                {
                                    if (validity is null)
                                    {
                                        validity = new byte[(count + 7) >> 3];
                                        validity.AsSpan(0, selected >> 3).Fill(byte.MaxValue);
                                        validity[selected >> 3] = (byte)((1 << (selected & 7)) - 1);
                                    }
                                    nulls++;
                                }
                                selected++;
                            }
                            if (valid) value++;
                        }
                        if (value != actualValues) throw new InvalidDataException("Invalid Parquet payload definition levels.");
                    }
                    position += read;
                }
            }
            token.ThrowIfCancellationRequested();
            return build(new ArrowBuffer(data), validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity), count, nulls);
        }

        public override void Dispose() => reader.Dispose();
    }

    private sealed class DirectDecimalSelectedColumn<T> : ParquetSelectedColumn where T : unmanaged
    {
        private readonly ColumnReader<T> reader;
        private readonly Decimal128Type type;
        private readonly T[] values;
        private readonly short[] levels;
        private readonly short definition;
        private readonly int coalesceGap;
        private readonly int width;
        private long position;

        internal DirectDecimalSelectedColumn(ColumnReader<T> reader, Decimal128Type type, int capacity, int coalesceGap, int width)
        {
            this.reader = reader;
            this.type = type;
            this.coalesceGap = coalesceGap;
            this.width = width;
            definition = reader.ColumnDescriptor.MaxDefinitionLevel;
            values = new T[capacity];
            levels = definition == 0 ? [] : new short[capacity];
        }

        internal override long Position => position;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private Int128 Convert(T raw)
        {
            if (typeof(T) == typeof(int))
                return Unsafe.As<T, int>(ref raw);
            if (typeof(T) == typeof(long))
                return Unsafe.As<T, long>(ref raw);
            if (typeof(T) == typeof(FixedLenByteArray))
                return DecimalBytes(Unsafe.As<T, FixedLenByteArray>(ref raw).Pointer, width);
            var ba = Unsafe.As<T, ByteArray>(ref raw);
            return DecimalBytes(ba.Pointer, ba.Length);
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal override IArrowArray Read(long offset, ReadOnlySpan<int> rows, CancellationToken token)
        {
            int count = rows.Length;
            var data = new byte[checked(count * 16)];
            var dst = MemoryMarshal.Cast<byte, Int128>(data.AsSpan());
            byte[]? validity = null;
            int nulls = 0;
            int selected = 0;
            while (selected < count)
            {
                token.ThrowIfCancellationRequested();
                long start = offset + rows[selected];
                if (start < position) throw new InvalidDataException("Parquet payload selection moved backwards.");
                long skip = start - position;
                while (skip > 0)
                {
                    token.ThrowIfCancellationRequested();
                    long skipped = reader.Skip(skip);
                    if (skipped <= 0 || skipped > skip) throw new InvalidDataException("Incomplete Parquet payload skip.");
                    position += skipped;
                    skip -= skipped;
                    QueryResources.Current.RecordParquetLateSkip(skipped);
                }
                int end = selected + 1;
                while (end < count && rows[end] - rows[end - 1] <= coalesceGap) end++;
                long limit = offset + rows[end - 1] + 1;
                while (position < limit)
                {
                    token.ThrowIfCancellationRequested();
                    int length = (int)Math.Min(values.Length, limit - position);
                    long read = reader.ReadBatch(length, levels, Span<short>.Empty, values, out long actualValues);
                    if (read <= 0 || read > length || actualValues < 0 || actualValues > read)
                        throw new InvalidDataException("Incomplete Parquet payload read.");
                    if (definition == 0)
                    {
                        if (actualValues != read) throw new InvalidDataException("Invalid Parquet payload definition levels.");
                        long chunkEnd = position + read;
                        while (selected < end)
                        {
                            long target = offset + rows[selected];
                            if (target >= chunkEnd) break;
                            dst[selected] = Convert(values[(int)(target - position)]);
                            selected++;
                        }
                    }
                    else
                    {
                        int value = 0;
                        for (int row = 0; row < read; row++)
                        {
                            bool valid = levels[row] == definition;
                            if (selected < end && position + row == offset + rows[selected])
                            {
                                if (valid)
                                {
                                    dst[selected] = Convert(values[value]);
                                    if (validity is not null) validity[selected >> 3] |= (byte)(1 << (selected & 7));
                                }
                                else
                                {
                                    if (validity is null)
                                    {
                                        validity = new byte[(count + 7) >> 3];
                                        validity.AsSpan(0, selected >> 3).Fill(byte.MaxValue);
                                        validity[selected >> 3] = (byte)((1 << (selected & 7)) - 1);
                                    }
                                    nulls++;
                                }
                                selected++;
                            }
                            if (valid) value++;
                        }
                        if (value != actualValues) throw new InvalidDataException("Invalid Parquet payload definition levels.");
                    }
                    position += read;
                }
            }
            token.ThrowIfCancellationRequested();
            return new Decimal128Array(new ArrayData(type, count, nulls, 0,
                [validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity), new ArrowBuffer(data)]));
        }

        public override void Dispose() => reader.Dispose();
    }

    private sealed class SelectedColumn<T> : ParquetSelectedColumn where T : unmanaged
    {
        private readonly ColumnReader<T> reader;
        private readonly T[] values;
        private readonly short[] levels;
        private readonly Func<Appender<T>> create;
        private readonly short definition;
        private readonly int coalesceGap;
        private long position;

        internal SelectedColumn(ColumnReader<T> reader, int capacity, int coalesceGap, Func<Appender<T>> create)
        {
            this.reader = reader;
            this.coalesceGap = coalesceGap;
            this.create = create;
            definition = reader.ColumnDescriptor.MaxDefinitionLevel;
            values = new T[capacity];
            levels = definition == 0 ? [] : new short[capacity];
        }

        internal override long Position => position;

        internal override IArrowArray Read(long offset, ReadOnlySpan<int> rows, CancellationToken token)
        {
            var output = create();
            int selected = 0;
            while (selected < rows.Length)
            {
                token.ThrowIfCancellationRequested();
                long start = offset + rows[selected];
                if (start < position) throw new InvalidDataException("Parquet payload selection moved backwards.");
                long skip = start - position;
                while (skip > 0)
                {
                    token.ThrowIfCancellationRequested();
                    long skipped = reader.Skip(skip);
                    if (skipped <= 0 || skipped > skip) throw new InvalidDataException("Incomplete Parquet payload skip.");
                    position += skipped;
                    skip -= skipped;
                    QueryResources.Current.RecordParquetLateSkip(skipped);
                }
                // Native calls are bounded by coalescing nearby matches. Only
                // selected rows are copied into the Arrow output buffers.
                int end = selected + 1;
                while (end < rows.Length && rows[end] - rows[end - 1] <= coalesceGap) end++;
                long limit = offset + rows[end - 1] + 1;
                while (position < limit)
                {
                    token.ThrowIfCancellationRequested();
                    int length = (int)Math.Min(values.Length, limit - position);
                    long read = reader.ReadBatch(length, levels, Span<short>.Empty, values, out long actualValues);
                    if (read <= 0 || read > length || actualValues < 0 || actualValues > read)
                        throw new InvalidDataException("Incomplete Parquet payload read.");
                    int value = 0;
                    for (int row = 0; row < read; row++)
                    {
                        bool valid = definition == 0 || levels[row] == definition;
                        if (selected < end && position + row == offset + rows[selected])
                        {
                            if (valid) output.Value(values[value]);
                            else output.Null();
                            selected++;
                        }
                        if (valid) value++;
                    }
                    if (value != actualValues) throw new InvalidDataException("Invalid Parquet payload definition levels.");
                    position += read;
                }
            }
            token.ThrowIfCancellationRequested();
            return output.Build();
        }

        public override void Dispose() => reader.Dispose();
    }
}
