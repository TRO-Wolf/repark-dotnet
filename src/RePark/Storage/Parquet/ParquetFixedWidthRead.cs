using System.Buffers;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Runtime.Intrinsics.X86;
using System.Threading.Channels;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp;
using ParquetSharp.Arrow;

namespace RePark;

// Integer pairs and integer-backed decimals can decode into managed Arrow
// batches. Each job borrows one buffer for definition levels.
// The returned buffers belong to Arrow, including shared slices.
internal sealed class ParquetFixedWidthRead(Schema schema, int capacity, bool decimals, ResourceAccount scratch) : IDisposable
{
    private const int MaximumRows = 8192;
    private static int AlignedBytes(int bytes) => (bytes + 63) & ~63;

    internal static ParquetFixedWidthRead? TryCreate(FileReader reader, Schema schema, int[] columns,
        int capacity, int parallelism, QueryResources resources, bool allowPairs)
    {
        if (!BitConverter.IsLittleEndian || capacity is < 1024 or > MaximumRows ||
            columns.Length != schema.FieldsList.Count || columns.Length is < 2 or > 7) return null;
        bool decimals = schema.FieldsList.Any(f => f.DataType is Decimal128Type);
        int text = schema.FieldsList.Count(f => f.DataType is StringType);
        if (text > 0)
        {
            if (text > 2 || schema.FieldsList.Count(f => f.DataType is Decimal128Type) < 2 ||
                !schema.FieldsList.Any(f => f.DataType is Int32Type or Int64Type or Date32Type)) return null;
        }
        else if (columns.Length > 6) return null;
        else if (parallelism == 1)
        {
            // Admit decimal projections with two integer keys or multiple
            // amounts. The date-only path still requires an integer key.
            if (!schema.FieldsList.Any(f => f.DataType is Int32Type or Int64Type)) return null;
            if (decimals)
            {
                bool pair = schema.FieldsList.Count(f => f.DataType is Int32Type or Int64Type) == 2;
                if (!pair && (columns.Length < 4 || schema.FieldsList.Count(f => f.DataType is Decimal128Type) < 2))
                    return null;
            }
            else if (!allowPairs || columns.Length != 3 || schema.FieldsList.Count(f => f.DataType is Date32Type) != 2)
                return null;
        }
        else if (!decimals && (!allowPairs || columns.Length > 4 ||
            schema.FieldsList.Count(f => f.DataType is Int32Type or Int64Type) != 2)) return null;
        if (schema.FieldsList.Any(f => f.DataType is not (Int32Type or Int64Type or Date32Type or Decimal128Type or StringType)) ||
            reader.Schema.FieldsList.Any(f => ArrowValues.IsNested(f.DataType))) return null;
        using var parquet = reader.ParquetReader;
        using var metadata = parquet.FileMetaData;
        for (int i = 0; i < columns.Length; i++)
        {
            var descriptor = metadata.Schema.Column(columns[i]);
            if (!ParquetSelectedColumn.Supports(schema[i], descriptor)) return null;
            if (schema[i].DataType is Decimal128Type && descriptor.PhysicalType != PhysicalType.Int64)
                return null;
        }
        return Reserve(schema, capacity, decimals, Math.Min(reader.NumRowGroups, parallelism), resources);
    }

    // Called only after the sparse payload plan validates the physical
    // descriptor. The membership key may be the only decoded column.
    internal static ParquetFixedWidthRead? TryCreateKey(Field key, int capacity, int readers, QueryResources resources)
    {
        if (!BitConverter.IsLittleEndian || capacity is < 1024 or > MaximumRows ||
            key.DataType is not (Int32Type or Int64Type)) return null;
        return Reserve(new Schema([key], null), capacity, false, readers, resources);
    }

    private static ParquetFixedWidthRead? Reserve(Schema schema, int capacity, bool decimals, int readers,
        QueryResources resources)
    {
        // Allow for descriptors, the largest levels bucket and one aligned
        // builder per lane. Output uses the regular scan queue accounting.
        long perReader = 2048L + MaximumRows * sizeof(short) + AlignedBytes(capacity * (decimals ? 16 : sizeof(long)));
        long bytes = perReader * readers;
        if (bytes > resources.AvailableMemoryBytes / 16) return null;
        var memory = resources.MemoryAccount(decimals ? "Parquet decimal reader" :
            schema.FieldsList.Count == 1 ? "Parquet membership key" : "Parquet pair reader");
        if (memory.TryReserve(bytes)) return new(schema, capacity, decimals, memory);
        memory.Dispose();
        return null;
    }

    // A full decimal lane would otherwise allocate a fresh 128 KiB
    // builder on every scan. Keep at most four idle builders (512 KiB).
    // The driver creates the lanes and joins every job before disposal.
    private static readonly Channel<ArrowBuffer.Builder<byte>> Idle = Channel.CreateBounded<ArrowBuffer.Builder<byte>>(4);
    private readonly List<ArrowBuffer.Builder<byte>>? borrowed = decimals && capacity == MaximumRows ? [] : null;

    private ArrowBuffer.Builder<byte> CreateBuffer()
    {
        if (borrowed is null) return new(AlignedBytes(capacity * (decimals ? 16 : sizeof(long))));
        if (!Idle.Reader.TryRead(out var data)) data = new(MaximumRows * 16);
        borrowed.Add(data);
        return data;
    }

    public void Dispose()
    {
        if (borrowed is not null)
        {
            foreach (var data in borrowed)
            {
                data.Resize(MaximumRows * 16);
                data.Span.Clear();
                Idle.Writer.TryWrite(data);
            }
            borrowed.Clear();
        }
        scratch.Dispose();
    }

    private bool Decimals => decimals;
    private Schema Schema => schema;
    private int Capacity => capacity;

    // The input occupies the first half of the same little-endian buffer.
    // Read a whole block before storing either half of its widened result.
    internal static void ExpandDecimals(Span<byte> data, int count)
    {
        var input = MemoryMarshal.Cast<byte, long>(data[..(count * 16)]);
        if (Avx2.IsSupported)
        {
            while (count >= 4)
            {
                count -= 4;
                var block = Vector256.LoadUnsafe(ref input[count]);
                // Unpack works within 128-bit lanes. Put values 0,2 in the
                // first lane and 1,3 in the second to preserve row order.
                var values = Avx2.Permute4x64(block, 0xD8);
                var signs = Avx2.CompareGreaterThan(Vector256<long>.Zero, values);
                Avx2.UnpackLow(values, signs).StoreUnsafe(ref input[count * 2]);
                Avx2.UnpackHigh(values, signs).StoreUnsafe(ref input[count * 2 + 4]);
            }
        }
        var output = MemoryMarshal.Cast<byte, Int128>(data);
        for (int i = count - 1; i >= 0; i--) output[i] = input[i];
    }

    internal sealed class Lane(ParquetFixedWidthRead plan)
    {
        // Reuse only the scratch. Build copies the decoded values into
        // independent Arrow buffers before the next column is decoded.
        private readonly ArrowBuffer.Builder<byte> data = plan.CreateBuffer();

        internal IEnumerable<RecordBatch> Read(FileReader reader, ParquetGroup selected, int[] columns,
            ParquetDecoderProfile? profile, CancellationToken token)
        {
            using var parquet = reader.ParquetReader;
            using var group = parquet.RowGroup(selected.Index);
            using var levels = MemoryPool<short>.Shared.Rent(plan.Capacity);
            var sources = new ColumnReader?[columns.Length];
            List<int>? textColumns = null;
            try
            {
                for (int i = 0; i < columns.Length; i++)
                {
                    if (plan.Schema[i].DataType is StringType) (textColumns ??= []).Add(columns[i]);
                    else sources[i] = group.Column(columns[i]);
                }
                using var text = textColumns is null ? null :
                    reader.GetRecordBatchReader([selected.Index], textColumns.ToArray());
                long remaining = selected.Rows;
                while (remaining > 0)
                {
                    token.ThrowIfCancellationRequested();
                    long start = profile is null ? 0 : Stopwatch.GetTimestamp();
                    int count = (int)Math.Min(plan.Capacity, remaining);
                    RecordBatch result;
                    if (text is null)
                        result = BatchViews.Build(plan.Schema, count, i =>
                            ReadColumn(sources[i]!, plan.Schema[i].DataType, count, levels.Memory, token));
                    else
                    {
                        // Let the native reader own variable-width buffers. Advance
                        // the physical numeric readers by the same number of rows.
                        using var owner = new BatchOwner(ParquetDecoderProfile.ReadNext(text, null, token) ??
                            throw new InvalidDataException("Missing Parquet text rows."));
                        if (owner.Batch.Length <= 0 || owner.Batch.Length > count)
                            throw new InvalidDataException("Invalid Parquet text batch length.");
                        count = owner.Batch.Length;
                        int slot = 0;
                        result = BatchViews.Build(plan.Schema, count, i => sources[i] is { } source
                            ? ReadColumn(source, plan.Schema[i].DataType, count, levels.Memory, token)
                            : ArrowArrayFactory.SliceShared(owner.Batch.Column(slot++), 0, count), owner);
                    }
                    profile?.RecordFixedWidthBatch(start, count, plan.Decimals, columns.Length);
                    remaining -= count;
                    yield return result;
                }
                long end = profile is null ? 0 : Stopwatch.GetTimestamp();
                foreach (var source in sources)
                    if (source is { HasNext: true }) throw new InvalidDataException("Surplus Parquet column values.");
                if (text is not null && ParquetDecoderProfile.ReadNext(text, null, token) is { } extra)
                {
                    extra.Dispose();
                    throw new InvalidDataException("Surplus Parquet text rows.");
                }
                profile?.RecordFixedWidthBatch(end, 0, plan.Decimals, columns.Length);
            }
            finally { foreach (var source in sources) source?.Dispose(); }
        }

        private IArrowArray ReadColumn(ColumnReader source, IArrowType type, int count,
            Memory<short> levels, CancellationToken token)
        {
            short definition = source.ColumnDescriptor.MaxDefinitionLevel;
            byte[]? validity = null;
            int nulls = 0;
            if (source is ColumnReader<long> longs) Decode(longs);
            else Decode((ColumnReader<int>)source);
            if (type is Decimal128Type)
            {
                // Widen the unscaled signed values in place. Null slots have
                // already been expanded and zeroed by the physical reader.
                ExpandDecimals(data.Span, count);
            }
            var values = data.Build(PooledArrowAllocator.Shared);
            try
            {
                var bitmap = validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity);
                return type switch
                {
                    Decimal128Type => new Decimal128Array(new ArrayData(type, count, nulls, 0, [bitmap, values])),
                    Int64Type => new Int64Array(values, bitmap, count, nulls, 0),
                    Int32Type => new Int32Array(values, bitmap, count, nulls, 0),
                    Date32Type => new Date32Array(values, bitmap, count, nulls, 0),
                    _ => throw new NotSupportedException()
                };
            }
            catch { values.Dispose(); throw; }

            void Decode<T>(ColumnReader<T> column) where T : unmanaged
            {
                int bytes = count * Unsafe.SizeOf<T>();
                int payload = type is Decimal128Type ? count * 16 : bytes;
                data.Resize(AlignedBytes(payload));
                data.Span[payload..data.Length].Clear();
                var output = MemoryMarshal.Cast<byte, T>(data.Span[..bytes]);
                for (int offset = 0; offset < count;)
                {
                    token.ThrowIfCancellationRequested();
                    int length = count - offset;
                    var dest = output.Slice(offset, length);
                    var definitions = definition == 0 ? default : levels.Span;
                    long read = column.ReadBatch(length, definitions,
                        default, dest, out long stored);
                    if (read <= 0 || read > length || stored < 0 || stored > read ||
                        (definition == 0 && stored != read))
                        throw new InvalidDataException("Invalid Parquet column value count.");
                    if (read != stored)
                    {
                        if (validity is null)
                        {
                            validity = new byte[(count + 7) / 8];
                            validity.AsSpan().Fill(255);
                            if ((count & 7) != 0) validity[^1] = (byte)((1 << (count & 7)) - 1);
                        }
                        // Physical values are packed. Expanding from the end
                        // avoids overwriting values we still need to copy.
                        int packed = (int)stored;
                        for (int j = (int)read - 1; j >= 0; j--)
                        {
                            if (definitions[j] == definition && packed > 0) dest[j] = dest[--packed];
                            else if (definitions[j] == 0)
                            {
                                int row = offset + j;
                                validity[row >> 3] &= unchecked((byte)~(1 << (row & 7)));
                                dest[j] = default;
                                nulls++;
                            }
                            else throw new InvalidDataException("Invalid Parquet column definition level.");
                        }
                        if (packed != 0) throw new InvalidDataException("Invalid Parquet column definition count.");
                    }
                    offset += (int)read;
                }
            }
        }
    }
}
