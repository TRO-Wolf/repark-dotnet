using System.Buffers;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using ParquetSharp;
using ParquetSharp.Arrow;

namespace RePark;

// Range scans of integer pairs can decode directly into managed Arrow
// batches. Each job borrows one buffer for definition levels.
// The returned buffers belong to Arrow, including shared slices.
internal sealed class ParquetPairRead(Schema schema, int capacity, ResourceAccount scratch) : IDisposable
{
    private const int MaximumRows = 8192;
    private static int AlignedBytes(int bytes) => (bytes + 63) & ~63;

    // Build gives Arrow a reference-counted owner, so retained slices keep
    // the rental alive. Clear the entire bucket, including any excess capacity
    // that would otherwise expose the previous contents of a short batch.
    private sealed class ManagedAllocator() : MemoryAllocator(64)
    {
        protected override IMemoryOwner<byte> AllocateInternal(int length, out int bytesAllocated)
        {
            var owner = MemoryPool<byte>.Shared.Rent(length);
            bytesAllocated = owner.Memory.Length;
            owner.Memory.Span[length..].Clear();
            return owner;
        }
    }

    private static readonly ManagedAllocator Allocator = new();

    internal static ParquetPairRead? TryCreate(FileReader reader, Schema schema, int[] columns,
        int capacity, int parallelism, QueryResources resources)
    {
        if (!BitConverter.IsLittleEndian || capacity is < 1024 or > MaximumRows ||
            columns.Length != schema.FieldsList.Count || columns.Length is < 2 or > 4 ||
            schema.FieldsList.Count(f => f.DataType is Int32Type or Int64Type) != 2 ||
            schema.FieldsList.Any(f => f.DataType is not (Int32Type or Int64Type or Date32Type)) ||
            reader.Schema.FieldsList.Any(f => ArrowValues.IsNested(f.DataType))) return null;
        // Allow for descriptors, the largest levels bucket and one aligned
        // builder per lane. Output uses the regular scan queue accounting.
        long perReader = 2048L + MaximumRows * sizeof(short) + AlignedBytes(capacity * sizeof(long));
        long bytes = perReader * Math.Min(reader.NumRowGroups, parallelism);
        if (bytes > resources.AvailableMemoryBytes / 16) return null;
        using var parquet = reader.ParquetReader;
        using var metadata = parquet.FileMetaData;
        for (int i = 0; i < columns.Length; i++)
            if (!ParquetSelectedColumn.Supports(schema[i], metadata.Schema.Column(columns[i]))) return null;
        var memory = resources.MemoryAccount("Parquet pair reader");
        if (memory.TryReserve(bytes)) return new(schema, capacity, memory);
        memory.Dispose();
        return null;
    }

    public void Dispose() => scratch.Dispose();

    private Schema Schema => schema;
    private int Capacity => capacity;

    internal sealed class Lane(ParquetPairRead plan)
    {
        // Reuse only the scratch. Build copies the decoded values into
        // independent Arrow buffers before the next column is decoded.
        private readonly ArrowBuffer.Builder<byte> data = new(AlignedBytes(plan.Capacity * sizeof(long)));

        internal IEnumerable<RecordBatch> Read(FileReader reader, ParquetGroup selected, int[] columns,
            ParquetDecoderProfile? profile, CancellationToken token)
        {
            using var parquet = reader.ParquetReader;
            using var group = parquet.RowGroup(selected.Index);
            using var levels = MemoryPool<short>.Shared.Rent(plan.Capacity);
            var sources = new ColumnReader[columns.Length];
            try
            {
                for (int i = 0; i < columns.Length; i++) sources[i] = group.Column(columns[i]);
                long remaining = selected.Rows;
                while (remaining > 0)
                {
                    token.ThrowIfCancellationRequested();
                    long start = profile is null ? 0 : Stopwatch.GetTimestamp();
                    int count = (int)Math.Min(plan.Capacity, remaining);
                    var result = BatchViews.Build(plan.Schema, count, i =>
                        ReadColumn(sources[i], plan.Schema[i].DataType, count, levels.Memory, token));
                    profile?.RecordPairBatch(start, count);
                    remaining -= count;
                    yield return result;
                }
                long end = profile is null ? 0 : Stopwatch.GetTimestamp();
                foreach (var source in sources)
                    if (source.HasNext) throw new InvalidDataException("Surplus Parquet pair values.");
                profile?.RecordPairBatch(end, 0);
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
            var values = data.Build(Allocator);
            try
            {
                var bitmap = validity is null ? ArrowBuffer.Empty : new ArrowBuffer(validity);
                return type switch
                {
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
                data.Resize(AlignedBytes(bytes));
                data.Span[bytes..data.Length].Clear();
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
                        throw new InvalidDataException("Invalid Parquet pair value count.");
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
                            else throw new InvalidDataException("Invalid Parquet pair definition level.");
                        }
                        if (packed != 0) throw new InvalidDataException("Invalid Parquet pair definition count.");
                    }
                    offset += (int)read;
                }
            }
        }
    }
}
