using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

// The cache owns compact managed bytes, never an Arrow producer or its allocator.
// Each replay gets independent Arrow wrappers over these immutable bytes. Disposing
// either the cache or a replay therefore cannot invalidate any other replay.
internal sealed class ParquetPageBuffer : IDisposable
{
    private const long MaximumBytes = 32L * 1024 * 1024;
    private readonly Schema schema;
    private readonly int[] widths;
    private readonly int maxRows;
    private readonly long capacity;
    private readonly ResourceAccount memory;
    private readonly bool workerPages;
    private Page? first, last;
    private bool disposed;

    private readonly record struct Column(int Values, int Validity, int Nulls);

    private sealed class Page(int rows, byte[] payload, Column[] columns, IntegerRange[]? ranges)
    {
        internal readonly int Rows = rows;
        internal readonly byte[] Payload = payload;
        internal readonly Column[] Columns = columns;
        internal readonly IntegerRange[]? Ranges = ranges;
        internal Page? Next;
    }

    private ParquetPageBuffer(Schema schema, int[] widths, int maxRows, long capacity,
        ResourceAccount memory, bool workerPages)
    {
        this.schema = schema;
        this.widths = widths;
        this.maxRows = maxRows;
        this.workerPages = workerPages;
        this.capacity = capacity;
        this.memory = memory;
    }

    internal long Rows { get; private set; }
    internal long Bytes => memory.HeldBytes;

    // An upper bound before page descriptors, padding and validity bitmaps.
    internal long RowCapacity
    {
        get
        {
            long bits = 0;
            foreach (int width in widths) bits += width == 0 ? 1 : width * 8;
            return bits == 0 ? maxRows : Math.Min(maxRows, (capacity - Bytes) * 8 / bits);
        }
    }

    internal static ParquetPageBuffer? TryCreate(Schema schema, EngineOptions options, QueryResources resources)
    {
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(resources);
        if (options.MaxStateRows <= 0) return null;
        if (!Supports(schema)) return null;

        long capacity = Math.Min(MaximumBytes, resources.AvailableMemoryBytes / 12);
        return Create(schema, options.MaxStateRows, capacity, resources.MemoryAccount("Parquet decoded pages"), workerPages: false);
    }

    internal static bool Supports(Schema schema) => schema.FieldsList.All(field => Width(field.DataType) >= 0);

    internal static ParquetPageBuffer? ForWorker(Schema schema, int maxRows, long capacity)
    {
        // Independent worker-lifetime storage must never retain a query account.
        if (schema.FieldsList.Any(f => f.DataType is not (Int32Type or Int64Type))) return null;
        var budget = new ResourceBudget(capacity, "worker Parquet pages");
        // Strip file metadata and names. Replays use the freshly bound schema.
        var types = new Schema(schema.FieldsList.Select((f, i) => new Field($"c{i}", f.DataType, f.IsNullable)), null);
        return Create(types, maxRows, capacity, new ResourceAccount(budget, "Worker pages"), workerPages: true);
    }

    private static ParquetPageBuffer? Create(Schema schema, int maxRows, long capacity,
        ResourceAccount memory, bool workerPages)
    {
        // Buffer, account and widths array, including headers and alignment room.
        long overhead = 256L + 8L * schema.FieldsList.Count;
        try
        {
            if (overhead > capacity || !memory.TryReserve(overhead)) return null;
            var widths = new int[schema.FieldsList.Count];
            for (int i = 0; i < widths.Length; i++) widths[i] = Width(schema.GetFieldByIndex(i).DataType);
            var result = new ParquetPageBuffer(schema, widths, maxRows, capacity, memory, workerPages);
            memory = null!;
            return result;
        }
        finally { memory?.Dispose(); }
    }

    // A rejected or cancelled append leaves every previously accepted page intact.
    // Empty selections do not allocate descriptors, so metadata is bounded too.
    internal bool TryAppend(RecordBatch selected, CancellationToken token, int[]? projection = null)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        ArgumentNullException.ThrowIfNull(selected);
        token.ThrowIfCancellationRequested();
        int rows = selected.Length;
        if (rows < 0 || rows > maxRows - Rows || (projection?.Length ?? selected.ColumnCount) != widths.Length) return false;
        long payloadBytes = 0;
        for (int i = 0; i < widths.Length; i++)
        {
            token.ThrowIfCancellationRequested();
            int ordinal = projection?[i] ?? i;
            if ((uint)ordinal >= (uint)selected.ColumnCount) return false;
            var array = selected.Column(ordinal);
            var data = array.Data;
            if (array.Length != rows || array.Offset < 0 || data.Buffers.Length != 2 ||
                !SameType(schema.GetFieldByIndex(i).DataType, data.DataType)) return false;
            long values = ValueBytes(widths[i], rows);
            long sourceEnd = ValueBytes(widths[i], (long)array.Offset + rows);
            if (sourceEnd > data.Buffers[1].Length) return false;
            if (array.NullCount != 0 && ((long)array.Offset + rows + 7) / 8 > data.Buffers[0].Length)
                return false;
            payloadBytes += values + (array.NullCount == 0 ? 0 : (rows + 7L) / 8);
            if (payloadBytes > capacity) return false;
        }
        if (rows == 0) return true;

        // The page, descriptor array, payload array and all array headers. A linked
        // chain avoids uncharged list growth and transient capacity doubling.
        long bytes = 128L + 16L * widths.Length + ((payloadBytes + 7) & ~7L);
        if (workerPages) bytes += 32L + 16L * widths.Length;
        long total = memory.HeldBytes + bytes;
        // Recheck headroom when another operator has consumed the query budget.
        if (total > capacity || !workerPages && total > (memory.AvailableBytes + memory.HeldBytes) / 12 ||
            !memory.TryReserve(bytes)) return false;
        bool accepted = false;
        try
        {
            var payload = new byte[(int)payloadBytes];
            var columns = new Column[widths.Length];
            var ranges = workerPages ? new IntegerRange[widths.Length] : null;
            int offset = 0;
            for (int i = 0; i < widths.Length; i++)
            {
                token.ThrowIfCancellationRequested();
                var array = selected.Column(projection?[i] ?? i);
                int length = (int)ValueBytes(widths[i], rows);
                int values = offset;
                var destination = payload.AsSpan(offset, length);
                if (widths[i] == 0)
                    CopyBits(array.Data.Buffers[1].Span, array.Offset, destination, rows, token);
                else
                    CopyBytes(array.Data.Buffers[1].Span.Slice(checked(array.Offset * widths[i]), length),
                        destination, token);
                offset += length;
                int validity = -1, nulls = array.NullCount;
                if (nulls != 0)
                {
                    validity = offset;
                    int bitmapBytes = (int)((rows + 7L) / 8);
                    CopyBits(array.Data.Buffers[0].Span, array.Offset,
                        payload.AsSpan(offset, bitmapBytes), rows, token);
                    offset += bitmapBytes;
                }
                if (ranges is not null && nulls == 0)
                    ranges[i] = array is Int64Array longs
                        ? IntegerRange.Of(longs.Values, token) : IntegerRange.Of(((Int32Array)array).Values, token);
                columns[i] = new(values, validity, nulls);
            }
            token.ThrowIfCancellationRequested();
            var page = new Page(rows, payload, columns, ranges);
            if (last is null) first = page;
            else last.Next = page;
            last = page;
            Rows += rows;
            accepted = true;
            return true;
        }
        finally { if (!accepted) memory.Release(bytes); }
    }

    internal IEnumerable<RecordBatch> Read(long rows, CancellationToken token, Schema? output = null)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(rows);
        if (rows > Rows) throw new ArgumentOutOfRangeException(nameof(rows));
        token.ThrowIfCancellationRequested();
        return ReadPages(first, rows, token, output ?? schema);
    }

    private IEnumerable<RecordBatch> ReadPages(Page? page, long rows, CancellationToken token, Schema output)
    {
        while (rows > 0)
        {
            token.ThrowIfCancellationRequested();
            int length = (int)Math.Min(rows, page!.Rows);
            var current = page;
            var batch = BatchViews.Build(output, length, i =>
            {
                token.ThrowIfCancellationRequested();
                var column = current.Columns[i];
                var values = new ArrowBuffer(current.Payload.AsMemory(column.Values, (int)ValueBytes(widths[i], length)));
                var validity = column.Validity < 0 ? ArrowBuffer.Empty :
                    new ArrowBuffer(current.Payload.AsMemory(column.Validity, (int)((length + 7L) / 8)));
                int nulls = column.Nulls == 0 ? 0 : length == current.Rows ? column.Nulls :
                    length - CountSetBits(validity.Span, length, token);
                return ArrowArrayFactory.BuildArray(new ArrayData(schema.GetFieldByIndex(i).DataType,
                    length, nulls, 0, [validity, values]));
            }, create: current.Ranges is { } ranges && length == current.Rows
                ? arrays => new IntegerPageBatch(output, arrays, length, ranges) : null);
            rows -= length;
            page = current.Next;
            yield return batch;
        }
    }

    private static long ValueBytes(int width, long rows) => width == 0 ? (rows + 7) / 8 : rows * width;

    private static void CopyBytes(ReadOnlySpan<byte> source, Span<byte> destination, CancellationToken token)
    {
        const int chunk = 64 * 1024;
        for (int start = 0; start < source.Length; start += chunk)
        {
            token.ThrowIfCancellationRequested();
            int length = Math.Min(chunk, source.Length - start);
            source.Slice(start, length).CopyTo(destination.Slice(start, length));
        }
    }

    private static void CopyBits(ReadOnlySpan<byte> source, int offset, Span<byte> destination,
        int rows, CancellationToken token)
    {
        int first = offset >> 3, shift = offset & 7;
        if (shift == 0) CopyBytes(source.Slice(first, destination.Length), destination, token);
        else
            for (int i = 0; i < destination.Length; i++)
            {
                if ((i & 4095) == 0) token.ThrowIfCancellationRequested();
                int value = source[first + i] >> shift;
                if (first + i + 1 < source.Length) value |= source[first + i + 1] << (8 - shift);
                destination[i] = (byte)value;
            }
        if ((rows & 7) != 0) destination[^1] &= (byte)((1 << (rows & 7)) - 1);
    }

    private static int CountSetBits(ReadOnlySpan<byte> bits, int rows, CancellationToken token)
    {
        int count = 0, complete = rows >> 3;
        for (int i = 0; i < complete; i++)
        {
            if ((i & 4095) == 0) token.ThrowIfCancellationRequested();
            count += BitOperations.PopCount((uint)bits[i]);
        }
        if ((rows & 7) != 0) count += BitOperations.PopCount((uint)(bits[complete] & ((1 << (rows & 7)) - 1)));
        return count;
    }

    // Only types with the standard validity + fixed values buffer layout.
    // Boolean values use the same bit normalization as validity bitmaps.
    private static int Width(IArrowType type) => type switch
    {
        BooleanType => 0,
        Int8Type or UInt8Type => 1,
        Int16Type or UInt16Type => 2,
        Int32Type or UInt32Type or FloatType or Date32Type or Time32Type => 4,
        Int64Type or UInt64Type or DoubleType or Date64Type or Time64Type or TimestampType or DurationType => 8,
        Decimal128Type => 16,
        _ => -1
    };

    private static bool SameType(IArrowType left, IArrowType right) => (left, right) switch
    {
        (Time32Type x, Time32Type y) => x.Unit == y.Unit,
        (Time64Type x, Time64Type y) => x.Unit == y.Unit,
        (DurationType x, DurationType y) => x.Unit == y.Unit,
        _ => ArrowValues.SameType(left, right)
    };

    public void Dispose()
    {
        if (disposed) return;
        disposed = true;
        first = last = null;
        Rows = 0;
        memory.Dispose();
    }
}
