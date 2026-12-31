using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed class FixedPartitionBuffers : IDisposable
    {
        private const int ShortTextBytes = 32;
        private readonly ResourceAccount memory;
        private readonly Schema schema;
        private readonly int count;
        private readonly int colCount;
        private readonly int capacity;
        private readonly long pageTarget;
        private readonly long header;
        private readonly long fullRowRetained;
        private readonly int textColumn;
        private readonly int[] widths;
        private readonly int[] weights;
        private readonly byte[][][] data;
        private readonly byte[]?[][] valid;
        private readonly int[][] nulls;
        private readonly int[] counts;
        private readonly long[] frames;

        private FixedPartitionBuffers(ResourceAccount memory, Schema schema, int count, int capacity,
            long pageTarget, long header, long fullRowRetained, int[] widths, int[] weights, int textColumn)
        {
            this.memory = memory;
            this.schema = schema;
            this.count = count;
            colCount = widths.Length;
            this.capacity = capacity;
            this.pageTarget = pageTarget;
            this.header = header;
            this.fullRowRetained = fullRowRetained;
            this.widths = widths;
            this.weights = weights;
            this.textColumn = textColumn;
            data = new byte[count][][];
            valid = new byte[count][][];
            nulls = new int[count][];
            counts = new int[count];
            frames = new long[count];
            for (int p = 0; p < count; p++)
            {
                data[p] = new byte[colCount][];
                valid[p] = new byte[colCount][];
                nulls[p] = new int[colCount];
                for (int c = 0; c < colCount; c++)
                    data[p][c] = new byte[capacity * widths[c] + (c == textColumn ? sizeof(int) : 0)];
            }
        }

        private static int ColumnWidth(IArrowType type) => type switch
        {
            Int32Type or FloatType or Date32Type => 4,
            Int64Type or DoubleType or Time64Type or TimestampType => 8,
            Decimal128Type => 16,
            _ => 0
        };

        private static int ColumnWeight(IArrowType type) =>
            type is Decimal128Type ? 32 : RetainedSize.BoxedPrimitiveBytes;

        internal static FixedPartitionBuffers? TryCreate(Schema schema, int[] keys, int count,
            EngineOptions options, long totalAvailableMemory, bool allowText = false)
        {
            int colCount = schema.FieldsList.Count;
            if (colCount == 0 || options.BatchSize < 64) return null;
            var widths = new int[colCount];
            var weights = new int[colCount];
            int rowWidth = 0, textColumn = -1;
            long fullRowRetained = RetainedSize.ReferenceArray(colCount);
            for (int c = 0; c < colCount; c++)
            {
                int w = ColumnWidth(schema[c].DataType);
                if (allowText && textColumn < 0 && schema[c].DataType is StringType && !keys.Contains(c))
                {
                    // One contiguous offsets region and a byte arena, both
                    // covered by the same staging budget as the fixed columns.
                    textColumn = c;
                    widths[c] = sizeof(int) + ShortTextBytes;
                    rowWidth += widths[c];
                    continue;
                }
                if (w == 0) return null;
                widths[c] = w;
                int weight = ColumnWeight(schema[c].DataType);
                weights[c] = weight;
                rowWidth += w;
                fullRowRetained += weight;
            }
            long maxKeyPayload = keys.Length > 1 ? RetainedSize.ReferenceArray(1) : 0;
            foreach (int k in keys) maxKeyPayload += weights[k];
            long header = 256L + 192L * colCount;
            long pageTarget = Math.Clamp(totalAvailableMemory / 16, 1, 1024 * 1024);
            long maxRow = fullRowRetained + (textColumn < 0 ? 0 : RetainedSize.StringSize(ShortTextBytes));
            long maxDelta = FrameRowBytes(JoinRowBytes(maxRow, maxKeyPayload));
            int maxRowsByPage = (int)Math.Clamp((pageTarget - header) / Math.Max(1, maxDelta), 0, options.BatchSize);
            if (maxRowsByPage < 128) return null;

            var staging = QueryResources.Current.MemoryAccount("Join partition staging");
            bool reserved = false;
            try
            {
                // Scale text staging with fan-out, up to 2 MiB in total.
                long bufferLimit = textColumn < 0 ? 4L << 20 : Math.Min(2L << 20, count * (64L << 10));
                long bufferBudget = Math.Min(bufferLimit, staging.AvailableBytes / 16);
                long overhead = 128L * colCount + (textColumn < 0 ? 0 : sizeof(int));
                long perPartAvail = bufferBudget / count - overhead;
                if (perPartAvail <= colCount) return null;
                long bytesPerRow8 = 8L * rowWidth + colCount;
                int maxRowsByBudget = (int)Math.Min(int.MaxValue, (perPartAvail - colCount) * 8 / bytesPerRow8);
                int cap = Math.Min(maxRowsByPage, maxRowsByBudget);
                if (textColumn >= 0) cap = Math.Min(cap, options.MaxStateRows / count);
                if (cap < 128) return null;
                long charge = count * (overhead + cap * (long)rowWidth + colCount * ((cap + 7L) / 8));
                if (!staging.TryReserve(charge)) return null;
                reserved = true;
                return new FixedPartitionBuffers(staging, schema, count, cap, pageTarget, header, fullRowRetained, widths, weights, textColumn);
            }
            finally
            {
                if (!reserved) staging.Dispose();
            }
        }

        internal bool CanStage(RecordBatch batch, CancellationToken ct)
        {
            if (textColumn < 0) return true;
            var offsets = ((StringArray)batch.Column(textColumn)).ValueOffsets;
            for (int i = 0; i < batch.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (offsets[i + 1] - offsets[i] > ShortTextBytes) return false;
            }
            return true;
        }

        private int TextStart => (capacity + 1) * sizeof(int);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void AppendText(byte[] buffer, int index, ReadOnlySpan<byte> value)
        {
            var offsets = MemoryMarshal.Cast<byte, int>(buffer.AsSpan(0, TextStart));
            int start = offsets[index];
            value.CopyTo(buffer.AsSpan(TextStart + start));
            offsets[index + 1] = start + value.Length;
        }

        private StringArray TextPage(byte[] buffer, int rows, ArrowBuffer validity, int nullCount)
        {
            int end = MemoryMarshal.Cast<byte, int>(buffer.AsSpan(0, TextStart))[rows];
            var offsets = new ArrowBuffer(buffer.AsMemory(0, (rows + 1) * sizeof(int)));
            var values = new ArrowBuffer(buffer.AsMemory(TextStart, end));
            return new StringArray(new ArrayData(StringType.Default, rows, nullCount, 0, [validity, offsets, values]));
        }

        internal void StageBatch(RecordBatch batch, int first, int[] keys, bool keepNulls,
            JoinRuntimeFilter? probeFilter, JoinRuntimeFilter? buildFilter, JoinPartitionLayout layout,
            SpillWorkspace.RunWriter?[] writers, SpillWorkspace files, long[] rowCounts, long[] estimatedBytes,
            CancellationToken ct, bool firstAccepted)
        {
            // A single integer key and at most one fixed-width payload have
            // constant row charges on null-free input. Bind their buffers once.
            if (probeFilter is null && keys is [0] && textColumn < 0 && colCount <= 2 &&
                batch.Column(0).NullCount == 0 && (colCount == 1 || batch.Column(1).NullCount == 0))
            {
                if (batch.Column(0) is Int64Array wide)
                {
                    StageInteger(wide.Values, batch, first, buildFilter, layout, writers, files, rowCounts, estimatedBytes, ct);
                    return;
                }
                if (batch.Column(0) is Int32Array narrow)
                {
                    StageInteger(narrow.Values, batch, first, buildFilter, layout, writers, files, rowCounts, estimatedBytes, ct);
                    return;
                }
            }
            StageGeneral(batch, first, keys, keepNulls, probeFilter, buildFilter, layout,
                writers, files, rowCounts, estimatedBytes, ct, firstAccepted);
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private void StageInteger<T>(ReadOnlySpan<T> keys, RecordBatch batch, int first, JoinRuntimeFilter? filter,
            JoinPartitionLayout layout, SpillWorkspace.RunWriter?[] writers, SpillWorkspace files, long[] rowCounts,
            long[] estimatedBytes, CancellationToken ct) where T : unmanaged
        {
            int width = colCount == 1 ? 0 : widths[1];
            var payload = width == 0 ? default : batch.Column(1).Data.Buffers[1].Span
                .Slice(batch.Column(1).Offset * width, batch.Length * width);
            long bytes = JoinRowBytes(fullRowRetained, RetainedSize.BoxedPrimitiveBytes);
            long delta = FrameRowBytes(bytes);
            int row = first;
            try
            {
                for (; row < batch.Length; row++)
                {
                    if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                    T key = keys[row];
                    int hash = key.GetHashCode();
                    int p = layout.Partition(hash);
                    int dst = NextSlot(p, delta, writers, files, ct);
                    MemoryMarshal.Write(data[p][0].AsSpan(dst * Unsafe.SizeOf<T>()), in key);
                    // A previous batch may have started a validity bitmap.
                    if (nulls[p][0] != 0) valid[p][0]![dst >> 3] |= (byte)(1 << (dst & 7));
                    if (width != 0)
                    {
                        payload.Slice(row * width, width).CopyTo(data[p][1].AsSpan(dst * width));
                        if (nulls[p][1] != 0) valid[p][1]![dst >> 3] |= (byte)(1 << (dst & 7));
                    }
                    CommitSlot(p, dst, bytes, delta, hash, filter, rowCounts, estimatedBytes);
                }
            }
            finally
            {
                QueryResources.Current.RecordArrowJoinSpill(row - first, 0, row - first);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int NextSlot(int p, long delta, SpillWorkspace.RunWriter?[] writers, SpillWorkspace files,
            CancellationToken ct)
        {
            int dst = counts[p];
            if (dst < capacity && (dst == 0 || delta <= pageTarget - frames[p])) return dst;
            FlushPartition(p, writers, files, ct);
            return 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void CommitSlot(int p, int dst, long bytes, long delta, int hash, JoinRuntimeFilter? filter,
            long[] rowCounts, long[] estimatedBytes)
        {
            counts[p] = dst + 1;
            frames[p] = checked((frames[p] == 0 ? header : frames[p]) + delta);
            filter?.AddHash(hash);
            rowCounts[p]++;
            estimatedBytes[p] = checked(estimatedBytes[p] + bytes + ReplayEntryBytes);
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private void StageGeneral(RecordBatch batch, int first, int[] keys, bool keepNulls,
            JoinRuntimeFilter? probeFilter, JoinRuntimeFilter? buildFilter, JoinPartitionLayout layout,
            SpillWorkspace.RunWriter?[] writers, SpillWorkspace files, long[] rowCounts, long[] estimatedBytes,
            CancellationToken ct, bool firstAccepted)
        {
            var keyReader = new JoinPartitions.PartitionKeyReader(batch, keys);
            var cols = new IArrowArray[colCount];
            var srcNullCounts = new int[colCount];
            var sources = new ReadOnlyMemory<byte>[colCount];
            StringArray? text = textColumn < 0 ? null : (StringArray)batch.Column(textColumn);
            // Arrow slices advance the offsets view. Offsets still index
            // the original value buffer, including any prefix before the slice.
            ReadOnlySpan<int> offsets = text is null ? default : text.ValueOffsets;
            ReadOnlySpan<byte> labels = text is null ? default : text.ValueBuffer.Span;
            bool anyNullable = false;
            for (int c = 0; c < colCount; c++)
            {
                var col = batch.Column(c);
                cols[c] = col;
                srcNullCounts[c] = col.NullCount;
                // Bind once per batch. All-null fixed columns need no value buffer.
                if (c != textColumn && col.NullCount != batch.Length)
                    sources[c] = col.Data.Buffers[1].Memory.Slice(col.Offset * widths[c], batch.Length * widths[c]);
                if (col.NullCount != 0) anyNullable = true;
            }

            bool fastIntKeys = keyReader.IsInteger;
            Int32Array? k1Int = fastIntKeys ? cols[keys[0]] as Int32Array : null;
            Int64Array? k1Long = fastIntKeys && k1Int is null ? cols[keys[0]] as Int64Array : null;
            Int32Array? k2Int = fastIntKeys && keys.Length == 2 ? cols[keys[1]] as Int32Array : null;
            Int64Array? k2Long = fastIntKeys && keys.Length == 2 && k2Int is null ? cols[keys[1]] as Int64Array : null;
            bool k1Nullable = fastIntKeys && srcNullCounts[keys[0]] != 0;
            bool k2Nullable = fastIntKeys && keys.Length == 2 && srcNullCounts[keys[1]] != 0;
            ReadOnlySpan<int> k1IntSpan = k1Int is not null ? k1Int.Values : default;
            ReadOnlySpan<long> k1LongSpan = k1Long is not null ? k1Long.Values : default;
            ReadOnlySpan<int> k2IntSpan = k2Int is not null ? k2Int.Values : default;
            ReadOnlySpan<long> k2LongSpan = k2Long is not null ? k2Long.Values : default;

            int staged = 0;
            try
            {
                for (int row = first; row < batch.Length; row++)
                {
                    if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                    int hash;
                    bool hasNull;
                    long keyPayload;
                    if (fastIntKeys)
                    {
                        bool aValid = !k1Nullable || cols[keys[0]].IsValid(row);
                        int aHash = aValid ? (k1Int is not null ? k1IntSpan[row] : k1LongSpan[row].GetHashCode()) : 0;
                        if (keys.Length == 1)
                        {
                            hash = aHash;
                            hasNull = !aValid;
                            keyPayload = aValid ? RetainedSize.BoxedPrimitiveBytes : 0;
                        }
                        else
                        {
                            bool bValid = !k2Nullable || cols[keys[1]].IsValid(row);
                            int bHash = bValid ? (k2Int is not null ? k2IntSpan[row] : k2LongSpan[row].GetHashCode()) : 0;
                            var hc = new HashCode();
                            hc.Add(aHash);
                            hc.Add(bHash);
                            hash = hc.ToHashCode();
                            hasNull = !aValid || !bValid;
                            keyPayload = (aValid ? RetainedSize.BoxedPrimitiveBytes : 0) +
                                (bValid ? RetainedSize.BoxedPrimitiveBytes : 0) + RetainedSize.ReferenceArray(1);
                        }
                    }
                    else
                    {
                        var key = keyReader.Read(row);
                        hash = key.Hash;
                        hasNull = key.HasNull;
                        keyPayload = key.PayloadBytes;
                    }

                    if (!(firstAccepted && row == first) && !keepNulls && probeFilter is not null &&
                        !probeFilter.MayContainHash(hash, hasNull)) continue;
                    if (hasNull && !keepNulls) continue;

                    long rowRetained = fullRowRetained;
                    if (anyNullable)
                    {
                        for (int c = 0; c < colCount; c++)
                            if (srcNullCounts[c] != 0 && cols[c].IsNull(row))
                                rowRetained -= weights[c];
                    }
                    ReadOnlySpan<byte> label = default;
                    if (text is not null && (srcNullCounts[textColumn] == 0 || text.IsValid(row)))
                    {
                        int start = offsets[row];
                        label = labels.Slice(start, offsets[row + 1] - start);
                        rowRetained += RetainedSize.StringSize(Encoding.UTF8.GetCharCount(label));
                    }
                    long bytes = JoinRowBytes(rowRetained, keyPayload);
                    long delta = FrameRowBytes(bytes);
                    int p = layout.Partition(hash);
                    int dst = NextSlot(p, delta, writers, files, ct);

                    var pData = data[p];
                    var pValid = valid[p];
                    var pNulls = nulls[p];
                    for (int c = 0; c < colCount; c++)
                    {
                        int w = widths[c];
                        if (srcNullCounts[c] != 0 && cols[c].IsNull(row))
                        {
                            if (pNulls[c] == 0)
                            {
                                var v = pValid[c] ??= new byte[(capacity + 7) / 8];
                                v.AsSpan(0, dst >> 3).Fill(byte.MaxValue);
                                v[dst >> 3] = (byte)((1 << (dst & 7)) - 1);
                                v.AsSpan((dst >> 3) + 1).Clear();
                            }
                            if (c == textColumn) AppendText(pData[c], dst, default);
                            else pData[c].AsSpan(dst * w, w).Clear();
                            pNulls[c]++;
                        }
                        else if (c == textColumn)
                        {
                            AppendText(pData[c], dst, label);
                            if (pNulls[c] != 0) pValid[c]![dst >> 3] |= (byte)(1 << (dst & 7));
                        }
                        else
                        {
                            ref byte srcRef = ref Unsafe.Add(
                                ref MemoryMarshal.GetReference(sources[c].Span), row * w);
                            ref byte dstRef = ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(pData[c]), dst * w);
                            if (w == 4) Unsafe.WriteUnaligned(ref dstRef, Unsafe.ReadUnaligned<int>(ref srcRef));
                            else if (w == 8) Unsafe.WriteUnaligned(ref dstRef, Unsafe.ReadUnaligned<long>(ref srcRef));
                            else Unsafe.WriteUnaligned(ref dstRef, Unsafe.ReadUnaligned<Int128>(ref srcRef));
                            if (pNulls[c] != 0) pValid[c]![dst >> 3] |= (byte)(1 << (dst & 7));
                        }
                    }

                    CommitSlot(p, dst, bytes, delta, hash, hasNull ? null : buildFilter, rowCounts, estimatedBytes);
                    staged++;
                }
            }
            finally
            {
                QueryResources.Current.RecordArrowJoinSpill(staged, 0, fastIntKeys ? staged : 0);
            }
        }

        internal void FlushAll(SpillWorkspace.RunWriter?[] writers, SpillWorkspace files, CancellationToken ct)
        {
            for (int p = 0; p < count; p++)
                if (counts[p] > 0) FlushPartition(p, writers, files, ct);
        }

        private void FlushPartition(int p, SpillWorkspace.RunWriter?[] writers, SpillWorkspace files, CancellationToken ct)
        {
            int rows = counts[p];
            if (rows == 0) return;
            ct.ThrowIfCancellationRequested();
            var arrays = new IArrowArray[colCount];
            var pData = data[p];
            var pValid = valid[p];
            var pNulls = nulls[p];
            int validLen = (rows + 7) / 8;
            for (int c = 0; c < colCount; c++)
            {
                var dataBuf = c == textColumn ? ArrowBuffer.Empty
                    : new ArrowBuffer(pData[c].AsMemory(0, rows * widths[c]));
                int cn = pNulls[c];
                var validBuf = cn == 0 ? ArrowBuffer.Empty : new ArrowBuffer(pValid[c]!.AsMemory(0, validLen));
                var type = schema[c].DataType;
                arrays[c] = type switch
                {
                    StringType => TextPage(pData[c], rows, validBuf, cn),
                    Int32Type => new Int32Array(dataBuf, validBuf, rows, cn, 0),
                    Int64Type => new Int64Array(dataBuf, validBuf, rows, cn, 0),
                    FloatType => new FloatArray(dataBuf, validBuf, rows, cn, 0),
                    DoubleType => new DoubleArray(dataBuf, validBuf, rows, cn, 0),
                    Date32Type => new Date32Array(dataBuf, validBuf, rows, cn, 0),
                    Time64Type t => new Time64Array(t, dataBuf, validBuf, rows, cn, 0),
                    TimestampType t => new TimestampArray(t, dataBuf, validBuf, rows, cn, 0),
                    Decimal128Type d => new Decimal128Array(new ArrayData(d, rows, cn, 0, [validBuf, dataBuf])),
                    _ => throw new InvalidOperationException($"Unexpected fixed partition type '{type.Name}'.")
                };
                pNulls[c] = 0;
            }
            using var page = new RecordBatch(schema, arrays, rows);
            (writers[p] ??= files.BeginRun()).Append(new SortPage(page, frames[p]));
            counts[p] = 0;
            frames[p] = 0;
        }

        public void Dispose()
        {
            System.Array.Clear(data);
            System.Array.Clear(valid);
            memory.Dispose();
        }
    }
}
