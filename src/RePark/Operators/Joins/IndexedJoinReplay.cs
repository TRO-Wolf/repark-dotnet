using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private const int MinPayloadIndexRows = 512;
    private const int StandardPayloadIndexLimit = 65_536;

    private static int PayloadIndexLimit(IArrowType payload, int keyCount) =>
        keyCount == 1 && payload is Date32Type ? 131_072 : StandardPayloadIndexLimit;

    // Only consider partitions already admitted for ordinary hash replay.
    // Leave small partitions, multi-column payloads and skew blocks alone.
    private static bool CanIndexPayload(Schema schema, int[] keys, int[] columns, EngineOptions options,
        long rows, long headroom, out int width)
    {
        width = 0;
        if (!options.ArrowJoinSpill || !options.BatchJoinProbe || rows < MinPayloadIndexRows ||
            columns.Length != 1 || keys.Length is < 1 or > 2 ||
            keys.Any(key => schema[key].DataType is not (Int32Type or Int64Type))) return false;
        // The actual partition has already passed ordinary replay admission.
        // Allow a larger index here while keeping layout estimates conservative.
        int replayLimit = (keys.Length, schema[columns[0]].DataType) switch
        {
            (1, Date32Type) => 262_144,
            (2, Decimal128Type) => 131_072,
            _ => StandardPayloadIndexLimit
        };
        if (rows > replayLimit) return false;
        width = IndexedPayloadWidth(schema, columns[0]);
        return width != 0 && IndexedPayloadBytes(rows) <= headroom;
    }

    // Pre-sized dictionary (up to two slots per row, 32-byte entry
    // plus bucket), duplicate links, validity and one fixed-width column.
    private static long IndexedPayloadBytes(long rows) => checked(2048 + 128 * rows);

    private static int IndexedPayloadWidth(Schema schema, int column) => schema[column].DataType switch
    {
        Int32Type or Date32Type or FloatType => 4,
        Int64Type or TimestampType or DoubleType => 8,
        Decimal128Type => 16,
        _ => 0
    };

    // One join has a single key type and payload width. Every output owns
    // its gathered values. No partition can retain a view into these arrays.
    // Two dictionary slots (72 bytes), link (4), payload (<=16) and validity
    // (<=1) fit the existing 128-byte charge even with 25% spare capacity.
    private sealed class JoinReplayBuffers(int capacity, int width, bool reuseIndex)
    {
        // Width zero is a key-only count table. It has no links or payload.
        internal readonly int[] Next = width == 0 ? [] : new int[capacity];
        internal readonly byte[] Data = width == 0 ? [] : new byte[capacity * width];
        internal readonly byte[] Valid = width == 0 ? [] : new byte[(capacity + 7) / 8];
        private object? tails;

        private static int MaxCapacity(int count) => count + count / 4;
        internal bool Fits(int count) => count <= capacity && capacity <= MaxCapacity(count);

        internal static JoinReplayBuffers Create(int count, long[] partitions, int width, int rowLimit, bool reuseIndex)
        {
            int size = count;
            foreach (long rows in partitions)
                if (rows > size && rows <= rowLimit && rows <= MaxCapacity(count)) size = (int)rows;
            return new JoinReplayBuffers(size, width, reuseIndex);
        }

        internal Dictionary<TKey, int> Reset<TKey>(int count, out bool reused) where TKey : struct, IEquatable<TKey>
        {
            reused = tails is not null;
            if (!reuseIndex) return new Dictionary<TKey, int>(count);
            if (tails is null)
            {
                var created = new Dictionary<TKey, int>(capacity);
                tails = created;
                return created;
            }
            var lookup = (Dictionary<TKey, int>)tails;
            lookup.Clear();
            return lookup;
        }
    }

    private static IEnumerable<RecordBatch> ProbeIndexedPayload(SortRun probe, SortRun build, int[] leftKeys,
        int[] rightKeys, int[] columns, Schema right, Schema output, int count, int width,
        EngineOptions options, CancellationToken ct, JoinReplayBuffers? buffers) =>
        ProbePayloadBatches(JoinRunBatches(build, ct), () => JoinRunBatches(probe, ct), leftKeys,
            rightKeys, columns, right, output, count, width, options, ct, buffers: buffers);

    // Both inputs are read once. Open the probe only after consuming the
    // entire build and activating any downstream resident filter.
    private static IEnumerable<RecordBatch> ProbePayloadBatches(IEnumerable<RecordBatch> build,
        Func<IEnumerable<RecordBatch>> openProbe, int[] leftKeys, int[] rightKeys, int[] columns,
        Schema right, Schema output, int count, int width, EngineOptions options, CancellationToken ct,
        JoinBuildObserver? onBufferedBuild = null, JoinChainFilter? chainFilter = null,
        JoinReplayBuffers? buffers = null)
    {
        if (rightKeys.Length == 2)
            return Replay<IntegerJoinPair>(lookup => CreatePairJoinBatchProbe(lookup, leftKeys, ct));
        return right[rightKeys[0]].DataType is Int32Type
            ? Replay<int>(lookup => CreateBatchJoinProbe(lookup, options, ct))
            : Replay<long>(lookup => CreateBatchJoinProbe(lookup, options, ct));

        IEnumerable<RecordBatch> Replay<TKey>(Func<Dictionary<TKey, int>, JoinBatchProbe<int>?> createProbe)
            where TKey : struct, IEquatable<TKey>
        {
            bool reused = false;
            var tails = buffers?.Reset<TKey>(count, out reused) ?? new Dictionary<TKey, int>(count);
            var next = buffers?.Next ?? new int[count];
            using var payload = ReadPayload(tails, next);
            if (onBufferedBuild is null) QueryResources.Current.RecordIndexedJoinBuild(count, reused);
            else onBufferedBuild(count, 0);
            // Resident probe batches can lend their buffers to contiguous output.
            // Replay still copies because the cursor owns the input frame charge.
            using var selected = new JoinProbeOutput(output, columns, options, ct,
                shareProbe: onBufferedBuild is not null, payload: payload);
            using var lookup = createProbe(tails);
            using var filter = ActivateChainFilter(chainFilter, tails, lookup);
            foreach (var batch in openProbe())
            {
                using var owner = new BatchOwner(batch);
                if (onBufferedBuild is null) QueryResources.Current.RecordArrowJoinSpill(0, batch.Length);
                var reader = new JoinKeyBatch<TKey>(batch, leftKeys, null);
                for (int row = 0; row < batch.Length; row++)
                {
                    if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                    int tail;
                    if (lookup is null)
                    {
                        if (!reader.TryRead(row, out var key) || !tails.TryGetValue(key, out tail)) continue;
                    }
                    else
                    {
                        if (row == 0 || row == lookup.End)
                        {
                            lookup.Read(batch, leftKeys[0], row);
                            if (lookup.AllMisses) { row = lookup.End - 1; continue; }
                        }
                        if (!lookup.TryGetNextValue(ref row, out tail)) continue;
                    }

                    for (int match = next[tail]; ; match = next[match])
                    {
                        if (selected.AppendIndexed(owner, row, match) is { } ready) yield return ready;
                        if (match == tail) break;
                    }
                }
                if (selected.Drain(owner) is { } last) yield return last;
            }
        }

        IArrowArray ReadPayload<TKey>(Dictionary<TKey, int> tails, int[] next)
            where TKey : struct, IEquatable<TKey>
        {
            var data = buffers?.Data ?? new byte[count * width];
            byte[]? valid = buffers?.Valid;
            bool validityReady = false;
            int position = 0, nulls = 0;
            foreach (var batch in build)
            {
                using (batch)
                {
                    if (batch.Length > count - position) throw new InvalidDataException("Unexpected join partition length.");
                    var values = batch.Column(columns[0]);
                    bool complete = values.NullCount == 0;
                    if (complete)
                    {
                        values.Data.Buffers[1].Span.Slice(values.Offset * width, batch.Length * width)
                            .CopyTo(data.AsSpan(position * width));
                        if (validityReady) SetValidRange(valid!, position, batch.Length);
                    }
                    if (typeof(TKey) == typeof(int) && batch.Column(rightKeys[0]) is Int32Array { NullCount: 0 } intKeys)
                    {
                        var keyValues = intKeys.Values;
                        var typedTails = (Dictionary<int, int>)(object)tails;
                        for (int row = 0; row < batch.Length; row++, position++)
                        {
                            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                            ref int tail = ref CollectionsMarshal.GetValueRefOrAddDefault(typedTails, keyValues[row], out bool present);
                            if (present) { next[position] = next[tail]; next[tail] = position; }
                            else next[position] = position;
                            tail = position;
                            if (!complete) CopyNullablePayload(values, row, position, width, data, ref valid, ref validityReady, ref nulls, count);
                        }
                    }
                    else if (typeof(TKey) == typeof(long) && batch.Column(rightKeys[0]) is Int64Array { NullCount: 0 } longKeys)
                    {
                        var keyValues = longKeys.Values;
                        var typedTails = (Dictionary<long, int>)(object)tails;
                        for (int row = 0; row < batch.Length; row++, position++)
                        {
                            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                            ref int tail = ref CollectionsMarshal.GetValueRefOrAddDefault(typedTails, keyValues[row], out bool present);
                            if (present) { next[position] = next[tail]; next[tail] = position; }
                            else next[position] = position;
                            tail = position;
                            if (!complete) CopyNullablePayload(values, row, position, width, data, ref valid, ref validityReady, ref nulls, count);
                        }
                    }
                    else
                    {
                        var reader = new JoinKeyBatch<TKey>(batch, rightKeys, null);
                        for (int row = 0; row < batch.Length; row++, position++)
                        {
                            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                            if (!reader.TryRead(row, out var key))
                                throw new InvalidDataException("Null key in inner join build partition.");
                            ref int tail = ref CollectionsMarshal.GetValueRefOrAddDefault(tails, key, out bool present);
                            if (present)
                            {
                                next[position] = next[tail];
                                next[tail] = position;
                            }
                            else next[position] = position;
                            tail = position;
                            if (!complete) CopyNullablePayload(values, row, position, width, data, ref valid, ref validityReady, ref nulls, count);
                        }
                    }
                }
            }
            if (position != count) throw new InvalidDataException("Incomplete join partition.");
            return ArrowArrayFactory.BuildArray(new ArrayData(right[columns[0]].DataType, count, nulls, 0,
                [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(valid!.AsMemory(0, (count + 7) / 8)),
                 new ArrowBuffer(data.AsMemory(0, count * width))]));
        }
    }

    private static void CopyNullablePayload(IArrowArray values, int row, int position, int width,
        byte[] data, ref byte[]? valid, ref bool validityReady, ref int nulls, int count)
    {
        if (values.IsNull(row))
        {
            if (!validityReady)
            {
                valid ??= new byte[(count + 7) / 8];
                valid.AsSpan(0, position >> 3).Fill(byte.MaxValue);
                valid[position >> 3] = (byte)((1 << (position & 7)) - 1);
                valid.AsSpan((position >> 3) + 1).Clear();
                validityReady = true;
            }
            data.AsSpan(position * width, width).Clear();
            nulls++;
            return;
        }
        values.Data.Buffers[1].Span.Slice((values.Offset + row) * width, width)
            .CopyTo(data.AsSpan(position * width));
        if (validityReady) valid![position >> 3] |= (byte)(1 << (position & 7));
    }

    private static void SetValidRange(byte[] valid, int start, int length)
    {
        int end = start + length;
        int i = start;
        while (i < end && (i & 7) != 0)
        {
            valid[i >> 3] |= (byte)(1 << (i & 7));
            i++;
        }
        int fullBytes = (end - i) >> 3;
        if (fullBytes > 0)
        {
            valid.AsSpan(i >> 3, fullBytes).Fill(byte.MaxValue);
            i += fullBytes << 3;
        }
        while (i < end)
        {
            valid[i >> 3] |= (byte)(1 << (i & 7));
            i++;
        }
    }
}
