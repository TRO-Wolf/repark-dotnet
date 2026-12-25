using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    private static LeftReplayIndex? TryOpenLeftReplay(SortRun run, Schema build, int[] keys,
        int[] columns, long rows, long budget, EngineOptions options, CancellationToken ct)
    {
        if (!options.ArrowJoinSpill || !options.BatchJoinProbe || rows is < MinPayloadIndexRows or > 262_144 ||
            keys.Length != 1 || columns.Length != 1 ||
            build[keys[0]].DataType is not (Int32Type or Int64Type) ||
            build[columns[0]].DataType is not (Int32Type or Int64Type)) return null;

        var index = new LeftReplayIndex(build[keys[0]].DataType is Int64Type, build[columns[0]].DataType);
        bool opened = false;
        try
        {
            opened = index.TryBuild(run, keys[0], columns[0], (int)rows, budget, ct);
            return opened ? index : null;
        }
        finally { if (!opened) index.Dispose(); }
    }

    // Store build payloads in one flat Arrow column with circular duplicate links.
    // Admission happens before opening the probe so refusal can replay the same runs.
    private sealed class LeftReplayIndex(bool wideKey, IArrowType payloadType) : IDisposable
    {
        private readonly ResourceAccount memory = QueryResources.Current.MemoryAccount("Left join replay index");
        private readonly int width = payloadType is Int64Type ? sizeof(long) : sizeof(int);
        private Dictionary<int, int>? intTails;
        private Dictionary<long, int>? longTails;
        private int[] next = [];
        private IArrowArray? payload;

        internal bool TryBuild(SortRun run, int keyColumn, int payloadColumn, int rows, long budget, CancellationToken ct)
        {
            long indexBytes = IndexedPayloadBytes(rows);
            if (indexBytes > budget || !memory.TryReserve(indexBytes)) return false;
            next = new int[rows];
            var data = new byte[rows * width];
            byte[]? valid = null;
            bool validityReady = false;
            int position = 0, nulls = 0;
            if (wideKey) longTails = new Dictionary<long, int>(rows);
            else intTails = new Dictionary<int, int>(rows);

            foreach (var batch in JoinRunBatches(run, ct))
            {
                using (batch)
                {
                    if (batch.Length > rows - position) throw new InvalidDataException("Unexpected left join partition length.");
                    var values = batch.Column(payloadColumn);
                    bool complete = values.NullCount == 0;
                    if (complete)
                    {
                        values.Data.Buffers[1].Span.Slice(values.Offset * width, batch.Length * width)
                            .CopyTo(data.AsSpan(position * width));
                        if (validityReady) SetValidRange(valid!, position, batch.Length);
                    }
                    if (!wideKey)
                    {
                        var keys = (Int32Array)batch.Column(keyColumn);
                        var keyValues = keys.Values;
                        bool nullableKeys = keys.NullCount != 0;
                        var tails = intTails!;
                        for (int row = 0; row < batch.Length; row++, position++)
                        {
                            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                            if (!nullableKeys || keys.IsValid(row))
                            {
                                ref int tail = ref CollectionsMarshal.GetValueRefOrAddDefault(tails, keyValues[row], out bool present);
                                if (present) { next[position] = next[tail]; next[tail] = position; }
                                else next[position] = position;
                                tail = position;
                            }
                            if (!complete) CopyNullablePayload(values, row, position, width, data, ref valid, ref validityReady, ref nulls, rows);
                        }
                    }
                    else
                    {
                        var keys = (Int64Array)batch.Column(keyColumn);
                        var keyValues = keys.Values;
                        bool nullableKeys = keys.NullCount != 0;
                        var tails = longTails!;
                        for (int row = 0; row < batch.Length; row++, position++)
                        {
                            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                            if (!nullableKeys || keys.IsValid(row))
                            {
                                ref int tail = ref CollectionsMarshal.GetValueRefOrAddDefault(tails, keyValues[row], out bool present);
                                if (present) { next[position] = next[tail]; next[tail] = position; }
                                else next[position] = position;
                                tail = position;
                            }
                            if (!complete) CopyNullablePayload(values, row, position, width, data, ref valid, ref validityReady, ref nulls, rows);
                        }
                    }
                }
            }
            if (position != rows) throw new InvalidDataException("Incomplete left join partition.");
            payload = ArrowArrayFactory.BuildArray(new ArrayData(payloadType, rows, nulls, 0,
                [nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(valid!.AsMemory(0, (rows + 7) / 8)),
                 new ArrowBuffer(data)]));
            QueryResources.Current.RecordIndexedJoinBuild(rows, reused: false);
            return true;
        }

        internal IEnumerable<RecordBatch> Probe(SortRun run, int[] keys, int[] columns, Schema schema,
            EngineOptions options, CancellationToken ct)
        {
            using var output = new JoinProbeOutput(schema, columns, options, ct,
                shareProbe: false, payload: payload);
            foreach (var batch in JoinRunBatches(run, ct))
            {
                using var owner = new BatchOwner(batch);
                QueryResources.Current.RecordArrowJoinSpill(0, batch.Length);
                if (!wideKey)
                {
                    var keyCol = (Int32Array)batch.Column(keys[0]);
                    bool nullable = keyCol.NullCount != 0;
                    var tails = intTails!;
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                        if ((!nullable || keyCol.IsValid(row)) && tails.TryGetValue(keyCol.Values[row], out int tail))
                        {
                            for (int match = next[tail]; ; match = next[match])
                            {
                                if (output.AppendIndexed(owner, row, match) is { } ready) yield return ready;
                                if (match == tail) break;
                            }
                        }
                        else if (output.AppendIndexed(owner, row, -1) is { } miss) yield return miss;
                    }
                }
                else
                {
                    var keyCol = (Int64Array)batch.Column(keys[0]);
                    bool nullable = keyCol.NullCount != 0;
                    var tails = longTails!;
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                        if ((!nullable || keyCol.IsValid(row)) && tails.TryGetValue(keyCol.Values[row], out int tail))
                        {
                            for (int match = next[tail]; ; match = next[match])
                            {
                                if (output.AppendIndexed(owner, row, match) is { } ready) yield return ready;
                                if (match == tail) break;
                            }
                        }
                        else if (output.AppendIndexed(owner, row, -1) is { } miss) yield return miss;
                    }
                }
                if (output.Drain(owner) is { } last) yield return last;
            }
        }

        public void Dispose()
        {
            payload?.Dispose();
            payload = null;
            intTails?.Clear();
            longTails?.Clear();
            intTails = null;
            longTails = null;
            next = [];
            memory.Dispose();
        }
    }
}
