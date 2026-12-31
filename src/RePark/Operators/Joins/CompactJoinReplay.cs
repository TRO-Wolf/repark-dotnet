using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    // A key-only inner build without a uniqueness proof must emit every
    // duplicate. All matches contribute the same probe row, so the count
    // replaces both a per-key list and the objects for every build row.
    private static IEnumerable<RecordBatch> ProbeCountedReplay(SortRun probe, SortRun build, int key,
        Schema schema, int count, EngineOptions options, CancellationToken ct)
    {
        var counts = new Dictionary<long, int>(count);
        int remaining = count;
        foreach (var batch in BorrowJoinRunBatches(build, ct))
        {
            using (batch)
            {
                if (batch.Length > remaining) throw new InvalidDataException("Unexpected join partition length.");
                remaining -= batch.Length;
                if (batch.Column(0) is Int64Array longs) CountKeys(longs, counts, ct);
                else CountKeys((Int32Array)batch.Column(0), counts, ct);
            }
        }
        if (remaining != 0) throw new InvalidDataException("Incomplete join partition.");
        QueryResources.Current.RecordCountedReplay(count);
        using var output = new JoinProbeOutput(schema, [], options, ct, shareProbe: false);
        foreach (var batch in BorrowJoinRunBatches(probe, ct))
        {
            using var owner = new BatchOwner(batch);
            QueryResources.Current.RecordArrowJoinSpill(0, batch.Length);
            var column = batch.Column(key);
            for (int row = 0; row < batch.Length; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (IntegerKey(column, row) is not long value || !counts.TryGetValue(value, out int matches)) continue;
                for (int i = 0; i < matches; i++)
                    if (output.Append(owner, row, null) is { } selected) yield return selected;
            }
            if (output.Drain(owner) is { } last) yield return last;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static void CountKeys<TKey>(PrimitiveArray<TKey> column, Dictionary<long, int> counts, CancellationToken ct)
        where TKey : unmanaged, IBinaryInteger<TKey>
    {
        var values = column.Values;
        bool nullable = column.NullCount != 0;
        for (int row = 0; row < values.Length; row++)
        {
            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
            if (nullable && !column.IsValid(row))
                throw new InvalidDataException("Null key in inner join build partition.");
            CollectionsMarshal.GetValueRefOrAddDefault(counts, long.CreateChecked(values[row]), out _)++;
        }
    }

    // Only called with the unique, integer-only build proof used by compact
    // staging. Read IPC columns directly rather than capturing scalar rows.
    // A failed attempt has no output or diagnostics and leaves both runs intact.
    private static CompactJoinKeySet? TryBuildCompactReplay(SortRun? run, int key, long probeFrameBytes, long rows,
        EngineOptions options, CancellationToken ct)
    {
        using var headroom = QueryResources.Current.MemoryAccount("Compact join replay probe headroom");
        if (!headroom.TryReserve(probeFrameBytes)) return null;
        var keys = new CompactJoinKeySet(options);
        bool complete = false;
        try
        {
            foreach (var batch in BorrowJoinRunBatches(run, ct))
            {
                using (batch)
                {
                    // Size the set only once both frame reservations are live.
                    if (!keys.TryAddReplay(batch.Column(key), rows, ct)) return null;
                }
            }
            ct.ThrowIfCancellationRequested();
            QueryResources.Current.RecordCompactReplay(keys.Count, 0);
            complete = true;
            return keys;
        }
        finally { if (!complete) keys.Dispose(); }
    }

    private static IEnumerable<RecordBatch> ProbeCompactReplay(SortRun run, int key, CompactJoinKeySet keys,
        Schema schema, EngineOptions options, CancellationToken ct)
    {
        // Gather even contiguous selections: outputs must own their buffers
        // once the accounted partition frame is released or the reader advances.
        using var output = new JoinProbeOutput(schema, [], options, ct, shareProbe: false);
        foreach (var batch in BorrowJoinRunBatches(run, ct))
        {
            using var owner = new BatchOwner(batch);
            var column = batch.Column(key);
            QueryResources.Current.RecordArrowJoinSpill(0, batch.Length);
            QueryResources.Current.RecordCompactReplay(0, batch.Length);
            for (int row = 0; row < batch.Length; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (IntegerKey(column, row) is long value && keys.Contains(value) &&
                    output.Append(owner, row, null) is { } selected) yield return selected;
            }
            if (output.Drain(owner) is { } last) yield return last;
        }
    }
}
