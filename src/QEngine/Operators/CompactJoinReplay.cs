using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    // Only called with the unique, integer-only build proof used by compact
    // staging. Read IPC columns directly rather than capturing scalar rows.
    // A failed attempt has no output or diagnostics and leaves both runs intact.
    private static CompactJoinKeySet? TryBuildCompactReplay(SortRun? run, int key, long probeFrameBytes,
        EngineOptions options, CancellationToken ct)
    {
        using var headroom = QueryResources.Current.MemoryAccount("Compact join replay probe headroom");
        if (!headroom.TryReserve(probeFrameBytes)) return null;
        var keys = new CompactJoinKeySet(options);
        bool complete = false;
        try
        {
            foreach (var batch in JoinRunBatches(run, ct))
            {
                using (batch)
                {
                    var column = batch.Column(key);
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                        if (IntegerKey(column, row) is long value && !keys.TryAdd(value, ct)) return null;
                    }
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
        foreach (var batch in JoinRunBatches(run, ct))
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
