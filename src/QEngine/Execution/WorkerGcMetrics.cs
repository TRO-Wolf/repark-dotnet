namespace QEngine;

/// <summary>
/// Process-wide managed runtime deltas across one profiled enumeration. Other
/// activity in the same process, including work between pulls, is included.
/// </summary>
public sealed record WorkerGcMetrics(long AllocatedBytes, int Gen0Collections, int Gen1Collections,
    int Gen2Collections, double PauseMilliseconds, long? LargeObjectHeapChangeBytes);

internal readonly record struct WorkerGcSample(long CollectionIndex, long? LargeObjectHeapBytes,
    int Gen0, int Gen1, int Gen2, TimeSpan Pauses, long Allocated)
{
    internal static WorkerGcSample Capture()
    {
        // Generation 3 is the LOH. Its size is a snapshot from the most recent
        // completed collection, not a live heap size or a count of allocations.
        var info = GC.GetGCMemoryInfo();
        long? loh = info.Index > 0 && info.GenerationInfo.Length > 3
            ? info.GenerationInfo[3].SizeAfterBytes : null;
        return new(info.Index, loh, GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2),
            GC.GetTotalPauseDuration(), GC.GetTotalAllocatedBytes(precise: true));
    }

    internal WorkerGcMetrics Since(WorkerGcSample start) => new(Allocated - start.Allocated,
        Gen0 - start.Gen0, Gen1 - start.Gen1, Gen2 - start.Gen2, (Pauses - start.Pauses).TotalMilliseconds,
        CollectionIndex > start.CollectionIndex ? LargeObjectHeapBytes - start.LargeObjectHeapBytes : null);
}
