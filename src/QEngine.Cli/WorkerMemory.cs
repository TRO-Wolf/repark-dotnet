using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using ParquetSharp;

namespace QEngine.Cli;

internal static partial class RequestDispatch
{
    // Only the diagnostic client requests a release, between actions on its
    // own worker. No query, profile, or ordinary worker shutdown invokes it.
    private static string WorkerMemory(JsonObject request)
    {
        bool release = false;
        if (request.TryGetPropertyValue("releaseUnused", out var option) &&
            (option is not JsonValue flag || !flag.TryGetValue(out release)))
            throw new ArgumentException("releaseUnused must be a boolean.");

        var pool = MemoryPool.GetDefaultMemoryPool();
        long start = Stopwatch.GetTimestamp();
        if (release) pool.ReleaseUnused();
        double releaseMilliseconds = release ? Stopwatch.GetElapsedTime(start).TotalMilliseconds : 0;
        using var process = Process.GetCurrentProcess();
        var gc = GC.GetGCMemoryInfo();
        return JsonSerializer.Serialize(new
        {
            workerPid = Environment.ProcessId,
            scope = "process_snapshot",
            releaseUnusedRequested = release,
            releaseMilliseconds,
            residentBytes = process.WorkingSet64,
            processPeakResidentBytes = process.PeakWorkingSet64,
            managedEstimateBytes = GC.GetTotalMemory(forceFullCollection: false),
            lastGcIndex = gc.Index,
            lastGcCommittedBytes = gc.TotalCommittedBytes,
            lastGcHeapBytes = gc.HeapSizeBytes,
            defaultPool = new
            {
                pool.BackendName, pool.BytesAllocated, pool.MaxMemory, pool.TotalBytesAllocated, pool.NumAllocations
            }
        }, JsonSerializerOptions.Web);
    }
}
