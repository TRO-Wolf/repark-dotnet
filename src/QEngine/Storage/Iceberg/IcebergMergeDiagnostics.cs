using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace QEngine;

// Timers run at source/window boundaries only. No clocks or diagnostic callbacks
// are added to the scalar probe path when a listener is absent.
internal static class IcebergMergeDiagnostics
{
    private static readonly Meter Meter = new("QEngine.Iceberg.Merge");
    private static readonly Histogram<double> Duration = Meter.CreateHistogram<double>(
        "qengine.iceberg.merge.phase.duration", "ms");
    private static readonly Histogram<long> Counts = Meter.CreateHistogram<long>(
        "qengine.iceberg.merge.spill.count");

    internal static Measurement Measure(string phase) => Duration.Enabled ? new(phase, Stopwatch.GetTimestamp()) : default;

    internal static void Spill(long probes, long writes, long commits, long inserts, long pageCounts)
    {
        if (!Counts.Enabled) return;
        Counts.Record(inserts, new KeyValuePair<string, object?>("operation", "insert"));
        Counts.Record(pageCounts, new KeyValuePair<string, object?>("operation", "page-count"));
        Counts.Record(probes, new KeyValuePair<string, object?>("operation", "lookup"));
        Counts.Record(writes, new KeyValuePair<string, object?>("operation", "mark"));
        Counts.Record(commits, new KeyValuePair<string, object?>("operation", "commit"));
    }

    internal readonly struct Measurement(string? phase, long started) : IDisposable
    {
        public void Dispose()
        {
            if (phase is not null)
                Duration.Record(Stopwatch.GetElapsedTime(started).TotalMilliseconds,
                    new KeyValuePair<string, object?>("phase", phase));
        }
    }
}
