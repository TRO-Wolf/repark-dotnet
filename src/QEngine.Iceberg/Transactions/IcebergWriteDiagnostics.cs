using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace QEngine.Iceberg;

internal static class IcebergWriteDiagnostics
{
    private static readonly Meter Meter = new("QEngine.Iceberg.Write");
    private static readonly Histogram<double> Duration = Meter.CreateHistogram<double>(
        "qengine.iceberg.write.phase.duration", "ms",
        "Write phase duration; stage includes the fused input digest and Parquet write.");

    internal static Measurement Measure(string phase) => Duration.Enabled ? new(phase, Stopwatch.GetTimestamp()) : default;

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
