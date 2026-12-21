using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace QEngine.Cli;

// One opt-in, one-shot request. Fixed labels and aggregate meter values only:
// never retain a request, a tag payload, SQL, a path, or an exception message.
internal sealed class MergePhaseProfile : IDisposable
{
    private readonly long started = Stopwatch.GetTimestamp();
    private readonly MeterListener listener = new();
    private readonly Dictionary<string, double> host = new();
    private readonly Dictionary<string, Phase> phases = new();
    private readonly Dictionary<string, long> operations = new();
    private readonly object gate = new();
    private bool emitted;
    private sealed record Phase(double TotalMs, long Count, string? Parent);

    internal MergePhaseProfile()
    {
        listener.InstrumentPublished = (instrument, sink) =>
        {
            if (instrument.Meter.Name is "QEngine.Iceberg.Merge" or "QEngine.Iceberg.Write")
                sink.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<double>((instrument, value, tags, _) =>
        {
            if (!double.IsFinite(value) || value < 0 || tags.Length != 1 || tags[0].Value is not string name) return;
            string? parent = (instrument.Meter.Name, name) switch
            {
                ("QEngine.Iceberg.Merge", "source-index" or "target-output") => "write/stage",
                ("QEngine.Iceberg.Merge", "probe-window") => "merge/target-output",
                // Normally inside a probe window, but failure cleanup can
                // commit after target-output has unwound. Stage contains both.
                ("QEngine.Iceberg.Merge", "matched-commit") => "write/stage",
                ("QEngine.Iceberg.Write", "stage" or "data-sync" or "retry-digest" or "commit") => "host/mutation-execute-receipt",
                ("QEngine.Iceberg.Write", "promotion" or "manifest" or "directory-sync" or "publish") => "write/commit",
                _ => null
            };
            if (parent is null) return;
            string key = (instrument.Meter.Name == "QEngine.Iceberg.Merge" ? "merge/" : "write/") + name;
            lock (gate)
            {
                var prior = phases.GetValueOrDefault(key);
                phases[key] = new((prior?.TotalMs ?? 0) + value, (prior?.Count ?? 0) + 1, parent);
            }
        });
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            if (instrument.Name != "qengine.iceberg.merge.spill.count" || tags.Length != 1 ||
                tags[0].Value is not string name || name is not ("lookup" or "mark" or "commit" or "insert" or "page-count")) return;
            lock (gate) operations[name] = operations.GetValueOrDefault(name) + value;
        });
        listener.Start();
    }

    internal Measurement Measure(string name) => new(this, name, Stopwatch.GetTimestamp());

    internal readonly struct Measurement(MergePhaseProfile owner, string name, long start) : IDisposable
    {
        public void Dispose()
        {
            double value = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            lock (owner.gate)
            {
                if (owner.host.Count < 16 || owner.host.ContainsKey(name))
                    owner.host[name] = owner.host.GetValueOrDefault(name) + value;
            }
        }
    }

    internal void Emit(JsonObject? request, Guid queryId, bool succeeded)
    {
        if (emitted) return;
        emitted = true;
        try
        {
            string? action = request?["action"]?.GetValue<string>();
            bool merge = (action == "icebergRowMutation" && request!["mode"]?.GetValue<string>() == "sqlMerge")
                || (action == "sqlStatement" && request!["statementKind"]?.GetValue<string>() == "MERGE");
            if (!merge || request!["mergePhaseProfile"]?.GetValue<int>() != 1)
                return;
            double managedHostMs = Stopwatch.GetElapsedTime(started).TotalMilliseconds;
            listener.Dispose();
            lock (gate)
                Console.Error.WriteLine(JsonSerializer.Serialize(new
                {
                    qengineMergePhases = new
                    {
                        schemaVersion = 1, queryId, succeeded, managedHostMs,
                        timingSemantics = "inclusive_aggregate_intervals_do_not_sum",
                        hostPhasesMs = host, meterPhases = phases, spillOperations = operations,
                        startupScope = "managed_entry_to_response_written_excludes_runtime_bootstrap"
                    }
                }, JsonSerializerOptions.Web));
        }
        catch (Exception) { /* Diagnostics never change the authoritative receipt/error. */ }
    }

    public void Dispose()
    {
        try { listener.Dispose(); }
        catch (Exception) { }
    }
}
