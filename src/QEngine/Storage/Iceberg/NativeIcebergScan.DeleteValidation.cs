using System.Text.Json;
using Apache.Arrow;

namespace QEngine;

internal static partial class NativeIcebergScan
{
    internal static bool ContainsScan(JsonElement plan) => Scans(plan).Any();

    // LIMIT 0 must still reject required corrupt delete files. Read a zero-output-column
    // native source directly so filters, sorts and other consumers cannot skip preflight.
    // Each iterator is disposed immediately; its per-query read session and indexes are released.
    internal static IEnumerable<RecordBatch> ValidateEmpty(JsonElement plan, IReadOnlyDictionary<string, string> sources,
        EngineOptions options, CancellationToken token)
    {
        foreach (var scan in Scans(plan))
        {
            token.ThrowIfCancellationRequested();
            var bound = Bind(scan, sources, options, required: new HashSet<string>(StringComparer.Ordinal), preflightOnly: true);
            using var input = bound.Read(token).GetEnumerator();
            if (input.MoveNext()) input.Current.Dispose();
        }
        yield break;
    }

    private static IEnumerable<JsonElement> Scans(JsonElement value)
    {
        if (value.ValueKind == JsonValueKind.Object)
        {
            if (value.TryGetProperty("op", out var op) && op.ValueKind == JsonValueKind.String && op.GetString() == "iceberg")
            {
                yield return value;
                yield break;
            }
            foreach (var property in value.EnumerateObject())
                foreach (var scan in Scans(property.Value)) yield return scan;
        }
        else if (value.ValueKind == JsonValueKind.Array)
            foreach (var item in value.EnumerateArray())
                foreach (var scan in Scans(item)) yield return scan;
    }
}
