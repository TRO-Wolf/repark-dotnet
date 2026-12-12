using System.Text.Json;

namespace QEngine;

public static partial class QueryEngine
{
    private static Relation BindParquetSource(JsonElement input, IReadOnlyDictionary<string, string> sources,
        HashSet<string>? required, Stack<JsonElement> filters, EngineOptions options, IcebergDeletePlan icebergDeletes,
        bool coalesce, bool grouped, IcebergFieldSelection? selection = null, ParquetScan.PreparedSource? prepared = null)
    {
        var path = ParquetSourcePath(input, sources);

        // A later filter must never hide errors raised by an earlier expression.
        JsonElement? first = filters.TryPeek(out var value) ? value : null;
        if (prepared is not null)
            return ParquetScan.Bind(prepared, required, first, options.BatchSize, options.ParquetParallelism, coalesce, grouped, selection);
        return input.GetProperty("op").GetString() == "snapshot" ? ParquetScan.BindSnapshot(path, required, first, options.BatchSize,
                input.TryGetProperty("startFragment", out var start) ? start.GetInt32() : 0,
                input.TryGetProperty("manifestSha256", out var hash) ? hash.GetString() : null,
                options.ParquetParallelism, coalesce, selection)
            : ParquetScan.Bind(path, required, first, options.BatchSize,
                input.TryGetProperty("iceberg", out var attributes) ? icebergDeletes.Register(path, attributes, sources) : null,
                options.ParquetParallelism, coalesce, grouped, selection);
    }

    private static ParquetScan.PreparedSource PrepareParquetSource(JsonElement input, IReadOnlyDictionary<string, string> sources)
    {
        var path = ParquetSourcePath(input, sources);
        return input.GetProperty("op").GetString() == "snapshot"
            ? ParquetScan.PrepareSnapshot(path, input.TryGetProperty("startFragment", out var start) ? start.GetInt32() : 0,
                input.TryGetProperty("manifestSha256", out var hash) ? hash.GetString() : null)
            : ParquetScan.Prepare(path);
    }

    private static string ParquetSourcePath(JsonElement input, IReadOnlyDictionary<string, string> sources)
    {
        var name = input.GetProperty("name").GetString();
        return name is not null && sources.TryGetValue(name, out var path)
            ? path : throw new ArgumentException($"Unknown Parquet table '{name}'.");
    }
}
