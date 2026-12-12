using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;

namespace QEngine.Cli;

internal static class IcebergRemoteRequests
{
    internal static IcebergRemoteReadContext Open(JsonObject request, out string[] identifier)
    {
        var config = request["remote"]?.Deserialize<JsonElement>() ?? throw new ArgumentException("Missing remote Iceberg settings.");
        identifier = request["identifier"]?.Deserialize<string[]>() ?? throw new ArgumentException("Missing Iceberg identifier.");
        return IcebergRemoteReadFactory.Open(IcebergRemoteReadFactory.Parse(config));
    }

    internal static async Task<string> ReadAsync(JsonObject request, CancellationToken token)
    {
        using var context = Open(request, out var identifier);
        string? view = request["view"]?.GetValue<string>();
        if (view == "tables")
        {
            using var catalog = await context.ConnectCatalogAsync(token);
            var names = new List<string>();
            long bytes = 0;
            await foreach (var table in catalog.ListTablesAsync(identifier, cancellationToken: token))
            {
                bytes += 128L + table.Name.Length * 2L;
                if (names.Count >= 10_000 || bytes > 16L << 20) throw new InvalidDataException("Remote table listing exceeds its response admission limit.");
                names.Add(table.Name);
            }
            return JsonSerializer.Serialize(names);
        }
        IcebergTable tableMetadata;
        try { tableMetadata = await context.LoadTableAsync(identifier, token); }
        catch (KeyNotFoundException) when (view == "exists") { return "false"; }
        if (view == "exists") return "true";
        if (view == "proof")
            return await IcebergSnapshotProof.ReadAsync(tableMetadata, request["snapshotId"]!.GetValue<long>(), token);
        if (request["action"]?.GetValue<string>() == "icebergInspect" && view != "plan")
            return IcebergInspectionResponse.Render(tableMetadata.Metadata, request);
        var pin = IcebergScanPin.Create(tableMetadata, request["snapshotId"]?.GetValue<long>(), request["reference"]?.GetValue<string>(),
            request["asOfTimestampMs"]?.GetValue<long>(), request["referenceType"]?.GetValue<string>());
        if (request["appendRange"] is not null) throw new NotSupportedException("Remote incremental append requests are not qualified by this read profile.");
        if (view == "plan")
        {
            var estimate = await NativeIcebergScan.EstimateAsync(tableMetadata, pin, request["columns"]?.Deserialize<string[]>(),
                request["predicate"]?.Deserialize<JsonElement>(), request["options"]?["maxMemoryBytes"]?.GetValue<long>() ?? 64L << 20, token);
            return JsonSerializer.Serialize(estimate, JsonSerializerOptions.Web);
        }
        return JsonSerializer.Serialize(pin, JsonSerializerOptions.Web);
    }
}
