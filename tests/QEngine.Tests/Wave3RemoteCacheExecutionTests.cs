using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using QEngine.Cli;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class Wave3RemoteCacheExecutionTests
{
    [Fact]
    public async Task CachedRemoteLoopback_WarmScanEliminatesAllS3HttpAndSeesExternalCommitsImmediately()
    {
        using var cache = new IcebergRemoteCache(new(Enabled: true, MaxMemoryBytes: 32L << 20,
            ValidationMode: IcebergCacheValidationMode.Immutable, CatalogHeadTtlSeconds: 0));
        await using var fixture = await RemoteIcebergLoopback.CreateAsync(remote: true, cache: cache, principalScope: "test-user-1");

        // Cold query #1
        var coldScan = await QueryEngine.BindIcebergAsync(fixture.Catalog, ["ns", "table"], new(BatchSize: 2) { RemoteCache = cache });
        var coldRows = ReadRows(coldScan);
        Assert.Equal(Expected("current"), coldRows);
        Assert.True(fixture.ScratchEmpty);
        Assert.Equal(0, fixture.RemoteFiles!.ReservedScratchBytes);

        int s3AfterCold = fixture.S3.Requests.Count;
        int restConfigAfterCold = fixture.Rest.Requests.Count(r => r.Target.Split('?')[0] == "/v1/config");
        int restLoadAfterCold = fixture.Rest.Requests.Count(r => r.Target == "/v1/catalog/namespaces/ns/tables/table");
        Assert.True(s3AfterCold > 0);
        Assert.Equal(1, restConfigAfterCold);
        Assert.Equal(1, restLoadAfterCold);

        // Warm query #2 using a brand-new IcebergRestCatalog sharing the worker RAM cache
        using (var warmCatalog = await IcebergRestCatalog.CreateAsync(fixture.Rest.Endpoint, fixture.Files, new()
        {
            BearerTokenProvider = _ => ValueTask.FromResult<string?>("catalog-scope-fixture-token"),
            RemoteCache = cache,
            PrincipalScopeHash = "test-user-1"
        }))
        {
            var warmScan = await QueryEngine.BindIcebergAsync(warmCatalog, ["ns", "table"], new(BatchSize: 2) { RemoteCache = cache });
            var warmRows = ReadRows(warmScan);
            Assert.Equal(coldRows, warmRows);
        }

        // Warm scan did 0 new /v1/config calls, 1 live catalog head check, and 0 new S3 requests!
        Assert.Equal(1, fixture.Rest.Requests.Count(r => r.Target.Split('?')[0] == "/v1/config"));
        Assert.Equal(2, fixture.Rest.Requests.Count(r => r.Target == "/v1/catalog/namespaces/ns/tables/table"));
        Assert.Equal(s3AfterCold, fixture.S3.Requests.Count);
        Assert.True(fixture.ScratchEmpty);
        Assert.Equal(0, fixture.RemoteFiles!.ReservedScratchBytes);
        var stats = cache.GetStats();
        Assert.True(stats.RamHits > 0);
        Assert.True(stats.BytesFromRam > 0);

        // External commit changes HeadVersion -> immediately observed because CatalogHeadTtlSeconds == 0!
        fixture.HeadVersion = 2;
        var evolvedScan = await QueryEngine.BindIcebergAsync(fixture.Catalog, ["ns", "table"], new(BatchSize: 2) { RemoteCache = cache });
        Assert.Equal(Expected("historical"), ReadRows(evolvedScan));
        Assert.True(fixture.ScratchEmpty);
    }

    [Fact]
    public async Task WorkerCacheControl_ConfigureStatsAndClearOverRequestDispatch()
    {
        using var remoteCache = new IcebergRemoteCache();

        async Task<JsonElement> SendAsync(JsonObject body)
        {
            body["version"] = 3;
            body["queryId"] = Guid.NewGuid().ToString("D");
            body["action"] = "icebergCacheControl";
            using var input = new MemoryStream();
            using var output = new MemoryStream();
            using var deadline = new CancellationTokenSource();
            await RequestDispatch.Execute(body, input, output, RequestMode.Worker,
                Guid.Parse(body["queryId"]!.GetValue<string>()), CancellationToken.None, deadline,
                remoteCache: remoteCache);
            return JsonDocument.Parse(Encoding.UTF8.GetString(output.ToArray())).RootElement.Clone();
        }

        var initial = await SendAsync(new JsonObject { ["op"] = "stats" });
        Assert.False(initial.GetProperty("enabled").GetBoolean());

        var configured = await SendAsync(new JsonObject
        {
            ["op"] = "configure",
            ["enabled"] = true,
            ["maxMemoryBytes"] = 16L << 20,
            ["validationMode"] = "etag",
            ["catalogHeadTtlSeconds"] = 15
        });
        Assert.True(configured.GetProperty("enabled").GetBoolean());
        Assert.Equal(16L << 20, configured.GetProperty("maxRamBytes").GetInt64());
        Assert.Equal(IcebergCacheValidationMode.ETag, remoteCache.Options.ValidationMode);
        Assert.Equal(15, remoteCache.Options.CatalogHeadTtlSeconds);

        remoteCache.SetBytes("k1", new byte[128], persistToDisk: false);
        Assert.True(remoteCache.GetStats().RamEntries > 0);

        var cleared = await SendAsync(new JsonObject { ["op"] = "clear" });
        Assert.Equal(0, cleared.GetProperty("ramEntries").GetInt32());
    }

    private static (int, string?)[] Expected(string section)
    {
        using var expected = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(RemoteIcebergLoopback.Fixture, "expected.json")));
        return expected.RootElement.GetProperty(section).GetProperty("orderedRows").EnumerateArray()
            .Select(row => (row[0].GetInt32(), row[1].GetString())).ToArray();
    }

    private static (int, string?)[] ReadRows(Relation scan)
    {
        var rows = new List<(int, string?)>();
        foreach (var batch in scan.Read(default))
        {
            using (batch)
            {
                var ids = (Int32Array)batch.Column(0);
                var vals = (StringArray)batch.Column(1);
                for (int i = 0; i < batch.Length; i++)
                    rows.Add((ids.GetValue(i)!.Value, vals.GetString(i)));
            }
        }
        return rows.OrderBy(r => r.Item1).ThenBy(r => r.Item2, StringComparer.Ordinal).ToArray();
    }
}
