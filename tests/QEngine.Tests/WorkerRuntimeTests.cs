using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Cli;
using Xunit;

namespace QEngine.Tests;

public sealed class WorkerRuntimeTests
{
    [Fact]
    public async Task CountersAreProcessTotalsAndNeedNoQueryPlan()
    {
        using var first = await Read();
        using var second = await Read();
        var a = first.RootElement;
        var b = second.RootElement;
        Assert.Equal(Environment.ProcessId, b.GetProperty("workerPid").GetInt32());
        Assert.Equal("process_lifetime", b.GetProperty("scope").GetString());
        foreach (string key in new[] { "compiledMethods", "compiledILBytes", "compilationMilliseconds" })
            CheckTotal("workerJit", key);
        foreach (string key in new[] { "allocatedBytes", "gen0Collections", "gen1Collections", "gen2Collections", "pauseMilliseconds" })
            CheckTotal("workerGc", key);

        void CheckTotal(string category, string key)
        {
            double start = a.GetProperty(category).GetProperty(key).GetDouble();
            double end = b.GetProperty(category).GetProperty(key).GetDouble();
            Assert.True(start >= 0 && end >= start);
        }
    }

    [Fact]
    public async Task RejectsOneShotAndLegacyRequests()
    {
        await Assert.ThrowsAsync<ArgumentException>(() => Read(RequestMode.OneShot));
        await Assert.ThrowsAsync<ArgumentException>(() => Read(RequestMode.Worker, version: 2));
    }

    [Fact]
    public async Task MemorySamplesAreWorkerOnlyAndNeverReleaseImplicitly()
    {
        using var sample = await Read(action: "workerMemory");
        var root = sample.RootElement;
        Assert.Equal(Environment.ProcessId, root.GetProperty("workerPid").GetInt32());
        Assert.Equal("process_snapshot", root.GetProperty("scope").GetString());
        Assert.False(root.GetProperty("releaseUnusedRequested").GetBoolean());
        Assert.Equal(0, root.GetProperty("releaseMilliseconds").GetDouble());
        Assert.True(root.GetProperty("residentBytes").GetInt64() > 0);
        Assert.False(string.IsNullOrEmpty(root.GetProperty("defaultPool").GetProperty("backendName").GetString()));
        await Assert.ThrowsAsync<ArgumentException>(() => Read(RequestMode.OneShot, action: "workerMemory"));
        await Assert.ThrowsAsync<ArgumentException>(() => Read(RequestMode.Duplex, action: "workerMemory"));
        await Assert.ThrowsAsync<ArgumentException>(() => Read(version: 2, action: "workerMemory"));
        await Assert.ThrowsAsync<ArgumentException>(() => Read(action: "workerMemory", release: "true"));
    }

    private static async Task<JsonDocument> Read(RequestMode mode = RequestMode.Worker, int version = 3,
        string action = "workerRuntime", JsonNode? release = null)
    {
        using var output = new MemoryStream();
        using var deadline = new CancellationTokenSource();
        var request = new JsonObject { ["version"] = version, ["action"] = action };
        if (release is not null) request["releaseUnused"] = release;
        await RequestDispatch.Execute(request, Stream.Null, output, mode, Guid.NewGuid(), default, deadline);
        return JsonDocument.Parse(output.ToArray());
    }
}
