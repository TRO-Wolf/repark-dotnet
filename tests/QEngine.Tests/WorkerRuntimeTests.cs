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

    private static async Task<JsonDocument> Read(RequestMode mode = RequestMode.Worker, int version = 3)
    {
        using var output = new MemoryStream();
        using var deadline = new CancellationTokenSource();
        var request = new JsonObject { ["version"] = version, ["action"] = "workerRuntime" };
        await RequestDispatch.Execute(request, Stream.Null, output, mode, Guid.NewGuid(), default, deadline);
        return JsonDocument.Parse(output.ToArray());
    }
}
