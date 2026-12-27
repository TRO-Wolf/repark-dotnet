using System.Text.Json.Nodes;
using RePark.Cli;
using Xunit;

namespace RePark.Tests;

public sealed class WorkerPlanCacheTests
{
    [Fact]
    public void CacheSeparatesNumericLexemesBindingsAndEscapedSourceNames()
    {
        var cache = new WorkerPlanCache();
        var request = JsonNode.Parse("""
            {"plan":{"op":"ref","id":"x"},"bindings":{"x":{"op":"scan","name":"a,b"},"n":1}}
            """)!.AsObject();
        var parquet = new HashSet<string> { "a,b" };
        Assert.Equal("parquet", cache.Prepare(request, parquet, out bool hit).GetProperty("op").GetString());
        Assert.False(hit);
        cache.Prepare(request, parquet, out hit);
        Assert.True(hit);
        request["bindings"]!["n"] = JsonNode.Parse("1.0");
        cache.Prepare(request, parquet, out hit);
        Assert.False(hit);
        var separate = new HashSet<string> { "a", "b" };
        Assert.Equal("scan", cache.Prepare(request, separate, out hit).GetProperty("op").GetString());
        Assert.False(hit);
        request["bindings"]!["x"]!["name"] = "b";
        Assert.Equal("parquet", cache.Prepare(request, separate, out hit).GetProperty("op").GetString());
        Assert.False(hit);
    }

    [Fact]
    public void RejectedOrOversizeRequestsDoNotReplaceAnExistingEntry()
    {
        var cache = new WorkerPlanCache();
        var names = new HashSet<string>();
        const string sql = "SELECT k FROM t";
        var request = new JsonObject { ["sql"] = sql };
        cache.Prepare(request, names, out _);
        request["plan"] = null;
        Assert.Throws<ArgumentException>(() => cache.Prepare(request, names, out _));
        request.Remove("plan");
        request["sql"] = new string(' ', WorkerPlanCache.MaxRequestBytes) + sql;
        cache.Prepare(request, names, out bool hit);
        Assert.False(hit);
        request["sql"] = sql;
        cache.Prepare(request, names, out hit);
        Assert.True(hit);
    }
}
