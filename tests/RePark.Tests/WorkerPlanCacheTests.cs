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
    public void ExpandedPlansOwnTheirBytesAndOversizeExpansionKeepsTheLastEntry()
    {
        var cache = new WorkerPlanCache();
        var names = new HashSet<string>();
        var request = JsonNode.Parse("""
            {"plan":{"op":"scan","name":"café","number":1.2500}}
            """)!.AsObject();
        var original = cache.Prepare(request, names, out _);
        JsonObject Tree(int depth) => depth == 0
            ? new() { ["op"] = "ref", ["id"] = "input" }
            : new() { ["op"] = "union", ["left"] = Tree(depth - 1), ["right"] = Tree(depth - 1) };
        var large = new JsonObject
        {
            ["plan"] = Tree(4),
            ["bindings"] = new JsonObject
            {
                ["input"] = new JsonObject { ["op"] = "scan", ["name"] = new string('x', 9000) }
            }
        };
        Assert.True(large.ToJsonString().Length < WorkerPlanCache.MaxRequestBytes);
        var expanded = cache.Prepare(large, names, out bool hit);
        Assert.False(hit);
        Assert.True(expanded.GetRawText().Length > 128 * 1024);
        var same = cache.Prepare(request, names, out hit);
        Assert.True(hit);
        Assert.Equal("1.2500", same.GetProperty("number").GetRawText());
        request["plan"]!["name"] = "different";
        cache.Prepare(request, names, out hit);
        Assert.False(hit);
        Assert.Equal("café", original.GetProperty("name").GetString());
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

    [Fact]
    public void DeepExpandedPlansBeyondDefaultJsonDepth64SucceedAndCache()
    {
        var cache = new WorkerPlanCache();
        var names = new HashSet<string> { "t" };
        // Build a 40-deep plan referencing a 35-deep binding -> expanded depth 75 (> 64, <= 160).
        static JsonObject Nest(int depth, JsonObject leaf)
        {
            var cur = leaf;
            for (int i = 0; i < depth; i++)
                cur = new JsonObject { ["op"] = "limit", ["count"] = 100, ["input"] = cur };
            return cur;
        }
        var request = new JsonObject
        {
            ["plan"] = Nest(40, new JsonObject { ["op"] = "ref", ["id"] = "sub" }),
            ["bindings"] = new JsonObject
            {
                ["sub"] = Nest(35, new JsonObject { ["op"] = "scan", ["name"] = "t" })
            }
        };
        var compiled = cache.Prepare(request, names, out bool hit);
        Assert.False(hit);
        Assert.Equal("limit", compiled.GetProperty("op").GetString());
        var again = cache.Prepare(request, names, out hit);
        Assert.True(hit);
        Assert.Equal("limit", again.GetProperty("op").GetString());
    }
}
