using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;
using Xunit.Abstractions;

namespace QEngine.Tests;

public sealed class AliasPlanningTests(ITestOutputHelper output)
{
    [Fact]
    public void ExtraExpressionPropertiesStillValidateNestedWindows()
    {
        string path = Path.GetTempFileName();
        try
        {
            var schema = new Schema([new Field("value", Int64Type.Default, false)], null);
            using (var writer = new ArrowStreamWriter(File.Create(path), schema))
            { writer.WriteStart(); writer.WriteEnd(); }
            var plan = JsonSerializer.SerializeToElement(new
            {
                op = "project", input = new { op = "scan", name = "t" },
                columns = new[] { new { name = "alias", expr = new
                {
                    col = "value", ignored = new { window = new { fn = "row_number", partition = new[] { "missing" },
                        order = new[] { new { column = "value", descending = false, nullsFirst = true } } } }
                } } }
            });
            Assert.Contains("missing", Assert.Throws<ArgumentException>(() => QueryEngine.Bind(plan,
                new Dictionary<string, string> { ["t"] = path }, new())).Message);
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public void RepeatedAliasPlanningKeepsManagedWorkBounded()
    {
        string path = Path.GetTempFileName();
        try
        {
            var payload = new StructType([new Field("value", Int64Type.Default, true),
                new Field("unused", Int64Type.Default, true)]);
            var schema = new Schema([new Field("id", Int64Type.Default, false),
                new Field("left", payload, true), new Field("right", payload, true)], null);
            using (var writer = new ArrowStreamWriter(File.Create(path), schema))
            { writer.WriteStart(); writer.WriteEnd(); }
            JsonNode plan = new JsonObject { ["op"] = "scan", ["name"] = "t" };
            string left = "left", right = "right";
            for (int stage = 0; stage < 8; stage++)
            {
                string nextLeft = $"left{stage}", nextRight = $"right{stage}";
                plan = new JsonObject { ["op"] = "project", ["input"] = plan,
                    ["columns"] = new JsonArray(Alias("id", "id"), Alias(nextLeft, left), Alias(nextRight, right)) };
                left = nextLeft; right = nextRight;
            }
            var element = JsonSerializer.SerializeToElement(plan);
            var sources = new Dictionary<string, string> { ["t"] = path };
            var options = new EngineOptions();
            for (int i = 0; i < 10; i++) Bind();
            const int repeats = 100;
            long before = GC.GetAllocatedBytesForCurrentThread(), start = Stopwatch.GetTimestamp();
            for (int i = 0; i < repeats; i++) Bind();
            long allocated = (GC.GetAllocatedBytesForCurrentThread() - before) / repeats;
            double milliseconds = Stopwatch.GetElapsedTime(start).TotalMilliseconds / repeats;
            output.WriteLine($"8 aliases, 3 columns: {allocated:N0} bytes/bind, {milliseconds:F3} ms/bind");
            // The former dispatch repeats recursive generator/window discovery for
            // every plain rename (over 130 KB for this synthetic plan).
            Assert.InRange(allocated, 0, 129_000);

            void Bind()
            {
                var relation = QueryEngine.Bind(element, sources, options);
                Assert.Equal(["id", "left7", "right7"], relation.Schema.FieldsList.Select(field => field.Name));
                Assert.IsType<StructType>(relation.Schema[1].DataType);
            }
        }
        finally { File.Delete(path); }

        static JsonObject Alias(string name, string source) => new()
            { ["name"] = name, ["expr"] = new JsonObject { ["col"] = source } };
    }
}
