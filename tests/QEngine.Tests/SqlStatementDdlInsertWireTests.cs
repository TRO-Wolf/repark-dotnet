using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using QEngine.Cli;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

// Wire-level checks for SQL ALTER and INSERT. The Python client used to send each catalog request
// itself, and its tests patched NativeCatalog to record packets or to race between steps. The host
// now sends those requests through SqlStatementTransport, so these tests record, answer or race there.

/// <summary>Records every catalog request one statement sends. It can answer a request or run work around it.</summary>
internal sealed class StatementRecorder
{
    public List<JsonObject> Requests { get; } = [];

    /// <summary>Returns a reply instead of dispatching, or null to dispatch to the real handler.</summary>
    public Func<JsonObject, byte[]?>? Answer { get; init; }

    public Func<JsonObject, Task>? Before { get; init; }

    public Func<JsonObject, Task>? After { get; init; }

    public async Task<byte[]> SendAsync(JsonObject request, CancellationToken token)
    {
        Requests.Add((JsonObject)request.DeepClone());
        if (Answer?.Invoke(request) is { } answered) return answered;
        if (Before is not null) await Before(request);
        var reply = await RequestDispatch.InvokeAsync(request, null, token);
        if (After is not null) await After(request);
        return reply;
    }

    /// <summary>Each request's action, with the view for inspections.</summary>
    public string[] Steps => Requests.Select(request => request["action"]!.GetValue<string>() is "icebergInspect"
        ? "icebergInspect:" + request["view"]!.GetValue<string>()
        : request["action"]!.GetValue<string>()).ToArray();
}

/// <summary>A client session with one local catalog alias, "lab", that may write namespace "sales".</summary>
internal sealed class StatementHarness : IDisposable
{
    private readonly JsonObject views = [];
    private readonly JsonObject sources = [];

    public string Root { get; } = Directory.CreateTempSubdirectory("qengine-statement-wire-").FullName;
    public string Scratch { get; } = Directory.CreateTempSubdirectory("qengine-statement-wire-scratch-").FullName;

    public void Dispose()
    {
        foreach (var path in new[] { Root, Scratch })
            if (Directory.Exists(path)) Directory.Delete(path, true);
    }

    /// <summary>Register a temporary view over an Arrow IPC file, as createDataFrame(...).createOrReplaceTempView did.</summary>
    public void View(string name, Schema schema, params IArrowArray[] columns)
    {
        string path = Path.Combine(Scratch, name + ".arrows");
        using (var batch = new RecordBatch(schema, columns, columns[0].Length))
        using (var file = File.Create(path))
        using (var writer = new ArrowStreamWriter(file, schema))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        sources[name + "_rows"] = path;
        views[name] = new JsonObject { ["op"] = "scan", ["name"] = name + "_rows" };
    }

    public JsonObject Request(string sql, string phase, Guid? operation = null)
    {
        var request = new JsonObject
        {
            ["version"] = 3, ["queryId"] = Guid.NewGuid().ToString(), ["action"] = "sqlStatement", ["phase"] = phase,
            ["plan"] = new JsonObject { ["op"] = "sql", ["text"] = sql, ["views"] = views.DeepClone() },
            ["sources"] = sources.DeepClone(), ["options"] = new JsonObject(),
            ["session"] = new JsonObject
            {
                ["catalogs"] = new JsonArray(new JsonObject
                {
                    ["alias"] = "lab", ["settings"] = new JsonObject { ["root"] = Root, ["catalog"] = "lab", ["logicalPrefix"] = null },
                    ["writeNamespaces"] = new JsonArray("sales"), ["inWorkerEnv"] = true,
                }),
                ["currentCatalog"] = null, ["currentNamespace"] = null,
                ["wapBranch"] = "", ["partitionOverwriteMode"] = "static", ["tempDirectory"] = Scratch,
            },
        };
        if (operation is not null) request["operationId"] = operation.ToString();
        return request;
    }

    /// <summary>
    /// Run a write the way the client does: plan in the worker, then execute with the client's operation ID.
    /// Planning a write must not contact any catalog.
    /// </summary>
    public async Task<JsonObject> RunAsync(string sql, Guid operation, StatementRecorder? recorder = null)
    {
        int sent = recorder?.Requests.Count ?? 0;
        var planned = JsonNode.Parse(await SqlStatementExecutor.RunAsync(Request(sql, "plan"), worker: true, null,
            CancellationToken.None, recorder is null ? null : recorder.SendAsync))!.AsObject();
        Assert.Equal("execute", planned["kind"]!.GetValue<string>());
        Assert.Equal("lab", planned["catalog"]!.GetValue<string>());
        Assert.Equal(sent, recorder?.Requests.Count ?? 0);
        return JsonNode.Parse(await SqlStatementExecutor.RunAsync(Request(sql, "execute", operation), worker: false, null,
            CancellationToken.None, recorder is null ? null : recorder.SendAsync))!.AsObject();
    }

    public async Task<JsonObject> InvokeAsync(JsonObject request) =>
        JsonNode.Parse(await RequestDispatch.InvokeTextAsync(request, null, CancellationToken.None))!.AsObject();

    /// <summary>A catalog request on lab.sales.orders with the client's write settings.</summary>
    public JsonObject OrdersRequest(string action) => new()
    {
        ["version"] = 3, ["action"] = action, ["queryId"] = Guid.NewGuid().ToString(), ["options"] = new JsonObject(),
        ["identifier"] = new JsonArray("sales", "orders"), ["root"] = Root, ["catalog"] = "lab",
        ["writeNamespaces"] = new JsonArray("sales"),
    };

    /// <summary>NativeCatalog.inspect: the table head and its history.</summary>
    public async Task<JsonObject> HeadAsync()
    {
        var request = OrdersRequest("icebergInspect");
        request["view"] = "table";
        return await InvokeAsync(request);
    }

    public async Task<string[]> ColumnsAsync()
    {
        var request = OrdersRequest("icebergInspect");
        request["view"] = "describe";
        return (await InvokeAsync(request))["fields"]!.AsArray().Select(field => field!["name"]!.GetValue<string>()).ToArray();
    }

    public async Task<long> RowCountAsync()
    {
        var table = await new IcebergLocalCatalog(Root, "lab").LoadTableAsync(["sales", "orders"]);
        long rows = 0;
        foreach (var batch in QueryEngine.BindIceberg(table).Read(default))
            using (batch)
                rows += batch.Length;
        return rows;
    }

    public string[] ParquetFiles() =>
        Directory.GetFiles(Root, "*.parquet", SearchOption.AllDirectories).Order(StringComparer.Ordinal).ToArray();

    /// <summary>Commit one concurrent change to lab.sales.orders, guarded on the given head, as the Python race did.</summary>
    public async Task ChangeAsync(string change, JsonObject before, string firstColumn)
    {
        JsonObject request;
        switch (change)
        {
            case "schema":
                request = OrdersRequest("icebergEvolve");
                request["changes"] = new JsonArray(new JsonObject { ["op"] = "move_first", ["column"] = firstColumn });
                break;
            case "spec":
                request = OrdersRequest("icebergPartition");
                request["changes"] = new JsonArray(new JsonObject
                {
                    ["op"] = "add", ["name"] = "id", ["sourceColumn"] = "id", ["transform"] = "identity",
                });
                request["expectedSpecId"] = before["spec_id"]!.DeepClone();
                break;
            default:
                // Another writer appends the source rows, as spark.table("source").writeTo(...).append() did.
                Assert.Equal("done", (await RunAsync("INSERT INTO lab.sales.orders SELECT * FROM source", Guid.NewGuid()))["kind"]!
                    .GetValue<string>());
                return;
        }
        request["operationId"] = Guid.NewGuid().ToString();
        request["expectedTableUuid"] = before["uuid"]!.DeepClone();
        request["expectedSnapshotId"] = before["snapshot_id"]?.DeepClone();
        request["expectedSchemaId"] = before["schema_id"]!.DeepClone();
        await InvokeAsync(request);
    }

    public static void AssertJson(string expected, JsonNode? actual) =>
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(expected), actual), $"Expected {expected} but found {actual?.ToJsonString()}");

    /// <summary>The write must be guarded on exactly the inspected head and carry the client's operation ID.</summary>
    public static void AssertGuardedOn(JsonObject write, JsonObject head, Guid operation, string mode)
    {
        Assert.Equal(operation.ToString(), write["operationId"]!.GetValue<string>());
        Assert.Equal(mode, write["mode"]!.GetValue<string>());
        Assert.Equal(head["uuid"]!.GetValue<string>(), write["expectedTableUuid"]!.GetValue<string>());
        Assert.Equal(head["snapshot_id"]!.GetValue<long>(), write["expectedSnapshotId"]!.GetValue<long>());
        Assert.True(write["requireExpectedSnapshot"]!.GetValue<bool>());
        Assert.Equal(head["schema_id"]!.GetValue<int>(), write["expectedSchemaId"]!.GetValue<int>());
        Assert.Equal(head["spec_id"]!.GetValue<int>(), write["expectedSpecId"]!.GetValue<int>());
        Assert.Null(write["branch"]);
    }
}

/// <summary>
/// ALTER TABLE packets against an answered catalog. Ported from tests/iceberg/test_spark_iceberg_alter.py, whose
/// recorded fixture replaced NativeCatalog.inspect with a fixed head and recorded NativeCatalog.evolve_schema.
/// </summary>
public sealed class SqlStatementAlterWireTests : IDisposable
{
    private const string TableUuid = "c2a116a6-13d6-4f12-9afb-11765ce55bde";
    private const string Head = """
        {"uuid":"c2a116a6-13d6-4f12-9afb-11765ce55bde","snapshot_id":null,"schema_id":7,"spec_id":0,"format_version":2,"history":[],"refs":{}}
        """;

    // The keys NativeCatalog.evolve_schema sent: request envelope, write settings and the conditional change.
    private static readonly string[] EvolveKeys =
    [
        "action", "catalog", "changes", "expectedSchemaId", "expectedSnapshotId", "expectedTableUuid", "identifier",
        "operationId", "options", "queryId", "root", "version", "writeNamespaces",
    ];

    private readonly StatementHarness harness = new();

    public void Dispose() => harness.Dispose();

    /// <summary>Answers the head inspection with a fixed head and each evolution with the receipt the handler returns.</summary>
    private static StatementRecorder AnsweredCatalog() => new()
    {
        Answer = request => request["action"]!.GetValue<string>() switch
        {
            "icebergInspect" when request["view"]?.GetValue<string>() == "table" => Encoding.UTF8.GetBytes(Head),
            "icebergEvolve" => JsonSerializer.SerializeToUtf8Bytes(new IcebergWriteReceipt(
                request["expectedTableUuid"]!.GetValue<string>(), null, Guid.Parse(request["operationId"]!.GetValue<string>()),
                0, false, Kind: "schema"), JsonSerializerOptions.Web),
            _ => throw new InvalidDataException($"Unexpected catalog request {request.ToJsonString()}"),
        },
    };

    private async Task<JsonObject> AlterAsync(string sql, Guid operation, StatementRecorder recorder)
    {
        var outcome = await harness.RunAsync(sql, operation, recorder);
        // An empty eager result: the client builds a zero-column, zero-row frame when no result is returned.
        Assert.Equal("done", outcome["kind"]!.GetValue<string>());
        Assert.False(outcome.ContainsKey("result"));
        return outcome;
    }

    /// <summary>One head inspection of the target, then exactly the packet NativeCatalog.evolve_schema sent.</summary>
    private void AssertOneEvolution(StatementRecorder recorder, Guid operation, string changes)
    {
        Assert.Equal(["icebergInspect:table", "icebergEvolve"], recorder.Steps);
        var inspection = recorder.Requests[0];
        StatementHarness.AssertJson("""["sales","orders"]""", inspection["identifier"]);
        Assert.Equal(harness.Root, inspection["root"]!.GetValue<string>());
        var packet = recorder.Requests[1];
        Assert.Equal(EvolveKeys, packet.Select(entry => entry.Key).Order(StringComparer.Ordinal));
        Assert.Equal(3, packet["version"]!.GetValue<int>());
        StatementHarness.AssertJson("{}", packet["options"]);
        StatementHarness.AssertJson("""["sales","orders"]""", packet["identifier"]);
        Assert.Equal(harness.Root, packet["root"]!.GetValue<string>());
        Assert.Equal("lab", packet["catalog"]!.GetValue<string>());
        StatementHarness.AssertJson("""["sales"]""", packet["writeNamespaces"]);
        StatementHarness.AssertJson(changes, packet["changes"]);
        Assert.Equal(TableUuid, packet["expectedTableUuid"]!.GetValue<string>());
        Assert.Null(packet["expectedSnapshotId"]);
        Assert.Equal(7, packet["expectedSchemaId"]!.GetValue<int>());
        // The commit uses the client's fresh random operation ID, which Python drew with uuid4.
        Assert.Equal(operation.ToString(), packet["operationId"]!.GetValue<string>());
        Assert.Equal(4, operation.Version);
    }

    // Was test_sql_alter_binds_exact_native_packets.
    [Theory]
    [InlineData("ADD COLUMN extra INT", """[{"op":"add","column":"extra","type":"int"}]""")]
    [InlineData("ADD COLUMNS (a BIGINT, b DECIMAL(20, 3))",
        """[{"op":"add","column":"a","type":"long"},{"op":"add","column":"b","type":"decimal(20,3)"}]""")]
    [InlineData("ADD COLUMN (payload.extra STRING)", """[{"op":"add","column":"payload.extra","type":"string"}]""")]
    [InlineData("ADD COLUMNS items.element.extra BOOLEAN", """[{"op":"add","column":"items.element.extra","type":"boolean"}]""")]
    [InlineData("ADD COLUMN attrs.value.`extra name` BINARY", """[{"op":"add","column":"attrs.value.extra name","type":"binary"}]""")]
    [InlineData("RENAME COLUMN `payload`.`old name` TO `new``name`", """[{"op":"rename","column":"payload.old name","to":"new`name"}]""")]
    [InlineData("DROP COLUMN payload.extra", """[{"op":"drop","column":"payload.extra"}]""")]
    [InlineData("ALTER COLUMN items.element.n TYPE LONG", """[{"op":"promote","column":"items.element.n","type":"long"}]""")]
    [InlineData("ALTER COLUMN payload.n FIRST", """[{"op":"move_first","column":"payload.n"}]""")]
    [InlineData("ALTER COLUMN payload.n AFTER tag", """[{"op":"move_after","column":"payload.n","relativeTo":"payload.tag"}]""")]
    [InlineData("ALTER COLUMN attrs.value.n AFTER attrs.value.tag",
        """[{"op":"move_after","column":"attrs.value.n","relativeTo":"attrs.value.tag"}]""")]
    public async Task AlterBindsTheExactNativeEvolvePacket(string clause, string changes)
    {
        var recorder = AnsweredCatalog();
        var operation = Guid.NewGuid();
        await AlterAsync($"ALTER TABLE lab.sales.orders {clause}", operation, recorder);
        AssertOneEvolution(recorder, operation, changes);
    }

    // Was test_spark_primitive_type_spellings.
    [Theory]
    [InlineData("INTEGER", "int")]
    [InlineData("BIGINT", "long")]
    [InlineData("FLOAT", "float")]
    [InlineData("REAL", "float")]
    [InlineData("DOUBLE", "double")]
    [InlineData("BOOL", "boolean")]
    [InlineData("STRING", "string")]
    [InlineData("BINARY", "binary")]
    [InlineData("DATE", "date")]
    [InlineData("TIMESTAMP", "timestamptz")]
    [InlineData("TIMESTAMP_LTZ", "timestamptz")]
    [InlineData("TIMESTAMP_NTZ", "timestamp")]
    [InlineData("DECIMAL", "decimal(10,0)")]
    [InlineData("DEC(12)", "decimal(12,0)")]
    [InlineData("NUMERIC(38, 6)", "decimal(38,6)")]
    public async Task SparkPrimitiveSpellingsBindIcebergTypes(string spelling, string native)
    {
        var recorder = AnsweredCatalog();
        var operation = Guid.NewGuid();
        await AlterAsync($"ALTER TABLE lab.sales.orders ADD COLUMN extra {spelling}", operation, recorder);
        AssertOneEvolution(recorder, operation, $$"""[{"op":"add","column":"extra","type":"{{native}}"}]""");
    }

    // Was test_comments_quoted_segments_fresh_commits_and_empty_eager_result (packet part). The Python test keeps
    // the client part: the text is sent verbatim, each run draws a fresh operation ID, and the result is empty.
    [Fact]
    public async Task CommentsAndQuotedSegmentsBindOnePacketPerFreshCommit()
    {
        const string sql = "-- ALTER TABLE ignored\r\naLtEr /* table */ TABLE `lab`.`sales`.`orders` "
            + "ADD COLUMN `payload`.`semi; -- /* name */` INT; /* tail */";
        const string changes = """[{"op":"add","column":"payload.semi; -- /* name */","type":"int"}]""";
        Guid[] operations = [Guid.NewGuid(), Guid.NewGuid()];
        var packets = new List<JsonObject>();
        foreach (var operation in operations)
        {
            var recorder = AnsweredCatalog();
            await AlterAsync(sql, operation, recorder);
            AssertOneEvolution(recorder, operation, changes);
            packets.Add(recorder.Requests[1]);
        }
        Assert.NotEqual(packets[0]["operationId"]!.GetValue<string>(), packets[1]["operationId"]!.GetValue<string>());
    }
}
