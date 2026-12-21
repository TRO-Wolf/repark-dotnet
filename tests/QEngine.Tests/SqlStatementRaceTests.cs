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

/// <summary>
/// Concurrent target changes between the steps of one statement. Ported from tests that patched NativeCatalog
/// or Session methods to commit a competing change between Python steps.
/// </summary>
public sealed class SqlStatementRaceTests : IDisposable
{
    private static readonly string[] BoundInsert = ["icebergInspect:table", "icebergInspect:snapshot", "analyze", "icebergWriteChecked"];
    private readonly StatementHarness harness = new();

    public SqlStatementRaceTests() => IcebergLocalCatalog.OpenWritable(harness.Root, ["sales"], "lab").CreateNamespace("sales");

    public void Dispose() => harness.Dispose();

    private static StringArray Strings(params string[] values)
    {
        var builder = new StringArray.Builder();
        foreach (var value in values) builder.Append(value);
        return builder.Build();
    }

    private static Int64Array Longs(params long[] values)
    {
        var builder = new Int64Array.Builder();
        foreach (var value in values) builder.Append(value);
        return builder.Build();
    }

    private async Task CreateAsync(string sql) =>
        Assert.Equal("done", (await harness.RunAsync(sql, Guid.NewGuid()))["kind"]!.GetValue<string>());

    private static void AssertConflict(IcebergConflictException error) =>
        // The client raises IcebergConflict for this protocol code.
        Assert.Equal("iceberg_conflict", RequestError.From(error, Guid.NewGuid(), false).Code);

    // Was test_spark_iceberg_alter.py::test_native_stale_bound_alter_conflicts. A competing evolution lands
    // between the head inspection and the statement's own conditional evolution, guarded on the same head.
    [Fact]
    public async Task StaleBoundAlterConflictsAndKeepsOnlyTheConcurrentEvolution()
    {
        await CreateAsync("CREATE TABLE lab.sales.orders USING iceberg AS SELECT CAST(1 AS INT) AS id, "
            + "named_struct('n', CAST(2 AS INT), 'tag', 'p') AS payload, "
            + "array(named_struct('n', CAST(3 AS INT), 'tag', 'i')) AS items, "
            + "map('k', named_struct('n', CAST(4 AS INT), 'tag', 'm')) AS attrs");
        var before = await harness.HeadAsync();
        Assert.Equal(0, before["schema_id"]!.GetValue<int>());
        bool raced = false;
        var recorder = new StatementRecorder
        {
            Before = async request =>
            {
                if (request["action"]!.GetValue<string>() != "icebergEvolve") return;
                raced = true;
                var concurrent = (JsonObject)request.DeepClone();
                concurrent["queryId"] = Guid.NewGuid().ToString();
                concurrent["operationId"] = Guid.NewGuid().ToString();
                concurrent["changes"] = new JsonArray(new JsonObject { ["op"] = "add", ["column"] = "concurrent", ["type"] = "string" });
                await harness.InvokeAsync(concurrent);
            },
        };
        var operation = Guid.NewGuid();
        var error = await Assert.ThrowsAsync<IcebergConflictException>(() =>
            harness.RunAsync("ALTER TABLE lab.sales.orders ADD COLUMN requested STRING", operation, recorder));
        AssertConflict(error);
        Assert.True(raced);
        Assert.Equal(["icebergInspect:table", "icebergEvolve"], recorder.Steps);
        var packet = recorder.Requests[1];
        StatementHarness.AssertJson("""[{"op":"add","column":"requested","type":"string"}]""", packet["changes"]);
        Assert.Equal(operation.ToString(), packet["operationId"]!.GetValue<string>());
        Assert.Equal(before["uuid"]!.GetValue<string>(), packet["expectedTableUuid"]!.GetValue<string>());
        Assert.Equal(before["snapshot_id"]!.GetValue<long>(), packet["expectedSnapshotId"]!.GetValue<long>());
        Assert.Equal(0, packet["expectedSchemaId"]!.GetValue<int>());
        Assert.Equal(["id", "payload", "items", "attrs", "concurrent"], await harness.ColumnsAsync());
        var after = await harness.HeadAsync();
        Assert.Equal(1, after["schema_id"]!.GetValue<int>());
        Assert.Equal(before["snapshot_id"]!.GetValue<long>(), after["snapshot_id"]!.GetValue<long>());
    }

    // Was test_native_iceberg_insert_by_name.py::test_concurrent_target_change_after_source_analysis_is_rejected.
    // The target changes after the SELECT output names are analyzed and before the guarded write.
    [Theory]
    [InlineData("schema", "INTO")]
    [InlineData("spec", "INTO")]
    [InlineData("snapshot", "INTO")]
    [InlineData("schema", "OVERWRITE")]
    [InlineData("spec", "OVERWRITE")]
    [InlineData("snapshot", "OVERWRITE")]
    public async Task InsertByNameRejectsATargetChangedAfterSourceAnalysis(string change, string mode)
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false), new Field("left", Int64Type.Default, true),
            new Field("right", Int64Type.Default, true), new Field("note", StringType.Default, true)], null);
        harness.View("seed", schema, Longs(1), Longs(10), Longs(100), Strings("seed"));
        harness.View("source", schema, Longs(2), Longs(20), Longs(200), Strings("new"));
        await CreateAsync("CREATE TABLE lab.sales.orders USING iceberg AS SELECT * FROM seed");
        var before = await harness.HeadAsync();
        bool mutated = false;
        string[]? mutatedFiles = null;
        var recorder = new StatementRecorder
        {
            After = async request =>
            {
                if (mutated || request["action"]!.GetValue<string>() != "analyze") return;
                mutated = true;
                await harness.ChangeAsync(change, before, "right");
                mutatedFiles = harness.ParquetFiles();
            },
        };
        var operation = Guid.NewGuid();
        var error = await Assert.ThrowsAsync<IcebergConflictException>(() => harness.RunAsync(
            $"INSERT {mode} lab.sales.orders BY NAME SELECT right, id, left, note FROM source", operation, recorder));
        AssertConflict(error);
        Assert.True(mutated);
        // The rejected write was the statement's last request: nothing commits after the rejection.
        Assert.Equal(BoundInsert, recorder.Steps);
        StatementHarness.AssertGuardedOn(recorder.Requests[^1], before, operation, mode == "INTO" ? "append" : "overwrite");
        var after = await harness.HeadAsync();
        Assert.Equal(before["history"]!.AsArray().Count + (change == "snapshot" ? 1 : 0), after["history"]!.AsArray().Count);
        Assert.Equal(change == "snapshot" ? 2 : 1, await harness.RowCountAsync());
        Assert.Equal(mutatedFiles, harness.ParquetFiles());
    }

    // Was test_native_iceberg_sql_writes.py::test_concurrent_target_change_cannot_publish_a_bound_insert, which raced
    // after the target pin inspection ("snapshot"). Racing after the head inspection ("table") instead is caught when
    // the pin is compared with the head, before any source analysis or write; a spec change passes that comparison
    // and is caught by the write's expected spec ID.
    [Theory]
    [InlineData("schema", "snapshot")]
    [InlineData("spec", "snapshot")]
    [InlineData("snapshot", "snapshot")]
    [InlineData("schema", "table")]
    [InlineData("spec", "table")]
    [InlineData("snapshot", "table")]
    public async Task ConcurrentTargetChangeCannotPublishABoundInsert(string change, string inspection)
    {
        var schema = new Schema([new Field("id", Int64Type.Default, true), new Field("value", StringType.Default, true)], null);
        harness.View("source", schema, Longs(1, 2), Strings("one", "two"));
        await CreateAsync("CREATE TABLE lab.sales.orders USING iceberg AS SELECT * FROM source");
        var before = await harness.HeadAsync();
        bool mutated = false;
        var recorder = new StatementRecorder
        {
            After = async request =>
            {
                if (mutated || request["action"]!.GetValue<string>() != "icebergInspect" || request["view"]!.GetValue<string>() != inspection)
                    return;
                mutated = true;
                await harness.ChangeAsync(change, before, "value");
            },
        };
        var operation = Guid.NewGuid();
        var error = await Assert.ThrowsAsync<IcebergConflictException>(() =>
            harness.RunAsync("INSERT INTO lab.sales.orders SELECT * FROM source", operation, recorder));
        AssertConflict(error);
        Assert.True(mutated);
        if (inspection == "table" && change != "spec")
        {
            Assert.Equal("Iceberg target changed while binding SQL INSERT", error.Message);
            Assert.Equal(BoundInsert[..2], recorder.Steps);
        }
        else
        {
            Assert.Equal(BoundInsert, recorder.Steps);
            StatementHarness.AssertGuardedOn(recorder.Requests[^1], before, operation, "append");
        }
        var after = await harness.HeadAsync();
        Assert.Equal(before["history"]!.AsArray().Count + (change == "snapshot" ? 1 : 0), after["history"]!.AsArray().Count);
        Assert.Equal(change == "snapshot" ? 4 : 2, await harness.RowCountAsync());
    }
}
