using System.Text;
using System.Text.Json.Nodes;
using QEngine.Cli;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

/// <summary>
/// Which process hosts a statement, what a failed host can leave behind, and how the plan phase keeps to
/// the worker's environment and to reads.
/// </summary>
public sealed class SqlStatementHostSafetyTests : IDisposable
{
    private readonly string lab = Directory.CreateTempSubdirectory("qengine-statement-host-lab-").FullName;
    private readonly string far = Directory.CreateTempSubdirectory("qengine-statement-host-far-").FullName;

    public SqlStatementHostSafetyTests()
    {
        IcebergLocalCatalog.OpenWritable(lab, ["db"], "lab").CreateNamespace("db");
        IcebergLocalCatalog.OpenWritable(far, ["db"], "far").CreateNamespace("db");
    }

    public void Dispose()
    {
        foreach (var path in new[] { lab, far })
            if (Directory.Exists(path)) Directory.Delete(path, true);
    }

    /// <summary>Two catalogs: "lab" shares the worker's environment and "far" has its own host environment.</summary>
    private JsonObject Request(string sql, string phase, Guid? operation = null, bool farInWorkerEnv = false)
    {
        JsonObject Catalog(string alias, string root, bool inWorkerEnv) => new()
        {
            ["alias"] = alias, ["settings"] = new JsonObject { ["root"] = root, ["catalog"] = alias, ["logicalPrefix"] = null },
            ["writeNamespaces"] = new JsonArray("db", "far"), ["inWorkerEnv"] = inWorkerEnv,
        };
        var request = new JsonObject
        {
            ["version"] = 3, ["queryId"] = Guid.NewGuid().ToString(), ["action"] = "sqlStatement", ["phase"] = phase,
            ["plan"] = new JsonObject { ["op"] = "sql", ["text"] = sql, ["views"] = new JsonObject() },
            ["sources"] = new JsonObject(), ["options"] = new JsonObject(),
            ["session"] = new JsonObject
            {
                ["catalogs"] = new JsonArray(Catalog("lab", lab, true), Catalog("far", far, farInWorkerEnv)),
                ["currentCatalog"] = "lab", ["currentNamespace"] = new JsonArray("db"), ["wapBranch"] = "",
                ["partitionOverwriteMode"] = "static", ["tempDirectory"] = lab,
            },
        };
        if (operation is not null) request["operationId"] = operation.ToString();
        return request;
    }

    private static async Task<JsonObject> Run(JsonObject request, bool worker, SqlStatementTransport? transport = null) =>
        JsonNode.Parse(await SqlStatementExecutor.RunAsync(request, worker, null, CancellationToken.None, transport))!.AsObject();

    private static readonly SqlStatementTransport Refuse = (request, _) =>
        throw new InvalidOperationException($"Unexpected catalog request {request["action"]}");

    [Theory]
    [InlineData("INSERT INTO lab.db.t VALUES (1)", true)]
    [InlineData("UPDATE lab.db.t SET id = 1", true)]
    [InlineData("ALTER TABLE lab.db.t ADD COLUMN extra INT", true)]
    [InlineData("CREATE TABLE lab.db.u (id BIGINT) USING iceberg", true)]
    [InlineData("CALL lab.system.rewrite_data_files('db.t')", true)]
    [InlineData("CALL lab.system.rollback_to_snapshot('db.t', 1)", true)]
    [InlineData("CALL system.fast_forward('db.t', 'main', 'dev')", true)]
    [InlineData("DROP TABLE lab.db.t", false)]
    [InlineData("CREATE NAMESPACE lab.more", false)]
    [InlineData("ALTER TABLE lab.db.t RENAME TO lab.db.u", false)]
    [InlineData("CALL lab.system.expire_snapshots('db.t')", false)]
    [InlineData("CALL lab.system.remove_orphan_files('db.t')", false)]
    public async Task PlanSaysWhetherAFailedHostCanBeReconciled(string sql, bool reconcilable)
    {
        // A one-shot plan hands every write to a dedicated host without contacting a catalog.
        var plan = await Run(Request(sql, "plan", Guid.NewGuid()), worker: false, Refuse);
        Assert.Equal("execute", plan["kind"]!.GetValue<string>());
        Assert.Equal(reconcilable, plan["reconcilable"]!.GetValue<bool>());
    }

    [Theory]
    [InlineData("SHOW TABLES IN far.db")]
    [InlineData("DESCRIBE TABLE far.db.t")]
    [InlineData("CALL far.system.ancestors_of('db.t')")]
    public async Task ReadsOutsideTheWorkerEnvironmentRunInTheirHostEvenWithoutAWorker(string sql)
    {
        // The plan request carries the worker's environment whether or not a long-lived worker serves it.
        foreach (bool worker in new[] { true, false })
        {
            var plan = await Run(Request(sql, "plan"), worker, Refuse);
            Assert.Equal("execute", plan["kind"]!.GetValue<string>());
            Assert.Equal("far", plan["catalog"]!.GetValue<string>());
            Assert.False(plan["reconcilable"]!.GetValue<bool>());
        }
    }

    [Fact]
    public async Task QueriesOutsideTheWorkerEnvironmentNameTheirCatalogEvenWithoutAWorker()
    {
        foreach (bool worker in new[] { true, false })
        {
            var request = Request("SELECT * FROM far.db.t", "plan");
            request["queryOnly"] = true;
            var plan = await Run(request, worker, Refuse);
            Assert.Equal("query", plan["kind"]!.GetValue<string>());
            Assert.Null(plan["plan"]);
            Assert.Equal("far", plan["catalog"]!.GetValue<string>());
        }
    }

    [Theory]
    // A two-part name resolves against the current catalog even when its first part names another catalog.
    [InlineData("INSERT INTO far.t VALUES (1)", "lab")]
    [InlineData("DROP TABLE far.t", "lab")]
    [InlineData("INSERT INTO far.db.t VALUES (1)", "far")]
    [InlineData("INSERT INTO t VALUES (1)", "lab")]
    // A CALL's table argument names its own catalog; otherwise the CALL's catalog applies.
    [InlineData("CALL lab.system.rewrite_data_files('far.db.t')", "far")]
    [InlineData("CALL far.system.rewrite_data_files('db.t')", "far")]
    [InlineData("CALL system.rewrite_data_files('db.t')", "lab")]
    // A namespace's first part names a catalog from two parts.
    [InlineData("CREATE NAMESPACE far.more", "far")]
    [InlineData("CREATE NAMESPACE more", "lab")]
    public async Task HostEnvironmentIsTheResolvedTargetCatalogs(string sql, string alias)
    {
        var plan = await Run(Request(sql, "plan", Guid.NewGuid()), worker: false, Refuse);
        Assert.Equal(alias, plan["catalog"]!.GetValue<string>());
    }

    [Theory]
    [InlineData("CALL lab.system.rewrite_data_files(table => 'db.t')")]
    [InlineData("CALL lab.system.rollback_to_snapshot('db.t', 1)")]
    [InlineData("CALL lab.system.set_current_snapshot('db.t', 1)")]
    [InlineData("CALL lab.system.rollback_to_timestamp('db.t', 1700000000000)")]
    [InlineData("CALL lab.system.cherrypick_snapshot('db.t', 1)")]
    [InlineData("CALL system.fast_forward('db.t', 'main', 'dev')")]
    public async Task FenceCoversCallProceduresThatCommit(string sql)
    {
        var operation = Guid.NewGuid();
        var recorder = new StatementRecorder { Answer = _ => Encoding.UTF8.GetBytes("{}") };
        await Run(Request(sql, "fence", operation), worker: false, recorder.SendAsync);
        var fence = Assert.Single(recorder.Requests);
        Assert.Equal("icebergFence", fence["action"]!.GetValue<string>());
        Assert.Equal(operation.ToString(), fence["operationId"]!.GetValue<string>());
        Assert.Equal(lab, fence["root"]!.GetValue<string>());
        Assert.Equal(["db", "t"], fence["identifier"]!.AsArray().Select(part => part!.GetValue<string>()));
    }

    [Theory]
    [InlineData("CALL lab.system.expire_snapshots('db.t')")]
    [InlineData("CALL lab.system.ancestors_of('db.t')")]
    [InlineData("DROP TABLE lab.db.t")]
    public async Task FenceSendsNothingForStatementsWithoutOperationIds(string sql)
    {
        var recorder = new StatementRecorder { Answer = _ => Encoding.UTF8.GetBytes("{}") };
        await Run(Request(sql, "fence", Guid.NewGuid()), worker: false, recorder.SendAsync);
        Assert.Empty(recorder.Requests);
    }

    [Theory]
    [InlineData("icebergInspect", null, false)]
    [InlineData("icebergPin", null, false)]
    [InlineData("icebergMetadataTable", null, false)]
    [InlineData("icebergRemoteCatalog", null, false)]
    [InlineData("analyze", null, false)]
    [InlineData("icebergWriteChecked", null, true)]
    [InlineData("icebergRowMutation", null, true)]
    [InlineData("icebergDropTable", null, true)]
    [InlineData("icebergFence", null, true)]
    [InlineData("icebergRemoteCatalog", "writeNamespaces", true)]
    [InlineData("icebergInspect", "operationId", true)]
    public void PlanDispatchesOnlyReads(string action, string? extra, bool rejected)
    {
        var request = new JsonObject { ["action"] = action };
        if (extra is not null) request[extra] = extra == "writeNamespaces" ? new JsonArray("db") : Guid.NewGuid().ToString();
        if (rejected) Assert.Throws<InvalidOperationException>(() => SqlStatementExecutor.RequirePlanAction(request));
        else Assert.Same(request, SqlStatementExecutor.RequirePlanAction(request));
    }

    [Fact]
    public async Task WorkerPlansOfReadOnlyStatementsStayWithinThePlanActions()
    {
        var operation = Guid.NewGuid();
        await Run(Request("CREATE TABLE lab.db.t (id BIGINT) USING iceberg", "execute", operation), worker: false);
        await Run(Request("INSERT INTO lab.db.t VALUES (1)", "execute", Guid.NewGuid()), worker: false);
        var recorder = new StatementRecorder();
        foreach (var sql in new[]
        {
            "SHOW TABLES IN lab.db", "DESCRIBE TABLE EXTENDED t", "SHOW TBLPROPERTIES t", "SHOW PARTITIONS t",
            "CALL system.ancestors_of('db.t')", "SHOW NAMESPACES IN lab", "USE lab.db", "SELECT * FROM lab.db.t.snapshots",
        })
            Assert.NotEqual("execute", (await Run(Request(sql, "plan"), worker: true, recorder.SendAsync))["kind"]!.GetValue<string>());
        Assert.NotEmpty(recorder.Requests);
        Assert.All(recorder.Requests, request => SqlStatementExecutor.RequirePlanAction(request));
    }
}

/// <summary>CALL timestamps accept ISO-8601 and epoch milliseconds only, as datetime.fromisoformat did.</summary>
public sealed class SqlStatementTimestampTests
{
    [Theory]
    [InlineData("1704153600000", 1704153600000L)]
    [InlineData("-5", -5L)]
    [InlineData("2024-01-02", 1704153600000L)]
    [InlineData("2024-01-02 10:00", 1704189600000L)]
    [InlineData("2024-01-02T10", 1704189600000L)]
    [InlineData("2024-01-02T10:00:00", 1704189600000L)]
    [InlineData("2024-01-02T10:00:00.5Z", 1704189600500L)]
    [InlineData("2024-01-02T10:00:00.123456", 1704189600123L)]
    [InlineData("2024-01-02T15:00:00+05:00", 1704189600000L)]
    [InlineData(" 2024-01-02T10:00:00z ", 1704189600000L)]
    public void AcceptsIsoTimestampsAndEpochMilliseconds(string text, long expected) =>
        Assert.Equal(expected, SqlStatementParser.IsoToEpochMs(text));

    [Theory]
    [InlineData("10:00")]
    [InlineData("1/2/2024")]
    [InlineData("2/1/2024 10:00")]
    [InlineData("Jan 2 2024")]
    [InlineData("2 January 2024")]
    [InlineData("2024-1-2")]
    [InlineData("2024/01/02")]
    [InlineData("Tuesday")]
    [InlineData("")]
    public void RejectsCultureDependentAndPartialTimestamps(string text)
    {
        var error = Assert.Throws<SqlStatementException>(() => SqlStatementParser.IsoToEpochMs(text));
        Assert.StartsWith("Invalid isoformat string", error.Message);
    }

    [Fact]
    public void RejectsAmbiguousTimestampLiteralsInCalls()
    {
        var error = Assert.Throws<SqlStatementException>(() =>
            SqlStatementParser.Parse("CALL lab.system.expire_snapshots('db.t', TIMESTAMP '1/2/2024')"));
        Assert.StartsWith("Invalid isoformat string", error.Message);
    }
}
