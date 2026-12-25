using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using QEngine.Cli;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class SqlStatementParserTests
{
    [Theory]
    [InlineData("SELECT 1", false)]
    [InlineData("  -- note\n  WITH t AS (SELECT 1) SELECT * FROM t", false)]
    [InlineData("VALUES (1)", false)]
    [InlineData("/* lead */ show tables", true)]
    [InlineData("desc t", true)]
    [InlineData("Merge INTO a USING b ON a.k = b.k WHEN MATCHED THEN DELETE", true)]
    [InlineData("CLEAR CACHE", true)]
    public void ClassifiesStatementsByTheirFirstKeyword(string sql, bool statement) =>
        Assert.Equal(statement, SqlStatementParser.IsStatement(sql));

    [Fact]
    public void ParsesCreateTableClausesInAnyOrderAndFoldsTheComment()
    {
        var create = Assert.IsType<CreateTableStatement>(SqlStatementParser.Parse(
            "CREATE TABLE lab.db.t (id BIGINT NOT NULL COMMENT 'key', tags ARRAY<STRING>, at TIMESTAMP_NTZ) " +
            "TBLPROPERTIES ('format-version'='3', 'k'=TRUE) COMMENT 'orders' PARTITIONED BY (bucket(16, id), days(at)) " +
            "USING iceberg WRITE ORDERED BY id DESC NULLS FIRST"));
        Assert.Equal(["lab", "db", "t"], create.Table);
        Assert.Equal(3, create.FormatVersion);
        Assert.Equal("true", create.Properties!["k"]);
        Assert.Equal("orders", create.Properties["comment"]);
        Assert.False(create.Properties.ContainsKey("format-version"));
        var schema = create.Columns!;
        Assert.False(schema.GetFieldByName("id").IsNullable);
        Assert.Equal("key", schema.GetFieldByName("id").Metadata["comment"]);
        Assert.IsType<ListType>(schema.GetFieldByName("tags").DataType);
        Assert.Null(((TimestampType)schema.GetFieldByName("at").DataType).Timezone);
        Assert.Equal([new SqlPartitionField("id_bucket", "id", "bucket[16]"), new SqlPartitionField("at_day", "at", "day")],
            create.Partition!);
        Assert.Equal([new SqlSortField("id", "desc", "nulls-first")], create.WriteOrder!);
        Assert.Null(create.Query);
    }

    [Fact]
    public void KeepsQueryTextWithCommentsBlankedAndOffsetsPreserved()
    {
        const string sql = "CREATE TABLE c.n.t AS /* c */ SELECT 1 AS x -- tail\n";
        var create = Assert.IsType<CreateTableStatement>(SqlStatementParser.Parse(sql));
        Assert.Equal("SELECT 1 AS x        \n", create.Query);
        Assert.Equal(sql.Length - sql.IndexOf("SELECT", StringComparison.Ordinal), create.Query!.Length);
    }

    [Fact]
    public void ParsesInsertWithBranchSuffixAndStaticPartition()
    {
        var insert = Assert.IsType<InsertStatement>(SqlStatementParser.Parse(
            "INSERT OVERWRITE TABLE lab.db.t.branch_dev PARTITION (region = 'east', day = DATE '2026-01-02', n = 7) SELECT a FROM s"));
        Assert.Equal(SqlInsertMode.Overwrite, insert.Mode);
        Assert.Equal(["lab", "db", "t"], insert.Table);
        Assert.Equal("dev", insert.Branch);
        var partition = insert.StaticPartition!;
        Assert.Equal(["region", "day", "n"], partition.Select(p => p.Key));
        Assert.Equal("DATE '2026-01-02'", partition[1].Value.SqlLiteral);
        Assert.Equal(7, partition[2].Value.Value.Integer);
        Assert.Equal("SELECT a FROM s", insert.Query);
    }

    [Fact]
    public void ParsesMergeSourcesAndDefaultAliases()
    {
        var named = Assert.IsType<MergeStatement>(SqlStatementParser.Parse(
            "MERGE INTO lab.db.t USING updates ON t.k = updates.k WHEN MATCHED THEN DELETE;"));
        Assert.Equal("t", named.TargetAlias);
        Assert.Equal("updates", named.SourceAlias);
        Assert.Equal("t.k = updates.k WHEN MATCHED THEN DELETE", named.Clause);
        var query = Assert.IsType<MergeStatement>(SqlStatementParser.Parse(
            "MERGE INTO lab.db.t AS tgt USING (SELECT (1) AS k) s (key) ON tgt.k = s.key WHEN NOT MATCHED THEN INSERT *"));
        Assert.Equal("SELECT (1) AS k", query.SourceQuery);
        Assert.Equal(["key"], query.SourceColumnAliases!);
        Assert.Equal("s", query.SourceAlias);
    }

    [Fact]
    public void ParsesAlterVariants()
    {
        var rename = Assert.IsType<AlterSchemaStatement>(SqlStatementParser.Parse("ALTER TABLE t RENAME COLUMN a.b TO c"));
        Assert.Equal(new SqlSchemaChange("rename", "a.b", To: "c"), rename.Changes.Single());
        var after = Assert.IsType<AlterSchemaStatement>(SqlStatementParser.Parse("ALTER TABLE t ALTER COLUMN s.x AFTER y"));
        Assert.Equal(new SqlSchemaChange("move_after", "s.x", RelativeTo: "s.y"), after.Changes.Single());
        var partition = Assert.IsType<AlterPartitionStatement>(SqlStatementParser.Parse("ALTER TABLE t ADD PARTITION FIELD truncate(4, name) AS short"));
        Assert.Equal(("short", "name", "truncate[4]"), (partition.Name, partition.SourceColumn, partition.Transform));
        var branch = Assert.IsType<AlterRefStatement>(SqlStatementParser.Parse(
            "ALTER TABLE t CREATE OR REPLACE BRANCH dev AS OF VERSION 12 RETAIN 2 DAYS WITH SNAPSHOT RETENTION 3 SNAPSHOTS 4 HOURS"));
        Assert.Equal(SqlRefAction.CreateOrReplace, branch.Action);
        Assert.Equal(12, branch.SnapshotId);
        Assert.Equal(new SqlRefRetention(2 * 86_400_000L, 3, 4 * 3_600_000L), branch.Retention);
        var columnDrop = Assert.IsType<AlterSchemaStatement>(SqlStatementParser.Parse("ALTER TABLE t DROP COLUMN gone"));
        Assert.Equal("drop", columnDrop.Changes.Single().Op);
    }

    [Fact]
    public void ParsesCallArgumentsByPositionAndName()
    {
        var call = Assert.IsType<CallStatement>(SqlStatementParser.Parse(
            "CALL lab.system.expire_snapshots('db.t', older_than => TIMESTAMP '2026-01-01 00:00:00', retain_last => -2, x => NULL)"));
        Assert.Equal("lab", call.Catalog);
        Assert.Equal("expire_snapshots", call.Procedure);
        Assert.Equal("db.t", call.Positional.Single().Text);
        Assert.Equal(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero).ToUnixTimeMilliseconds(), call.Named["older_than"].Integer);
        Assert.Equal(-2, call.Named["retain_last"].Integer);
        Assert.Equal(SqlCallValueKind.Null, call.Named["x"].Kind);
        Assert.False(call.ReadOnly);
        Assert.True(((CallStatement)SqlStatementParser.Parse("CALL system.cache_stats()")).ReadOnly);
    }

    [Theory]
    [InlineData("SHOW FUNCTIONS", SqlStatementError.Unsupported, "Unsupported SHOW clause at SQL offset 5")]
    [InlineData("DROP TABLE t; DROP TABLE u", SqlStatementError.Invalid, "SQL writes accept exactly one statement")]
    [InlineData("CREATE TABLE t /* open", SqlStatementError.Invalid, "Unterminated or nested SQL block comment")]
    [InlineData("CREATE OR REPLACE TABLE IF NOT EXISTS t AS SELECT 1", SqlStatementError.Invalid, "CREATE OR REPLACE TABLE cannot be combined with IF NOT EXISTS")]
    [InlineData("CREATE TABLE t (a INT, a INT)", SqlStatementError.Invalid, "Duplicate column 'a' in CREATE TABLE")]
    [InlineData("CREATE TABLE t (a GEOMETRY)", SqlStatementError.Unsupported, "Unsupported Spark SQL type 'GEOMETRY'")]
    [InlineData("CREATE TABLE t TBLPROPERTIES ('format-version'='4') AS SELECT 1", SqlStatementError.Invalid, "Iceberg format-version property must be '2' or '3'")]
    [InlineData("INSERT INTO t PARTITION (a=1, `a`=2) SELECT 1", SqlStatementError.Invalid, "Duplicate static PARTITION column 'a'")]
    [InlineData("INSERT INTO t PARTITION (a = 1) (b) SELECT 1", SqlStatementError.Invalid, "INSERT static PARTITION cannot be combined with a column list")]
    [InlineData("INSERT INTO t SHOW", SqlStatementError.Unsupported, "Iceberg SQL writes require a native SELECT, WITH, or VALUES query; extra clauses are unsupported")]
    [InlineData("DELETE FROM t AS x LIMIT 1", SqlStatementError.Unsupported, "Unsupported DELETE clause at SQL offset 19")]
    [InlineData("UPDATE t SET", SqlStatementError.Invalid, "UPDATE SET requires assignments")]
    [InlineData("CALL other.thing()", SqlStatementError.Unsupported, "Unsupported CALL procedure 'other.thing'; expected [cat.]system.<proc>")]
    [InlineData("ALTER TABLE t ALTER COLUMN a.b AFTER c.d", SqlStatementError.Invalid, "AFTER must name a sibling column")]
    [InlineData("ALTER TABLE t ADD COLUMN x VARIANT", SqlStatementError.Unsupported, "Unsupported primitive Spark type 'VARIANT'")]
    [InlineData("USE", SqlStatementError.Invalid, "Expected an identifier at SQL offset 3")]
    [InlineData("TRUNCATE TABLE t EXTRA", SqlStatementError.Unsupported, "Unexpected SQL clause at SQL offset 17")]
    public void RejectsMalformedStatementsWithStableCodes(string sql, SqlStatementError kind, string message)
    {
        var error = Assert.Throws<SqlStatementException>(() => SqlStatementParser.Parse(sql));
        Assert.Equal(kind, error.Kind);
        Assert.Equal(message, error.Message);
    }

    [Fact]
    public void AcceptsUpTo1024PartitionFields()
    {
        string fields = string.Join(",", Enumerable.Range(0, 1024).Select(i => $"c{i}"));
        var create = Assert.IsType<CreateTableStatement>(SqlStatementParser.Parse($"CREATE TABLE t PARTITIONED BY ({fields}) AS SELECT 1"));
        Assert.Equal(1024, create.Partition!.Count);
        var error = Assert.Throws<SqlStatementException>(() =>
            SqlStatementParser.Parse($"CREATE TABLE t PARTITIONED BY ({fields},extra) AS SELECT 1"));
        Assert.Contains("1024", error.Message);
    }

    [Fact]
    public void DerivedOperationIdsAreStableDistinctAndKeepTheFirstId()
    {
        var root = Guid.NewGuid();
        Assert.Equal(root, SqlStatementExecutor.DeriveOperation(root, 0));
        var second = SqlStatementExecutor.DeriveOperation(root, 1);
        Assert.Equal(second, SqlStatementExecutor.DeriveOperation(root, 1));
        Assert.NotEqual(root, second);
        Assert.NotEqual(second, SqlStatementExecutor.DeriveOperation(root, 2));
        Assert.NotEqual(second, SqlStatementExecutor.DeriveOperation(Guid.NewGuid(), 1));
    }

    [Fact]
    public void MapsStatementErrorsToStableProtocolCodes()
    {
        Assert.Equal("sql_unsupported", RequestError.From(SqlStatementException.Unsupported("x"), Guid.NewGuid(), false).Code);
        Assert.Equal("permission_denied", RequestError.From(SqlStatementException.Denied("x"), Guid.NewGuid(), false).Code);
        Assert.Equal("sql_not_found", RequestError.From(SqlStatementException.NotFound("x"), Guid.NewGuid(), false).Code);
    }
}

public sealed class SqlStatementExecutorTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-statements-").FullName;
    private readonly string scratch = Directory.CreateTempSubdirectory("qengine-statements-scratch-").FullName;

    public SqlStatementExecutorTests() => IcebergLocalCatalog.OpenWritable(root, ["db"], "lab").CreateNamespace("db");

    public void Dispose()
    {
        foreach (var path in new[] { root, scratch })
            if (Directory.Exists(path)) Directory.Delete(path, true);
    }

    private JsonObject Request(string sql, string phase, string? currentNamespace = null, Guid? operation = null)
    {
        var request = new JsonObject
        {
            ["version"] = 3, ["queryId"] = Guid.NewGuid().ToString(), ["action"] = "sqlStatement", ["phase"] = phase,
            ["plan"] = new JsonObject { ["op"] = "sql", ["text"] = sql, ["views"] = new JsonObject() },
            ["sources"] = new JsonObject(), ["options"] = new JsonObject(),
            ["session"] = new JsonObject
            {
                ["catalogs"] = new JsonArray(new JsonObject
                {
                    ["alias"] = "lab", ["settings"] = new JsonObject { ["root"] = root, ["catalog"] = "lab", ["logicalPrefix"] = null },
                    ["writeNamespaces"] = new JsonArray("db"), ["inWorkerEnv"] = true,
                }),
                ["currentCatalog"] = currentNamespace is null ? null : "lab",
                ["currentNamespace"] = currentNamespace is null ? null : new JsonArray(currentNamespace),
                ["wapBranch"] = "", ["partitionOverwriteMode"] = "static", ["tempDirectory"] = scratch,
            },
        };
        if (operation is not null) request["operationId"] = operation.ToString();
        return request;
    }

    private static async Task<JsonObject> RunAsync(JsonObject request) =>
        JsonNode.Parse(await RequestDispatch.InvokeTextAsync(request, null, CancellationToken.None))!.AsObject();

    private static Table Result(JsonObject reply)
    {
        using var stream = new MemoryStream(Convert.FromBase64String(reply["result"]!.GetValue<string>()));
        using var reader = new ArrowStreamReader(stream);
        var batches = new List<RecordBatch>();
        while (reader.ReadNextRecordBatch() is { } batch) batches.Add(batch);
        return Table.TableFromRecordBatches(reader.Schema, batches);
    }

    [Fact]
    public async Task ExecutesDdlAndDmlAndBindsQueriesThroughTheSameHandlers()
    {
        Assert.Equal("execute", (await RunAsync(Request("CREATE TABLE lab.db.t (id BIGINT, name STRING) USING iceberg", "plan")))["kind"]!.GetValue<string>());
        var op = Guid.NewGuid();
        var created = await RunAsync(Request("CREATE TABLE lab.db.t (id BIGINT, name STRING) USING iceberg", "execute", operation: op));
        Assert.Equal("done", created["kind"]!.GetValue<string>());
        await RunAsync(Request("INSERT INTO t VALUES (2, 'b'), (1, 'a')", "execute", "db", Guid.NewGuid()));

        var shown = Result(await RunAsync(Request("SHOW TABLES IN lab.db", "plan")));
        Assert.Equal(1, shown.RowCount);

        var described = await RunAsync(Request("DESCRIBE TABLE EXTENDED t", "plan", "db"));
        Assert.True(Result(described).RowCount >= 8);

        var query = await RunAsync(Request("SELECT name FROM t WHERE id > 1", "plan", "db"));
        Assert.Equal("query", query["kind"]!.GetValue<string>());
        Assert.Contains("\"op\":\"icebergSource\"", query["plan"]!.ToJsonString());

        var use = await RunAsync(Request("USE lab.db", "plan"));
        Assert.Equal("lab", use["session"]!["currentCatalog"]!.GetValue<string>());

        var replayed = await RunAsync(Request("CREATE TABLE IF NOT EXISTS lab.db.t (id BIGINT) USING iceberg", "execute", operation: Guid.NewGuid()));
        Assert.Null(replayed["result"]);

        Assert.Equal("{}", await RequestDispatch.InvokeTextAsync(
            Request("UPDATE lab.db.t SET name = 'z'", "fence", operation: Guid.NewGuid()), null, CancellationToken.None));
    }

    [Fact]
    public async Task RejectsWritesOutsideTheGrantedNamespaces()
    {
        var error = await Assert.ThrowsAsync<SqlStatementException>(() =>
            RunAsync(Request("CREATE TABLE lab.other.t AS SELECT 1 AS x", "execute", operation: Guid.NewGuid())));
        Assert.Equal(SqlStatementError.PermissionDenied, error.Kind);
        Assert.Equal("Iceberg namespace 'other' is read-only", error.Message);
    }

    [Fact]
    public async Task RejectsExecutionInsideTheWorkerAndCommitIdsOutsideMerge()
    {
        var request = Request("DROP TABLE lab.db.t", "execute", operation: Guid.NewGuid());
        await Assert.ThrowsAsync<ArgumentException>(() => SqlStatementExecutor.RunAsync(request, worker: true, null, CancellationToken.None));
        var plan = Request("DROP TABLE lab.db.t", "plan");
        plan["commitId"] = Guid.NewGuid().ToString();
        var error = await Assert.ThrowsAsync<SqlStatementException>(() => RunAsync(plan));
        Assert.Equal("commit_id and expected_table_uuid are supported only for Iceberg MERGE", error.Message);
    }
}

public sealed class SqlStatementMaintenanceTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-statement-maintenance-").FullName;

    public SqlStatementMaintenanceTests() => IcebergLocalCatalog.OpenWritable(root, ["db"], "lab").CreateNamespace("db");

    public void Dispose()
    {
        if (Directory.Exists(root)) Directory.Delete(root, true);
    }

    private JsonObject Request(string sql) => new()
    {
        ["version"] = 3, ["queryId"] = Guid.NewGuid().ToString(), ["action"] = "sqlStatement", ["phase"] = "execute",
        ["operationId"] = Guid.NewGuid().ToString(),
        ["plan"] = new JsonObject { ["op"] = "sql", ["text"] = sql, ["views"] = new JsonObject() },
        ["sources"] = new JsonObject(), ["options"] = new JsonObject(),
        ["session"] = new JsonObject
        {
            ["catalogs"] = new JsonArray(new JsonObject
            {
                ["alias"] = "lab", ["settings"] = new JsonObject { ["root"] = root, ["catalog"] = "lab", ["logicalPrefix"] = null },
                ["writeNamespaces"] = new JsonArray("db"), ["inWorkerEnv"] = true,
            }),
            ["currentCatalog"] = "lab", ["currentNamespace"] = null, ["wapBranch"] = "", ["partitionOverwriteMode"] = "static",
            ["tempDirectory"] = root,
        },
    };

    /// <summary>Integer arguments built in-process must reach handlers that read 32-bit fields.</summary>
    [Fact]
    public async Task RunsProceduresWhoseHandlersReadThirtyTwoBitFields()
    {
        await RequestDispatch.InvokeTextAsync(Request("CREATE TABLE lab.db.t (id BIGINT) USING iceberg"), null, CancellationToken.None);
        await RequestDispatch.InvokeTextAsync(Request("INSERT INTO lab.db.t VALUES (1)"), null, CancellationToken.None);
        await RequestDispatch.InvokeTextAsync(Request("INSERT INTO lab.db.t VALUES (2)"), null, CancellationToken.None);
        var expired = JsonNode.Parse(await RequestDispatch.InvokeTextAsync(
            Request("CALL lab.system.expire_snapshots(table => 'db.t', retain_last => 5)"), null, CancellationToken.None))!;
        Assert.Equal("done", expired["kind"]!.GetValue<string>());
        var orphans = JsonNode.Parse(await RequestDispatch.InvokeTextAsync(
            Request("CALL lab.system.remove_orphan_files(table => 'db.t', dry_run => true)"), null, CancellationToken.None))!;
        Assert.NotNull(orphans["result"]);
        var ancestors = JsonNode.Parse(await RequestDispatch.InvokeTextAsync(
            Request("CALL system.ancestors_of('db.t')"), null, CancellationToken.None))!;
        Assert.NotNull(ancestors["result"]);
    }
}

public sealed class SqlStatementPreparedCommitTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-statement-prepared-").FullName;

    public SqlStatementPreparedCommitTests() => IcebergLocalCatalog.OpenWritable(root, ["db"], "lab").CreateNamespace("db");

    public void Dispose()
    {
        if (Directory.Exists(root)) Directory.Delete(root, true);
    }

    private JsonObject Request(string sql, string phase, Guid operation) => new()
    {
        ["version"] = 3, ["queryId"] = Guid.NewGuid().ToString(), ["action"] = "sqlStatement", ["phase"] = phase,
        ["operationId"] = operation.ToString(),
        ["plan"] = new JsonObject { ["op"] = "sql", ["text"] = sql, ["views"] = new JsonObject() },
        ["sources"] = new JsonObject(), ["options"] = new JsonObject(),
        ["session"] = new JsonObject
        {
            ["catalogs"] = new JsonArray(new JsonObject
            {
                ["alias"] = "lab", ["settings"] = new JsonObject { ["root"] = root, ["catalog"] = "lab", ["logicalPrefix"] = null },
                ["writeNamespaces"] = new JsonArray("db"), ["inWorkerEnv"] = true,
            }),
            ["currentCatalog"] = "lab", ["currentNamespace"] = new JsonArray("db"), ["wapBranch"] = "",
            ["partitionOverwriteMode"] = "static", ["tempDirectory"] = root,
        },
    };

    private static async Task<JsonObject> Run(JsonObject request, bool worker, SqlStatementTransport? transport = null) =>
        JsonNode.Parse(await SqlStatementExecutor.RunAsync(request, worker, null, CancellationToken.None, transport))!.AsObject();

    [Fact]
    public async Task WorkerPreparesOneGuardedCommitThatTheHostSubmits()
    {
        await Run(Request("CREATE TABLE t (id BIGINT) USING iceberg", "execute", Guid.NewGuid()), worker: false);
        var operation = Guid.NewGuid();
        var submitted = new List<string>();
        SqlStatementTransport record = async (request, token) =>
        {
            submitted.Add(request["action"]!.GetValue<string>());
            return await RequestDispatch.InvokeAsync(request, null, token);
        };
        var plan = await Run(Request("INSERT INTO t VALUES (1), (2)", "plan", operation), worker: true, record);
        Assert.Equal("execute", plan["kind"]!.GetValue<string>());
        var prepared = plan["prepared"]!["request"]!.AsObject();
        Assert.Equal("icebergWriteChecked", prepared["action"]!.GetValue<string>());
        Assert.Equal(operation.ToString(), prepared["operationId"]!.GetValue<string>());
        Assert.DoesNotContain("icebergWriteChecked", submitted);

        var commit = Request("INSERT INTO t VALUES (1), (2)", "commit", operation);
        commit["prepared"] = plan["prepared"]!.DeepClone();
        submitted.Clear();
        var done = await Run(commit, worker: false, record);
        Assert.Equal("done", done["kind"]!.GetValue<string>());
        Assert.Equal(operation.ToString(), done["receipts"]![0]!["operationId"]!.GetValue<string>());
        Assert.Equal(["icebergWriteChecked"], submitted.Where(a => a.StartsWith("iceberg", StringComparison.Ordinal) && a != "icebergInspect"));
        Assert.Single((await IcebergLocalCatalog.OpenWritable(root, ["db"], "lab").LoadTableAsync(["db", "t"])).Metadata.Snapshots);
    }

    [Fact]
    public async Task HostRejectsPreparedCommitsForOtherTablesActionsOrOperations()
    {
        await Run(Request("CREATE TABLE t (id BIGINT) USING iceberg", "execute", Guid.NewGuid()), worker: false);
        await Run(Request("CREATE TABLE u (id BIGINT) USING iceberg", "execute", Guid.NewGuid()), worker: false);
        var operation = Guid.NewGuid();
        var plan = await Run(Request("INSERT INTO t VALUES (1)", "plan", operation), worker: true);

        var otherTable = Request("INSERT INTO u VALUES (1)", "commit", operation);
        otherTable["prepared"] = plan["prepared"]!.DeepClone();
        await Assert.ThrowsAsync<ArgumentException>(() => Run(otherTable, worker: false));

        var otherOperation = Request("INSERT INTO t VALUES (1)", "commit", Guid.NewGuid());
        otherOperation["prepared"] = plan["prepared"]!.DeepClone();
        await Assert.ThrowsAsync<ArgumentException>(() => Run(otherOperation, worker: false));

        var dropped = Request("INSERT INTO t VALUES (1)", "commit", operation);
        dropped["prepared"] = plan["prepared"]!.DeepClone();
        dropped["prepared"]!["request"]!["action"] = "icebergDropTable";
        await Assert.ThrowsAsync<ArgumentException>(() => Run(dropped, worker: false));
        Assert.Empty((await IcebergLocalCatalog.OpenWritable(root, ["db"], "lab").LoadTableAsync(["db", "t"])).Metadata.Snapshots);
    }

    [Fact]
    public async Task CommitUsesTheHostsSessionOptionsNotTheWorkersPerActionSpillDirectory()
    {
        await Run(Request("CREATE TABLE t (id BIGINT) USING iceberg", "execute", Guid.NewGuid()), worker: false);
        string sessionSpill = Directory.CreateDirectory(Path.Combine(root, "spill")).FullName;
        string actionSpill = Directory.CreateDirectory(Path.Combine(sessionSpill, "qengine-action-test")).FullName;
        var operation = Guid.NewGuid();
        var plan = Request("INSERT INTO t VALUES (1)", "plan", operation);
        plan["options"] = new JsonObject { ["spillDirectory"] = actionSpill };
        var prepared = await Run(plan, worker: true);
        Assert.Equal(actionSpill, prepared["prepared"]!["request"]!["options"]!["spillDirectory"]!.GetValue<string>());
        Directory.Delete(actionSpill);
        var commit = Request("INSERT INTO t VALUES (1)", "commit", operation);
        commit["options"] = new JsonObject { ["spillDirectory"] = sessionSpill };
        commit["prepared"] = prepared["prepared"]!.DeepClone();
        Assert.Equal("done", (await Run(commit, worker: false))["kind"]!.GetValue<string>());
    }

    [Theory]
    [InlineData("INTO")]
    [InlineData("OVERWRITE")]
    public async Task StaticPartitionCommitRejectsSpecOnlyChange(string mode)
    {
        await Run(Request("CREATE TABLE t (id BIGINT, region STRING) PARTITIONED BY (region)", "execute", Guid.NewGuid()), false);
        await Run(Request("INSERT INTO t VALUES (1, 'east')", "execute", Guid.NewGuid()), false);
        var operation = Guid.NewGuid();
        string sql = $"INSERT {mode} t PARTITION (region='west') SELECT CAST(9 AS BIGINT)";
        var plan = await Run(Request(sql, "plan", operation), true);
        var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"], "lab");
        var before = (await catalog.LoadTableAsync(["db", "t"])).Metadata;
        Assert.Equal(before.DefaultSpecId, plan["prepared"]!["request"]!["expectedSpecId"]!.GetValue<int>());
        await Run(Request("ALTER TABLE t ADD PARTITION FIELD id", "execute", Guid.NewGuid()), false);
        var commit = Request(sql, "commit", operation);
        commit["prepared"] = plan["prepared"]!.DeepClone();
        await Assert.ThrowsAsync<IcebergConflictException>(() => Run(commit, false));
        var after = (await catalog.LoadTableAsync(["db", "t"])).Metadata;
        Assert.NotEqual(before.DefaultSpecId, after.DefaultSpecId);
        Assert.Equal(before.CurrentSnapshotId, after.CurrentSnapshotId);
        Assert.Equal(before.CurrentSchemaId, after.CurrentSchemaId);
    }

    [Fact]
    public async Task ChangeBetweenPreparationAndCommitConflicts()
    {
        await Run(Request("CREATE TABLE t (id BIGINT) USING iceberg", "execute", Guid.NewGuid()), worker: false);
        var operation = Guid.NewGuid();
        var plan = await Run(Request("INSERT INTO t VALUES (1)", "plan", operation), worker: true);
        await Run(Request("INSERT INTO t VALUES (9)", "execute", Guid.NewGuid()), worker: false);
        var commit = Request("INSERT INTO t VALUES (1)", "commit", operation);
        commit["prepared"] = plan["prepared"]!.DeepClone();
        await Assert.ThrowsAsync<IcebergConflictException>(() => Run(commit, worker: false));
        Assert.Single((await IcebergLocalCatalog.OpenWritable(root, ["db"], "lab").LoadTableAsync(["db", "t"])).Metadata.Snapshots);
    }

    public static TheoryData<string, string> PreparedWrites => new()
    {
        { "DELETE FROM t WHERE id = 1", "icebergRowMutation" },
        { "UPDATE t SET name = 'z' WHERE id = 2", "icebergRowMutation" },
        { "MERGE INTO t USING (SELECT CAST(2 AS BIGINT) AS id, 'm' AS name) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET name = s.name", "icebergRowMutation" },
        { "INSERT OVERWRITE t SELECT 3 AS id, 'c' AS name", "icebergWriteChecked" },
        { "ALTER TABLE t ADD COLUMN extra INT", "icebergEvolve" },
        { "ALTER TABLE t SET TBLPROPERTIES ('k' = 'v')", "icebergProperties" },
    };

    /// <summary>Production writes are prepared in the worker and committed by a dedicated host.</summary>
    [Theory]
    [MemberData(nameof(PreparedWrites))]
    public async Task EachPreparableWriteCommitsThroughTheHost(string sql, string action)
    {
        await Seed();
        var operation = Guid.NewGuid();
        var plan = await Run(Request(sql, "plan", operation), worker: true);
        var prepared = plan["prepared"]!["request"]!.AsObject();
        Assert.Equal(action, prepared["action"]!.GetValue<string>());
        Assert.Equal(operation.ToString(), prepared["operationId"]!.GetValue<string>());
        Assert.True(plan["reconcilable"]!.GetValue<bool>());
        string before = await MetadataLocation();

        var commit = Request(sql, "commit", operation);
        commit["prepared"] = plan["prepared"]!.DeepClone();
        Assert.Equal("done", (await Run(commit, worker: false))["kind"]!.GetValue<string>());
        Assert.NotEqual(before, await MetadataLocation());
    }

    /// <summary>A commit prepared against one table state is rejected if another writer changes the table first.</summary>
    [Theory]
    [MemberData(nameof(PreparedWrites))]
    public async Task EachPreparableWriteConflictsWithAChangeAfterPreparation(string sql, string action)
    {
        await Seed();
        var operation = Guid.NewGuid();
        var plan = await Run(Request(sql, "plan", operation), worker: true);
        Assert.Equal(action, plan["prepared"]!["request"]!["action"]!.GetValue<string>());
        // A competing schema change and a competing append, committed between preparation and commit.
        await Run(Request("ALTER TABLE t ADD COLUMN competing INT", "execute", Guid.NewGuid()), worker: false);
        await Run(Request("INSERT INTO t VALUES (9, 'x', 9)", "execute", Guid.NewGuid()), worker: false);
        string competing = await MetadataLocation();

        var commit = Request(sql, "commit", operation);
        commit["prepared"] = plan["prepared"]!.DeepClone();
        await Assert.ThrowsAsync<IcebergConflictException>(() => Run(commit, worker: false));
        Assert.Equal(competing, await MetadataLocation());
    }

    private async Task Seed()
    {
        await Run(Request("CREATE TABLE t (id BIGINT, name STRING) USING iceberg", "execute", Guid.NewGuid()), worker: false);
        await Run(Request("INSERT INTO t VALUES (1, 'a'), (2, 'b')", "execute", Guid.NewGuid()), worker: false);
    }

    /// <summary>Every commit, including a schema or property change without a snapshot, writes new table metadata.</summary>
    private async Task<string> MetadataLocation() =>
        (await IcebergLocalCatalog.OpenWritable(root, ["db"], "lab").LoadTableAsync(["db", "t"])).MetadataLocation;
}

/// <summary>ALTER rejections happen before any catalog request, in the worker or the dedicated host.</summary>
public sealed class SqlStatementAlterRejectionTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-statement-alter-").FullName;

    public void Dispose()
    {
        if (Directory.Exists(root)) Directory.Delete(root, true);
    }

    private JsonObject Request(string sql, string phase, bool shadowView = false) => new()
    {
        ["version"] = 3, ["queryId"] = Guid.NewGuid().ToString(), ["action"] = "sqlStatement", ["phase"] = phase,
        ["operationId"] = Guid.NewGuid().ToString(),
        ["plan"] = new JsonObject
        {
            ["op"] = "sql", ["text"] = sql,
            ["views"] = shadowView ? new JsonObject { ["lab.sales.orders"] = new JsonObject { ["op"] = "ref", ["id"] = "v0" } } : new JsonObject(),
        },
        ["bindings"] = new JsonObject { ["v0"] = new JsonObject { ["op"] = "oneRow" } },
        ["sources"] = new JsonObject(), ["options"] = new JsonObject(),
        ["session"] = new JsonObject
        {
            ["catalogs"] = new JsonArray(
                Catalog("lab", new JsonObject { ["root"] = root, ["catalog"] = "lab", ["logicalPrefix"] = null }, "sales"),
                Catalog("readonly", new JsonObject { ["root"] = root, ["catalog"] = "readonly", ["logicalPrefix"] = null }),
                Catalog("remote_readonly", new JsonObject { ["remote"] = new JsonObject() })),
            ["currentCatalog"] = null, ["currentNamespace"] = null, ["wapBranch"] = "", ["partitionOverwriteMode"] = "static",
            ["tempDirectory"] = root,
        },
    };

    private static JsonObject Catalog(string alias, JsonObject settings, params string[] grants) => new()
    {
        ["alias"] = alias, ["settings"] = settings, ["inWorkerEnv"] = true,
        ["writeNamespaces"] = new JsonArray(grants.Select(g => (JsonNode?)JsonValue.Create(g)).ToArray()),
    };

    private static async Task<SqlStatementException> Rejects(JsonObject request, bool worker)
    {
        var seen = new List<string>();
        SqlStatementTransport refuse = (sent, _) =>
        {
            seen.Add(sent["action"]!.GetValue<string>());
            throw new InvalidOperationException("A rejected ALTER reached a catalog request.");
        };
        var error = await Assert.ThrowsAsync<SqlStatementException>(() =>
            SqlStatementExecutor.RunAsync(request, worker, null, CancellationToken.None, refuse));
        Assert.Empty(seen);
        return error;
    }

    [Theory]
    [InlineData("ADD COLUMN x INT trailing")]
    [InlineData("ADD COLUMN x INT FIRST")]
    [InlineData("ADD COLUMN x INT AFTER id")]
    [InlineData("ADD COLUMN x INT NOT NULL")]
    [InlineData("ADD COLUMN x INT COMMENT 'text'")]
    [InlineData("ADD COLUMN x INT DEFAULT 0")]
    [InlineData("ADD COLUMN IF NOT EXISTS x INT")]
    [InlineData("ADD COLUMN x INT, y STRING")]
    [InlineData("ADD COLUMNS ()")]
    [InlineData("ADD COLUMNS (x INT,)")]
    [InlineData("ADD COLUMNS (x INT) extra")]
    [InlineData("ADD COLUMN x STRUCT<a:INT>")]
    [InlineData("ADD COLUMN x ARRAY<INT>")]
    [InlineData("ADD COLUMN x MAP<STRING,INT>")]
    [InlineData("ADD COLUMN x VARCHAR(20)")]
    [InlineData("ADD COLUMN x TINYINT")]
    [InlineData("ADD COLUMN x SMALLINT")]
    [InlineData("ADD COLUMN x INTERVAL")]
    [InlineData("ADD COLUMN x UUID")]
    [InlineData("ADD COLUMN x DOUBLE PRECISION")]
    [InlineData("ADD COLUMN x DECIMAL(39,0)")]
    [InlineData("ADD COLUMN x DECIMAL(2,3)")]
    [InlineData("ADD COLUMN x DECIMAL(-1,0)")]
    [InlineData("ADD COLUMN x DECIMAL(10.0,2)")]
    [InlineData("ADD COLUMN x DECIMAL(1e1,2)")]
    [InlineData("ADD COLUMN x DECIMAL(10BD,2)")]
    [InlineData("ADD COLUMN x DECIMAL(10,2,0)")]
    [InlineData("ADD COLUMN x DECIMAL()")]
    [InlineData("ADD COLUMN `payload.extra` INT")]
    [InlineData("ADD COLUMN payload.`` INT")]
    [InlineData("RENAME COLUMN payload.x TO payload.y")]
    [InlineData("RENAME COLUMN payload.x TO `literal.dot`")]
    [InlineData("RENAME COLUMN payload.x TO y extra")]
    [InlineData("DROP COLUMN x, y")]
    [InlineData("DROP COLUMNS (x, y)")]
    [InlineData("DROP COLUMN IF EXISTS x")]
    [InlineData("DROP COLUMN x CASCADE")]
    [InlineData("ALTER COLUMN x TYPE INT FIRST")]
    [InlineData("ALTER COLUMN x TYPE INT AFTER id")]
    [InlineData("ALTER COLUMN x TYPE INT USING x")]
    [InlineData("ALTER COLUMN x SET NOT NULL")]
    [InlineData("ALTER COLUMN x DROP NOT NULL")]
    [InlineData("ALTER COLUMN x COMMENT 'text'")]
    [InlineData("ALTER COLUMN x FIRST extra")]
    [InlineData("ALTER COLUMN x AFTER id extra")]
    [InlineData("ALTER COLUMN payload.x AFTER attrs.value.y")]
    [InlineData("ALTER COLUMN payload.x AFTER `payload.y`")]
    [InlineData("REPLACE COLUMNS (x INT)")]
    [InlineData("RENAME TO")]
    [InlineData("SET LOCATION 's3://bucket/path'")]
    [InlineData("ADD COLUMN x INT; ALTER TABLE lab.sales.orders DROP COLUMN id")]
    [InlineData("ADD COLUMN x INT;;")]
    [InlineData("ADD COLUMN x INT /* unterminated")]
    [InlineData("ADD COLUMN x INT /* nested /* comment */ */")]
    [InlineData("ADD COLUMN x INT @")]
    [InlineData("ADD COLUMN `unterminated INT")]
    public async Task UnsupportedClausesFailInTheParserBeforeAnyCatalogRequest(string clause)
    {
        var error = await Rejects(Request($"ALTER TABLE lab.sales.orders {clause}", "plan"), worker: true);
        Assert.Contains(error.Kind, new[] { SqlStatementError.Invalid, SqlStatementError.Unsupported });
    }

    [Theory]
    [InlineData("temporary", SqlStatementError.Invalid)]
    [InlineData("sales.orders", SqlStatementError.Invalid)]
    [InlineData("unknown.sales.orders", SqlStatementError.Invalid)]
    [InlineData("`lab.sales.orders`", SqlStatementError.Invalid)]
    [InlineData("readonly.sales.orders", SqlStatementError.PermissionDenied)]
    [InlineData("lab.other.orders", SqlStatementError.PermissionDenied)]
    [InlineData("remote_readonly.sales.orders", SqlStatementError.PermissionDenied)]
    public async Task UnauthorizedOrUnresolvedTargetsFailBeforeAnyCatalogRequest(string target, SqlStatementError kind)
    {
        // The dedicated host, and a worker preparing the commit, both reject before any catalog request.
        Assert.Equal(kind, (await Rejects(Request($"ALTER TABLE {target} ADD COLUMN x INT", "execute"), worker: false)).Kind);
        Assert.Equal(kind, (await Rejects(Request($"ALTER TABLE {target} ADD COLUMN x INT", "plan"), worker: true)).Kind);
    }

    [Fact]
    public async Task ATemporaryViewNamedLikeTheTargetIsRejectedBeforeAnyCatalogRequest()
    {
        var error = await Rejects(Request("ALTER TABLE lab.sales.orders ADD COLUMN x INT", "execute", shadowView: true), worker: false);
        Assert.Equal(SqlStatementError.Unsupported, error.Kind);
        Assert.Contains("temporary view", error.Message);
    }
}
