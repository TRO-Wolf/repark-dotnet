using System.Text;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using RePark.Cli;
using RePark.Iceberg;
using Xunit;

namespace RePark.Tests;

/// <summary>
/// The wire packets and ordering guarantees of SQL DELETE, UPDATE and MERGE, observed at the statement
/// transport. These replace Python tests that patched NativeCatalog.inspect, _row_mutation, _receipt and
/// the transport, which the native statement executor no longer calls.
/// </summary>
public sealed class SqlStatementMutationWireTests : IDisposable
{
    private const string Table = "lab.sales.orders";
    private static readonly string[] Name = ["sales", "orders"];
    private const string Upsert = "t.id = s.id WHEN MATCHED THEN UPDATE SET t.value = s.value " +
        "WHEN NOT MATCHED THEN INSERT (id, value) VALUES (s.id, s.value)";
    private const string RowMutationTarget =
        "Iceberg row mutations require a local target or a writable REST, Glue or S3 Tables target on native S3";
    private const string ReadOnly = "Iceberg namespace 'sales' is read-only";
    // RFC 5737 TEST-NET-1 is never routed, so a request that escaped the transport could not reach a catalog.
    private const string Unroutable = "https://192.0.2.1:9";
    private const string SourceView = "source";
    private const string SourceInput = "input_statement_source";

    private readonly string root = Directory.CreateTempSubdirectory("repark-mutation-wire-").FullName;
    private readonly string scratch = Directory.CreateTempSubdirectory("repark-mutation-wire-scratch-").FullName;
    private readonly IcebergLocalCatalog catalog;

    public SqlStatementMutationWireTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["sales"], "lab");
        catalog.CreateNamespace("sales");
    }

    public void Dispose()
    {
        foreach (var path in new[] { root, scratch })
            if (Directory.Exists(path)) Directory.Delete(path, true);
    }

    // ---- Concurrent changes between head inspection and commit ------------------------------

    [Theory]
    [InlineData("snapshot")]
    [InlineData("schema")]
    [InlineData("spec")]
    public async Task DeleteFailsIfBoundTargetChanges(string change)
    {
        await SeedAsync(rows: true);
        var seen = new List<JsonObject>();
        JsonObject? stale = null;
        var transport = RaceAfterHead(seen, async head =>
        {
            stale = head;
            await ExecuteAsync(change switch
            {
                "snapshot" => $"INSERT INTO {Table} VALUES (9, 'later')",
                "schema" => $"ALTER TABLE {Table} ALTER COLUMN value FIRST",
                _ => $"ALTER TABLE {Table} ADD PARTITION FIELD bucket(8, id) AS id_bucket",
            });
        });

        await Assert.ThrowsAsync<IcebergConflictException>(() =>
            RunAsync(Statement($"DELETE FROM {Table} WHERE id >= 2", "execute", [Local("lab", "sales")], Guid.NewGuid()), transport));

        Assert.NotNull(stale);
        int schema = stale!["schema_id"]!.GetValue<int>(), spec = stale["spec_id"]!.GetValue<int>();
        var current = (await catalog.LoadTableAsync(Name)).Metadata;
        Assert.Equal(change == "schema" ? schema + 1 : schema, current.CurrentSchemaId);
        Assert.Equal(change == "spec" ? spec + 1 : spec, current.DefaultSpecId);
        // The host rejected the commit guarded on the stale head: the executor did not re-inspect.
        var mutation = Assert.Single(seen, IsAction("icebergRowMutation"));
        Assert.Equal(stale["uuid"]!.GetValue<string>(), mutation["expectedTableUuid"]!.GetValue<string>());
        Assert.Equal(stale["snapshot_id"]!.GetValue<long>(), mutation["expectedSnapshotId"]!.GetValue<long>());
        Assert.Equal(schema, mutation["expectedSchemaId"]!.GetValue<int>());
        Assert.Equal(spec, mutation["expectedSpecId"]!.GetValue<int>());
        Assert.True(mutation["requireExpectedSnapshot"]!.GetValue<bool>());
        Assert.Single(seen, IsAction("icebergInspect"));
        Assert.Null(catalog.Reconcile(Name, Guid.Parse(mutation["operationId"]!.GetValue<string>())));
        Assert.Equal(change == "snapshot" ? 5 : 4, (await RowsAsync()).Length);
        Assert.Equal(change == "snapshot" ? 2 : 1, current.SnapshotLog.Count);
    }

    [Theory]
    [InlineData("DELETE FROM lab.sales.orders")]
    [InlineData("UPDATE lab.sales.orders SET value = 'stale'")]
    [InlineData("MERGE INTO lab.sales.orders t USING source s ON " + Upsert)]
    public async Task RowMutationsRejectConcurrentAppendToExplicitNullSnapshot(string sql)
    {
        await SeedAsync(rows: false);
        var seen = new List<JsonObject>();
        bool changed = false;
        var transport = RaceAfterHead(seen, async head =>
        {
            Assert.True(head.ContainsKey("snapshot_id"));
            Assert.Null(head["snapshot_id"]);
            changed = true;
            await ExecuteAsync($"INSERT INTO {Table} VALUES (1, 'later')");
        });
        var request = Statement(sql, "execute", [Local("lab", "sales")], Guid.NewGuid());
        var binding = WithSourceView(request, [(1, "stale")]);

        await Assert.ThrowsAsync<IcebergConflictException>(() => RunAsync(request, transport));

        Assert.True(changed);
        var mutation = Assert.Single(seen, IsAction("icebergRowMutation"));
        Assert.True(mutation.ContainsKey("expectedSnapshotId"));
        Assert.Null(mutation["expectedSnapshotId"]);
        Assert.True(mutation["requireExpectedSnapshot"]!.GetValue<bool>());
        if (sql.StartsWith("MERGE", StringComparison.Ordinal)) Assert.True(JsonNode.DeepEquals(binding, mutation["plan"]));
        Assert.Null(catalog.Reconcile(Name, Guid.Parse(mutation["operationId"]!.GetValue<string>())));
        Assert.Equal(new (long?, string?)[] { (1L, "later") }, await RowsAsync());
        Assert.Single((await catalog.LoadTableAsync(Name)).Metadata.SnapshotLog);
    }

    // ---- Exact wire packets ------------------------------------------------------------------

    [Theory]
    [InlineData(null, null, "")]
    [InlineData(42L, null, "")]
    [InlineData(42L, "o", "audit")]
    public async Task DeleteWireHasExactGuardsIncludingNull(long? snapshot, string? alias, string wap)
    {
        string uuid = Guid.NewGuid().ToString();
        var seen = new List<JsonObject>();
        var operation = Guid.NewGuid();
        string qualifier = alias is null ? "" : alias + ".";
        string sql = $"DELETE FROM {Table}{(alias is null ? "" : " AS " + alias)} WHERE {qualifier}id > 2; -- trailing comment";

        var reply = await RunAsync(Statement(sql, "execute", [Local("lab", "sales")], operation, wap), FakeHead(seen, uuid, snapshot, wap));

        Assert.Equal("done", reply["kind"]!.GetValue<string>());
        Assert.Null(reply["result"]);
        Assert.Equal(["icebergInspect", "icebergRowMutation"], seen.Select(r => r["action"]!.GetValue<string>()));
        var packet = seen[1];
        Assert.Equal("delete", packet["mode"]!.GetValue<string>());
        Assert.Equal($"{qualifier}id > 2", packet["predicate"]!.GetValue<string>());
        AssertTargetAlias(packet, alias);
        AssertAbsent(packet, "updateClause", "mergeClause", "sourceAlias", "assignments", "incoming", "mergeRebindTargetSnapshot");
        AssertGuards(packet, uuid, snapshot, operation, wap);
        AssertInertPlan(packet);
    }

    [Theory]
    [InlineData(null, null)]
    [InlineData(42L, null)]
    [InlineData(42L, "o")]
    public async Task UpdateWireContainsOnlyRawClauseInertPlanAndExactGuards(long? snapshot, string? alias)
    {
        string uuid = Guid.NewGuid().ToString();
        var seen = new List<JsonObject>();
        var operation = Guid.NewGuid();
        const string clause = "a = b, b = a /* keep offsets */ WHERE id > 2";
        string target = alias is null ? Table : $"{Table} {alias}";

        var reply = await RunAsync(Statement($"UPDATE {target} SET {clause}; -- tail", "execute", [Local("lab", "sales")], operation),
            FakeHead(seen, uuid, snapshot));

        Assert.Equal("done", reply["kind"]!.GetValue<string>());
        Assert.Null(reply["result"]);
        Assert.Equal(["icebergInspect", "icebergRowMutation"], seen.Select(r => r["action"]!.GetValue<string>()));
        var packet = seen[1];
        Assert.Equal("update", packet["mode"]!.GetValue<string>());
        Assert.Equal(clause.Replace("/* keep offsets */", new string(' ', 18)), packet["updateClause"]!.GetValue<string>());
        AssertTargetAlias(packet, alias);
        AssertAbsent(packet, "predicate", "mergeClause", "sourceAlias", "assignments", "incoming", "mergeRebindTargetSnapshot");
        AssertGuards(packet, uuid, snapshot, operation, "");
        AssertInertPlan(packet);
    }

    [Theory]
    [InlineData(null, "AS")]
    [InlineData(null, "bare")]
    [InlineData(null, "default")]
    [InlineData(42L, "AS")]
    [InlineData(42L, "bare")]
    [InlineData(42L, "default")]
    public async Task MergeWireCarriesUntouchedClauseActualSourceAndExactGuards(long? snapshot, string aliasForm)
    {
        string uuid = Guid.NewGuid().ToString();
        var seen = new List<JsonObject>();
        var operation = Guid.NewGuid();
        var (targetAlias, sourceAlias) = aliasForm == "default" ? ("orders", SourceView) : ("t", "s");
        string keyword = aliasForm == "AS" ? "AS " : "";
        string target = aliasForm == "default" ? Table : $"{Table} {keyword}t";
        string source = aliasForm == "default" ? SourceView : $"{SourceView} {keyword}s";
        string clause = $"{targetAlias}.id = {sourceAlias}.id /* keep this */ WHEN MATCHED THEN DELETE";
        var request = Statement($"/* envelope */ MERGE INTO {target} USING {source} ON {clause}; -- tail", "execute",
            [Local("lab", "sales")], operation);
        var binding = WithSourceView(request, [(1, "incoming")]);

        var reply = await RunAsync(request, FakeHead(seen, uuid, snapshot));

        Assert.Equal("done", reply["kind"]!.GetValue<string>());
        Assert.Null(reply["result"]);
        // A temporary view source is the captured plan itself: nothing is pinned, analyzed or re-planned.
        Assert.Equal(["icebergInspect", "icebergRowMutation"], seen.Select(r => r["action"]!.GetValue<string>()));
        var packet = seen[1];
        Assert.Equal("sqlMerge", packet["mode"]!.GetValue<string>());
        Assert.Equal(clause.Replace("/* keep this */", new string(' ', 15)), packet["mergeClause"]!.GetValue<string>());
        Assert.Equal(targetAlias, packet["targetAlias"]!.GetValue<string>());
        Assert.Equal(sourceAlias, packet["sourceAlias"]!.GetValue<string>());
        AssertAbsent(packet, "predicate", "updateClause", "assignments", "incoming", "mergeRebindTargetSnapshot");
        Assert.True(JsonNode.DeepEquals(binding, packet["plan"]));
        Assert.Equal("project", packet["plan"]!["op"]!.GetValue<string>());
        Assert.True(JsonNode.DeepEquals(request["sources"], packet["sources"]));
        AssertGuards(packet, uuid, snapshot, operation, "");
    }

    // ---- Rejections before any catalog request ------------------------------------------------

    [Theory]
    [InlineData("DELETE FROM lab.sales.orders WHERE missing > 0")]
    [InlineData("UPDATE lab.sales.orders SET missing = 1")]
    [InlineData("MERGE INTO lab.sales.orders t USING missing s ON " + Upsert)]
    [InlineData("MERGE INTO lab.sales.orders t USING (SELECT id, value FROM lab.sales.incoming) s ON " + Upsert)]
    public async Task RowMutationsRequirePermissionBeforeAnyCatalogRequest(string sql)
    {
        // The target table does not exist: any inspection, pin or source analysis would reach the transport.
        await AssertRejectedBeforeAnyRequest(sql, [Local("lab")], SqlStatementError.PermissionDenied, ReadOnly);
    }

    public static TheoryData<string, string> UnsupportedRemoteTargets() => new()
    {
        { "UPDATE remote.sales.orders SET id = 2 WHERE id = 1", "empty" },
        { "MERGE INTO remote.sales.orders t USING missing s ON " + Upsert, "empty" },
        { "UPDATE remote.sales.orders SET id = 1", "restLocalStorage" },
        { "MERGE INTO remote.sales.orders t USING missing s ON " + Upsert, "restLocalStorage" },
        { "UPDATE remote.sales.orders SET id = 1", "glueRemappedS3" },
        { "MERGE INTO remote.sales.orders t USING missing s ON " + Upsert, "glueRemappedS3" },
        { "UPDATE remote.sales.orders SET id = 1", "s3TablesStoragePrefix" },
        { "MERGE INTO remote.sales.orders t USING (SELECT * FROM remote.sales.incoming) s ON " + Upsert, "s3TablesStoragePrefix" },
    };

    [Theory]
    [MemberData(nameof(UnsupportedRemoteTargets))]
    public async Task RemoteRowMutationsRejectUnsupportedTargetsBeforeNetworkOrPlanning(string sql, string remote)
    {
        await AssertRejectedBeforeAnyRequest(sql, [Local("lab", "sales"), Remote("remote", RemoteSettings(remote), "sales")],
            SqlStatementError.Unsupported, RowMutationTarget);
    }

    [Theory]
    [InlineData("UPDATE remote_ro.sales.orders SET id = 2 WHERE id = 1", "empty")]
    [InlineData("DELETE FROM remote_ro.sales.orders WHERE id = 1", "empty")]
    [InlineData("MERGE INTO remote_ro.sales.orders t USING missing s ON " + Upsert, "empty")]
    [InlineData("UPDATE remote_ro.sales.orders SET id = 2 WHERE id = 1", "restS3")]
    [InlineData("DELETE FROM remote_ro.sales.orders WHERE id = 1", "restS3")]
    [InlineData("MERGE INTO remote_ro.sales.orders t USING missing s ON " + Upsert, "restS3")]
    public async Task ReadOnlyRemoteRowMutationsRequirePermissionBeforeNetworkOrPlanning(string sql, string remote)
    {
        await AssertRejectedBeforeAnyRequest(sql, [Remote("remote_ro", RemoteSettings(remote))],
            SqlStatementError.PermissionDenied, ReadOnly);
    }

    [Fact]
    public async Task MergeRejectsAnUnknownSourceCatalogBeforeBindingOrInspection()
    {
        await AssertRejectedBeforeAnyRequest($"MERGE INTO local.sales.orders t USING unknown.sales.incoming s ON {Upsert}",
            [Local("lab"), Local("local", "sales")], SqlStatementError.Invalid, "Unknown catalog 'unknown'");
    }

    [Theory]
    [InlineData("UPDATE lab.sales.orders alias extra SET a = 1")]
    [InlineData("UPDATE lab.sales.orders AS SET a = 1")]
    [InlineData("UPDATE lab.sales.orders SET")]
    [InlineData("UPDATE lab.sales.orders SET a = 1; DELETE FROM lab.sales.orders")]
    [InlineData("UPDATE lab.sales.orders SET a = 1;;")]
    [InlineData("UPDATE lab.sales.orders SET a = 1 /* unterminated")]
    [InlineData("UPDATE lab.sales.orders SET a = 1 /* outer /* nested */ */")]
    [InlineData("UPDATE lab.sales.orders SET value = 'unterminated")]
    [InlineData("UPDATE lab.sales.orders SET a = 1 @")]
    [InlineData("UPDATE `lab.sales.orders` SET a = 1")]
    [InlineData("UPDATE sales.orders SET a = 1")]
    public async Task UpdateEnvelopeRejectionsPrecedeAnyCatalogRequest(string sql)
    {
        var seen = new List<JsonObject>();
        var error = await Rejection(Statement(sql, "plan", [Local("lab", "sales")]), Refuse(seen), worker: true)
            ?? await Rejection(Statement(sql, "execute", [Local("lab", "sales")], Guid.NewGuid()), Refuse(seen), worker: false);
        Assert.NotNull(error);
        Assert.Contains(error!.Kind, new[] { SqlStatementError.Invalid, SqlStatementError.Unsupported });
        Assert.Empty(seen);
    }

    [Theory]
    [InlineData("UPDATE lab.sales.orders SET a = 1", "UPDATE")]
    [InlineData("DELETE FROM lab.sales.orders WHERE a = 1", "DELETE")]
    [InlineData("MERGE INTO lab.sales.orders t USING missing s ON " + Upsert, "MERGE")]
    public async Task TemporaryViewTargetsAreRejectedBeforeAnyCatalogRequest(string sql, string statement)
    {
        var seen = new List<JsonObject>();
        var request = Statement(sql, "execute", [Local("lab", "sales")], Guid.NewGuid());
        request["plan"]!["views"]![Table] = new JsonObject { ["op"] = "oneRow" };
        var error = await Assert.ThrowsAsync<SqlStatementException>(() => RunAsync(request, Refuse(seen)));
        Assert.Equal(SqlStatementError.Unsupported, error.Kind);
        Assert.Equal($"{statement} cannot target a temporary view", error.Message);
        Assert.Empty(seen);
    }

    /// <summary>Control for the rejection tests: a supported remote target does reach the refusing transport first.</summary>
    [Fact]
    public async Task SupportedRemoteUpdateIsCaughtByTheRefusingTransport()
    {
        var seen = new List<JsonObject>();
        var request = Statement("UPDATE remote.sales.orders SET id = 1", "execute",
            [Remote("remote", RemoteSettings("restS3"), "sales")], Guid.NewGuid());
        await Assert.ThrowsAsync<InvalidOperationException>(() => RunAsync(request, Refuse(seen)));
        var first = Assert.Single(seen);
        Assert.Equal("icebergInspect", first["action"]!.GetValue<string>());
        Assert.Equal("table", first["view"]!.GetValue<string>());
        Assert.StartsWith(Unroutable, first["remote"]!["uri"]!.GetValue<string>(), StringComparison.Ordinal);
    }

    // ---- Helpers ------------------------------------------------------------------------------

    private async Task AssertRejectedBeforeAnyRequest(string sql, JsonObject[] catalogs, SqlStatementError kind, string message)
    {
        var seen = new List<JsonObject>();
        // Planning a write names its host without contacting any catalog.
        var plan = await RunAsync(Statement(sql, "plan", catalogs), Refuse(seen), worker: true);
        Assert.Equal("execute", plan["kind"]!.GetValue<string>());
        var error = await Assert.ThrowsAsync<SqlStatementException>(() =>
            RunAsync(Statement(sql, "execute", catalogs, Guid.NewGuid()), Refuse(seen)));
        Assert.Equal(kind, error.Kind);
        Assert.Equal(message, error.Message);
        Assert.Empty(seen);
    }

    private static async Task<SqlStatementException?> Rejection(JsonObject request, SqlStatementTransport transport, bool worker)
    {
        try
        {
            await RunAsync(request, transport, worker);
            return null;
        }
        catch (SqlStatementException error)
        {
            return error;
        }
    }

    private void AssertGuards(JsonObject packet, string uuid, long? snapshot, Guid operation, string wap)
    {
        Assert.Equal(3, packet["version"]!.GetValue<int>());
        Assert.Equal(["sales", "orders"], packet["identifier"]!.AsArray().Select(p => p!.GetValue<string>()));
        Assert.Equal(uuid, packet["expectedTableUuid"]!.GetValue<string>());
        Assert.True(packet.ContainsKey("expectedSnapshotId"));
        Assert.Equal(snapshot, packet["expectedSnapshotId"]?.GetValue<long>());
        Assert.Equal(7, packet["expectedSchemaId"]!.GetValue<int>());
        Assert.Equal(9, packet["expectedSpecId"]!.GetValue<int>());
        Assert.True(packet["requireExpectedSnapshot"]!.GetValue<bool>());
        Assert.Equal(1L << 30, packet["maxStageBytes"]!.GetValue<long>());
        // The first commit carries the client's operation ID, so a retry keeps its identity.
        Assert.Equal(operation.ToString(), packet["operationId"]!.GetValue<string>());
        Assert.Equal(root, packet["root"]!.GetValue<string>());
        Assert.Equal("lab", packet["catalog"]!.GetValue<string>());
        Assert.Equal(["sales"], packet["writeNamespaces"]!.AsArray().Select(p => p!.GetValue<string>()));
        Assert.False(packet.ContainsKey("remote"));
        if (wap.Length == 0) Assert.False(packet.ContainsKey("branch"));
        else Assert.Equal(wap, packet["branch"]!.GetValue<string>());
    }

    private static void AssertInertPlan(JsonObject packet)
    {
        // DELETE and UPDATE have no incoming relation. The host returns before it opens any source or plan.
        Assert.True(JsonNode.DeepEquals(new JsonObject { ["op"] = "oneRow" }, packet["plan"]));
        Assert.True(JsonNode.DeepEquals(new JsonObject(), packet["sources"]));
        Assert.False(packet.ContainsKey("bindings"));
    }

    private static void AssertTargetAlias(JsonObject packet, string? alias)
    {
        if (alias is null) Assert.False(packet.ContainsKey("targetAlias"));
        else Assert.Equal(alias, packet["targetAlias"]!.GetValue<string>());
    }

    private static void AssertAbsent(JsonObject packet, params string[] keys)
    {
        foreach (var key in keys) Assert.False(packet.ContainsKey(key), $"Unexpected {key} in the {packet["mode"]} packet");
    }

    private static Predicate<JsonObject> IsAction(string action) => request => request["action"]?.GetValue<string>() == action;

    private static async Task<JsonObject> RunAsync(JsonObject request, SqlStatementTransport transport, bool worker = false) =>
        JsonNode.Parse(await SqlStatementExecutor.RunAsync(request, worker, null, CancellationToken.None, transport))!.AsObject();

    /// <summary>Run a statement through the real in-process handlers, as a separate client would.</summary>
    private Task ExecuteAsync(string sql) =>
        SqlStatementExecutor.RunAsync(Statement(sql, "execute", [Local("lab", "sales")], Guid.NewGuid()), false, null, CancellationToken.None);

    private async Task SeedAsync(bool rows)
    {
        await ExecuteAsync($"CREATE TABLE {Table} (id BIGINT, value STRING) USING iceberg");
        if (rows)
        {
            await ExecuteAsync($"INSERT INTO {Table} VALUES (CAST(1 AS BIGINT), 'one'), (CAST(2 AS BIGINT), 'two'), (CAST(3 AS BIGINT), 'three'), (CAST(NULL AS BIGINT), 'unknown')");
            Assert.Single((await catalog.LoadTableAsync(Name)).Metadata.SnapshotLog);
        }
    }

    private async Task<(long? Id, string? Value)[]> RowsAsync()
    {
        var rows = new List<(long?, string?)>();
        foreach (var batch in QueryEngine.BindIceberg(await catalog.LoadTableAsync(Name)).Read(default))
        {
            using (batch)
            {
                var ids = (Int64Array)batch.Column(batch.Schema.GetFieldIndex("id"));
                var values = (StringArray)batch.Column(batch.Schema.GetFieldIndex("value"));
                for (int row = 0; row < batch.Length; row++) rows.Add((ids.GetValue(row), values.GetString(row)));
            }
        }
        return rows.OrderBy(r => r.Item1).ThenBy(r => r.Item2, StringComparer.Ordinal).ToArray();
    }

    /// <summary>Forward every request to the real handler. After the first table head is read, apply a concurrent change.</summary>
    private static SqlStatementTransport RaceAfterHead(List<JsonObject> seen, Func<JsonObject, Task> change)
    {
        bool raced = false;
        return async (request, token) =>
        {
            seen.Add((JsonObject)request.DeepClone());
            var reply = await RequestDispatch.InvokeAsync(request, null, token);
            if (!raced && request["action"]?.GetValue<string>() == "icebergInspect" && request["view"]?.GetValue<string>() == "table")
            {
                raced = true;
                await change(JsonNode.Parse(reply)!.AsObject());
            }
            return reply;
        };
    }

    /// <summary>Record and refuse every catalog request.</summary>
    private static SqlStatementTransport Refuse(List<JsonObject> seen) => (request, _) =>
    {
        seen.Add((JsonObject)request.DeepClone());
        throw new InvalidOperationException($"Unexpected {request["action"]} request");
    };

    /// <summary>Answer the head inspection with a fixed revision and acknowledge the row mutation without publishing.</summary>
    private static SqlStatementTransport FakeHead(List<JsonObject> seen, string uuid, long? snapshot, string wap = "") => (request, _) =>
    {
        seen.Add((JsonObject)request.DeepClone());
        string action = request["action"]!.GetValue<string>();
        JsonObject reply;
        if (action == "icebergInspect" && request["view"]?.GetValue<string>() == "table")
        {
            Assert.Equal(["sales", "orders"], request["identifier"]!.AsArray().Select(p => p!.GetValue<string>()));
            var refs = new JsonObject();
            if (!string.IsNullOrEmpty(wap) && snapshot is not null)
                refs[wap] = new JsonObject { ["type"] = "branch", ["snapshot_id"] = snapshot };
            reply = new JsonObject
            {
                ["uuid"] = uuid, ["snapshot_id"] = snapshot, ["schema_id"] = 7, ["spec_id"] = 9, ["format_version"] = 2,
                ["history"] = new JsonArray(), ["refs"] = refs,
            };
        }
        else if (action == "icebergRowMutation")
        {
            reply = new JsonObject
            {
                ["operationId"] = request["operationId"]!.DeepClone(), ["tableUuid"] = uuid, ["snapshotId"] = snapshot,
                ["kind"] = "data", ["rows"] = 0, ["unchanged"] = true, ["replayed"] = false,
            };
        }
        else throw new InvalidOperationException($"Unexpected {action} request");
        return Task.FromResult(Encoding.UTF8.GetBytes(reply.ToJsonString() + "\n"));
    };

    private JsonObject Local(string alias, params string[] grants) => new()
    {
        ["alias"] = alias,
        ["settings"] = new JsonObject { ["root"] = root, ["catalog"] = "lab", ["logicalPrefix"] = null },
        ["writeNamespaces"] = new JsonArray(grants.Select(g => (JsonNode?)JsonValue.Create(g)).ToArray()),
        ["inWorkerEnv"] = true,
    };

    private static JsonObject Remote(string alias, JsonObject remote, params string[] grants) => new()
    {
        ["alias"] = alias,
        ["settings"] = new JsonObject { ["remote"] = remote },
        ["writeNamespaces"] = new JsonArray(grants.Select(g => (JsonNode?)JsonValue.Create(g)).ToArray()),
        ["inWorkerEnv"] = true,
    };

    /// <summary>Remote settings shaped as NativeCatalog.rest, glue and s3_tables build them, all at an unroutable endpoint.</summary>
    private static JsonObject RemoteSettings(string kind) => kind switch
    {
        "empty" => new JsonObject(),
        "restS3" => new JsonObject
        {
            ["uri"] = $"{Unroutable}/iceberg/", ["warehouse"] = "lab",
            ["storage"] = new JsonObject { ["kind"] = "s3", ["region"] = "us-east-1" },
        },
        "restLocalStorage" => new JsonObject
        {
            ["uri"] = $"{Unroutable}/iceberg/", ["warehouse"] = "lab",
            ["storage"] = new JsonObject { ["kind"] = "local", ["warehouse"] = "/nonexistent/warehouse" },
        },
        "glueRemappedS3" => new JsonObject
        {
            ["uri"] = $"{Unroutable}/", ["glueCatalogId"] = "self",
            ["storage"] = new JsonObject { ["kind"] = "s3", ["region"] = "us-east-1", ["logicalPrefix"] = "s3://lab-bucket/warehouse" },
        },
        "s3TablesStoragePrefix" => new JsonObject
        {
            ["uri"] = $"{Unroutable}/iceberg/", ["s3TableBucketArn"] = "arn:aws:s3tables:us-east-1:123456789012:bucket/lab",
            ["requestVendedCredentials"] = true,
            ["storage"] = new JsonObject { ["kind"] = "s3", ["region"] = "us-east-1", ["storagePrefix"] = "s3://lab-bucket/prefix" },
        },
        _ => throw new ArgumentOutOfRangeException(nameof(kind)),
    };

    private static JsonArray Catalogs(JsonObject[] catalogs) =>
        new(catalogs.Select(c => (JsonNode?)c.DeepClone()).ToArray());

    private JsonObject Statement(string sql, string phase, JsonObject[] catalogs, Guid? operation = null, string wap = "")
    {
        var request = new JsonObject
        {
            ["version"] = 3, ["queryId"] = Guid.NewGuid().ToString(), ["action"] = "sqlStatement", ["phase"] = phase,
            ["plan"] = new JsonObject { ["op"] = "sql", ["text"] = sql, ["views"] = new JsonObject() },
            ["sources"] = new JsonObject(), ["options"] = new JsonObject(),
            ["session"] = new JsonObject
            {
                ["catalogs"] = Catalogs(catalogs), ["currentCatalog"] = null, ["currentNamespace"] = null,
                ["wapBranch"] = wap, ["partitionOverwriteMode"] = "static", ["tempDirectory"] = scratch,
            },
        };
        if (operation is not null) request["operationId"] = operation.ToString();
        return request;
    }

    /// <summary>
    /// Register a temporary view named <c>source</c> as the Python client sends it: a reference into the request's
    /// bindings over a staged Arrow source. Returns the view's plan, which is what the host must receive.
    /// </summary>
    private JsonObject WithSourceView(JsonObject request, (long Id, string Value)[] rows)
    {
        string path = Path.Combine(scratch, $"{Guid.NewGuid():N}.arrows");
        var schema = new Schema([new Field("id", Int64Type.Default, true), new Field("value", StringType.Default, true)], null);
        var ids = new Int64Array.Builder();
        var values = new StringArray.Builder();
        foreach (var (id, value) in rows)
        {
            ids.Append(id);
            values.Append(value);
        }
        using (var batch = new RecordBatch(schema, [ids.Build(), values.Build()], rows.Length))
        using (var file = File.Create(path))
        using (var writer = new ArrowStreamWriter(file, schema))
        {
            writer.WriteStart();
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        var view = new JsonObject
        {
            ["op"] = "project",
            ["input"] = new JsonObject
            {
                ["stagedRows"] = rows.Length, ["stagedBytes"] = new FileInfo(path).Length, ["op"] = "scan", ["name"] = SourceInput,
            },
            ["columns"] = new JsonArray(
                new JsonObject { ["name"] = "id", ["expr"] = new JsonObject { ["col"] = "id" } },
                new JsonObject { ["name"] = "value", ["expr"] = new JsonObject { ["col"] = "value" } }),
        };
        request["plan"]!["views"]![SourceView] = new JsonObject { ["op"] = "ref", ["id"] = "v0" };
        request["bindings"] = new JsonObject { ["v0"] = view.DeepClone() };
        request["sources"]![SourceInput] = path;
        return view;
    }
}
