using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class SqlDmlValuesAndReplaceTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-sql-dml-").FullName;
    private readonly IcebergLocalCatalog catalog;
    private static readonly EngineOptions Options = new(BatchSize: 16);
    private const long StageLimit = 16L << 20;

    public SqlDmlValuesAndReplaceTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    public void Dispose()
    {
        if (Directory.Exists(root)) Directory.Delete(root, true);
    }

    [Fact]
    public async Task UpdateSupportsExactDecimalsWideningExplicitAnsiCastDeterministicFunctionsAndAliases()
    {
        string[] tableName = ["db", "prices"];
        var schema = new Schema([
            new Field("id", Int64Type.Default, false),
            new Field("qty", Int32Type.Default, true),
            new Field("price", new Decimal128Type(10, 2), true),
            new Field("label", StringType.Default, true),
            new Field("event_ts", new TimestampType(TimeUnit.Microsecond, "UTC"), true),
        ], null);

        long ts2026 = new DateTimeOffset(2026, 6, 15, 14, 30, 0, TimeSpan.Zero).ToUnixTimeMilliseconds() * 1000L;
        await CreateTable(tableName, schema, [
            [1L, 3, (Int128)1000, "item-1", ts2026],
            [2L, 4, (Int128)2550, "item-2", ts2026],
        ]);

        // Exact decimal literal (1.50), mod (%), regexp_replace, greatest, target alias `p`, explicit CAST
        var predNode = SqlPlanner.ParsePredicate("p.id % 2 = 1", targetAlias: "p");
        var (assignArr, _) = SqlPlanner.ParseUpdateClause(
            "p.price = p.price + 1.50, p.label = regexp_replace(p.label, '-', '_'), p.qty = greatest(p.qty, CAST(10.0 AS INT))",
            targetAlias: "p");
        using var predDoc = JsonDocument.Parse(predNode.ToJsonString());
        using var assignDoc = JsonDocument.Parse(assignArr.ToJsonString());

        var receipt = await IcebergRowMutation.UpdateAsync(
            catalog,
            await UpdateRequest(tableName, schema),
            predDoc.RootElement,
            assignDoc.RootElement,
            Options,
            StageLimit);
        Assert.Equal(1, receipt.Rows);

        var rows = ReadRows(await catalog.LoadTableAsync(tableName));
        var row1 = Assert.Single(rows, r => Equals(r[0], 1L));
        Assert.Equal(10, row1[1]);
        Assert.Equal((Int128)1150, row1[2]);
        Assert.Equal("item_1", row1[3]);

        // Date -> Timestamp lossless widening + explicit ANSI CAST overflow rejection
        var (dateAssign, _) = SqlPlanner.ParseUpdateClause("event_ts = DATE '2026-07-01'");
        using var truePred = JsonDocument.Parse(SqlPlanner.ParsePredicate("id = 2").ToJsonString());
        using var dateDoc = JsonDocument.Parse(dateAssign.ToJsonString());
        var receipt2 = await IcebergRowMutation.UpdateAsync(
            catalog,
            await UpdateRequest(tableName, schema),
            truePred.RootElement,
            dateDoc.RootElement,
            Options,
            StageLimit);
        Assert.Equal(1, receipt2.Rows);
        var row2 = Assert.Single(ReadRows(await catalog.LoadTableAsync(tableName)), r => Equals(r[0], 2L));
        long expectedJul1 = new DateTimeOffset(2026, 7, 1, 0, 0, 0, TimeSpan.Zero).ToUnixTimeMilliseconds() * 1000L;
        Assert.Equal(expectedJul1, row2[4]);

        // Explicit ANSI CAST overflow fails atomically without modifying the table
        var (overflowAssign, _) = SqlPlanner.ParseUpdateClause("qty = CAST(9999999999999 AS INT)");
        using var overflowDoc = JsonDocument.Parse(overflowAssign.ToJsonString());
        await Assert.ThrowsAsync<OverflowException>(async () => await IcebergRowMutation.UpdateAsync(
            catalog,
            await UpdateRequest(tableName, schema),
            truePred.RootElement,
            overflowDoc.RootElement,
            Options,
            StageLimit));
    }

    [Theory]
    [InlineData("copy-on-write", 2)]
    [InlineData("merge-on-read", 3)]
    public async Task MergeSupportsWhenNotMatchedBySourceInCowAndMorV3(string mergeMode, int formatVersion)
    {
        string[] tableName = ["db", $"merge_nmbs_{formatVersion}_{mergeMode.Replace('-', '_')}"];
        var schema = new Schema([
            new Field("id", Int64Type.Default, false),
            new Field("status", StringType.Default, true),
            new Field("amount", new Decimal128Type(10, 2), true),
        ], null);

        await CreateTable(
            tableName,
            schema,
            [
                [1L, "active", (Int128)1000],
                [2L, "active", (Int128)2000],
                [3L, "stale", (Int128)3000],
            ],
            formatVersion: formatVersion,
            properties: new Dictionary<string, string> { ["write.merge.mode"] = mergeMode });

        var sourceSchema = new Schema([
            new Field("id", Int64Type.Default, false),
            new Field("amount", new Decimal128Type(10, 2), true),
        ], null);
        var source = Input(sourceSchema, [
            [1L, (Int128)1500],
            [4L, (Int128)4000],
        ]);

        const string clauseSql = """
            t.id = s.id
            WHEN MATCHED THEN UPDATE SET t.amount = s.amount
            WHEN NOT MATCHED BY TARGET THEN INSERT (id, amount) VALUES (s.id, s.amount)
            WHEN NOT MATCHED BY SOURCE AND t.status = 'stale' THEN DELETE
            WHEN NOT MATCHED BY SOURCE THEN UPDATE SET t.status = 'archived'
            """;
        var clauseNode = SqlPlanner.ParseMergeClause(clauseSql, "t", "s");
        Assert.Equal(3, clauseNode["version"]!.GetValue<int>());
        using var clauseDoc = JsonDocument.Parse(clauseNode.ToJsonString());

        var head = await catalog.LoadTableAsync(tableName);
        var receipt = await IcebergRowMutation.SqlMergeAsync(
            catalog,
            new IcebergWriteRequest(tableName, IcebergWriteMode.Overwrite, Guid.NewGuid(),
                IcebergDataWriter.SchemaJson(schema), head.Metadata.TableUuid, head.Metadata.CurrentSnapshotId,
                RequireExpectedSnapshot: true,
                ExpectedSchemaId: head.Metadata.CurrentSchemaId,
                ExpectedSpecId: head.Metadata.DefaultSpecId),
            source,
            clauseDoc.RootElement,
            Options,
            StageLimit);

        Assert.Equal(1, receipt.Inserted);
        Assert.Equal(2, receipt.Updated);
        Assert.Equal(1, receipt.Deleted);

        var loaded = await catalog.LoadTableAsync(tableName);
        if (mergeMode == "merge-on-read")
        {
            var snap = loaded.Metadata.Snapshots.Single(s => s.SnapshotId == loaded.Metadata.CurrentSnapshotId);
            Assert.Equal("1", snap.Summary.GetValueOrDefault("added-dvs"));
        }

        var rows = ReadRows(loaded).OrderBy(r => (long)r[0]!).ToList();
        Assert.Equal(3, rows.Count);
        Assert.Equal((1L, "active", (Int128)1500), ((long)rows[0][0]!, (string?)rows[0][1], (Int128)rows[0][2]!));
        Assert.Equal((2L, "archived", (Int128)2000), ((long)rows[1][0]!, (string?)rows[1][1], (Int128)rows[1][2]!));
        Assert.Equal((4L, null, (Int128)4000), ((long)rows[2][0]!, (string?)rows[2][1], (Int128)rows[2][2]!));
    }

    [Fact]
    public async Task MergeInsertAppliesV3WriteDefaultAndRejectsOmittedRequiredWithoutDefault()
    {
        string[] tableName = ["db", "merge_v3_defaults"];
        const string v3SchemaJson = """
            {
              "type": "struct",
              "schema-id": 0,
              "fields": [
                { "id": 1, "name": "id", "required": true, "type": "long" },
                { "id": 2, "name": "tier", "required": true, "type": "string", "initial-default": "bronze", "write-default": "gold" },
                { "id": 3, "name": "note", "required": false, "type": "string" }
              ]
            }
            """;
        var createReq = new IcebergWriteRequest(tableName, IcebergWriteMode.CreateEmpty, Guid.NewGuid(), v3SchemaJson)
            { FormatVersion = 3 };
        await catalog.WriteAsync(createReq, (_, _, _, _) => new IcebergStagedData([], new string('0', 64)));

        var sourceSchema = new Schema([new Field("id", Int64Type.Default, false)], null);
        var source = Input(sourceSchema, [[10L], [20L]]);
        var clause = SqlPlanner.ParseMergeClause("t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)", "t", "s");
        using var doc = JsonDocument.Parse(clause.ToJsonString());
        var head = await catalog.LoadTableAsync(tableName);
        var receipt = await IcebergRowMutation.SqlMergeAsync(
            catalog,
            new IcebergWriteRequest(tableName, IcebergWriteMode.Overwrite, Guid.NewGuid(),
                v3SchemaJson, head.Metadata.TableUuid, head.Metadata.CurrentSnapshotId, RequireExpectedSnapshot: true,
                ExpectedSchemaId: head.Metadata.CurrentSchemaId, ExpectedSpecId: head.Metadata.DefaultSpecId),
            source,
            doc.RootElement,
            Options,
            StageLimit);
        Assert.Equal(2, receipt.Inserted);

        var rows = ReadRows(await catalog.LoadTableAsync(tableName)).OrderBy(r => (long)r[0]!).ToList();
        Assert.Equal(2, rows.Count);
        Assert.Equal((10L, "gold", null), ((long)rows[0][0]!, (string?)rows[0][1], (string?)rows[0][2]));
        Assert.Equal((20L, "gold", null), ((long)rows[1][0]!, (string?)rows[1][1], (string?)rows[1][2]));

        // Omitting a required column without write-default must still fail fast
        string[] strictTable = ["db", "merge_strict_req"];
        var strictSchema = new Schema([
            new Field("id", Int64Type.Default, false),
            new Field("req_col", StringType.Default, false),
        ], null);
        await CreateTable(strictTable, strictSchema, [[1L, "a"]]);
        var strictHead = await catalog.LoadTableAsync(strictTable);
        await Assert.ThrowsAsync<ArgumentException>(async () => await IcebergRowMutation.SqlMergeAsync(
            catalog,
            new IcebergWriteRequest(strictTable, IcebergWriteMode.Overwrite, Guid.NewGuid(),
                IcebergDataWriter.SchemaJson(strictSchema), strictHead.Metadata.TableUuid,
                strictHead.Metadata.CurrentSnapshotId, RequireExpectedSnapshot: true,
                ExpectedSchemaId: strictHead.Metadata.CurrentSchemaId, ExpectedSpecId: strictHead.Metadata.DefaultSpecId),
            source,
            doc.RootElement,
            Options,
            StageLimit));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MergeSupportsWiderKeyTypesAndExtraOnFiltersWithAndWithoutSpill(bool forceSpill)
    {
        string[] tableName = ["db", forceSpill ? "merge_wide_keys_spill" : "merge_wide_keys_mem"];
        var uuid1 = Guid.Parse("11111111-2222-3333-4444-555555555555").ToByteArray();
        var uuid2 = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").ToByteArray();
        var uuid3 = Guid.Parse("99999999-8888-7777-6666-555555555555").ToByteArray();
        var schema = new Schema([
            new Field("k_date", Date32Type.Default, false),
            new Field("k_dec", new Decimal128Type(10, 2), false),
            new Field("k_bin", BinaryType.Default, false),
            new Field("k_uuid", new FixedSizeBinaryType(16), false),
            new Field("active", BooleanType.Default, false),
            new Field("val", Int64Type.Default, true),
        ], null);

        await CreateTable(tableName, schema, [
            [20_000, (Int128)100, new byte[] { 1, 2 }, uuid1, true, 10L],
            [20_001, (Int128)200, new byte[] { 3, 4 }, uuid2, false, 20L],
        ]);

        var sourceSchema = new Schema([
            new Field("k_date", Date32Type.Default, false),
            new Field("k_dec", new Decimal128Type(10, 2), false),
            new Field("k_bin", BinaryType.Default, false),
            new Field("k_uuid", new FixedSizeBinaryType(16), false),
            new Field("kind", StringType.Default, false),
            new Field("val", Int64Type.Default, true),
        ], null);

        var source = Input(sourceSchema, [
            [20_000, (Int128)100, new byte[] { 1, 2 }, uuid1, "apply", 111L],
            [20_001, (Int128)200, new byte[] { 3, 4 }, uuid2, "apply", 222L], // target active=false -> ON filter blocks match, inserts!
            [20_002, (Int128)300, new byte[] { 5, 6 }, uuid3, "skip", 333L],  // source kind='skip' -> ON filter prevents match, inserts if unconditional
        ]);

        const string clauseSql = """
            t.k_date = s.k_date AND t.k_dec = s.k_dec AND t.k_bin = s.k_bin AND t.k_uuid = s.k_uuid AND t.active = true AND s.kind = 'apply'
            WHEN MATCHED THEN UPDATE SET t.val = s.val
            WHEN NOT MATCHED AND s.kind = 'apply' THEN INSERT (k_date, k_dec, k_bin, k_uuid, active, val) VALUES (s.k_date, s.k_dec, s.k_bin, s.k_uuid, true, s.val)
            """;
        var clauseNode = SqlPlanner.ParseMergeClause(clauseSql, "t", "s");
        Assert.Equal(3, clauseNode["version"]!.GetValue<int>());
        Assert.NotNull(clauseNode["onFilter"]);
        using var clauseDoc = JsonDocument.Parse(clauseNode.ToJsonString());

        var head = await catalog.LoadTableAsync(tableName);
        var opts = forceSpill ? new EngineOptions(BatchSize: 2, MaxStateRows: 1, SpillDirectory: Path.Combine(root, "spill")) : Options;
        var receipt = await IcebergRowMutation.SqlMergeAsync(
            catalog,
            new IcebergWriteRequest(tableName, IcebergWriteMode.Overwrite, Guid.NewGuid(),
                IcebergDataWriter.SchemaJson(schema), head.Metadata.TableUuid, head.Metadata.CurrentSnapshotId,
                RequireExpectedSnapshot: true,
                ExpectedSchemaId: head.Metadata.CurrentSchemaId,
                ExpectedSpecId: head.Metadata.DefaultSpecId),
            source,
            clauseDoc.RootElement,
            opts,
            StageLimit);

        Assert.Equal(1, receipt.Updated);
        Assert.Equal(1, receipt.Inserted);
        var rows = ReadRows(await catalog.LoadTableAsync(tableName)).OrderBy(r => (long)r[5]!).ToList();
        Assert.Equal(new long[] { 20L, 111L, 222L }, rows.Select(r => (long)r[5]!).ToArray());
    }

    [Fact]
    public void SqlPlannerSupportsValuesDerivedAliasesAndTimeTravelClauses()
    {
        // Native VALUES relation & column aliases
        var valuesPlan = SqlPlanner.Parse("SELECT id, name FROM (VALUES (1, 'alpha'), (2, 'beta')) AS t(id, name) ORDER BY id");
        using var doc = JsonDocument.Parse(valuesPlan.ToJsonString());
        var rel = QueryEngine.Bind(doc.RootElement, new Dictionary<string, string>(), Options);
        var rows = new List<(int, string)>();
        foreach (var batch in rel.Read(default))
        {
            using (batch)
            {
                var ids = (Int32Array)batch.Column(0);
                var names = (StringArray)batch.Column(1);
                for (int i = 0; i < batch.Length; i++) rows.Add((ids.GetValue(i)!.Value, names.GetString(i)));
            }
        }
        Assert.Equal([(1, "alpha"), (2, "beta")], rows);

        // Time-travel clauses preserve ref, snapshotId, and asOfTimestampMs on catalog table nodes
        var refPlan = SqlPlanner.ParseCatalogQuery("SELECT * FROM lab.db.t VERSION AS OF 'audit_branch'");
        Assert.Equal("audit_branch", refPlan["ref"]!.GetValue<string>());

        var sysVerPlan = SqlPlanner.ParseCatalogQuery("SELECT * FROM lab.db.t FOR SYSTEM_VERSION AS OF 123456");
        Assert.Equal("123456", sysVerPlan["snapshotId"]!.GetValue<string>());

        var tsPlan = SqlPlanner.ParseCatalogQuery("SELECT * FROM lab.db.t FOR SYSTEM_TIME AS OF '2026-06-15T00:00:00Z'");
        long expectedMs = new DateTimeOffset(2026, 6, 15, 0, 0, 0, TimeSpan.Zero).ToUnixTimeMilliseconds();
        Assert.Equal(expectedMs, tsPlan["asOfTimestampMs"]!.GetValue<long>());
    }

    [Fact]
    public async Task ReplaceTableAtomicallyPreservesUuidAndHistoryAcrossSchemaAndSpecChanges()
    {
        string[] tableName = ["db", "atomic_replace"];
        var schemaV1 = new Schema([
            new Field("id", Int64Type.Default, false),
            new Field("region", StringType.Default, true),
        ], null);
        await CreateTable(tableName, schemaV1, [[1L, "us"], [2L, "eu"]]);
        var before = await catalog.LoadTableAsync(tableName);

        var schemaV2 = new Schema([
            new Field("id", Int64Type.Default, false),
            new Field("tenant", StringType.Default, false),
            new Field("score", new Decimal128Type(10, 2), true),
        ], null);
        string schemaV2Json = IcebergDataWriter.SchemaJson(schemaV2);
        var newSpec = new[] { new IcebergPartitionChange("add", "tenant", "tenant", "identity") };

        var receipt = await catalog.ReplaceTableAsync(
            tableName,
            Guid.NewGuid(),
            schemaV2Json,
            stage: (targetSchema, targetSpec, dir, ct) =>
            {
                var data = Input(schemaV2, [[10L, "acme", (Int128)9950]]);
                var written = IcebergDataWriter.WriteWithDigest(data, targetSchema, targetSpec, dir, ct);
                return new(written.Files, written.InputSha256);
            },
            newPartition: newSpec,
            formatVersion: 3,
            tableProperties: new Dictionary<string, string> { ["owner"] = "analytics" });

        Assert.Equal(before.Metadata.TableUuid, receipt.TableUuid);
        Assert.Equal(1L, receipt.Rows);

        var after = await catalog.LoadTableAsync(tableName);
        Assert.Equal(before.Metadata.TableUuid, after.Metadata.TableUuid);
        Assert.Equal(3, after.Metadata.FormatVersion);
        Assert.Equal("analytics", after.Metadata.Properties["owner"]);
        Assert.Equal(2, after.Metadata.Snapshots.Count);
        Assert.True(after.Metadata.LastColumnId > before.Metadata.LastColumnId);
        Assert.True(after.Metadata.DefaultSpecId > before.Metadata.DefaultSpecId);

        // Live data has new schema; historical snapshot still readable!
        var liveRows = ReadRows(after);
        Assert.Single(liveRows);
        Assert.Equal((10L, "acme", (Int128)9950), ((long)liveRows[0][0]!, (string?)liveRows[0][1], (Int128)liveRows[0][2]!));
        var oldRows = ReadRows(before);
        Assert.Equal(2, oldRows.Count);
    }

    private async Task CreateTable(string[] tableName, Schema schema, object?[][] rows,
        int formatVersion = 2, IReadOnlyDictionary<string, string>? properties = null)
    {
        var req = new IcebergWriteRequest(tableName, IcebergWriteMode.Create, Guid.NewGuid(),
            IcebergDataWriter.SchemaJson(schema))
            { FormatVersion = formatVersion, TableProperties = properties };
        await catalog.WriteAsync(req, (targetSchema, targetSpec, dir, ct) =>
        {
            var written = IcebergDataWriter.WriteWithDigest(Input(schema, rows), targetSchema, targetSpec, dir, ct);
            return new(written.Files, written.InputSha256);
        });
    }

    private async Task<IcebergWriteRequest> UpdateRequest(string[] tableName, Schema schema)
    {
        var head = await catalog.LoadTableAsync(tableName);
        return new IcebergWriteRequest(tableName, IcebergWriteMode.Overwrite, Guid.NewGuid(),
            IcebergDataWriter.SchemaJson(schema), head.Metadata.TableUuid, head.Metadata.CurrentSnapshotId,
            RequireExpectedSnapshot: true);
    }

    private static Relation Input(Schema schema, object?[][] rows) => new(schema, _ =>
    {
        var columns = Enumerable.Range(0, schema.FieldsList.Count).Select(col =>
            ArrowValues.Build(schema.GetFieldByIndex(col).DataType, rows.Select(r => r[col]))).ToArray();
        return [new RecordBatch(schema, columns, rows.Length)];
    });

    private static List<object?[]> ReadRows(IcebergTable table)
    {
        var rows = new List<object?[]>();
        foreach (var batch in QueryEngine.BindIceberg(table).Read(default))
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    var row = new object?[batch.ColumnCount];
                    for (int c = 0; c < batch.ColumnCount; c++) row[c] = StructColumns.ReadPayload(batch.Column(c), r);
                    rows.Add(row);
                }
            }
        }
        return rows;
    }
}
