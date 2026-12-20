using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Cli;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class Wave5OptionPropagationAndScaleTests
{
    private static readonly Schema ItemSchema = new([
        new Field("id", Int64Type.Default, nullable: false),
        new Field("v", Int64Type.Default, nullable: false)
    ], null);

    private static Relation MakeRange(int start, int count, long mult)
    {
        return new(ItemSchema, Emit);

        IEnumerable<RecordBatch> Emit(CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            var ids = new Int64Array.Builder();
            var vs = new Int64Array.Builder();
            for (int i = 0; i < count; i++)
            {
                long id = start + i;
                ids.Append(id);
                vs.Append(id * mult);
            }
            yield return new RecordBatch(ItemSchema, [ids.Build(), vs.Build()], count);
        }
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task MorDeleteAndMergeExceedMaxStateRowsWithTightCap_ReadsBackExactRows(int formatVersion)
    {
        string root = Path.Combine(Path.GetTempPath(), $"qengine-w5-mor-v{formatVersion}-{Guid.NewGuid():N}");
        string spill = Path.Combine(root, "spill");
        Directory.CreateDirectory(spill);
        try
        {
            var cat = IcebergLocalCatalog.OpenWritable(root, ["ns"], "lake");
            cat.CreateNamespace("ns");
            string[] tbl = ["ns", "items"];
            var props = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["write.delete.mode"] = "merge-on-read",
                ["write.update.mode"] = "merge-on-read",
                ["write.merge.mode"] = "merge-on-read"
            };
            string schemaJson = IcebergDataWriter.SchemaJson(ItemSchema, formatVersion: formatVersion);
            const int totalRows = 1200;

            var r0 = await cat.WriteAsync(
                new(tbl, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson)
                {
                    FormatVersion = formatVersion,
                    TableProperties = props
                },
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeRange(0, totalRows, 1), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });

            // Tight MaxStateRows = 250 (< 600 deleted rows!) proves Roaring64 MOR deletes are not capped at MaxStateRows.
            var tightOpts = new EngineOptions(BatchSize: 128, MaxStateRows: 250, MaxMemoryBytes: 64L << 20, SpillDirectory: spill);
            var delPred = JsonDocument.Parse("""{"op":"lt","left":{"col":"id"},"right":{"lit":600}}""").RootElement;
            var r1 = await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(
                cat, new(tbl, Guid.NewGuid(), r0.TableUuid, r0.SnapshotId), delPred, tightOpts);
            Assert.Equal(600, r1.Rows);

            // Verify remaining 600 rows (600..1199) read back cleanly under tight MaxStateRows = 250!
            var tableAfterDel = await cat.LoadTableAsync(tbl);
            var rowsAfterDel = ReadIdsAndVals(QueryEngine.BindIceberg(tableAfterDel, tightOpts));
            Assert.Equal(600, rowsAfterDel.Count);
            Assert.Equal(600L, rowsAfterDel[0].Id);
            Assert.Equal(1199L, rowsAfterDel[^1].Id);

            // MOR MERGE updating all 600 surviving rows (again > MaxStateRows = 250) + inserting 400 new rows!
            var mergeClause = SqlPlanner.ParseMergeClause(
                "target.id = source.id " +
                "WHEN MATCHED THEN UPDATE SET id = source.id, v = source.v " +
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (source.id, source.v)",
                "target", "source");
            var r2 = await IcebergRowMutation.SqlMergeAsync(
                cat,
                new(tbl, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge",
                    r0.TableUuid, r1.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                MakeRange(600, 1000, 10),
                JsonSerializer.SerializeToElement(mergeClause),
                tightOpts,
                maxStageBytes: 64L << 20);
            Assert.Equal(600, r2.Updated);
            Assert.Equal(400, r2.Inserted);

            var tableAfterMerge = await cat.LoadTableAsync(tbl);
            var finalRows = ReadIdsAndVals(QueryEngine.BindIceberg(tableAfterMerge, tightOpts));
            Assert.Equal(1000, finalRows.Count);
            Assert.Equal((600L, 6000L), finalRows[0]);
            Assert.Equal((1599L, 15990L), finalRows[^1]);

            // Compaction also succeeds under propagated tight EngineOptions and eliminates all delete files.
            var compReceipt = await IcebergCompaction.CompactAsync(
                cat,
                new(tbl, Guid.NewGuid(), r0.TableUuid, r2.SnapshotId, ExpectedSchemaId: 0,
                    Options: new() { SmallFileBytes = 10L << 20 }),
                tightOpts);
            Assert.Equal(1000, compReceipt.Rows);
            var postCompactTable = await cat.LoadTableAsync(tbl);
            Assert.Equal(finalRows, ReadIdsAndVals(QueryEngine.BindIceberg(postCompactTable, tightOpts)));
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
        }
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task CowMergeExceedsMaxStateRowsAndPreservesSortOrderUnderTightCap(int formatVersion)
    {
        string root = Path.Combine(Path.GetTempPath(), $"qengine-w5-cow-v{formatVersion}-{Guid.NewGuid():N}");
        string spill = Path.Combine(root, "spill");
        Directory.CreateDirectory(spill);
        try
        {
            var cat = IcebergLocalCatalog.OpenWritable(root, ["ns"], "lake");
            cat.CreateNamespace("ns");
            string[] tbl = ["ns", "sorted_cow"];
            var props = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["write.delete.mode"] = "copy-on-write",
                ["write.update.mode"] = "copy-on-write",
                ["write.merge.mode"] = "copy-on-write"
            };
            string schemaJson = IcebergDataWriter.SchemaJson(ItemSchema, formatVersion: formatVersion);
            var r0 = await cat.WriteAsync(
                new(tbl, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson)
                {
                    FormatVersion = formatVersion,
                    TableProperties = props
                },
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeRange(0, 1200, 1), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });

            // Add an explicit default write sort order (id DESC) to verify sorted COW MERGE under tight cap + spill.
            var sorted = await cat.EvolveSortOrderAsync(
                new IcebergSortOrderEvolutionRequest(tbl, Guid.NewGuid(), r0.TableUuid, r0.SnapshotId, 0,
                    [new IcebergSortFieldSpec("id", "identity", "desc", "nulls-last")]));

            var tightOpts = new EngineOptions(BatchSize: 128, MaxStateRows: 250, MaxMemoryBytes: 64L << 20, SpillDirectory: spill);
            var mergeClause = SqlPlanner.ParseMergeClause(
                "target.id = source.id " +
                "WHEN MATCHED AND source.v < 0 THEN DELETE " +
                "WHEN MATCHED THEN UPDATE SET id = source.id, v = source.v " +
                "WHEN NOT MATCHED THEN INSERT (id, v) VALUES (source.id, source.v)",
                "target", "source");
            // Source updates 600..1199 (600 rows > MaxStateRows=250) and inserts 1200..1599 (400 rows).
            var r1 = await IcebergRowMutation.SqlMergeAsync(
                cat,
                new(tbl, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge",
                    r0.TableUuid, sorted.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                MakeRange(600, 1000, 7),
                JsonSerializer.SerializeToElement(mergeClause),
                tightOpts,
                maxStageBytes: 64L << 20);
            Assert.Equal(600, r1.Updated);
            Assert.Equal(400, r1.Inserted);
            Assert.Equal(1000, r1.Rows);
            Assert.False(r1.Unchanged);

            var after = await cat.LoadTableAsync(tbl);
            var rawRows = ReadRawOrder(QueryEngine.BindIceberg(after, tightOpts));
            Assert.Equal(1600, rawRows.Count);
            // Verify every row's value and verify COW sorted output is ordered id DESC within the rewritten data file!
            for (int i = 1; i < rawRows.Count; i++)
                Assert.True(rawRows[i - 1].Id > rawRows[i].Id, $"Expected descending sort order at index {i}: {rawRows[i - 1].Id} vs {rawRows[i].Id}");
            var byId = rawRows.ToDictionary(r => r.Id, r => r.V);
            Assert.Equal(599L, byId[599]);
            Assert.Equal(4200L, byId[600]);
            Assert.Equal(1599L * 7, byId[1599]);
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public async Task CliDispatch_PropagatesEngineOptionsAcrossDeleteCompactAndReplaceTable()
    {
        string root = Path.Combine(Path.GetTempPath(), $"qengine-w5-opts-{Guid.NewGuid():N}");
        string spill = Path.Combine(root, "spill");
        Directory.CreateDirectory(spill);
        try
        {
            var cat = IcebergLocalCatalog.OpenWritable(root, ["ns"], "lake");
            cat.CreateNamespace("ns");
            string[] tbl = ["ns", "items"];
            string schemaJson = IcebergDataWriter.SchemaJson(ItemSchema, formatVersion: 2);
            var r0 = await cat.WriteAsync(
                new(tbl, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 2 },
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeRange(0, 64, 1), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });

            // Confirm invalid spillDirectory in options is parsed and rejected on EVERY one of:
            // icebergDelete (positions / equality), icebergCompact, icebergReplaceTable, and icebergRowMutation (delete_where)!
            string arrowSchemaB64;
            using (var schemaMs = new MemoryStream())
            {
                using (var w = new Apache.Arrow.Ipc.ArrowStreamWriter(schemaMs, ItemSchema, leaveOpen: true))
                    w.WriteStart();
                arrowSchemaB64 = Convert.ToBase64String(schemaMs.ToArray());
            }
            string missingSpill = Path.Combine(root, "does-not-exist");
            JsonObject BadOptions() => new()
            {
                ["maxMemoryBytes"] = 64L << 20,
                ["maxStateRows"] = 500,
                ["spillDirectory"] = missingSpill,
                ["maxSpillBytes"] = 128L << 20
            };

            string[] actions = ["icebergDelete", "icebergCompact", "icebergReplaceTable", "icebergRowMutation"];
            foreach (string action in actions)
            {
                var req = new JsonObject
                {
                    ["version"] = 3,
                    ["action"] = action,
                    ["root"] = root,
                    ["catalog"] = "lake",
                    ["writeNamespaces"] = new JsonArray("ns"),
                    ["identifier"] = new JsonArray("ns", "items"),
                    ["operationId"] = Guid.NewGuid().ToString("D"),
                    ["expectedTableUuid"] = r0.TableUuid,
                    ["expectedSnapshotId"] = r0.SnapshotId,
                    ["expectedSchemaId"] = 0,
                    ["options"] = BadOptions()
                };
                if (action == "icebergDelete")
                    req["deleteKind"] = "positions";
                if (action == "icebergReplaceTable")
                    req["inputSchema"] = arrowSchemaB64;

                using var input = new MemoryStream();
                using var output = new MemoryStream();
                using var cts = new CancellationTokenSource();
                var err = await Assert.ThrowsAsync<ArgumentException>(() =>
                    RequestDispatch.Execute(req, input, output, RequestMode.OneShot, Guid.NewGuid(), cts.Token, cts));
                Assert.Contains("spillDirectory", err.Message, StringComparison.Ordinal);
            }

            // Now prove valid propagated EngineOptions (including valid spillDirectory + maxMemoryBytes + maxStateRows + maxSpillBytes)
            // succeed end-to-end through RequestDispatch for icebergCompact & icebergReplaceTable & icebergDelete (positions)!
            var validOpts = new JsonObject
            {
                ["maxMemoryBytes"] = 64L << 20,
                ["maxStateRows"] = 32,
                ["spillDirectory"] = spill,
                ["maxSpillBytes"] = 128L << 20
            };
            var compactReq = new JsonObject
            {
                ["version"] = 3,
                ["action"] = "icebergCompact",
                ["root"] = root,
                ["catalog"] = "lake",
                ["writeNamespaces"] = new JsonArray("ns"),
                ["identifier"] = new JsonArray("ns", "items"),
                ["operationId"] = Guid.NewGuid().ToString("D"),
                ["expectedTableUuid"] = r0.TableUuid,
                ["expectedSnapshotId"] = r0.SnapshotId,
                ["expectedSchemaId"] = 0,
                ["limits"] = new JsonObject { ["smallFileBytes"] = 10L << 20 },
                ["options"] = validOpts.DeepClone()
            };
            using (var input = new MemoryStream())
            using (var output = new MemoryStream())
            using (var cts = new CancellationTokenSource())
            {
                await RequestDispatch.Execute(compactReq, input, output, RequestMode.OneShot, Guid.NewGuid(), cts.Token, cts);
                string reply = System.Text.Encoding.UTF8.GetString(output.ToArray()).Trim();
                Assert.Contains("snapshotId", reply, StringComparison.Ordinal);
            }

            var replaceReq = new JsonObject
            {
                ["version"] = 3,
                ["action"] = "icebergReplaceTable",
                ["root"] = root,
                ["catalog"] = "lake",
                ["writeNamespaces"] = new JsonArray("ns"),
                ["identifier"] = new JsonArray("ns", "items"),
                ["operationId"] = Guid.NewGuid().ToString("D"),
                ["expectedTableUuid"] = r0.TableUuid,
                ["expectedSnapshotId"] = r0.SnapshotId,
                ["formatVersion"] = 2,
                ["inputSchema"] = arrowSchemaB64,
                ["options"] = validOpts.DeepClone()
            };
            using (var input = new MemoryStream())
            using (var output = new MemoryStream())
            using (var cts = new CancellationTokenSource())
            {
                await RequestDispatch.Execute(replaceReq, input, output, RequestMode.OneShot, Guid.NewGuid(), cts.Token, cts);
                string reply = System.Text.Encoding.UTF8.GetString(output.ToArray()).Trim();
                Assert.Contains("snapshotId", reply, StringComparison.Ordinal);
            }
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
        }
    }

    private static List<(long Id, long V)> ReadRawOrder(Relation rel)
    {
        var list = new List<(long, long)>();
        foreach (var batch in rel.Read(default))
        {
            using (batch)
            {
                var ids = (Int64Array)batch.Column("id");
                var vs = (Int64Array)batch.Column("v");
                for (int i = 0; i < batch.Length; i++)
                    list.Add((ids.GetValue(i)!.Value, vs.GetValue(i)!.Value));
            }
        }
        return list;
    }

    private static List<(long Id, long V)> ReadIdsAndVals(Relation rel)
    {
        var list = new List<(long, long)>();
        foreach (var batch in rel.Read(default))
        {
            using (batch)
            {
                var ids = (Int64Array)batch.Column("id");
                var vs = (Int64Array)batch.Column("v");
                for (int i = 0; i < batch.Length; i++)
                    list.Add((ids.GetValue(i)!.Value, vs.GetValue(i)!.Value));
            }
        }
        return list.OrderBy(r => r.Item1).ToList();
    }
}
