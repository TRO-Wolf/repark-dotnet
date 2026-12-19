using System.Buffers.Binary;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using ParquetSharp;
using ParquetSharp.Arrow;
using QEngine.Iceberg;
using Xunit;
using ArrowField = Apache.Arrow.Field;
using ArrowSchema = Apache.Arrow.Schema;
using TextEncoding = System.Text.Encoding;

namespace QEngine.Tests;

public sealed class Wave4V2V3SpecPruningSortAndParquetTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-wave4-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_root, recursive: true); } catch { }
    }

    [Fact]
    public async Task V2ToV3UpgradeChainsRowLineageAcrossSurvivingV2ManifestsAndRejectsDeleteFirstRowId()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(_root, ["db"]);
        catalog.CreateNamespace("db");
        string v2SchemaJson = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}""";
        var arrowSchema = new ArrowSchema([new ArrowField("id", Int64Type.Default, false)], null);

        RecordBatch Batch(params long[] ids)
        {
            var b = new Int64Array.Builder();
            foreach (long id in ids) b.Append(id);
            return new RecordBatch(arrowSchema, [b.Build()], ids.Length);
        }

        // Snapshot 1 (V2): 4 rows
        var r1 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "lineage_tbl"], IcebergWriteMode.Create, Guid.NewGuid(), v2SchemaJson) { FormatVersion = 2 },
            (schema, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Batch(10, 20, 30, 40)]), schema, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });
        // Snapshot 2 (V2): 3 rows
        var r2 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "lineage_tbl"], IcebergWriteMode.Append, Guid.NewGuid(), v2SchemaJson,
                ExpectedTableUuid: r1.TableUuid, ExpectedSnapshotId: r1.SnapshotId),
            (schema, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Batch(50, 60, 70)]), schema, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });

        // Upgrade V2 -> V3
        var up1 = await catalog.UpgradeFormatVersionAsync(["db", "lineage_tbl"], Guid.NewGuid(), 3, r1.TableUuid);
        Assert.False(up1.Unchanged);
        Assert.Equal(3, up1.Rows);

        // Already V3 -> Unchanged = true with fresh operationId
        var up2 = await catalog.UpgradeFormatVersionAsync(["db", "lineage_tbl"], Guid.NewGuid(), 3, r1.TableUuid);
        Assert.True(up2.Unchanged);
        Assert.Equal(3, up2.Rows);

        // Snapshot 3 (V3): 5 rows — must chain first_row_id across surviving V2 manifests (4 + 3) + new V3 manifest (5) = 12
        var r3 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "lineage_tbl"], IcebergWriteMode.Append, Guid.NewGuid(), v2SchemaJson,
                ExpectedTableUuid: r1.TableUuid, ExpectedSnapshotId: r2.SnapshotId),
            (schema, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [Batch(80, 90, 100, 110, 120)]), schema, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });
        Assert.Equal(5, r3.Rows);

        var table = await catalog.LoadTableAsync(["db", "lineage_tbl"]);
        Assert.Equal(3, table.Metadata.FormatVersion);
        Assert.Equal(12, table.Metadata.NextRowId);
        var currentSnap = table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId!.Value);
        Assert.Equal(12L, currentSnap.AddedRows);

        // Read all rows with _row_id via NativeIcebergScan: must produce 12 unique sequential IDs [0..11]
        var scan = QueryEngine.BindIceberg(table, columns: ["id", "_row_id"]);
        var rowIds = new List<long>();
        foreach (var batch in scan.Read(CancellationToken.None))
        {
            using (batch)
            {
                var rids = (Int64Array)batch.Column("_row_id");
                for (int i = 0; i < batch.Length; i++) rowIds.Add(rids.GetValue(i)!.Value);
            }
        }
        rowIds.Sort();
        Assert.Equal(Enumerable.Range(0, 12).Select(i => (long)i).ToArray(), rowIds);

        // Enforce first_row_id == null on DELETES manifests in IcebergManifestWriter
        var writer = new IcebergManifestWriter(new() { Codec = "null" });
        var badDeleteManifest = new IcebergManifest(
            "file:///tmp/del.avro", 128, 0, IcebergManifestContent.Deletes, 1, 1, 1)
        {
            AddedFilesCount = 1,
            AddedRowsCount = 1,
            FirstRowId = 0
        };
        using var ms = new MemoryStream();
        await Assert.ThrowsAsync<InvalidDataException>(() =>
            writer.WriteManifestListAsync(ms, 1, null, 1, [badDeleteManifest], formatVersion: 3));
    }

    [Fact]
    public async Task KeyedMergePreservesV3RowLineageAndVirtualColumnsWorkInSqlSelectJoinCteSubqueryAndEstimate()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(_root, ["db"]);
        catalog.CreateNamespace("db");
        string schemaJson = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":1,"name":"id","required":true,"type":"long"},
          {"id":2,"name":"val","required":false,"type":"string"}
        ]}
        """;
        var arrowSchema = new ArrowSchema([
            new ArrowField("id", Int64Type.Default, false),
            new ArrowField("val", StringType.Default, true)
        ], null);

        RecordBatch MakeBatch(params (long Id, string Val)[] rows)
        {
            var ids = new Int64Array.Builder();
            var vals = new StringArray.Builder();
            foreach (var (id, val) in rows) { ids.Append(id); vals.Append(val); }
            return new RecordBatch(arrowSchema, [ids.Build(), vals.Build()], rows.Length);
        }

        var r1 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "merge_v3"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 3 },
            (schema, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeBatch((1, "a"), (2, "b"), (3, "c"))]), schema, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });
        Assert.Equal(3, r1.Rows);

        // Keyed IcebergMerge: update id=2, keep id=1 & id=3, insert id=4
        var mergeReq = new IcebergMergeRequest(["db", "merge_v3"], Guid.NewGuid(),
            r1.TableUuid, r1.SnapshotId!.Value, ["id"]);
        var sourceRel = new Relation(arrowSchema, _ => [MakeBatch((2, "b_updated"), (4, "d_new"))]);
        var mergeReceipt = await IcebergMerge.MergeAsync(catalog, sourceRel, mergeReq);
        Assert.Equal(1, mergeReceipt.Inserted);
        Assert.Equal(1, mergeReceipt.Updated);
        Assert.Equal(2, mergeReceipt.Unchanged);

        var table = await catalog.LoadTableAsync(["db", "merge_v3"]);
        var lineageScan = QueryEngine.BindIceberg(table, columns: ["id", "val", "_row_id", "_last_updated_sequence_number"]);
        var byId = new Dictionary<long, (string Val, long RowId, long LastSeq)>();
        foreach (var batch in lineageScan.Read(CancellationToken.None))
        {
            using (batch)
            {
                var ids = (Int64Array)batch.Column("id");
                var vals = (StringArray)batch.Column("val");
                var rids = (Int64Array)batch.Column("_row_id");
                var seqs = (Int64Array)batch.Column("_last_updated_sequence_number");
                for (int i = 0; i < batch.Length; i++)
                    byId[ids.GetValue(i)!.Value] = (vals.GetString(i), rids.GetValue(i)!.Value, seqs.GetValue(i)!.Value);
            }
        }
        Assert.Equal(4, byId.Count);
        Assert.Equal(("a", 0L, 1L), byId[1]);
        Assert.Equal(("b_updated", 1L, 2L), byId[2]);
        Assert.Equal(("c", 2L, 1L), byId[3]);
        Assert.Equal("d_new", byId[4].Val);
        Assert.True(byId[4].RowId >= 3L);
        Assert.Equal(2L, byId[4].LastSeq);

        // EstimateAsync with virtual columns works without disabling pruning
        var est = await NativeIcebergScan.EstimateAsync(table, IcebergScanPin.Create(table),
            ["id", "_row_id", "_file", "_pos", "_spec_id", "_partition"], null, 64L << 20, CancellationToken.None);
        Assert.Equal(4, est.RecordCount);
        Assert.Contains("_row_id", est.OutputColumns);

        // SQL queries through SqlPlanner + QueryEngine.Bind
        var catalogSources = new Dictionary<string, string>(StringComparer.Ordinal) { ["wh"] = _root };
        var pinJson = JsonNode.Parse(JsonSerializer.Serialize(IcebergScanPin.Create(table), JsonSerializerOptions.Web))!;
        JsonObject ResolveTable(string name)
        {
            Assert.Equal("merge_v3", name);
            return new JsonObject
            {
                ["op"] = "iceberg",
                ["name"] = "wh",
                ["pin"] = pinJson.DeepClone()
            };
        }

        List<Dictionary<string, object?>> RunSql(string sql)
        {
            var planObj = SqlPlanner.Parse(sql, ResolveTable);
            using var doc = JsonDocument.Parse(planObj.ToJsonString());
            var rel = QueryEngine.Bind(doc.RootElement, catalogSources, new EngineOptions());
            var outRows = new List<Dictionary<string, object?>>();
            foreach (var b in rel.Read(CancellationToken.None))
            {
                using (b)
                {
                    for (int r = 0; r < b.Length; r++)
                    {
                        var dict = new Dictionary<string, object?>(StringComparer.Ordinal);
                        for (int c = 0; c < b.ColumnCount; c++)
                            dict[b.Schema[c].Name] = ArrowValues.Get(b.Column(c), r);
                        outRows.Add(dict);
                    }
                }
            }
            return outRows;
        }

        // 1. SELECT *, _row_id, _pos, _spec_id, _partition
        var starVirt = RunSql("SELECT *, _row_id, _last_updated_sequence_number, _pos, _spec_id, _partition FROM merge_v3 ORDER BY id");
        Assert.Equal(4, starVirt.Count);
        Assert.Equal(["id", "val", "_row_id", "_last_updated_sequence_number", "_pos", "_spec_id", "_partition"],
            starVirt[0].Keys.ToArray());
        Assert.Equal(0L, starVirt[0]["_row_id"]);
        Assert.Equal("{}", starVirt[0]["_partition"]);

        // 2. SELECT * does NOT leak hidden virtuals
        var starOnly = RunSql("SELECT * FROM merge_v3 ORDER BY id");
        Assert.Equal(["id", "val"], starOnly[0].Keys.ToArray());

        // 3. JOIN with virtual columns
        var joined = RunSql("SELECT a.id, a._row_id AS rid, b._pos AS pos FROM merge_v3 a JOIN merge_v3 b ON a.id = b.id ORDER BY a.id");
        Assert.Equal(4, joined.Count);
        Assert.Equal(1L, joined[1]["rid"]);

        // 4. CTE with virtual column and filter
        var cte = RunSql("WITH c AS (SELECT id, _row_id FROM merge_v3 WHERE id >= 2) SELECT id, _row_id FROM c ORDER BY id");
        Assert.Equal(3, cte.Count);
        Assert.Equal(1L, cte[0]["_row_id"]);

        // 5. Subquery with virtual column
        var subq = RunSql("SELECT id, _row_id FROM (SELECT id, _row_id FROM merge_v3) s WHERE id = 3");
        Assert.Single(subq);
        Assert.Equal(2L, subq[0]["_row_id"]);
    }

    [Fact]
    public async Task V2UuidFixedTimeV3VariantUnknownDefaultsAndPuffinLz4RoundTrip()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(_root, ["db"]);
        catalog.CreateNamespace("db");
        string schemaJson = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":1,"name":"id","required":true,"type":"long"},
          {"id":2,"name":"u","required":false,"type":"uuid"},
          {"id":3,"name":"fx","required":false,"type":"fixed[4]"},
          {"id":4,"name":"tm","required":false,"type":"time"},
          {"id":5,"name":"v","required":false,"type":"variant"},
          {"id":6,"name":"unk","required":false,"type":"unknown"}
        ]}
        """;

        var variantStructType = new StructType([
            new ArrowField("metadata", BinaryType.Default, false),
            new ArrowField("value", BinaryType.Default, false)
        ]);
        var arrowSchema = new ArrowSchema([
            new ArrowField("id", Int64Type.Default, false),
            new ArrowField("u", new FixedSizeBinaryType(16), true),
            new ArrowField("fx", new FixedSizeBinaryType(4), true),
            new ArrowField("tm", new Time64Type(Apache.Arrow.Types.TimeUnit.Microsecond), true),
            new ArrowField("v", variantStructType, true),
            new ArrowField("unk", NullType.Default, true)
        ], null);

        byte[] uuid1 = Guid.Parse("11111111-2222-3333-4444-555555555555").ToByteArray();
        byte[] uuid2 = Guid.Parse("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").ToByteArray();
        byte[] fx1 = [1, 2, 3, 4];
        byte[] fx2 = [5, 6, 7, 8];
        byte[] metaBytes = [0x01, 0x00, 0x00];
        byte[] valBytes = [0x04, 0x2A];

        var uArr = ArrowValues.Build(new FixedSizeBinaryType(16), [uuid1, uuid2]);
        var fxArr = ArrowValues.Build(new FixedSizeBinaryType(4), [fx1, fx2]);
        var tmArr = ArrowValues.Build(new Time64Type(Apache.Arrow.Types.TimeUnit.Microsecond), [1_000_000L, 2_500_000L]);
        var vMeta = new BinaryArray.Builder().Append(metaBytes).Append(metaBytes).Build();
        var vVal = new BinaryArray.Builder().Append(valBytes).Append([0x04, 0x2B]).Build();
        var vArr = new StructArray(variantStructType, 2, [vMeta, vVal], ArrowBuffer.Empty, 0);
        var unkArr = new NullArray(2);
        var idArr = new Int64Array.Builder().Append(1L).Append(2L).Build();
        var batch = new RecordBatch(arrowSchema, [idArr, uArr, fxArr, tmArr, vArr, unkArr], 2);

        IcebergDataFile? writtenFile = null;
        var r1 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "v3_types"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 3 },
            (schema, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [batch]), schema, dataDir, ct);
                writtenFile = Assert.Single(w.Files);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });

        // Verify 'unknown' (field 6) is omitted from Parquet physical schema and metrics
        Assert.NotNull(writtenFile);
        Assert.False(writtenFile!.ColumnSizes!.ContainsKey(6));
        Assert.False(writtenFile.LowerBounds!.ContainsKey(6));
        Assert.True(writtenFile.LowerBounds.ContainsKey(2)); // uuid bounds present
        Assert.True(writtenFile.LowerBounds.ContainsKey(3)); // fixed[4] bounds present
        Assert.True(writtenFile.LowerBounds.ContainsKey(4)); // time bounds present

        using (var pf = new FileReader(new Uri(writtenFile.FilePath).LocalPath))
        {
            Assert.DoesNotContain(pf.Schema.FieldsList, f => f.Name == "unk");
            var vField = pf.Schema.GetFieldByName("v");
            var vStruct = Assert.IsType<StructType>(vField.DataType);
            Assert.Equal(["metadata", "value"], vStruct.Fields.Select(f => f.Name).ToArray());
        }

        // Read back via NativeIcebergScan
        var table = await catalog.LoadTableAsync(["db", "v3_types"]);
        var scan = QueryEngine.BindIceberg(table);
        var scannedRows = new List<object?[]>();
        foreach (var b in scan.Read(CancellationToken.None))
        {
            using (b)
            {
                var outU = Assert.IsType<FixedSizeBinaryArray>(b.Column("u"));
                var outFx = Assert.IsType<FixedSizeBinaryArray>(b.Column("fx"));
                var outTm = Assert.IsType<Time64Array>(b.Column("tm"));
                var outV = Assert.IsType<StructArray>(b.Column("v"));
                Assert.IsType<NullArray>(b.Column("unk"));
                for (int i = 0; i < b.Length; i++)
                {
                    scannedRows.Add([
                        ((Int64Array)b.Column("id")).GetValue(i),
                        outU.GetBytes(i).ToArray(),
                        outFx.GetBytes(i).ToArray(),
                        outTm.GetValue(i),
                        ((BinaryArray)outV.Fields[1]).GetBytes(i).ToArray()
                    ]);
                }
            }
        }
        Assert.Equal(2, scannedRows.Count);
        Assert.Equal(uuid1, (byte[])scannedRows[0][1]!);
        Assert.Equal(fx2, (byte[])scannedRows[1][2]!);
        Assert.Equal(2_500_000L, (long)scannedRows[1][3]!);
        Assert.Equal(valBytes, (byte[])scannedRows[0][4]!);

        // Evolve schema: promote unknown -> string AND add NOT NULL column with initial-default + write-default
        var evo = await catalog.EvolveSchemaAsync(new IcebergSchemaEvolutionRequest(
            ["db", "v3_types"], Guid.NewGuid(), r1.TableUuid, r1.SnapshotId, 0,
            [
                new IcebergSchemaChange("promote", "unk", Type: "string"),
                new IcebergSchemaChange("add", "tier", Type: "string", Required: true,
                    InitialDefault: JsonDocument.Parse("\"gold\"").RootElement.Clone(),
                    WriteDefault: JsonDocument.Parse("\"platinum\"").RootElement.Clone())
            ]));
        Assert.Equal(1, evo.Rows);

        var evolvedTable = await catalog.LoadTableAsync(["db", "v3_types"]);
        // Also verify AND predicate with ADD COLUMN does not crash against older Parquet file
        using var andPred = JsonDocument.Parse("""{"op":"and","left":{"op":"ge","left":{"col":"id"},"right":{"lit":2}},"right":{"op":"eq","left":{"col":"tier"},"right":{"lit":"gold"}}}""");
        var evolvedScan = NativeIcebergScan.Bind(evolvedTable, IcebergScanPin.Create(evolvedTable), new EngineOptions(),
            required: new HashSet<string>(StringComparer.Ordinal) { "id", "unk", "tier" }, predicate: andPred.RootElement);
        var evoRows = new List<(long Id, bool UnkNull, string Tier)>();
        foreach (var b in QueryResources.Execute(evolvedScan, new EngineOptions(), CancellationToken.None, null))
        {
            using (b)
            {
                var ids = (Int64Array)b.Column("id");
                var unks = Assert.IsType<StringArray>(b.Column("unk"));
                var tiers = Assert.IsType<StringArray>(b.Column("tier"));
                for (int i = 0; i < b.Length; i++)
                    evoRows.Add((ids.GetValue(i)!.Value, unks.IsNull(i), tiers.GetString(i)));
            }
        }
        Assert.NotEmpty(evoRows);
        Assert.All(evoRows, r => { Assert.True(r.UnkNull); Assert.Equal("gold", r.Tier); });

        // Puffin LZ4 footer (flags & 0x1) + LZ4 blob codec round-trip
        byte[] rawBlob = TextEncoding.UTF8.GetBytes(string.Concat(Enumerable.Repeat("roaring-dv-payload-", 64)));
        byte[] lz4Blob = PuffinLz4.CompressFrame(rawBlob);
        string footerJson = JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["blobs"] = new[]
            {
                new Dictionary<string, object?>
                {
                    ["type"] = "deletion-vector-v1",
                    ["fields"] = new[] { 1 },
                    ["snapshot-id"] = 1L,
                    ["sequence-number"] = 1L,
                    ["offset"] = 4L,
                    ["length"] = (long)lz4Blob.Length,
                    ["compression-codec"] = "lz4"
                }
            }
        });
        byte[] compressedFooter = PuffinLz4.CompressFrame(TextEncoding.UTF8.GetBytes(footerJson));
        using var puffinStream = new MemoryStream();
        puffinStream.Write("PFA1"u8);
        puffinStream.Write(lz4Blob);
        puffinStream.Write("PFA1"u8); // Puffin v1 leading footer magic
        puffinStream.Write(compressedFooter);
        Span<byte> tail = stackalloc byte[12];
        BinaryPrimitives.WriteInt32LittleEndian(tail[..4], compressedFooter.Length);
        BinaryPrimitives.WriteInt32LittleEndian(tail[4..8], 0x1); // footer LZ4 compressed flag
        "PFA1"u8.CopyTo(tail[8..12]);
        puffinStream.Write(tail);

        puffinStream.Position = 0;
        var parsedPuffin = await PuffinFile.ReadFooterAsync(puffinStream);
        var blob = Assert.Single(parsedPuffin.Blobs);
        Assert.Equal("lz4", blob.CompressionCodec);
        Assert.Equal(rawBlob, await PuffinFile.ReadBlobAsync(puffinStream, blob));
    }

    [Fact]
    public async Task EqualityDeletesHandleSignedZeroFloatBinaryFixedTimeAndPromotedKeys()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(_root, ["db"]);
        catalog.CreateNamespace("db");
        string schemaJson = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":1,"name":"id","required":true,"type":"int"},
          {"id":2,"name":"f","required":false,"type":"float"},
          {"id":3,"name":"b","required":false,"type":"binary"},
          {"id":4,"name":"tm","required":false,"type":"time"}
        ]}
        """;
        var arrowSchema = new ArrowSchema([
            new ArrowField("id", Int32Type.Default, false),
            new ArrowField("f", FloatType.Default, true),
            new ArrowField("b", BinaryType.Default, true),
            new ArrowField("tm", new Time64Type(Apache.Arrow.Types.TimeUnit.Microsecond), true)
        ], null);

        var r1 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "eq_tbl"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson) { FormatVersion = 2 },
            (schema, dataDir, ct) =>
            {
                var batch = new RecordBatch(arrowSchema, [
                    new Int32Array.Builder().Append(1).Append(2).Append(3).Append(4).Append(5).Build(),
                    new FloatArray.Builder().Append(-0.0f).Append(1.5f).Append(2.5f).Append(3.5f).Append(float.NaN).Build(),
                    new BinaryArray.Builder().Append([1, 2]).Append([3, 4]).Append([5, 6]).Append([7, 8]).Append([9, 10]).Build(),
                    ArrowValues.Build(new Time64Type(Apache.Arrow.Types.TimeUnit.Microsecond), [100L, 200L, 300L, 400L, 500L])
                ], 5);
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [batch]), schema, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });

        // Promote id: int -> long so equality delete has widened long key against older int data file
        await catalog.EvolveSchemaAsync(new IcebergSchemaEvolutionRequest(
            ["db", "eq_tbl"], Guid.NewGuid(), r1.TableUuid, r1.SnapshotId, 0,
            [new IcebergSchemaChange("promote", "id", Type: "long")]));

        // Commit equality deletes:
        // (1) f = +0.0f MUST NOT delete -0.0f (row 1) per Iceberg total-order float equality, while float.NaN MUST delete row 5!
        var fDelSchema = new ArrowSchema([new ArrowField("f", FloatType.Default, true)], null);
        var del1 = await catalog.CommitDeletesAsync(
            new IcebergDeleteCommitRequest(["db", "eq_tbl"], Guid.NewGuid(), r1.TableUuid, r1.SnapshotId),
            (tbl, dataDir, _, ct) => Task.FromResult(IcebergDeleteWriter.WriteEqualityDeletes(
                new Relation(fDelSchema, _ => [new RecordBatch(fDelSchema, [new FloatArray.Builder().Append(+0.0f).Append(float.NaN).Build()], 2)]),
                tbl.Metadata.CurrentSchema, [2], dataDir, cancellationToken: ct)));

        // (2) b = [3,4] deletes row 2
        var bDelSchema = new ArrowSchema([new ArrowField("b", BinaryType.Default, true)], null);
        var del2 = await catalog.CommitDeletesAsync(
            new IcebergDeleteCommitRequest(["db", "eq_tbl"], Guid.NewGuid(), r1.TableUuid, del1.SnapshotId),
            (tbl, dataDir, _, ct) => Task.FromResult(IcebergDeleteWriter.WriteEqualityDeletes(
                new Relation(bDelSchema, _ => [new RecordBatch(bDelSchema, [new BinaryArray.Builder().Append([3, 4]).Build()], 1)]),
                tbl.Metadata.CurrentSchema, [3], dataDir, cancellationToken: ct)));

        // (3) promoted id = 3L deletes row 3 (int -> long promotion match)
        var idDelSchema = new ArrowSchema([new ArrowField("id", Int64Type.Default, true)], null);
        await catalog.CommitDeletesAsync(
            new IcebergDeleteCommitRequest(["db", "eq_tbl"], Guid.NewGuid(), r1.TableUuid, del2.SnapshotId),
            (tbl, dataDir, _, ct) => Task.FromResult(IcebergDeleteWriter.WriteEqualityDeletes(
                new Relation(idDelSchema, _ => [new RecordBatch(idDelSchema, [new Int64Array.Builder().Append(3L).Build()], 1)]),
                tbl.Metadata.CurrentSchema, [1], dataDir, cancellationToken: ct)));

        var table = await catalog.LoadTableAsync(["db", "eq_tbl"]);
        var remaining = new List<long>();
        foreach (var batch in QueryEngine.BindIceberg(table, columns: ["id"]).Read(CancellationToken.None))
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                    remaining.Add(((Int64Array)batch.Column(0)).GetValue(i)!.Value);
        // Row 1 (-0.0f survives +0.0f delete) and row 4 survive; rows 2 (binary), 3 (promoted int->long), 5 (NaN) are deleted!
        Assert.Equal([1L, 4L], remaining);
    }

    [Fact]
    public async Task ManifestListPartitionSummariesPruneBeforeAvroOpenAndTruncate16AndFullTypePruningWork()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(_root, ["db"]);
        catalog.CreateNamespace("db");
        string schemaJson = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":1,"name":"id","required":true,"type":"long"},
          {"id":2,"name":"region","required":false,"type":"string"},
          {"id":3,"name":"note","required":false,"type":"string"},
          {"id":4,"name":"raw","required":false,"type":"binary"},
          {"id":5,"name":"amount","required":false,"type":"decimal(10,2)"},
          {"id":6,"name":"flag","required":false,"type":"boolean"}
        ]}
        """;
        var arrowSchema = new ArrowSchema([
            new ArrowField("id", Int64Type.Default, false),
            new ArrowField("region", StringType.Default, true),
            new ArrowField("note", StringType.Default, true),
            new ArrowField("raw", BinaryType.Default, true),
            new ArrowField("amount", new Decimal128Type(10, 2), true),
            new ArrowField("flag", BooleanType.Default, true)
        ], null);

        RecordBatch MakeBatch(long id, string region, string note, byte[] raw, decimal amount, bool flag)
        {
            var dec = new Decimal128Array.Builder(new Decimal128Type(10, 2)).Append(amount).Build();
            return new RecordBatch(arrowSchema, [
                new Int64Array.Builder().Append(id).Build(),
                new StringArray.Builder().Append(region).Build(),
                new StringArray.Builder().Append(note).Build(),
                new BinaryArray.Builder().Append(raw).Build(),
                dec,
                new BooleanArray.Builder().Append(flag).Build()
            ], 1);
        }

        var createReq = new IcebergWriteRequest(["db", "pruned_tbl"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson,
            InitialPartition: [new IcebergPartitionChange("add", "region", SourceColumn: "region", Transform: "identity")])
        {
            FormatVersion = 2
        };
        IcebergDataFile? file1 = null;
        var r1 = await catalog.WriteAsync(createReq, (schema, spec, dataDir, ct) =>
        {
            var longNote = "alpha-😀-0123456789-extra-suffix";
            var allFf = Enumerable.Repeat((byte)0xFF, 24).ToArray();
            var w = IcebergDataWriter.WriteWithDigest(
                new Relation(arrowSchema, _ => [MakeBatch(1, "us-east", longNote, allFf, 10.50m, true)]),
                schema, spec, dataDir, ct);
            file1 = Assert.Single(w.Files);
            return new IcebergStagedData(w.Files, w.InputSha256);
        });

        // Verify truncate(16) UTF-8 rune lower/upper bounds & all-0xFF binary upper-bound omission
        Assert.NotNull(file1);
        string lowerNote = TextEncoding.UTF8.GetString(file1!.LowerBounds![3]);
        string upperNote = TextEncoding.UTF8.GetString(file1.UpperBounds![3]);
        Assert.Equal(16, lowerNote.EnumerateRunes().Count());
        Assert.True(string.CompareOrdinal(lowerNote, upperNote) < 0);
        Assert.True(file1.LowerBounds.ContainsKey(4));
        Assert.Equal(16, file1.LowerBounds[4].Length);
        Assert.False(file1.UpperBounds.ContainsKey(4)); // 16 leading 0xFF bytes cannot increment -> omit upper bound

        // Append a second manifest in a distinct partition "eu-west"
        await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "pruned_tbl"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: r1.TableUuid, ExpectedSnapshotId: r1.SnapshotId),
            (schema, spec, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(
                    new Relation(arrowSchema, _ => [MakeBatch(2, "eu-west", "zeta-value", [0x01, 0x02], 99.95m, false)]),
                    schema, spec, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });

        // Verify manifest_file.partitions (field-id 507) was populated on both manifests
        var table = await catalog.LoadTableAsync(["db", "pruned_tbl"]);
        var currentSnap = table.Metadata.Snapshots.Single(s => s.SnapshotId == table.Metadata.CurrentSnapshotId!.Value);
        var manifests = new List<IcebergManifest>();
        await using (var listStream = await table.Files.OpenReadAsync(currentSnap.ManifestList))
            await foreach (var m in new IcebergManifestReader().ReadManifestListAsync(listStream))
                manifests.Add(m);
        Assert.Equal(2, manifests.Count);
        Assert.All(manifests, m =>
        {
            Assert.NotNull(m.Partitions);
            var summary = Assert.Single(m.Partitions!);
            Assert.NotNull(summary.LowerBound);
            Assert.NotNull(summary.UpperBound);
        });

        // Verify manifest-level pruning skips opening the non-matching Avro manifest completely
        var openedPaths = new List<string>();
        var countingIo = new CountingFileIO(table.Files, openedPaths);
        var countingTable = await IcebergTable.LoadAsync(countingIo, table.MetadataLocation);
        openedPaths.Clear();
        using var eqEu = JsonDocument.Parse("""{"op":"eq","left":{"col":"region"},"right":{"lit":"eu-west"}}""");
        var estEu = await NativeIcebergScan.EstimateAsync(countingTable, IcebergScanPin.Create(countingTable),
            ["id", "region"], eqEu.RootElement, 64L << 20, CancellationToken.None);
        Assert.Equal(1, estEu.DataFiles);
        Assert.Equal(1, estEu.RecordCount);
        var openedManifests = openedPaths.Where(p => p.EndsWith(".avro", StringComparison.Ordinal) && !p.Contains("list.avro")).ToList();
        Assert.Single(openedManifests);

        // Verify filtered scan returns only row 2
        var filteredScan = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table),
            new EngineOptions(), required: new HashSet<string>(StringComparer.Ordinal) { "id", "region" }, predicate: eqEu.RootElement);
        var ids = new List<long>();
        foreach (var b in QueryResources.Execute(filteredScan, new EngineOptions(), CancellationToken.None, null))
            using (b)
                for (int i = 0; i < b.Length; i++) ids.Add(((Int64Array)b.Column("id")).GetValue(i)!.Value);
        Assert.Equal([2L], ids);

        // Verify full-type file pruning on decimal and boolean
        using var decPred = JsonDocument.Parse("""{"op":"gt","left":{"col":"amount"},"right":{"lit":{"type":"decimal","value":"5000","scale":2}}}""");
        var decIds = new List<long>();
        foreach (var b in QueryResources.Execute(NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), new EngineOptions(),
            required: new HashSet<string>(StringComparer.Ordinal) { "id" }, predicate: decPred.RootElement), new EngineOptions(), CancellationToken.None, null))
            using (b)
                for (int i = 0; i < b.Length; i++) decIds.Add(((Int64Array)b.Column("id")).GetValue(i)!.Value);
        Assert.Equal([2L], decIds);

        using var boolPred = JsonDocument.Parse("""{"op":"eq","left":{"col":"flag"},"right":{"lit":true}}""");
        var boolIds = new List<long>();
        foreach (var b in QueryResources.Execute(NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), new EngineOptions(),
            required: new HashSet<string>(StringComparer.Ordinal) { "id" }, predicate: boolPred.RootElement), new EngineOptions(), CancellationToken.None, null))
            using (b)
                for (int i = 0; i < b.Length; i++) boolIds.Add(((Int64Array)b.Column("id")).GetValue(i)!.Value);
        Assert.Equal([1L], boolIds);
    }

    [Fact]
    public async Task DefaultSortOrderSortsStagedOutputStampsSortOrderIdAndHonorsZstdAndParquetWriteProperties()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(_root, ["db"]);
        catalog.CreateNamespace("db");
        string schemaJson = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":1,"name":"id","required":true,"type":"long"},
          {"id":2,"name":"label","required":false,"type":"string"}
        ]}
        """;
        var arrowSchema = new ArrowSchema([
            new ArrowField("id", Int64Type.Default, false),
            new ArrowField("label", StringType.Default, true)
        ], null);

        var empty = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "sorted_tbl"], IcebergWriteMode.CreateEmpty, Guid.NewGuid(), schemaJson) { FormatVersion = 2 },
            (_, _, _) => new([], new string('0', 64)));

        // Evolve sort order: id DESC NULLS FIRST
        var sortReceipt = await catalog.EvolveSortOrderAsync(new IcebergSortOrderEvolutionRequest(
            ["db", "sorted_tbl"], Guid.NewGuid(), empty.TableUuid, null, 0,
            [new IcebergSortFieldSpec("id", "identity", "desc", "nulls-first")]));
        Assert.True(sortReceipt.Rows > 0);

        var loaded = await catalog.LoadTableAsync(["db", "sorted_tbl"]);
        Assert.Equal(sortReceipt.Rows, loaded.Metadata.DefaultSortOrderId);

        // Write unsorted rows using WriteForTableWithDigest — must sort descending, stamp SortOrderId, use ZSTD + dictionary encoding
        var unsorted = new RecordBatch(arrowSchema, [
            new Int64Array.Builder().Append(3L).Append(1L).Append(5L).Append(2L).Append(4L).Build(),
            new StringArray.Builder().Append("c").Append("a").Append("e").Append("b").Append("d").Build()
        ], 5);

        IcebergDataFile? writtenFile = null;
        var writeReceipt = await catalog.WriteWithMetadataAsync(
            new IcebergWriteRequest(["db", "sorted_tbl"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: empty.TableUuid, ExpectedSnapshotId: null),
            (meta, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteForTableWithDigest(
                    new Relation(arrowSchema, _ => [unsorted]), meta, dataDir, cancellationToken: ct);
                writtenFile = Assert.Single(w.Files);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });
        Assert.Equal(5, writeReceipt.Rows);
        Assert.NotNull(writtenFile);
        Assert.Equal(loaded.Metadata.DefaultSortOrderId, writtenFile!.SortOrderId);

        // Verify physical order inside Parquet file is [5, 4, 3, 2, 1], compression is ZSTD, and dictionary is enabled
        string localParquet = new Uri(writtenFile.FilePath).LocalPath;
        using (var reader = new FileReader(localParquet))
        {
            using var pr = reader.ParquetReader;
            using var rg = pr.RowGroup(0);
            using var colChunk = rg.MetaData.GetColumnChunkMetaData(1);
            Assert.Equal(Compression.Zstd, colChunk.Compression);
            Assert.Contains(colChunk.Encodings, e => e is ParquetSharp.Encoding.PlainDictionary or ParquetSharp.Encoding.RleDictionary);

            using var batches = reader.GetRecordBatchReader();
            var ids = new List<long>();
            while (await batches.ReadNextRecordBatchAsync() is { } b)
                using (b)
                    for (int i = 0; i < b.Length; i++) ids.Add(((Int64Array)b.Column(0)).GetValue(i)!.Value);
            Assert.Equal([5L, 4L, 3L, 2L, 1L], ids);
        }

        // Verify FromTableProperties overrides compression codec to snappy & metrics mode to counts
        var customProps = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["write.parquet.compression-codec"] = "snappy",
            ["write.parquet.dict-size-bytes"] = "0",
            ["write.metadata.metrics.default"] = "counts",
            ["write.metadata.metrics.column.id"] = "full"
        };
        var opts = IcebergDataWriteOptions.FromTableProperties(customProps, sortOrderId: 1);
        Assert.Equal("snappy", opts.CompressionCodec);
        Assert.False(opts.EnableDictionary);
        var snappyRes = IcebergDataWriter.WriteWithDigest(
            new Relation(arrowSchema, _ => [new RecordBatch(arrowSchema, [
                new Int64Array.Builder().Append(10L).Build(),
                new StringArray.Builder().Append("hello").Build()
            ], 1)]),
            loaded.Metadata.CurrentSchema, _root, options: opts);
        var snappyFile = Assert.Single(snappyRes.Files);
        Assert.True(snappyFile.LowerBounds!.ContainsKey(1));
        Assert.False(snappyFile.LowerBounds.ContainsKey(2)); // counts-only omits bounds
        using (var reader = new FileReader(new Uri(snappyFile.FilePath).LocalPath))
        {
            using var pr = reader.ParquetReader;
            using var rg = pr.RowGroup(0);
            using var colChunk = rg.MetaData.GetColumnChunkMetaData(0);
            Assert.Equal(Compression.Snappy, colChunk.Compression);
        }
    }

    private sealed class CountingFileIO(IIcebergFileIO inner, List<string> opened) : IIcebergFileIO, IIcebergLocationAccess
    {
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default)
        {
            opened.Add(location);
            return inner.OpenReadAsync(location, cancellationToken);
        }

        public bool IsRemote => ((IIcebergLocationAccess)inner).IsRemote;
        public string ResolveLocation(string location) => ((IIcebergLocationAccess)inner).ResolveLocation(location);
    }
}
