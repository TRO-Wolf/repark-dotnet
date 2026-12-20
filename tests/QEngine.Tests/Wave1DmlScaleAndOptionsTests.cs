using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class Wave1DmlScaleAndOptionsTests
{
    private static readonly Schema RowSchema = new([
        new Field("id", Int64Type.Default, nullable: false),
        new Field("grp", StringType.Default, nullable: false),
        new Field("val", Int64Type.Default, nullable: false)
    ], null);

    private static Relation MakeRows(IEnumerable<(long Id, string Grp, long Val)> rows)
    {
        var list = rows.ToList();
        return new Relation(RowSchema, _ =>
        {
            var ids = new Int64Array.Builder();
            var grps = new StringArray.Builder();
            var vals = new Int64Array.Builder();
            foreach (var (id, grp, val) in list)
            {
                ids.Append(id);
                grps.Append(grp);
                vals.Append(val);
            }
            return [new RecordBatch(RowSchema, [ids.Build(), grps.Build(), vals.Build()], list.Count)];
        });
    }

    private static List<(long Id, string Grp, long Val)> ReadAll(IcebergLocalCatalog catalog, string[] id, EngineOptions options)
    {
        var table = catalog.LoadTableAsync(id).GetAwaiter().GetResult();
        var scan = QueryEngine.BindIceberg(table, options);
        var result = new List<(long, string, long)>();
        foreach (var batch in scan.Read(default))
        {
            using (batch)
            {
                var ids = (Int64Array)batch.Column("id");
                var grps = (StringArray)batch.Column("grp");
                var vals = (Int64Array)batch.Column("val");
                for (int i = 0; i < batch.Length; i++)
                    result.Add((ids.GetValue(i)!.Value, grps.GetString(i), vals.GetValue(i)!.Value));
            }
        }
        return result.OrderBy(r => r.Item1).ToList();
    }

    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public async Task MorDeleteUpdateMergeAndReadbackExceedMaxStateRowsWithRoaringAccounting(int formatVersion)
    {
        string root = Directory.CreateTempSubdirectory("qengine-wave1-mor-").FullName;
        string spill = Path.Combine(root, "spill");
        Directory.CreateDirectory(spill);
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
            catalog.CreateNamespace("db");
            string[] tbl = ["db", $"t_v{formatVersion}"];
            var props = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["write.delete.mode"] = "merge-on-read",
                ["write.update.mode"] = "merge-on-read",
                ["write.merge.mode"] = "merge-on-read"
            };
            const int TotalRows = 2500;
            var seed = Enumerable.Range(0, TotalRows).Select(i => ((long)i, i % 2 == 0 ? "even" : "odd", (long)i)).ToList();
            string schemaJson = IcebergDataWriter.SchemaJson(RowSchema, formatVersion: formatVersion);
            var created = await catalog.WriteAsync(
                new(tbl, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson)
                {
                    FormatVersion = formatVersion,
                    TableProperties = props
                },
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeRows(seed), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });

            // MaxStateRows=250 is 10x smaller than the 2,500 mutated rows.
            var tightOptions = new EngineOptions(BatchSize: 256, MaxStateRows: 250, MaxMemoryBytes: 64L << 20, SpillDirectory: spill);

            // 1. MOR UPDATE over 1,250 rows (> MaxStateRows)
            var updClause = SqlPlanner.ParseUpdateClause("val = val + 10000 WHERE grp = 'even'");
            var upd = await IcebergRowMutation.UpdateAsync(
                catalog,
                new(tbl, IcebergWriteMode.Overwrite, Guid.NewGuid(), "update",
                    created.TableUuid, created.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                JsonSerializer.SerializeToElement(updClause.Predicate),
                JsonSerializer.SerializeToElement(updClause.Assignments),
                tightOptions, maxStageBytes: 64L << 20);
            Assert.Equal(1250, upd.Rows);

            // Read back with tight MaxStateRows=250 (1,250 live deletes in Roaring64 must succeed!)
            var afterUpdate = ReadAll(catalog, tbl, tightOptions);
            Assert.Equal(TotalRows, afterUpdate.Count);
            Assert.Equal(10000, afterUpdate[0].Val);
            Assert.Equal(1, afterUpdate[1].Val);

            // 2. MOR SQL MERGE updating 1,000 rows & inserting 100 rows (> MaxStateRows with spill)
            var mergeSrc = Enumerable.Range(0, 1000).Select(i => ((long)i, "merged", (long)(i + 50000)))
                .Concat(Enumerable.Range(TotalRows, 100).Select(i => ((long)i, "new", (long)i)));
            var mergeClause = SqlPlanner.ParseMergeClause(
                "t.id = s.id WHEN MATCHED THEN UPDATE SET grp = s.grp, val = s.val WHEN NOT MATCHED THEN INSERT (id, grp, val) VALUES (s.id, s.grp, s.val)",
                "t", "s");
            var headBeforeMerge = await catalog.LoadTableAsync(tbl);
            var merged = await IcebergRowMutation.SqlMergeAsync(
                catalog,
                new(tbl, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge",
                    created.TableUuid, headBeforeMerge.Metadata.CurrentSnapshotId, true,
                    ExpectedSchemaId: headBeforeMerge.Metadata.CurrentSchemaId,
                    ExpectedSpecId: headBeforeMerge.Metadata.DefaultSpecId),
                MakeRows(mergeSrc),
                JsonSerializer.SerializeToElement(mergeClause),
                tightOptions,
                maxStageBytes: 64L << 20);
            Assert.Equal(1000, merged.Updated);
            Assert.Equal(100, merged.Inserted);

            var afterMerge = ReadAll(catalog, tbl, tightOptions);
            Assert.Equal(TotalRows + 100, afterMerge.Count);
            Assert.Equal("merged", afterMerge[0].Grp);
            Assert.Equal(50000, afterMerge[0].Val);
            Assert.Equal("new", afterMerge[^1].Grp);

            // 3. MOR DELETE over 1,500 rows (> MaxStateRows)
            var delPred = SqlPlanner.ParsePredicate("id < 1500");
            var headBeforeDel = await catalog.LoadTableAsync(tbl);
            var del = await IcebergRowMutation.ApplyMergeOnReadDeleteAsync(
                catalog,
                new IcebergDeleteCommitRequest(tbl, Guid.NewGuid(), created.TableUuid, headBeforeDel.Metadata.CurrentSnapshotId),
                JsonSerializer.SerializeToElement(delPred),
                tightOptions);
            Assert.Equal(1500, del.Deleted);

            var afterDel = ReadAll(catalog, tbl, tightOptions);
            Assert.Equal(TotalRows + 100 - 1500, afterDel.Count);
            Assert.Equal(1500, afterDel[0].Id);
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public async Task MergeIndexReportsActionableErrorWithoutSpillDirectory()
    {
        string root = Directory.CreateTempSubdirectory("qengine-wave1-msg-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
            catalog.CreateNamespace("db");
            string[] tbl = ["db", "t"];
            string schemaJson = IcebergDataWriter.SchemaJson(RowSchema, formatVersion: 2);
            var created = await catalog.WriteAsync(
                new(tbl, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeRows([(1, "a", 10)]), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });
            var mergeClause = SqlPlanner.ParseMergeClause(
                "t.id = s.id WHEN MATCHED THEN UPDATE SET val = s.val", "t", "s");
            var req = new IcebergWriteRequest(tbl, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge",
                created.TableUuid, created.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0);

            var memErr = await Assert.ThrowsAsync<StateLimitException>(() => IcebergRowMutation.SqlMergeAsync(
                catalog, req, MakeRows([(1, "a", 1), (2, "b", 2)]), JsonSerializer.SerializeToElement(mergeClause),
                new EngineOptions(MaxMemoryBytes: 512, MaxStateRows: 100), maxStageBytes: 16L << 20));
            Assert.Contains("spillDirectory", memErr.Message);
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
        }
    }
}
