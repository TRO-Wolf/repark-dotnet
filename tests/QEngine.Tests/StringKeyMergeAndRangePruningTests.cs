using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class StringKeyMergeAndRangePruningTests
{
    private static readonly Schema BarSchema = new([
        new Field("contract_symbol", StringType.Default, nullable: false),
        new Field("ticker_epoch", StringType.Default, nullable: false),
        new Field("open", DoubleType.Default, nullable: false),
        new Field("total_volume", Int64Type.Default, nullable: false)
    ], null);

    private static Relation MakeBars(int start, int count, string prefix, double priceScale = 1.0)
    {
        const int BatchRows = 4096;
        return new Relation(BarSchema, Yield);

        IEnumerable<RecordBatch> Yield(CancellationToken ct)
        {
            for (int off = 0; off < count; off += BatchRows)
            {
                ct.ThrowIfCancellationRequested();
                int take = Math.Min(BatchRows, count - off);
                var syms = new StringArray.Builder();
                var keys = new StringArray.Builder();
                var opens = new DoubleArray.Builder();
                var vols = new Int64Array.Builder();
                opens.Reserve(take);
                vols.Reserve(take);
                for (int i = 0; i < take; i++)
                {
                    int idx = start + off + i;
                    syms.Append(prefix);
                    keys.Append($"{prefix}-{idx:D8}");
                    opens.Append((1000.0 + (idx % 500)) * priceScale);
                    vols.Append(idx + 1L);
                }
                yield return new RecordBatch(BarSchema, [syms.Build(), keys.Build(), opens.Build(), vols.Build()], take);
            }
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task LargeStringKeyMergeMatchesIdenticallyAcrossResidentSpilledCowAndMor(bool mor, bool forceSpill)
    {
        string root = Directory.CreateTempSubdirectory("qengine-string-merge-").FullName;
        string spill = Path.Combine(root, "spill");
        Directory.CreateDirectory(spill);
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
            catalog.CreateNamespace("db");
            string[] tbl = ["db", $"bars_{(mor ? "mor" : "cow")}_{(forceSpill ? "spill" : "ram")}"];
            var props = mor
                ? new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["write.delete.mode"] = "merge-on-read",
                    ["write.update.mode"] = "merge-on-read",
                    ["write.merge.mode"] = "merge-on-read"
                }
                : null;
            string schemaJson = IcebergDataWriter.SchemaJson(BarSchema, formatVersion: mor ? 3 : 2);
            const int TargetRows = 25_000;
            const int OverlapRows = 20_000;
            const int NewRows = 5_000;

            var created = await catalog.WriteAsync(
                new(tbl, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson)
                {
                    FormatVersion = mor ? 3 : 2,
                    TableProperties = props
                },
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeBars(0, TargetRows, "ESZ08", 1.0), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });

            var mergeClause = SqlPlanner.ParseMergeClause(
                "target.ticker_epoch = source.ticker_epoch " +
                "WHEN MATCHED THEN UPDATE SET contract_symbol = source.contract_symbol, ticker_epoch = source.ticker_epoch, open = source.open, total_volume = source.total_volume " +
                "WHEN NOT MATCHED THEN INSERT (contract_symbol, ticker_epoch, open, total_volume) VALUES (source.contract_symbol, source.ticker_epoch, source.open, source.total_volume)",
                "target", "source");

            var opts = forceSpill
                ? new EngineOptions(BatchSize: 4096, MaxStateRows: 4096, MaxMemoryBytes: 64L << 20, SpillDirectory: spill, MaxSpillBytes: 512L << 20)
                : new EngineOptions(BatchSize: 8192, MaxStateRows: 1_000_000, MaxMemoryBytes: 256L << 20, SpillDirectory: spill);

            var receipt = await IcebergRowMutation.SqlMergeAsync(
                catalog,
                new(tbl, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge",
                    created.TableUuid, created.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                MakeBars(TargetRows - OverlapRows, OverlapRows + NewRows, "ESZ08", 2.0),
                JsonSerializer.SerializeToElement(mergeClause),
                opts,
                maxStageBytes: 256L << 20);

            Assert.Equal(OverlapRows, receipt.Updated);
            Assert.Equal(NewRows, receipt.Inserted);
            Assert.Equal(0, receipt.Deleted);

            var table = await catalog.LoadTableAsync(tbl);
            var scan = QueryEngine.BindIceberg(table, new EngineOptions());
            long count = 0;
            double openAt0 = 0, openAt10000 = 0, openAt29999 = 0;
            foreach (var batch in scan.Read(default))
            {
                using (batch)
                {
                    var keys = (StringArray)batch.Column("ticker_epoch");
                    var opens = (DoubleArray)batch.Column("open");
                    for (int i = 0; i < batch.Length; i++)
                    {
                        count++;
                        string k = keys.GetString(i);
                        if (k == "ESZ08-00000000") openAt0 = opens.GetValue(i)!.Value;
                        else if (k == "ESZ08-00010000") openAt10000 = opens.GetValue(i)!.Value;
                        else if (k == "ESZ08-00029999") openAt29999 = opens.GetValue(i)!.Value;
                    }
                }
            }
            Assert.Equal(TargetRows + NewRows, count);
            Assert.Equal(1000.0, openAt0); // untouched
            Assert.Equal(2000.0, openAt10000); // updated (scale=2.0)
            Assert.Equal((1000.0 + (29999 % 500)) * 2.0, openAt29999); // inserted
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public async Task StringRangePruningSkipsUntouchedFilesEvenWithMoreThan64DistinctMergeKeys()
    {
        string root = Directory.CreateTempSubdirectory("qengine-range-prune-").FullName;
        try
        {
            var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
            catalog.CreateNamespace("db");
            string[] tbl = ["db", "disjoint_strings"];
            string schemaJson = IcebergDataWriter.SchemaJson(BarSchema, formatVersion: 2);

            // Seed 3 distinct files with disjoint UTF-8 key ranges: AAA-*, MMM-*, ZZZ-*
            var c1 = await catalog.WriteAsync(
                new(tbl, IcebergWriteMode.Create, Guid.NewGuid(), schemaJson),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeBars(0, 200, "AAA", 1.0), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });
            var c2 = await catalog.WriteAsync(
                new(tbl, IcebergWriteMode.Append, Guid.NewGuid(), schemaJson, c1.TableUuid, c1.SnapshotId, true),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeBars(0, 200, "MMM", 1.0), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });
            var c3 = await catalog.WriteAsync(
                new(tbl, IcebergWriteMode.Append, Guid.NewGuid(), schemaJson, c1.TableUuid, c2.SnapshotId, true),
                (iceSchema, spec, dir, ct) =>
                {
                    var res = IcebergDataWriter.WriteWithDigest(MakeBars(0, 200, "ZZZ", 1.0), iceSchema, spec, dir, ct);
                    return new(res.Files, res.InputSha256);
                });

            // MERGE 100 (>64!) keys strictly inside "MMM-*" range
            var mergeClause = SqlPlanner.ParseMergeClause(
                "t.ticker_epoch = s.ticker_epoch WHEN MATCHED THEN UPDATE SET open = s.open",
                "t", "s");
            var merged = await IcebergRowMutation.SqlMergeAsync(
                catalog,
                new(tbl, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge",
                    c1.TableUuid, c3.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
                MakeBars(0, 100, "MMM", 5.0),
                JsonSerializer.SerializeToElement(mergeClause),
                new EngineOptions(),
                maxStageBytes: 64L << 20);
            Assert.Equal(100, merged.Updated);

            // Verify only 1 file (MMM) was replaced; AAA and ZZZ kept their original snapshot IDs!
            var table = await catalog.LoadTableAsync(tbl);
            var snap = table.Metadata.SelectSnapshot()!;
            Assert.Equal("1", snap.Summary["deleted-data-files"]);
            Assert.Equal("1", snap.Summary["added-data-files"]);
            Assert.Equal("3", snap.Summary["total-data-files"]);
        }
        finally
        {
            if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
        }
    }
}
