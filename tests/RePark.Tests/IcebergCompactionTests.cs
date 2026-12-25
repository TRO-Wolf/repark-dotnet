using Apache.Arrow;
using Apache.Arrow.Types;
using Microsoft.Data.Sqlite;
using QEngine.Iceberg;
using System.Security.Cryptography;
using System.Text.Json;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergCompactionTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("iceberg-compaction-engine-");
    private readonly IcebergLocalCatalog catalog;
    private static readonly string[] Identifier = ["lab", "events"];
    private static readonly Schema Schema = new([
        new Field("id", Int32Type.Default, true), new Field("rate", FloatType.Default, true),
        new Field("amount", new Decimal128Type(6, 2), true), new Field("label", StringType.Default, true)
    ], null);
    private static readonly Row[] First = [new(1, "α"), new(2, null)];
    private static readonly Row[] Second = [new(3, "γ"), new(3, "γ")];

    public IcebergCompactionTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root.FullName, ["lab"]);
        catalog.CreateNamespace("lab");
    }

    public void Dispose() => root.Delete(true);

    [Fact]
    public async Task RepeatedCompactionKeepsThisReplacementsDeletionsAndPriorHistory()
    {
        await Seed();
        var first = await IcebergCompaction.CompactAsync(catalog, Request(await catalog.LoadTableAsync(Identifier)));
        var prior = await catalog.LoadTableAsync(Identifier);
        var previous = await IcebergMetadataInspection.InspectAsync(prior);
        Assert.Equal(3, previous.Current.DataManifests);
        await Append(First);
        await Append(Second);
        var before = await catalog.LoadTableAsync(Identifier);
        var request = Request(before);
        var second = await IcebergCompaction.CompactAsync(catalog, request);
        var fresh = await catalog.LoadTableAsync(Identifier);
        var usage = await IcebergMetadataInspection.InspectAsync(fresh);
        Assert.Equal(6, usage.SnapshotCount);
        Assert.Equal(19, usage.ManifestVisits);
        Assert.Equal(4, usage.Current.DataManifests);
        Assert.Equal(7, usage.HistoryOnly.DataManifests);
        Assert.Equal(previous, await IcebergMetadataInspection.InspectAsync(prior));
        Assert.Equal(ReadRows(prior), ReadRows(fresh, first.SnapshotId));
        Assert.Equal(ReadRows(before), ReadRows(fresh));
        Assert.True((await IcebergCompaction.CompactAsync(catalog, request)).Replayed);

        var reader = new IcebergManifestReader();
        var snapshot = fresh.Metadata.SelectSnapshot()!;
        int replacements = 0;
        await using var list = await fresh.Files.OpenReadAsync(snapshot.ManifestList);
        await foreach (var manifest in reader.ReadManifestListAsync(list))
        {
            Assert.Equal(second.SnapshotId, manifest.AddedSnapshotId);
            await using var source = await fresh.Files.OpenReadAsync(manifest.ManifestPath);
            await foreach (var entry in reader.ReadManifestAsync(source, manifest))
            {
                Assert.Equal(second.SnapshotId, entry.SnapshotId);
                if (entry.Status == IcebergEntryStatus.Deleted) replacements++;
            }
        }
        Assert.Equal(3, replacements);
    }

    [Fact]
    public async Task ReplacesOnlySmallFilesAndPreservesDuplicatesAndHistoricalRows()
    {
        await Seed();
        var smallTable = await catalog.LoadTableAsync(Identifier);
        var small = await LiveFiles(smallTable);
        var largeRows = Enumerable.Range(0, 200).Select(value => new Row(100 + value, Guid.NewGuid().ToString("D"))).ToArray();
        await Append(largeRows);
        var before = await catalog.LoadTableAsync(Identifier);
        var all = await LiveFiles(before);
        var large = all.Keys.Except(small.Keys).Single();
        long threshold = small.Values.Max(file => file.FileSizeInBytes);
        Assert.True(all[large].FileSizeInBytes > threshold);
        var request = Request(before, new() { SmallFileBytes = threshold });
        var receipt = await IcebergCompaction.CompactAsync(catalog, request);
        Assert.False(receipt.Replayed); Assert.False(receipt.Unchanged);
        Assert.Equal((2, 1, 4L, "compaction"), (receipt.InputFiles, receipt.OutputFiles, receipt.Rows, receipt.Kind));
        var fresh = await catalog.LoadTableAsync(Identifier);
        var files = await LiveFiles(fresh);
        Assert.Equal(2, files.Count);
        Assert.Equal(new[] { large }, files.Keys.Intersect(all.Keys));
        Assert.Equal("replace", fresh.Metadata.SelectSnapshot()!.Summary["operation"]);
        Assert.Equal(before.Metadata.CurrentSnapshotId, fresh.Metadata.SelectSnapshot()!.ParentSnapshotId);
        Assert.Equal(ReadRows(before), ReadRows(fresh));
        Assert.Equal(ReadRows(before), ReadRows(fresh, before.Metadata.CurrentSnapshotId));
        Assert.Equal(2, ReadRows(fresh).Count(row => row.Id == 3));
        var replay = await IcebergCompaction.CompactAsync(catalog, request);
        Assert.True(replay.Replayed); Assert.Equal(receipt.SnapshotId, replay.SnapshotId);
        Assert.Equal(replay, catalog.ReconcileCompaction(Identifier, request.OperationId));
        var unchanged = await IcebergCompaction.CompactAsync(catalog, Request(fresh, new() { SmallFileBytes = 1 }));
        Assert.True(unchanged.Unchanged); Assert.Equal((0, 0, 0L), (unchanged.InputFiles, unchanged.OutputFiles, unchanged.Rows));
        Assert.Equal(fresh.MetadataLocation, (await catalog.LoadTableAsync(Identifier)).MetadataLocation);
    }

    [Theory]
    [InlineData("rows")]
    [InlineData("input")]
    [InlineData("decoded")]
    [InlineData("output")]
    public async Task BudgetFailuresPublishNothingAndRemoveOnlyOwnedStaging(string limit)
    {
        await Seed();
        var before = await catalog.LoadTableAsync(Identifier);
        var files = Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order().ToArray();
        var options = limit switch
        {
            "rows" => new IcebergCompactionOptions { MaxRows = 3 },
            "input" => new IcebergCompactionOptions { MaxInputBytes = 1 },
            "decoded" => new IcebergCompactionOptions { MaxDecodedBytes = 1 },
            _ => new IcebergCompactionOptions { MaxOutputBytes = 1 }
        };
        var request = Request(before, options);
        await Assert.ThrowsAsync<InvalidDataException>(() => IcebergCompaction.CompactAsync(catalog, request));
        Assert.Equal(before.MetadataLocation, (await catalog.LoadTableAsync(Identifier)).MetadataLocation);
        Assert.Equal(files, Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order());
        Assert.Null(catalog.ReconcileCompaction(Identifier, request.OperationId));
        Assert.Equal(0, await StagedAttempts());
    }

    private async Task<int> StagedAttempts() =>
        (await new IcebergLocalCatalog(root.FullName).InspectMetadataAsync(Identifier)).Activity!.CompactionStagingAttempts;

    [Fact]
    public async Task DuplicateCompactionsRetireOnlyTheirOwnAttempt()
    {
        await Seed();
        var before = await catalog.LoadTableAsync(Identifier);
        var request = Request(before);
        IcebergWriteReceipt? winner = null;
        var replay = await catalog.CompactAsync(request, (plan, directory, token) =>
        {
            Assert.Equal(1, StagedAttempts().GetAwaiter().GetResult());
            var output = IcebergCompaction.Rewrite(plan, directory, token);
            winner = catalog.CompactAsync(request, (other, path, ct) =>
            {
                Assert.NotEqual(path, directory);
                Assert.Equal(2, StagedAttempts().GetAwaiter().GetResult());
                return IcebergCompaction.Rewrite(other, path, ct);
            }, token).GetAwaiter().GetResult();
            Assert.Equal(1, StagedAttempts().GetAwaiter().GetResult());
            return output;
        });
        Assert.NotNull(winner);
        Assert.False(winner.Replayed);
        Assert.Equal(winner with { Replayed = true }, replay);
        Assert.Equal(0, await StagedAttempts());
        Assert.Equal(ReadRows(before), ReadRows(await catalog.LoadTableAsync(Identifier)));
        Assert.Single(Directory.GetDirectories(catalog.Files.Warehouse, "compact-*", SearchOption.AllDirectories));
    }

    [Fact]
    public async Task FailedRetirementRollsBackPointerAndReceiptAndPreservesEvidenceAcrossRetry()
    {
        await Seed();
        var before = await catalog.LoadTableAsync(Identifier);
        var request = Request(before);
        using var db = new SqliteConnection($"Data Source={Path.Combine(root.FullName, "catalog.db")};Pooling=False");
        db.Open();
        using var sql = db.CreateCommand();
        // Fault both retirement in the publication transaction and best-effort retirement on unwind.
        await Assert.ThrowsAsync<SqliteException>(() => catalog.CompactAsync(request, (plan, directory, token) =>
        {
            sql.CommandText = """
                CREATE TRIGGER block_retirement BEFORE DELETE ON qengine_iceberg_write_staging
                BEGIN SELECT RAISE(ABORT,'test retirement failure'); END
                """;
            sql.ExecuteNonQuery();
            return IcebergCompaction.Rewrite(plan, directory, token);
        }));
        Assert.Equal(before.MetadataSha256, (await catalog.LoadTableAsync(Identifier)).MetadataSha256);
        Assert.Null(catalog.ReconcileCompaction(Identifier, request.OperationId));
        Assert.Equal(1, await StagedAttempts());
        sql.CommandText = "DROP TRIGGER block_retirement";
        sql.ExecuteNonQuery();
        var committed = await IcebergCompaction.CompactAsync(catalog, request);
        Assert.False(committed.Replayed);
        Assert.True((await IcebergCompaction.CompactAsync(catalog, request)).Replayed);
        Assert.Equal(1, await StagedAttempts());
        Assert.Equal(ReadRows(before), ReadRows(await catalog.LoadTableAsync(Identifier)));
    }

    [Fact]
    public async Task MissingRegistrationPreventsStagingBeforeTheWriterRuns()
    {
        await Seed();
        var before = await catalog.LoadTableAsync(Identifier);
        var request = Request(before);
        await Assert.ThrowsAsync<IOException>(() => catalog.CompactAsync(request, (_, _, _) =>
            throw new IOException("Stop after initializing the staging table.")));
        using var db = new SqliteConnection($"Data Source={Path.Combine(root.FullName, "catalog.db")};Pooling=False");
        db.Open();
        using var sql = db.CreateCommand();
        sql.CommandText = """
            CREATE TRIGGER skip_attempt BEFORE INSERT ON qengine_iceberg_write_staging
            BEGIN SELECT RAISE(IGNORE); END
            """;
        sql.ExecuteNonQuery();
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.CompactAsync(request, (_, _, _) =>
            throw new InvalidOperationException("Writer must not run without registration.")));
        Assert.Empty(Directory.GetDirectories(catalog.Files.Warehouse, "compact-*", SearchOption.AllDirectories));
        Assert.Null(catalog.ReconcileCompaction(Identifier, request.OperationId));
        Assert.Equal(0, await StagedAttempts());
    }

    [Fact]
    public async Task CancellationAfterStagingRetiresCleanedAttemptAndPreservesPointer()
    {
        await Seed();
        var before = await catalog.LoadTableAsync(Identifier);
        using var stop = new CancellationTokenSource();
        var request = Request(before);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => catalog.CompactAsync(request, (plan, directory, token) =>
        {
            var output = IcebergCompaction.Rewrite(plan, directory, token);
            stop.Cancel();
            return output;
        }, stop.Token));
        Assert.Null(catalog.ReconcileCompaction(Identifier, request.OperationId));
        Assert.Equal(before.MetadataSha256, (await catalog.LoadTableAsync(Identifier)).MetadataSha256);
        Assert.Equal(0, await StagedAttempts());
        Assert.Empty(Directory.GetDirectories(catalog.Files.Warehouse, "compact-*", SearchOption.AllDirectories));
    }

    [Fact]
    public async Task ConcurrentAppendWinsAndCompactionCannotDropItsFiles()
    {
        await Seed();
        var before = await catalog.LoadTableAsync(Identifier);
        var original = await LiveFiles(before);
        var request = Request(before);
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.CompactAsync(request, (plan, directory, token) =>
        {
            var staged = IcebergCompaction.Rewrite(plan, directory, token);
            Append([new(4, "winner")]).GetAwaiter().GetResult();
            return staged;
        }));
        var fresh = await catalog.LoadTableAsync(Identifier);
        var files = await LiveFiles(fresh);
        Assert.Equal(original.Count + 1, files.Count);
        Assert.All(original.Keys, path => Assert.True(files.ContainsKey(path)));
        Assert.Equal("append", fresh.Metadata.SelectSnapshot()!.Summary["operation"]);
        Assert.Equal(5, ReadRows(fresh).Length);
        Assert.Null(catalog.ReconcileCompaction(Identifier, request.OperationId));
        Assert.Equal(0, await StagedAttempts());
        Assert.Equal(3, Directory.GetFiles(catalog.Files.Warehouse, "*.parquet", SearchOption.AllDirectories).Length);
    }

    [Fact]
    public async Task LostAcknowledgementReconcilesAfterAnotherAppendWithOriginalCounts()
    {
        await Seed();
        var before = await catalog.LoadTableAsync(Identifier);
        var request = Request(before);
        long? committed = null;
        await Assert.ThrowsAsync<TimeoutException>(async () =>
        {
            var receipt = await IcebergCompaction.CompactAsync(catalog, request);
            committed = receipt.SnapshotId;
            throw new TimeoutException("Discarded the committed acknowledgement.");
        });
        await Append([new(4, "later")]);
        Assert.Equal(0, await StagedAttempts());
        var recovered = catalog.ReconcileCompaction(Identifier, request.OperationId)!;
        Assert.True(recovered.Replayed); Assert.Equal(committed, recovered.SnapshotId);
        Assert.Equal((2, 1, 4L), (recovered.InputFiles, recovered.OutputFiles, recovered.Rows));
        Assert.Equal(recovered, await IcebergCompaction.CompactAsync(catalog, request));
        var fresh = await catalog.LoadTableAsync(Identifier);
        Assert.Equal(4, fresh.Metadata.Snapshots.Count);
        Assert.Equal(2, (await LiveFiles(fresh)).Count);
        Assert.Equal(5, ReadRows(fresh).Length);
        string intentPath = Assert.Single(Directory.GetFiles(catalog.Files.Warehouse, "*.compaction-intent.json", SearchOption.AllDirectories));
        using var intent = JsonDocument.Parse(await File.ReadAllBytesAsync(intentPath));
        var payload = System.Text.Encoding.UTF8.GetBytes(intent.RootElement.GetProperty("intent").GetRawText());
        Assert.Equal(Convert.ToHexStringLower(SHA256.HashData(payload)), intent.RootElement.GetProperty("sha256").GetString());
    }

    [Fact]
    public async Task RewriteReadsCurrentFieldIdsAfterRenamesReorderingAndPromotions()
    {
        await Seed();
        var before = await catalog.LoadTableAsync(Identifier);
        var changes = new[] { new IcebergSchemaChange("rename", "label", To: "note"),
            new IcebergSchemaChange("promote", "id", Type: "long"), new IcebergSchemaChange("promote", "rate", Type: "double"),
            new IcebergSchemaChange("promote", "amount", Type: "decimal(10,2)"), new IcebergSchemaChange("move_first", "label") };
        await catalog.EvolveSchemaAsync(new(Identifier, Guid.NewGuid(), before.Metadata.TableUuid, before.Metadata.CurrentSnapshotId,
            before.Metadata.CurrentSchemaId, changes));
        var evolved = await catalog.LoadTableAsync(Identifier);
        var expected = ReadRows(evolved);
        await IcebergCompaction.CompactAsync(catalog, Request(evolved));
        var fresh = await catalog.LoadTableAsync(Identifier);
        Assert.Equal(expected, ReadRows(fresh));
        Assert.Equal(new[] { "note", "id", "rate", "amount" }, QueryEngine.BindIceberg(fresh).Schema.FieldsList.Select(field => field.Name));
        Assert.Equal([new Row(1, "α"), new Row(2, null), new Row(3, "γ"), new Row(3, "γ")], ReadRows(fresh));
        AssertPromotedValues(fresh);
    }

    [Fact]
    public async Task RetainsLargeFileInAffectedManifestWithOriginalMetricsAfterPromotion()
    {
        var largeRows = Enumerable.Range(100, 200).Select(value => new Row(value, Guid.NewGuid().ToString("D"))).ToArray();
        await catalog.WriteAsync(new(Identifier, IcebergWriteMode.Create, Guid.NewGuid(), IcebergDataWriter.SchemaJson(Schema)), (schema, directory, token) =>
        {
            var first = IcebergDataWriter.WriteWithDigest(Relation(First), schema, directory, token);
            var large = IcebergDataWriter.WriteWithDigest(Relation(largeRows), schema, directory, token);
            return new(first.Files.Concat(large.Files).ToArray(), first.InputSha256);
        });
        await Append(Second);
        var before = await catalog.LoadTableAsync(Identifier);
        var files = await LiveFiles(before);
        var largeFile = Assert.Single(files.Values, file => file.RecordCount == 200);
        long threshold = files.Values.Where(file => file.RecordCount == 2).Max(file => file.FileSizeInBytes);
        await catalog.EvolveSchemaAsync(new(Identifier, Guid.NewGuid(), before.Metadata.TableUuid, before.Metadata.CurrentSnapshotId,
            before.Metadata.CurrentSchemaId, [new("promote", "id", Type: "long"), new("promote", "rate", Type: "double"), new("promote", "amount", Type: "decimal(10,2)")]));
        var evolved = await catalog.LoadTableAsync(Identifier);
        var expected = ReadRows(evolved);
        await IcebergCompaction.CompactAsync(catalog, Request(evolved, new() { SmallFileBytes = threshold }));
        var fresh = await catalog.LoadTableAsync(Identifier);
        Assert.Equal(expected, ReadRows(fresh));
        var retained = (await LiveFiles(fresh))[largeFile.FilePath];
        Assert.Equal(JsonSerializer.Serialize(largeFile.LowerBounds), JsonSerializer.Serialize(retained.LowerBounds));
        Assert.Equal(JsonSerializer.Serialize(largeFile.UpperBounds), JsonSerializer.Serialize(retained.UpperBounds));
        AssertPromotedValues(fresh);
    }

    [Fact]
    public async Task DoesNotOpenUnselectedLargeDataDuringRewrite()
    {
        await Seed();
        var small = await LiveFiles(await catalog.LoadTableAsync(Identifier));
        await Append(Enumerable.Range(100, 200).Select(value => new Row(value, Guid.NewGuid().ToString("D"))).ToArray());
        var before = await catalog.LoadTableAsync(Identifier);
        string large = (await LiveFiles(before)).Keys.Except(small.Keys).Single();
        string path = catalog.Files.Resolve(large);
        byte[] original = await File.ReadAllBytesAsync(path);
        try
        {
            await File.WriteAllBytesAsync(path, [0]); // Any physical open of this identity must now fail.
            var receipt = await IcebergCompaction.CompactAsync(catalog, Request(before, new()
            {
                SmallFileBytes = small.Values.Max(file => file.FileSizeInBytes)
            }));
            Assert.Equal((2, 1), (receipt.InputFiles, receipt.OutputFiles));
        }
        finally { await File.WriteAllBytesAsync(path, original); }
        Assert.Equal(ReadRows(before), ReadRows(await catalog.LoadTableAsync(Identifier)));
    }

    private static void AssertPromotedValues(IcebergTable table)
    {
        var relation = QueryEngine.BindIceberg(table);
        int id = relation.Schema.GetFieldIndex("id", StringComparer.Ordinal);
        int rate = relation.Schema.GetFieldIndex("rate", StringComparer.Ordinal);
        int amount = relation.Schema.GetFieldIndex("amount", StringComparer.Ordinal);
        Assert.IsType<Int64Type>(relation.Schema.GetFieldByIndex(id).DataType);
        Assert.IsType<DoubleType>(relation.Schema.GetFieldByIndex(rate).DataType);
        var decimalType = Assert.IsType<Decimal128Type>(relation.Schema.GetFieldByIndex(amount).DataType);
        Assert.Equal((10, 2), (decimalType.Precision, decimalType.Scale));
        foreach (var batch in relation.Read(default))
        using (batch)
            for (int row = 0; row < batch.Length; ++row)
            {
                long value = ((Int64Array)batch.Column(id)).GetValue(row)!.Value;
                Assert.Equal(value / 4d, ((DoubleArray)batch.Column(rate)).GetValue(row));
                Assert.Equal((Int128)value, DecimalMath.Read((Decimal128Array)batch.Column(amount), row));
            }
    }

    private async Task Seed()
    {
        await Write(First, IcebergWriteMode.Create);
        await Append(Second);
    }
    private Task<IcebergWriteReceipt> Append(Row[] rows) => Write(rows, IcebergWriteMode.Append);
    private Task<IcebergWriteReceipt> Write(Row[] rows, IcebergWriteMode mode) => catalog.WriteAsync(
        new(Identifier, mode, Guid.NewGuid(), IcebergDataWriter.SchemaJson(Schema)), (schema, directory, token) =>
        {
            var result = IcebergDataWriter.WriteWithDigest(Relation(rows), schema, directory, token);
            return new(result.Files, result.InputSha256);
        });

    private static Relation Relation(Row[] rows) => new(Schema, token => Read(token, rows));
    private static IEnumerable<RecordBatch> Read(CancellationToken token, Row[] rows)
    {
        token.ThrowIfCancellationRequested();
        var id = new Int32Array.Builder(); var rate = new FloatArray.Builder();
        var amount = new Decimal128Array.Builder(new Decimal128Type(6, 2)); var label = new StringArray.Builder();
        foreach (var row in rows)
        {
            id.Append(row.Id); rate.Append(row.Id / 4f); DecimalMath.Append(amount, row.Id);
            if (row.Label is null) label.AppendNull(); else label.Append(row.Label);
        }
        yield return new RecordBatch(Schema, [id.Build(), rate.Build(), amount.Build(), label.Build()], rows.Length);
    }

    private static IcebergCompactionRequest Request(IcebergTable table, IcebergCompactionOptions? options = null) =>
        new(Identifier, Guid.NewGuid(), table.Metadata.TableUuid, table.Metadata.CurrentSnapshotId, table.Metadata.CurrentSchemaId, options);

    private static async Task<Dictionary<string, IcebergDataFile>> LiveFiles(IcebergTable table)
    {
        Dictionary<string, IcebergDataFile> result = new(StringComparer.Ordinal);
        await foreach (var task in new IcebergScanPlanner().PlanAsync(table)) result.Add(task.Data.DataFile.FilePath, task.Data.DataFile);
        return result;
    }

    private static Row[] ReadRows(IcebergTable table, long? snapshot = null)
    {
        var relation = QueryEngine.BindIceberg(table, snapshotId: snapshot);
        var id = relation.Schema.GetFieldIndex("id", StringComparer.Ordinal);
        int label = relation.Schema.GetFieldIndex("label", StringComparer.Ordinal);
        if (label < 0) label = relation.Schema.GetFieldIndex("note", StringComparer.Ordinal);
        List<Row> rows = [];
        foreach (var batch in relation.Read(default))
        {
            using (batch)
                for (int row = 0; row < batch.Length; ++row)
                    rows.Add(new(Convert.ToInt32(ArrowValues.Get(batch.Column(id), row)), (string?)ArrowValues.Get(batch.Column(label), row)));
        }
        return rows.OrderBy(row => row.Id).ThenBy(row => row.Label, StringComparer.Ordinal).ToArray();
    }

    private sealed record Row(int Id, string? Label);
}
