using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed class IcebergPartitionOverwriteTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-dynamic-overwrite-").FullName;
    private readonly IcebergLocalCatalog catalog;
    private static readonly string[] Name = ["db", "events"];
    private string schema = Schema("string");

    public IcebergPartitionOverwriteTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Theory]
    [InlineData("string")]
    [InlineData("binary")]
    [InlineData("fixed[3]")]
    [InlineData("decimal(12,2)")]
    [InlineData("uuid")]
    [InlineData("float")]
    [InlineData("double")]
    [InlineData("date")]
    [InlineData("time")]
    [InlineData("timestamp")]
    [InlineData("timestamptz")]
    [InlineData("boolean")]
    [InlineData("int")]
    [InlineData("long")]
    public async Task ReplacesTypedPartitionValuesAndPreservesUntouchedFilesAndHistory(string type)
    {
        schema = Schema(type);
        (object, object, object) values = type switch
        {
            "binary" or "fixed[3]" => (new byte[] { 0, 124, 255 }, new byte[] { 0, 124, 255 }, new byte[] { 0, 124, 254 }),
            "decimal(12,2)" => (12.30m, new byte[] { 0, 0, 4, 206 }, -12.30m),
            "uuid" => (Guid.Parse("12345678-1234-4321-8765-123456789abc"), Guid.Parse("12345678-1234-4321-8765-123456789abc"), Guid.Empty),
            "float" => (float.NaN, BitConverter.Int32BitsToSingle(0x7fc01234), 0.0f),
            "double" => (double.NaN, BitConverter.Int64BitsToDouble(0x7ff8000000001234), 0.0),
            "date" => (-1, DateOnly.FromDateTime(DateTime.UnixEpoch).AddDays(-1), 1),
            "time" => (1L, new TimeOnly(10), 2L),
            "timestamp" => (-1L, DateTime.SpecifyKind(DateTime.UnixEpoch.AddTicks(-10), DateTimeKind.Unspecified), 1L),
            "timestamptz" => (-1L, new DateTimeOffset(DateTime.UnixEpoch.AddTicks(-10)), 1L),
            "boolean" => (true, true, false),
            "int" => (-1, -1, 1),
            "long" => (-1L, -1, 1L),
            _ => ("a|b\0😀", "a|b\0😀", "a|b")
        };
        var (first, incoming, keep) = values;
        await Write(IcebergWriteMode.Create, [new("old", 3, [first]), new("keep", 5, [keep])], initial: [new("add", "part", "p", "identity")]);
        var pinned = await catalog.LoadTableAsync(Name);
        var oldEntries = await Entries(pinned);
        var oldKeep = Assert.Single(oldEntries, entry => Label(entry) == "keep");
        var result = await Write(IcebergWriteMode.OverwritePartitions, [new("new", 2, [incoming])]);
        var current = await catalog.LoadTableAsync(Name);
        var live = (await Entries(current)).Where(entry => entry.IsLive).ToArray();
        Assert.Equal(new[] { "keep", "new" }, live.Select(Label).Order());
        var retained = Assert.Single(live, entry => Label(entry) == "keep");
        Assert.Equal(oldKeep.DataFile.FilePath, retained.DataFile.FilePath);
        Assert.Equal(oldKeep.SnapshotId, retained.SnapshotId);
        Assert.Equal(oldKeep.SequenceNumber, retained.SequenceNumber);
        Assert.Equal(oldKeep.FileSequenceNumber, retained.FileSequenceNumber);
        Assert.Equal(pinned.Metadata.CurrentSnapshotId, current.Metadata.SelectSnapshot()!.ParentSnapshotId);
        Assert.Equal(new[] { "keep", "old" }, (await Entries(pinned)).Where(entry => entry.IsLive).Select(Label).Order());
        Assert.Equal(2, current.Metadata.Snapshots.Count);
        Assert.Single(current.Metadata.MetadataLog);
        Assert.Equal(2, result.Rows);
        Assert.Equal("overwrite", current.Metadata.SelectSnapshot()!.Summary["operation"]);
        Assert.Equal("7", current.Metadata.SelectSnapshot()!.Summary["total-records"]);
        Assert.Equal("2", current.Metadata.SelectSnapshot()!.Summary["total-data-files"]);
        Assert.Equal("3", current.Metadata.SelectSnapshot()!.Summary["deleted-records"]);
    }

    [Fact]
    public async Task CompositeKeysAreFramedAndNullAndSignedZeroStayDistinct()
    {
        schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"p","required":false,"type":"string"},{"id":2,"name":"q","required":false,"type":"string"},{"id":3,"name":"r","required":false,"type":"float"}]}""";
        var initial = new IcebergPartitionChange[] { new("add", "a", "p", "identity"), new("add", "b", "q", "identity"), new("add", "c", "r", "identity") };
        await Write(IcebergWriteMode.Create, [new("old", 1, ["a|", "b", -0.0f]), new("delimiter", 1, ["a", "|b", -0.0f]),
            new("positive", 1, ["a|", "b", 0.0f]), new("null", 1, [null, "b", -0.0f]), new("empty", 1, ["", "b", -0.0f])], initial: initial);
        await Write(IcebergWriteMode.OverwritePartitions, [new("new", 2, ["a|", "b", -0.0f]), new("new-null", 3, [null, "b", -0.0f])]);
        var live = (await Entries(await catalog.LoadTableAsync(Name))).Where(entry => entry.IsLive).ToArray();
        Assert.Equal(new[] { "delimiter", "empty", "new", "new-null", "positive" }, live.Select(Label).Order());
    }

    [Fact]
    public async Task EmptyInputIsAnUnchangedReplayableCommitAndUnpartitionedInputReplacesEverything()
    {
        await Write(IcebergWriteMode.Create, [new("old", 3, [])]);
        var pinned = await catalog.LoadTableAsync(Name);
        var id = Guid.NewGuid();
        var empty = await Write(IcebergWriteMode.OverwritePartitions, [], id);
        Assert.True(empty.Unchanged);
        Assert.Equal(pinned.Metadata.CurrentSnapshotId, empty.SnapshotId);
        Assert.Equal(pinned.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
        Assert.True((await Write(IcebergWriteMode.OverwritePartitions, [], id)).Replayed);
        await Assert.ThrowsAsync<IcebergConflictException>(() => Write(IcebergWriteMode.OverwritePartitions, [new("changed", 1, [])], id));
        await Write(IcebergWriteMode.OverwritePartitions, [new("new", 1, [])]);
        Assert.Equal(new[] { "new" }, (await Entries(await catalog.LoadTableAsync(Name))).Where(entry => entry.IsLive).Select(Label));
    }

    [Fact]
    public async Task ReplayPrecedesExpectedGuardsAndChangedIntentOrStaleHeadCannotPublish()
    {
        await Write(IcebergWriteMode.Create, [new("old", 1, [])]);
        var pinned = await catalog.LoadTableAsync(Name);
        var operation = Guid.NewGuid();
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.OverwritePartitions, operation, schema,
            pinned.Metadata.TableUuid, pinned.Metadata.CurrentSnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0);
        await catalog.WriteAsync(request, Stage([new("new", 2, [])]));
        await Write(IcebergWriteMode.Append, [new("later", 1, [])]);
        Assert.True((await catalog.WriteAsync(request, Stage([new("new", 2, [])]))).Replayed);
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(request with { ExpectedSchemaId = 1 }, Stage([new("new", 2, [])])));
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(request with { OperationId = Guid.NewGuid() }, Stage([new("stale", 1, [])])));
        var current = await catalog.LoadTableAsync(Name);
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(request with
            { OperationId = Guid.NewGuid(), ExpectedSnapshotId = current.Metadata.CurrentSnapshotId, ExpectedSchemaId = 1 }, Stage([])));
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(request with
            { OperationId = Guid.NewGuid(), ExpectedSnapshotId = current.Metadata.CurrentSnapshotId, ExpectedSpecId = 1 }, Stage([])));
        Assert.Equal(current.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CreationRejectsSchemaAndSpecGuardsBeforeStaging(bool schemaGuard)
    {
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Create, Guid.NewGuid(), schema,
            ExpectedSchemaId: schemaGuard ? 0 : null, ExpectedSpecId: schemaGuard ? null : 0);
        await Assert.ThrowsAsync<ArgumentException>(() => catalog.WriteAsync(request, (_, _, _, _) => throw new Exception("must not stage")));
        Assert.False(catalog.TableExists(Name));
    }

    [Fact]
    public async Task RejectsMixedAndUnknownWriterSpecsAndDeleteManifestsBeforePublication()
    {
        await Write(IcebergWriteMode.Create, [new("old", 1, [])]);
        var pinned = await catalog.LoadTableAsync(Name);
        foreach (var variant in new[] { "mixed", "unknown", "delete" })
        {
            var manifest = Assert.Single(await Manifests(pinned));
            var json = JsonNode.Parse(pinned.Metadata.RawJson.GetRawText())!.AsObject();
            if (variant == "mixed")
            {
                var nextSpec = new JsonObject { ["spec-id"] = 1, ["fields"] = new JsonArray() };
                json["partition-specs"]!.AsArray().Add(nextSpec);
                json["default-spec-id"] = 1;
            }
            else
            {
                string path = Path.Combine(new Uri(pinned.Metadata.Location).LocalPath, "metadata", variant + ".avro");
                await using var output = File.Create(path);
                await new IcebergManifestWriter().WriteManifestListAsync(output, pinned.Metadata.CurrentSnapshotId!.Value, null,
                    pinned.Metadata.LastSequenceNumber, [variant == "unknown" ? manifest with { PartitionSpecId = 99 } : manifest with { Content = IcebergManifestContent.Deletes }]);
                json["snapshots"]![0]!["manifest-list"] = new Uri(path).AbsoluteUri;
            }
            var mutated = Path.Combine(new Uri(pinned.Metadata.Location).LocalPath, "metadata", variant + ".json");
            await File.WriteAllBytesAsync(mutated, JsonSerializer.SerializeToUtf8Bytes(json));
            SetHead(new Uri(mutated).AbsoluteUri);
            if (variant == "delete")
            {
                var rewrite = new IcebergWriteRequest(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), schema);
                await Assert.ThrowsAsync<NotSupportedException>(() => catalog.RewriteAsync(rewrite,
                    JsonSerializer.SerializeToElement(new { lit = false }), true,
                    (_, _, _) => throw new InvalidOperationException("Delete manifests must fail before staging."),
                    (_, _, _) => new string('0', 64)));
                Assert.Null(catalog.Reconcile(Name, rewrite.OperationId));
            }
            if (variant == "unknown")
                await Assert.ThrowsAsync<InvalidDataException>(() => Write(IcebergWriteMode.OverwritePartitions, [new("new", 1, [])]));
            else
                await Assert.ThrowsAsync<NotSupportedException>(() => Write(IcebergWriteMode.OverwritePartitions, [new("new", 1, [])]));
            Assert.Equal(new Uri(mutated).AbsoluteUri, (await catalog.LoadTableAsync(Name)).MetadataLocation);
            SetHead(pinned.MetadataLocation);
        }
    }

    [Fact]
    public async Task BoundsTouchedPartitionsAndStagedFilesAndReclaimsFailedAttempts()
    {
        schema = Schema("int");
        await Write(IcebergWriteMode.Create, [new("old", 1, [0])], initial: [new("add", "part", "p", "identity")]);
        var pinned = await catalog.LoadTableAsync(Name);
        var files = Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order().ToArray();
        await Assert.ThrowsAsync<InvalidDataException>(() => Write(IcebergWriteMode.OverwritePartitions,
            Enumerable.Range(0, 1025).Select(value => new InputFile("new" + value, 1, [value])).ToArray()));
        var tooMany = new IcebergWriteRequest(Name, IcebergWriteMode.OverwritePartitions, Guid.NewGuid(), schema);
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.WriteAsync(tooMany, (_, _, _, _) => new(new IcebergDataFile[10_001], new string('0', 64))));
        await Assert.ThrowsAsync<InvalidDataException>(() => Write(IcebergWriteMode.OverwritePartitions, [new("wrong", 1, ["0"])]));
        Assert.Equal(pinned.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
        Assert.Equal(files, Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order());
    }

    [Fact]
    public async Task FullRewriteHistoricalSpecTombstonesDoNotBlockDynamicReplacement()
    {
        await Write(IcebergWriteMode.Create, [new("old", 1, [])]);
        var prior = await catalog.LoadTableAsync(Name);
        await catalog.EvolvePartitionAsync(new(Name, Guid.NewGuid(), prior.Metadata.TableUuid, prior.Metadata.CurrentSnapshotId,
            prior.Metadata.CurrentSchemaId, prior.Metadata.DefaultSpecId, [new("add", "part", "p", "identity")]));
        await Write(IcebergWriteMode.Overwrite, [new("one", 1, ["one"]), new("two", 2, ["two"])]);
        var rewritten = await catalog.LoadTableAsync(Name);
        Assert.Equal(new[] { 0, 1 }, (await Manifests(rewritten)).Select(manifest => manifest.PartitionSpecId).Order());
        var empty = await Write(IcebergWriteMode.OverwritePartitions, []);
        Assert.True(empty.Unchanged);
        await Write(IcebergWriteMode.OverwritePartitions, [new("new-one", 3, ["one"])]);
        var current = await catalog.LoadTableAsync(Name);
        Assert.Equal(new[] { "new-one", "two" }, (await Entries(current)).Where(entry => entry.IsLive).Select(Label).Order());
        Assert.All(await Manifests(current), manifest => Assert.Equal(1, manifest.PartitionSpecId));
        Assert.Equal(new[] { "old" }, (await Entries(prior)).Where(entry => entry.IsLive).Select(Label));
    }

    [Fact]
    public async Task ConcurrentHeadChangeDuringStagingCannotPublishAndRetryCleanupPreservesTheWinner()
    {
        await Write(IcebergWriteMode.Create, [new("old", 1, [])]);
        var winner = default(IcebergWriteReceipt);
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.OverwritePartitions, Guid.NewGuid(), schema);
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(request, (boundSchema, spec, directory, token) =>
        {
            var staged = Stage([new("loser", 1, [])])(boundSchema, spec, directory, token);
            winner = Write(IcebergWriteMode.Append, [new("winner", 1, [])]).GetAwaiter().GetResult();
            return staged;
        }));
        Assert.Equal(winner!.SnapshotId, (await catalog.LoadTableAsync(Name)).Metadata.CurrentSnapshotId);
        Assert.Equal(new[] { "old", "winner" }, (await Entries(await catalog.LoadTableAsync(Name))).Where(entry => entry.IsLive).Select(Label).Order());
        Assert.Equal(2, Directory.GetFiles(catalog.Files.Warehouse, "*.parquet", SearchOption.AllDirectories).Length);
    }

    [Fact]
    public async Task RetainedKeyBytesAreBoundedBeforeNewMetadataIsPublished()
    {
        await Write(IcebergWriteMode.Create, [new("old", 1, ["old"])], initial: [new("add", "part", "p", "identity")]);
        var prior = await catalog.LoadTableAsync(Name);
        await Assert.ThrowsAsync<InvalidDataException>(() => Write(IcebergWriteMode.OverwritePartitions,
            [new("large", 1, [new string('x', 16 << 20)])]));
        Assert.Equal(prior.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
        Assert.Single(Directory.GetFiles(catalog.Files.Warehouse, "*.parquet", SearchOption.AllDirectories));
    }

    private Task<IcebergWriteReceipt> Write(IcebergWriteMode mode, InputFile[] input, Guid? operation = null,
        IReadOnlyList<IcebergPartitionChange>? initial = null) => catalog.WriteAsync(
        new(Name, mode, operation ?? Guid.NewGuid(), schema, InitialPartition: initial), Stage(input));

    private static Func<IcebergSchema, IcebergPartitionSpec, string, CancellationToken, IcebergStagedData> Stage(InputFile[] input) =>
        (_, spec, directory, token) =>
        {
            var output = new List<IcebergDataFile>();
            foreach (var item in input)
            {
                token.ThrowIfCancellationRequested();
                string path = Path.Combine(directory, Guid.NewGuid().ToString("N") + ".parquet");
                File.WriteAllText(path, item.Label);
                output.Add(new IcebergDataFile { Content = IcebergFileContent.Data, FilePath = new Uri(path).AbsoluteUri,
                    FileFormat = "PARQUET", RecordCount = item.Rows, FileSizeInBytes = new FileInfo(path).Length,
                    Partition = spec.Fields.Select((field, index) => (field.FieldId, Value: item.Values[index])).ToDictionary(pair => pair.FieldId, pair => pair.Value) });
            }
            string digest = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(string.Join("|", input.Select(item => item.Label + ":" + item.Rows)))));
            return new(output, digest);
        };

    private static string Schema(string type) => """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"p","required":false,"type":TYPE}]}""".Replace("TYPE", JsonSerializer.Serialize(type), StringComparison.Ordinal);
    private sealed record InputFile(string Label, long Rows, object?[] Values);
    private static string Label(IcebergManifestEntry entry) => File.ReadAllText(new Uri(entry.DataFile.FilePath).LocalPath);
    private static async Task<List<IcebergManifest>> Manifests(IcebergTable table)
    {
        var result = new List<IcebergManifest>();
        await using var list = await table.Files.OpenReadAsync(table.Metadata.SelectSnapshot()!.ManifestList);
        await foreach (var manifest in new IcebergManifestReader().ReadManifestListAsync(list)) result.Add(manifest);
        return result;
    }
    private static async Task<List<IcebergManifestEntry>> Entries(IcebergTable table)
    {
        var result = new List<IcebergManifestEntry>();
        foreach (var manifest in await Manifests(table))
        {
            await using var input = await table.Files.OpenReadAsync(manifest.ManifestPath);
            await foreach (var entry in new IcebergManifestReader().ReadManifestAsync(input, manifest)) result.Add(entry);
        }
        return result;
    }
    private void SetHead(string location)
    {
        using var connection = new SqliteConnection("Data Source=" + Path.Combine(root, "catalog.db"));
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "UPDATE iceberg_tables SET metadata_location=$location";
        command.Parameters.AddWithValue("$location", location);
        command.ExecuteNonQuery();
    }
    public void Dispose() => Directory.Delete(root, recursive: true);
}
