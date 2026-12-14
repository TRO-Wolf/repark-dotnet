using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed class IcebergFileInspectionTests
{
    private const string Prefix = "iceberg-fixture://v2-deletes/";
    private static readonly string FixtureRoot = Path.Combine(AppContext.BaseDirectory, "fixtures/iceberg/v2-deletes");

    [Theory]
    [InlineData(1001L)]
    [InlineData(1002L)]
    public async Task PagesPreserveLiveDataAndDeleteOrderAndIdentity(long snapshotId)
    {
        var table = await IcebergTable.LoadAsync(new IcebergLocalFileIO(FixtureRoot, Prefix), Prefix + "metadata/v3.metadata.json");
        var expected = await Collect(IcebergFileInspection.FilesAsync(table, snapshotId));
        var options = new IcebergFilePageOptions { MaxFilesPerPage = 2 };
        var pages = await Collect(IcebergFileInspection.FilePagesAsync(table, options, snapshotId));
        Assert.Equal(expected, pages.SelectMany(page => page.Files));
        Assert.All(pages, page =>
        {
            Assert.Equal(table.Metadata.TableUuid, page.TableUuid);
            Assert.Equal(snapshotId, page.SnapshotId);
            Assert.InRange(page.Files.Count, 1, 2);
            Assert.InRange(page.EstimatedBytes, 1, options.MaxBytesPerPage);
        });
        if (snapshotId == 1002)
        {
            Assert.Contains(expected, file => file.Content == IcebergFileContent.PositionDeletes);
            Assert.Contains(expected, file => file.Content == IcebergFileContent.EqualityDeletes);
        }
        Assert.Throws<KeyNotFoundException>(() => IcebergFileInspection.FilePagesAsync(table, snapshotId: 9999));
    }

    [Fact]
    public async Task InventoryLargerThanOldResponseCapStreamsWithoutAnAggregateResponseBudget()
    {
        using var inventory = new Inventory();
        const int count = 4000;
        string directory = string.Join('/', Enumerable.Repeat(new string('x', 90), 8));
        var manifest = await inventory.WriteManifest("large", Enumerable.Range(0, count)
            .Select(i => Entry(directory + "/" + i.ToString("D5") + ".parquet")));
        await inventory.WriteList([manifest]);
        var table = await inventory.Load();
        var options = new IcebergFilePageOptions { MaxFilesPerPage = 113, MaxBytesPerPage = 256 * 1024 };
        int seen = 0;
        long oldResponseCharge = 0;
        int pages = 0;
        await foreach (var page in IcebergFileInspection.FilePagesAsync(table, options))
        {
            pages++;
            Assert.InRange(page.Files.Count, 1, options.MaxFilesPerPage);
            Assert.InRange(page.EstimatedBytes, 1, options.MaxBytesPerPage);
            foreach (var file in page.Files)
            {
                Assert.EndsWith("/" + seen.ToString("D5") + ".parquet", file.FilePath);
                oldResponseCharge += 256L + file.FilePath.Length * 6L;
                seen++;
            }
        }
        Assert.Equal(count, seen);
        Assert.True(pages > 1);
        Assert.True(oldResponseCharge > 16L * 1024 * 1024);
        int legacyCount = 0;
        await foreach (var _ in IcebergFileInspection.FilesAsync(table)) legacyCount++;
        Assert.Equal(count, legacyCount);
    }

    [Fact]
    public async Task ByteBoundSplitsPagesAndRejectsAnOversizedSingleRow()
    {
        using var inventory = new Inventory();
        var manifest = await inventory.WriteManifest("small", [Entry("first.parquet"), Entry("second.parquet"), Entry("third.parquet")]);
        await inventory.WriteList([manifest]);
        var table = await inventory.Load();
        var options = new IcebergFilePageOptions { MaxFilesPerPage = 100, MaxBytesPerPage = 1000 };
        var pages = await Collect(IcebergFileInspection.FilePagesAsync(table, options));
        Assert.Equal(3, pages.Count);
        Assert.All(pages, page =>
        {
            Assert.Single(page.Files);
            Assert.True(JsonSerializer.SerializeToUtf8Bytes(page.Files).LongLength <= page.EstimatedBytes);
            Assert.InRange(page.EstimatedBytes, 1, options.MaxBytesPerPage);
        });
        await Assert.ThrowsAsync<InvalidDataException>(() => Collect(IcebergFileInspection.FilePagesAsync(table,
            options with { MaxBytesPerPage = 256 })));
    }

    [Fact]
    public async Task RetentionRejectsConflictingLengthsAcrossSnapshotsAndLocalAliases()
    {
        using var inventory = new Inventory();
        var manifest = await inventory.WriteManifest("replacement", [Entry(Path.Combine(inventory.Root, "data/a.parquet"))]);
        await inventory.WriteList([manifest]);
        foreach (var file in new[] { "snap-1001-1.avro", "manifest-1000-m0.avro", "manifest-1001-m0.avro" })
            File.Copy(Path.Combine(FixtureRoot, "metadata", file), Path.Combine(inventory.Root, "metadata", file));
        var table = await inventory.Load();
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => IcebergRetentionInspection.InspectAsync(table));
        Assert.Contains("Conflicting descriptors", error.Message);
    }

    [Fact]
    public async Task DuplicateIndexesHaveIndependentBudgets()
    {
        using var inventory = new Inventory();
        var manifest = await inventory.WriteManifest("small", [Entry("first.parquet"), Entry("second.parquet")]);
        await inventory.WriteList([manifest]);
        var table = await inventory.Load();
        var fileError = await Assert.ThrowsAsync<InvalidDataException>(() => Collect(IcebergFileInspection.FilePagesAsync(table,
            new() { MaxFileIndexBytes = 1 })));
        Assert.Contains("file index", fileError.Message);
        var manifestError = await Assert.ThrowsAsync<InvalidDataException>(() => Collect(IcebergFileInspection.FilePagesAsync(table,
            new() { MaxManifestIndexBytes = 1 })));
        Assert.Contains("manifest index", manifestError.Message);
        Assert.Equal(2, (await Collect(IcebergFileInspection.FilePagesAsync(table,
            new() { MaxFilesPerPage = 1 }))).Count);
    }

    [Fact]
    public async Task DetectsDuplicatesAcrossPageAndManifestBoundariesIncludingLocalAliases()
    {
        using var inventory = new Inventory();
        var first = await inventory.WriteManifest("first", [Entry("same.parquet"), Entry("middle.parquet")]);
        var second = await inventory.WriteManifest("second", [Entry(Path.Combine(inventory.Root, "data/same.parquet"))]);
        await inventory.WriteList([first, second]);
        var table = await inventory.Load();
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => Collect(IcebergFileInspection.FilePagesAsync(table,
            new() { MaxFilesPerPage = 1 })));
        Assert.Contains("Duplicate live", error.Message);

        await inventory.WriteList([first, first with { ManifestPath = Path.Combine(inventory.Root, "metadata/first.avro") }]);
        table = await inventory.Load();
        error = await Assert.ThrowsAsync<InvalidDataException>(() => Collect(IcebergFileInspection.FilePagesAsync(table,
            new() { MaxFilesPerPage = 1 })));
        Assert.Contains("duplicate Iceberg manifest", error.Message);
    }

    [Fact]
    public async Task DeletedEntriesAreExcludedAndUnmatchedDeleteFilesAreIncluded()
    {
        using var inventory = new Inventory();
        var data = await inventory.WriteManifest("data", [Entry("gone.parquet", status: IcebergEntryStatus.Deleted), Entry("live.parquet")]);
        var deletes = await inventory.WriteManifest("deletes", [Entry("unmatched.parquet", IcebergFileContent.PositionDeletes)], IcebergManifestContent.Deletes);
        await inventory.WriteList([deletes, data]);
        var pages = await Collect(IcebergFileInspection.FilePagesAsync(await inventory.Load(), new() { MaxFilesPerPage = 1 }));
        Assert.Equal(["unmatched.parquet", "live.parquet"], pages.SelectMany(page => page.Files).Select(file => Path.GetFileName(file.FilePath)));
    }

    [Fact]
    public async Task ExplicitMappedLocalStoragePreservesLogicalInventoryPaths()
    {
        using var inventory = new Inventory();
        var manifest = await inventory.WriteManifest("mapped", [Entry("one.parquet")]);
        await inventory.WriteList([manifest]);
        await inventory.SaveMetadata();
        var files = new IcebergMappedFileIO(new IcebergLocalFileIO(inventory.Root), Prefix, new Uri(inventory.Root + "/").AbsoluteUri);
        var table = await IcebergTable.LoadAsync(files, Prefix + "metadata/current.json");
        var pages = await Collect(IcebergFileInspection.FilePagesAsync(table));
        Assert.Equal(Prefix + "data/one.parquet", Assert.Single(Assert.Single(pages).Files).FilePath);
    }

    [Fact]
    public async Task RemoteCatalogLocalStorageRetainsConfinementAndRedactsReadAndSelectionFailures()
    {
        using var inventory = new Inventory();
        var manifest = await inventory.WriteManifest("private-manifest", [Entry("one.parquet")]);
        await inventory.WriteList([manifest]);
        await inventory.SaveMetadata();
        string? oldOrigin = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_REST_ORIGIN");
        string? oldWarehouse = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_LOCAL_WAREHOUSE");
        try
        {
            Environment.SetEnvironmentVariable("QENGINE_ICEBERG_REST_ORIGIN", "https://catalog.example/");
            Environment.SetEnvironmentVariable("QENGINE_ICEBERG_LOCAL_WAREHOUSE", inventory.Root);
            using var context = IcebergRemoteReadFactory.Open(new()
            {
                Uri = "https://catalog.example/",
                Storage = new IcebergRemoteLocalStorage { Warehouse = inventory.Root, LogicalPrefix = Prefix }
            });
            var table = await IcebergTable.LoadAsync(context.Files, Prefix + "metadata/current.json");
            Assert.Single(await Collect(IcebergFileInspection.FilePagesAsync(table)));
            File.Delete(Path.Combine(inventory.Root, "metadata/private-manifest.avro"));
            var readError = await Assert.ThrowsAsync<IOException>(() => Collect(IcebergFileInspection.FilesAsync(table)));
            Assert.DoesNotContain(inventory.Root, readError.ToString());
            Assert.DoesNotContain("private-manifest", readError.ToString());
            Assert.Null(readError.InnerException);
            inventory.Metadata["snapshots"]![1]!["manifest-list"] = "/private-selection/outside.avro";
            await inventory.SaveMetadata();
            table = await IcebergTable.LoadAsync(context.Files, Prefix + "metadata/current.json");
            var selectionError = Assert.Throws<UnauthorizedAccessException>(() => IcebergFileInspection.FilePagesAsync(table));
            Assert.DoesNotContain("private-selection", selectionError.ToString());
            Assert.Null(selectionError.InnerException);
        }
        finally
        {
            Environment.SetEnvironmentVariable("QENGINE_ICEBERG_REST_ORIGIN", oldOrigin);
            Environment.SetEnvironmentVariable("QENGINE_ICEBERG_LOCAL_WAREHOUSE", oldWarehouse);
        }
    }

    [Theory]
    [InlineData("size")]
    [InlineData("spec")]
    [InlineData("truncated")]
    [InlineData("outside")]
    public async Task RejectsMalformedOrUnconfinedMetadata(string kind)
    {
        using var inventory = new Inventory();
        var manifest = await inventory.WriteManifest("bad", [Entry(kind == "outside" ? "/outside-warehouse/forbidden.parquet" : "one.parquet")]);
        if (kind == "size") manifest = manifest with { ManifestLength = manifest.ManifestLength + 1 };
        if (kind == "spec") manifest = manifest with { PartitionSpecId = 9 };
        if (kind == "truncated")
        {
            string path = Path.Combine(inventory.Root, "metadata/bad.avro");
            var bytes = await File.ReadAllBytesAsync(path);
            await File.WriteAllBytesAsync(path, bytes[..^1]);
            manifest = manifest with { ManifestLength = bytes.Length - 1 };
        }
        await inventory.WriteList([manifest]);
        var table = await inventory.Load();
        if (kind == "outside")
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => Collect(IcebergFileInspection.FilePagesAsync(table)));
        else
            await Assert.ThrowsAsync<InvalidDataException>(() => Collect(IcebergFileInspection.FilePagesAsync(table)));
    }

    [Fact]
    public async Task SelectionIsPinnedAndCancellationClosesTheEnumeration()
    {
        using var inventory = new Inventory();
        var manifest = await inventory.WriteManifest("old", [Entry("first.parquet"), Entry("second.parquet")]);
        await inventory.WriteList([manifest]);
        var table = await inventory.Load();
        using var cancellation = new CancellationTokenSource();
        var pages = IcebergFileInspection.FilePagesAsync(table, new() { MaxFilesPerPage = 1 }, cancellationToken: cancellation.Token);
        inventory.Metadata["table-uuid"] = Guid.NewGuid().ToString();
        await inventory.SaveMetadata();
        await using var iterator = pages.GetAsyncEnumerator();
        Assert.True(await iterator.MoveNextAsync());
        Assert.Equal(table.Metadata.TableUuid, iterator.Current.TableUuid);
        Assert.Equal(1002, iterator.Current.SnapshotId);
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => iterator.MoveNextAsync().AsTask());
        using var exclusive = new FileStream(Path.Combine(inventory.Root, "metadata/old.avro"), FileMode.Open, FileAccess.ReadWrite, FileShare.None);
    }

    [Fact]
    public async Task EmptySnapshotsYieldNoPagesAndLimitsValidateBeforeEnumeration()
    {
        using var inventory = new Inventory();
        await inventory.WriteList([]);
        var table = await inventory.Load();
        Assert.Empty(await Collect(IcebergFileInspection.FilePagesAsync(table)));
        inventory.Metadata["current-snapshot-id"] = null;
        inventory.Metadata["refs"] = new JsonObject();
        inventory.Metadata["snapshot-log"] = new JsonArray();
        Assert.Empty(await Collect(IcebergFileInspection.FilePagesAsync(await inventory.Load())));
        foreach (var options in new IcebergFilePageOptions[]
        {
            new() { MaxFilesPerPage = 0 }, new() { MaxFilesPerPage = 65_537 },
            new() { MaxBytesPerPage = 255 }, new() { MaxBytesPerPage = 16L * 1024 * 1024 + 1 },
            new() { MaxFileIndexBytes = 0 }, new() { MaxManifestIndexBytes = 0 }
        }) Assert.Throws<ArgumentOutOfRangeException>(() => IcebergFileInspection.FilePagesAsync(table, options));
    }

    private static IcebergManifestWriteEntry Entry(string name, IcebergFileContent content = IcebergFileContent.Data,
        IcebergEntryStatus status = IcebergEntryStatus.Added) => new(status, 1002, 2, 2, new()
        {
            FilePath = name.StartsWith('/') ? name : Prefix + "data/" + name,
            Content = content, FileFormat = "PARQUET", FileSizeInBytes = 100, RecordCount = 1,
            Partition = new Dictionary<int, object?>(), EqualityIds = content == IcebergFileContent.EqualityDeletes ? [1] : null
        });

    private sealed class Inventory : IDisposable
    {
        public string Root { get; } = Directory.CreateTempSubdirectory("qengine-file-pages-").FullName;
        public JsonObject Metadata { get; } = JsonNode.Parse(File.ReadAllText(Path.Combine(FixtureRoot, "metadata/v3.metadata.json")))!.AsObject();
        private readonly IcebergManifestWriter writer = new(new() { TargetBlockBytes = 16 * 1024 });

        public async Task<IcebergManifest> WriteManifest(string name, IEnumerable<IcebergManifestWriteEntry> entries,
            IcebergManifestContent content = IcebergManifestContent.Data)
        {
            Directory.CreateDirectory(Path.Combine(Root, "metadata"));
            var metadata = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(Metadata.ToJsonString()));
            await using var output = File.Create(Path.Combine(Root, "metadata/" + name + ".avro"));
            return await writer.WriteManifestAsync(output, Prefix + "metadata/" + name + ".avro", metadata.CurrentSchema,
                metadata.PartitionSpecs[0], content, 1002, 2, entries);
        }

        public async Task WriteList(IEnumerable<IcebergManifest> manifests)
        {
            Directory.CreateDirectory(Path.Combine(Root, "metadata"));
            await using var output = File.Create(Path.Combine(Root, "metadata/snap-1002-1.avro"));
            await writer.WriteManifestListAsync(output, 1002, 1001, 2, manifests);
        }

        public Task SaveMetadata() => File.WriteAllTextAsync(Path.Combine(Root, "metadata/current.json"), Metadata.ToJsonString());

        public async Task<IcebergTable> Load()
        {
            await SaveMetadata();
            return await IcebergTable.LoadAsync(new IcebergLocalFileIO(Root, Prefix), Prefix + "metadata/current.json");
        }

        public void Dispose() => Directory.Delete(Root, recursive: true);
    }

    private static async Task<List<T>> Collect<T>(IAsyncEnumerable<T> source)
    {
        List<T> result = [];
        await foreach (var item in source) result.Add(item);
        return result;
    }
}
