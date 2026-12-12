using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Incremental;

public sealed class IncrementalPlannerTests
{
    private const string Prefix = "iceberg-fixture://v2-deletes/";
    private const string Uuid = "12345678-1234-4321-8765-123456789abc";
    private static string Fixture(string name) => Path.Combine(AppContext.BaseDirectory, "fixtures", "iceberg", "v2-deletes", name);

    [Theory]
    [InlineData(2001, 2002, "b.parquet")]
    [InlineData(2001, 2003, "b.parquet,c.parquet")]
    [InlineData(2002, 2003, "c.parquet")]
    [InlineData(2002, 2002, "")]
    public async Task IndependentJavaAppendRangesHaveExactExclusiveInclusiveCoverage(long start, long end, string names)
    {
        var source = new IcebergLocalFileIO(Fixture(""), Prefix);
        var table = await IcebergTable.LoadAsync(source, Prefix + "contracts/append-only/v4.metadata.json");
        var planner = new IcebergIncrementalPlanner();
        var range = planner.BindAppendRange(table, "bbbbbbbb-1234-4321-8765-123456789abc", start, end);
        var tasks = await Collect(planner.PlanAppendAsync(table, range));
        string[] expected = names.Length == 0 ? [] : names.Split(',');
        Assert.Equal(expected.Order(), tasks.Select(task => Path.GetFileName(task.Data.DataFile.FilePath)).Order());
        Assert.All(tasks, task => Assert.Empty(task.Deletes));
        Assert.All(tasks, task => Assert.True(task.Data.SnapshotId != start && range.SnapshotIds.Contains(task.Data.SnapshotId)));
        Assert.Equal(expected.Length == 0, range.IsEmpty);
    }

    [Fact]
    public async Task IndependentJavaEmptyRangeIsPinnedAndDoesNotReadManifests()
    {
        var (table, files) = await Load();
        var planner = new IcebergIncrementalPlanner();
        var range = planner.BindAppendRange(table, Uuid.ToUpperInvariant(), 1001, 1001);
        Assert.True(range.IsEmpty);
        Assert.Empty(range.SnapshotIds);
        Assert.Equal(1001, range.Pin.SnapshotId);
        Assert.Equal(table.MetadataSha256, range.Pin.MetadataSha256);
        Assert.Empty(await Collect(planner.PlanAppendAsync(table, range)));
        Assert.Equal(0, files.Reads);
    }

    [Fact]
    public async Task IndependentJavaRowDeltaRequiresFullRefreshBeforeAnyManifestRead()
    {
        var (table, files) = await Load();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => Collect(new IcebergIncrementalPlanner().PlanAppendAsync(table, Uuid, 1001, 1002)));
        Assert.Contains("full refresh", error.Message);
        Assert.Equal(0, files.Reads);
    }

    [Theory]
    [InlineData(999, 1001)]
    [InlineData(1001, 999)]
    [InlineData(999, 999)]
    public async Task MissingOrExpiredEndpointsNeverBecomeEmptyRanges(long start, long end)
    {
        var (table, files) = await Load();
        await Assert.ThrowsAsync<KeyNotFoundException>(() => Collect(new IcebergIncrementalPlanner().PlanAppendAsync(table, Uuid, start, end)));
        Assert.Equal(0, files.Reads);
    }

    [Fact]
    public async Task ChangedTableUuidAndMissingReferenceFailBeforeReading()
    {
        var (table, files) = await Load();
        var planner = new IcebergIncrementalPlanner();
        await Assert.ThrowsAsync<InvalidDataException>(() => Collect(planner.PlanAppendAsync(table, Guid.NewGuid().ToString(), 1001, 1001)));
        await Assert.ThrowsAsync<KeyNotFoundException>(() => Collect(planner.PlanAppendAsync(table, Uuid, 1001, 1001, "missing")));
        Assert.Equal(0, files.Reads);
    }

    [Fact]
    public async Task ExactBoundsAllowExpiredAncestorsBeforeStart()
    {
        var (table, files) = await Load(root => root["snapshots"]![0]!["parent-snapshot-id"] = 17);
        var range = new IcebergIncrementalPlanner().BindAppendRange(table, Uuid, 1001, 1001);
        Assert.True(range.IsEmpty);
        Assert.Equal(0, files.Reads);
    }

    [Fact]
    public async Task DivergentBoundsAndReferenceFailEvenWhenSnapshotsAreRetained()
    {
        var (table, files) = await Load(root =>
        {
            var divergent = root["snapshots"]![1]!.DeepClone();
            divergent["snapshot-id"] = 1003;
            divergent["sequence-number"] = 3;
            divergent["summary"] = new JsonObject { ["operation"] = "append" };
            ((JsonArray)root["snapshots"]!).Add(divergent);
            root["last-sequence-number"] = 3;
            root["refs"]!["side"] = new JsonObject { ["snapshot-id"] = 1003, ["type"] = "branch" };
        });
        var planner = new IcebergIncrementalPlanner();
        await Assert.ThrowsAsync<InvalidOperationException>(() => Collect(planner.PlanAppendAsync(table, Uuid, 1002, 1003)));
        await Assert.ThrowsAsync<InvalidOperationException>(() => Collect(planner.PlanAppendAsync(table, Uuid, 1002, 1003, "side")));
        Assert.Equal(0, files.Reads);
    }

    [Fact]
    public async Task ExpiredAncestorInsideRangeFailsBeforeManifestRead()
    {
        var (table, files) = await Load(root =>
        {
            root["snapshots"]![1]!["parent-snapshot-id"] = 999;
            root["snapshots"]![1]!["summary"] = new JsonObject { ["operation"] = "append" };
        });
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => Collect(new IcebergIncrementalPlanner().PlanAppendAsync(table, Uuid, 1001, 1002)));
        Assert.Contains("expired", error.Message);
        Assert.Equal(0, files.Reads);
    }

    [Theory]
    [InlineData("deleted-data-files")]
    [InlineData("added-delete-files")]
    [InlineData("removed-delete-files")]
    public async Task AppendSummaryCannotHideDataRemovalsOrDeleteChanges(string key)
    {
        var (table, files) = await Load(root => root["snapshots"]![1]!["summary"] = new JsonObject
        {
            ["operation"] = "append", [key] = "1"
        });
        await Assert.ThrowsAsync<InvalidOperationException>(() => Collect(new IcebergIncrementalPlanner().PlanAppendAsync(table, Uuid, 1001, 1002)));
        Assert.Equal(0, files.Reads);
    }

    [Fact]
    public async Task MalformedAppendSummaryCannotBeInterpretedAsZeroChanges()
    {
        var (table, files) = await Load(root => root["snapshots"]![1]!["summary"] = new JsonObject
        {
            ["operation"] = "append", ["added-delete-files"] = "unknown"
        });
        await Assert.ThrowsAsync<InvalidDataException>(() => Collect(new IcebergIncrementalPlanner().PlanAppendAsync(table, Uuid, 1001, 1002)));
        Assert.Equal(0, files.Reads);
    }

    [Fact]
    public async Task RewrittenExistingEntriesStillBelongToTheirOriginalAppendRange()
    {
        var (table, files) = await RewrittenAppendTable();
        var planner = new IcebergIncrementalPlanner();
        var range = planner.BindAppendRange(table, Uuid, 1001, 1003);
        Assert.Equal(new long[] { 1002, 1003 }, range.SnapshotIds);
        var tasks = await Collect(planner.PlanAppendAsync(table, range));
        Assert.Equal(new[] { Prefix + "data/c.parquet", Prefix + "data/d.parquet" }, tasks.Select(task => task.Data.DataFile.FilePath));
        Assert.Equal(new[] { IcebergEntryStatus.Existing, IcebergEntryStatus.Added }, tasks.Select(task => task.Data.Status));
        Assert.Equal(new long[] { 2, 3 }, tasks.Select(task => task.Data.SequenceNumber));
        Assert.All(tasks, task => Assert.Empty(task.Deletes));
        Assert.Equal(2, files.Reads); // Only the pinned endpoint's list and its rewritten manifest.
    }

    [Fact]
    public async Task BoundRangeRejectsChangedMetadataAndForgedAncestry()
    {
        var (table, files) = await RewrittenAppendTable();
        var planner = new IcebergIncrementalPlanner();
        var range = planner.BindAppendRange(table, Uuid, 1001, 1003);
        await Assert.ThrowsAsync<InvalidDataException>(() => Collect(planner.PlanAppendAsync(table, range with
        {
            Pin = range.Pin with { MetadataSha256 = "changed" }
        })));
        await Assert.ThrowsAsync<InvalidDataException>(() => Collect(planner.PlanAppendAsync(table, range with { SnapshotIds = new long[] { 1003 } })));
        Assert.Equal(0, files.Reads);
    }

    [Fact]
    public async Task CancellationPreventsPlanningIo()
    {
        var (table, files) = await Load();
        using var source = new CancellationTokenSource(); source.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Collect(new IcebergIncrementalPlanner().PlanAppendAsync(table, Uuid, 1001, 1001,
            cancellationToken: source.Token)));
        Assert.Equal(0, files.Reads);
    }

    private static async Task<(IcebergTable Table, OverlayFiles Files)> RewrittenAppendTable()
    {
        var source = new IcebergLocalFileIO(Fixture(""), Prefix);
        var originalTable = await IcebergTable.LoadAsync(source, Prefix + "metadata/v3.metadata.json");
        var reader = new IcebergManifestReader();
        await using var originalList = await source.OpenReadAsync(Prefix + "metadata/snap-1002-1.avro");
        var manifests = await Collect(reader.ReadManifestListAsync(originalList));
        List<IcebergManifestEntry> originals = [];
        foreach (var manifest in manifests.Where(manifest => manifest.Content == IcebergManifestContent.Data))
        {
            await using var input = await source.OpenReadAsync(manifest.ManifestPath);
            originals.AddRange(await Collect(reader.ReadManifestAsync(input, manifest)));
        }
        var last = originals.Single(entry => entry.SnapshotId == 1002);
        var entries = originals.Select(entry => new IcebergManifestWriteEntry(IcebergEntryStatus.Existing,
            entry.SnapshotId, entry.SequenceNumber, entry.FileSequenceNumber, entry.DataFile)).ToList();
        entries.Add(new(IcebergEntryStatus.Added, null, null, null, last.DataFile with { FilePath = Prefix + "data/d.parquet" }));
        using var rewritten = new MemoryStream();
        var writer = new IcebergManifestWriter();
        var descriptor = await writer.WriteManifestAsync(rewritten, Prefix + "contracts/rewritten.avro", originalTable.Metadata.CurrentSchema,
            originalTable.Metadata.PartitionSpecs[0], IcebergManifestContent.Data, 1003, 3, entries);
        using var list = new MemoryStream();
        await writer.WriteManifestListAsync(list, 1003, 1002, 3, new[] { descriptor });
        var root = JsonNode.Parse(await File.ReadAllBytesAsync(Fixture("metadata/v3.metadata.json")))!.AsObject();
        root["snapshots"]![1]!["summary"] = new JsonObject { ["operation"] = "append" };
        var added = root["snapshots"]![1]!.DeepClone();
        added["snapshot-id"] = 1003; added["parent-snapshot-id"] = 1002; added["sequence-number"] = 3;
        added["timestamp-ms"] = 1710000003000;
        added["manifest-list"] = Prefix + "contracts/rewritten-list.avro";
        ((JsonArray)root["snapshots"]!).Add(added);
        root["last-sequence-number"] = 3; root["current-snapshot-id"] = 1003;
        root["refs"]!["main"]!["snapshot-id"] = 1003;
        ((JsonArray)root["snapshot-log"]!).Add(new JsonObject { ["snapshot-id"] = 1003, ["timestamp-ms"] = 1710000003000 });
        var files = new OverlayFiles(source);
        files.Content[Prefix + "contracts/rewritten.avro"] = rewritten.ToArray();
        files.Content[Prefix + "contracts/rewritten-list.avro"] = list.ToArray();
        files.Content["metadata"] = System.Text.Encoding.UTF8.GetBytes(root.ToJsonString());
        var table = await IcebergTable.LoadAsync(files, "metadata"); files.Reads = 0;
        return (table, files);
    }

    private static async Task<(IcebergTable Table, OverlayFiles Files)> Load(Action<JsonObject>? edit = null)
    {
        var root = JsonNode.Parse(await File.ReadAllBytesAsync(Fixture("metadata/v3.metadata.json")))!.AsObject();
        edit?.Invoke(root);
        var files = new OverlayFiles(new IcebergLocalFileIO(Fixture(""), Prefix));
        files.Content["metadata"] = System.Text.Encoding.UTF8.GetBytes(root.ToJsonString());
        var table = await IcebergTable.LoadAsync(files, "metadata"); files.Reads = 0;
        return (table, files);
    }

    private sealed class OverlayFiles(IIcebergFileIO inner) : IIcebergFileIO
    {
        public Dictionary<string, byte[]> Content { get; } = new(StringComparer.Ordinal);
        public int Reads { get; set; }
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested(); ++Reads;
            return Content.TryGetValue(location, out var bytes) ? ValueTask.FromResult<Stream>(new MemoryStream(bytes, false)) : inner.OpenReadAsync(location, cancellationToken);
        }
    }

    private static async Task<List<T>> Collect<T>(IAsyncEnumerable<T> source)
    {
        List<T> result = [];
        await foreach (var item in source) result.Add(item);
        return result;
    }
}
