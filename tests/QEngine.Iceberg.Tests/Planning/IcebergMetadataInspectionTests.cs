using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed class IcebergMetadataInspectionTests
{
    private const string Prefix = "iceberg-fixture://v2-deletes/";
    private const string Revision = Prefix + "metadata/v3.metadata.json";
    private static readonly string Fixture = Path.Combine(AppContext.BaseDirectory, "fixtures/iceberg/v2-deletes");
    private static readonly IcebergManifestUsage Empty = new(0, 0, 0, 0, 0, 0);

    [Fact]
    public async Task CountsSharedManifestsOnceDespiteRepeatedSnapshotsAndCurrentPin()
    {
        var table = await IcebergTable.LoadAsync(new IcebergLocalFileIO(Fixture, Prefix), Revision);
        var limits = new IcebergMetadataInspectionLimits(3, 2, 4, 6312);
        var result = await IcebergMetadataInspection.InspectAsync(table, [1002], limits);
        Assert.Equal(table.MetadataSha256, result.MetadataSha256);
        Assert.Equal(3165, result.CurrentMetadataBytes);
        Assert.Equal(2, result.PreviousMetadataFiles);
        Assert.Equal(3147, result.PreviousMetadataBytes);
        Assert.Equal(2, result.SnapshotCount);
        Assert.Equal(4, result.ManifestVisits);
        Assert.Equal(new IcebergManifestUsage(1, 4431, 2, 13272, 1, 6646), result.Current);
        Assert.Equal(new IcebergManifestUsage(1, 4394, 0, 0, 0, 0), result.HistoryOnly);
        Assert.Equal(Empty, result.Pinned);
        Assert.Equal(Empty, result.OtherHeads);
        Assert.Equal(Empty, result.PreviousOnly);
        Assert.DoesNotContain(Prefix, JsonSerializer.Serialize(result));
        Assert.DoesNotContain(Fixture, JsonSerializer.Serialize(result));
    }

    [Theory]
    [InlineData(null, false)]
    [InlineData(null, true)]
    [InlineData("branch", true)]
    [InlineData("tag", false)]
    public async Task DirectLogIncludesExpiredSnapshotsAndHonorsPinPrecedence(string? reference, bool pinned)
    {
        using var copy = new Copy();
        var current = copy.Metadata;
        // Roll back to the first snapshot and retain the original revision in the direct log.
        current["current-snapshot-id"] = 1001;
        current["snapshot-log"]!.AsArray().RemoveAt(1);
        current["refs"]!["main"]!["snapshot-id"] = 1001;
        if (reference is null) current["snapshots"]!.AsArray().RemoveAt(1);
        else current["refs"]!["audit"] = new JsonObject { ["type"] = reference, ["snapshot-id"] = 1002 };
        current["metadata-log"] = new JsonArray(new JsonObject { ["metadata-file"] = Revision, ["timestamp-ms"] = 1710000003000 });
        // The prior revision's log is intentionally unavailable. Do not walk it recursively.
        File.Delete(copy.PathFor("v2.metadata.json"));
        var table = await copy.LoadAsync();
        File.Delete(copy.PathFor("current.json"));
        var result = await IcebergMetadataInspection.InspectAsync(table, pinned ? [1002] : []);
        Assert.Equal(1, result.PreviousMetadataFiles);
        Assert.Equal(3165, result.PreviousMetadataBytes);
        Assert.Equal(2, result.SnapshotCount);
        Assert.Equal(1, result.Current.DataManifests);
        Assert.Equal(0, result.Current.DeleteManifests);
        Assert.Equal(4394, result.Current.ManifestListBytes);
        var extra = new IcebergManifestUsage(1, 4431, 1, 13272 - result.Current.DataManifestBytes, 1, 6646);
        Assert.Equal(reference is null ? Empty : extra, result.OtherHeads);
        Assert.Equal(reference is null && pinned ? extra : Empty, result.Pinned);
        Assert.Equal(reference is null && !pinned ? extra : Empty, result.PreviousOnly);
        Assert.Equal(Empty, result.HistoryOnly);
    }

    [Theory]
    [InlineData("alias")]
    [InlineData("duplicate")]
    [InlineData("content")]
    [InlineData("spec")]
    public async Task ManifestIdentityUsesResolvedPathsAndChecksEveryVisit(string mode)
    {
        using var copy = new Copy();
        var table = await copy.LoadAsync();
        string path = copy.PathFor("snap-1001-1.avro");
        var entries = new List<IcebergManifest>();
        await using (var input = File.OpenRead(path))
            await foreach (var manifest in new IcebergManifestReader().ReadManifestListAsync(input))
                entries.Add(manifest);
        var shared = Assert.Single(entries);
        var alias = shared with { ManifestPath = new Uri(copy.PathFor(Path.GetFileName(shared.ManifestPath))).AbsoluteUri };
        IcebergManifest[] replacements = mode switch
        {
            "content" => [alias with { Content = IcebergManifestContent.Deletes }],
            "spec" => [alias with { PartitionSpecId = 999 }],
            "duplicate" => [shared, alias],
            _ => [alias]
        };
        await using (var output = File.Create(path))
            await new IcebergManifestWriter().WriteManifestListAsync(output, 1001, null, 1, replacements);
        if (mode != "alias")
        {
            await Assert.ThrowsAsync<InvalidDataException>(() => IcebergMetadataInspection.InspectAsync(table));
            return;
        }
        var result = await IcebergMetadataInspection.InspectAsync(table);
        Assert.Equal(4, result.ManifestVisits);
        Assert.Equal(2, result.Current.DataManifests);
        Assert.Equal(0, result.HistoryOnly.DataManifests);
    }

    [Fact]
    public async Task RefusesInvalidPinsCancellationAndExceededLimits()
    {
        var table = await IcebergTable.LoadAsync(new IcebergLocalFileIO(Fixture, Prefix), Revision);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            IcebergMetadataInspection.InspectAsync(table, cancellationToken: new CancellationToken(true)));
        await Assert.ThrowsAsync<ArgumentException>(() => IcebergMetadataInspection.InspectAsync(table, [1002, 1002]));
        await Assert.ThrowsAsync<ArgumentException>(() => IcebergMetadataInspection.InspectAsync(table, [0]));
        await Assert.ThrowsAsync<InvalidDataException>(() => IcebergMetadataInspection.InspectAsync(table, [1003]));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            IcebergMetadataInspection.InspectAsync(table, limits: new(MaxIndexBytes: 0)));
        IcebergMetadataInspectionLimits[] limits = [new(MaxRevisions: 2), new(MaxSnapshots: 1), new(MaxManifestVisits: 3),
            new(MaxMetadataBytes: 6311), new(MaxIndexBytes: 1)];
        foreach (var limit in limits)
            await Assert.ThrowsAsync<InvalidDataException>(() => IcebergMetadataInspection.InspectAsync(table, limits: limit));
    }

    [Theory]
    [InlineData("foreign")]
    [InlineData("conflict")]
    [InlineData("duplicate")]
    [InlineData("truncated")]
    [InlineData("missing")]
    [InlineData("escape")]
    public async Task InvalidHistoryNeverReturnsPartialTotals(string failure)
    {
        using var copy = new Copy();
        var metadata = copy.Metadata;
        var log = metadata["metadata-log"]!.AsArray();
        switch (failure)
        {
            case "foreign": metadata["table-uuid"] = Guid.NewGuid().ToString(); break;
            case "conflict": metadata["snapshots"]![0]!["manifest-list"] = Prefix + "metadata/moved.avro"; break;
            case "duplicate": log[1]!["metadata-file"] = log[0]!["metadata-file"]!.GetValue<string>(); break;
            case "truncated": File.WriteAllBytes(copy.PathFor("manifest-1002-m1.avro"), []); break;
            case "missing": File.Delete(copy.PathFor("v1.metadata.json")); break;
            case "escape": log[0]!["metadata-file"] = Prefix + "../outside.json"; break;
        }
        var table = await copy.LoadAsync();
        if (failure == "escape")
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => IcebergMetadataInspection.InspectAsync(table));
        else if (failure == "missing")
            await Assert.ThrowsAsync<FileNotFoundException>(() => IcebergMetadataInspection.InspectAsync(table));
        else
            await Assert.ThrowsAsync<InvalidDataException>(() => IcebergMetadataInspection.InspectAsync(table));
    }

    [Fact]
    public async Task CountsStatisticsByRevisionAcrossReplacementsAndResolvedAliases()
    {
        using var copy = new Copy();
        await File.WriteAllBytesAsync(copy.PathFor("latest.puffin"), new byte[10]);
        await File.WriteAllBytesAsync(copy.PathFor("prior.puffin"), new byte[7]);
        await File.WriteAllBytesAsync(copy.PathFor("shared.parquet"), new byte[9]);
        var current = copy.Metadata;
        current["statistics"] = new JsonArray(Statistics("latest.puffin", 10));
        current["partition-statistics"] = new JsonArray(Statistics("shared.parquet", 9, partition: true));
        var prior = JsonNode.Parse(await File.ReadAllTextAsync(copy.PathFor("v2.metadata.json")))!.AsObject();
        prior["statistics"] = new JsonArray(Statistics("prior.puffin", 7));
        var alias = Statistics("shared.parquet", 9, partition: true);
        alias["statistics-path"] = new Uri(copy.PathFor("shared.parquet")).AbsoluteUri;
        prior["partition-statistics"] = new JsonArray(alias);
        await File.WriteAllTextAsync(copy.PathFor("v2.metadata.json"), prior.ToJsonString());
        var table = await copy.LoadAsync();
        var limits = new IcebergMetadataInspectionLimits { MaxStatisticsVisits = 4 };
        var result = await IcebergMetadataInspection.InspectAsync(table, [1001], limits);
        Assert.Equal(4, result.StatisticsVisits);
        Assert.Equal(new IcebergStatisticsUsage(1, 10, 1, 9), result.CurrentStatistics);
        Assert.Equal(new IcebergStatisticsUsage(1, 7, 0, 0), result.PreviousOnlyStatistics);
        Assert.DoesNotContain(".puffin", JsonSerializer.Serialize(result));
        Assert.DoesNotContain("key-metadata", JsonSerializer.Serialize(result));
        await Assert.ThrowsAsync<InvalidDataException>(() => IcebergMetadataInspection.InspectAsync(
            table, limits: limits with { MaxStatisticsVisits = 3 }));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => IcebergMetadataInspection.InspectAsync(
            table, limits: limits with { MaxStatisticsVisits = 0 }));
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("outside")]
    [InlineData("truncated")]
    [InlineData("kind")]
    [InlineData("footer")]
    [InlineData("collision")]
    public async Task UnsafeOrConflictingStatisticsFailClosed(string failure)
    {
        using var copy = new Copy();
        const string name = "stats.puffin";
        if (failure != "missing") await File.WriteAllBytesAsync(copy.PathFor(name), new byte[9]);
        var item = Statistics(name, failure == "truncated" ? 10 : 9);
        copy.Metadata["statistics"] = new JsonArray(item);
        switch (failure)
        {
            case "outside": item["statistics-path"] = Prefix + "../escape.puffin"; break;
            case "kind": copy.Metadata["partition-statistics"] = new JsonArray(Statistics(name, 9, partition: true)); break;
            case "footer":
                var prior = JsonNode.Parse(await File.ReadAllTextAsync(copy.PathFor("v2.metadata.json")))!.AsObject();
                var changed = Statistics(name, 9);
                changed["file-footer-size-in-bytes"] = 3;
                prior["statistics"] = new JsonArray(changed);
                await File.WriteAllTextAsync(copy.PathFor("v2.metadata.json"), prior.ToJsonString());
                break;
            case "collision":
                item["statistics-path"] = Prefix + "metadata/snap-1001-1.avro";
                item["file-size-in-bytes"] = 4394;
                break;
        }
        var table = await copy.LoadAsync();
        if (failure == "outside")
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() => IcebergMetadataInspection.InspectAsync(table));
        else if (failure == "missing")
            await Assert.ThrowsAsync<FileNotFoundException>(() => IcebergMetadataInspection.InspectAsync(table));
        else
            await Assert.ThrowsAsync<InvalidDataException>(() => IcebergMetadataInspection.InspectAsync(table));
    }

    private static JsonObject Statistics(string name, int size, bool partition = false)
    {
        var file = new JsonObject
        {
            ["snapshot-id"] = 1001,
            ["statistics-path"] = Prefix + "metadata/" + name,
            ["file-size-in-bytes"] = size
        };
        if (!partition)
        {
            file["file-footer-size-in-bytes"] = 2;
            file["key-metadata"] = "AQID";
            file["blob-metadata"] = new JsonArray();
        }
        return file;
    }

    private sealed class Copy : IDisposable
    {
        private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-metadata-");
        public JsonObject Metadata { get; }
        public string PathFor(string name) => Path.Combine(root.FullName, "metadata", name);

        public Copy()
        {
            root.CreateSubdirectory("metadata");
            foreach (var name in Directory.GetFiles(Path.Combine(Fixture, "metadata")))
                File.Copy(name, PathFor(Path.GetFileName(name)));
            Metadata = JsonNode.Parse(File.ReadAllText(PathFor("v3.metadata.json")))!.AsObject();
        }

        public async Task<IcebergTable> LoadAsync()
        {
            await File.WriteAllTextAsync(PathFor("current.json"), Metadata.ToJsonString());
            return await IcebergTable.LoadAsync(new IcebergLocalFileIO(root.FullName, Prefix), Prefix + "metadata/current.json");
        }

        public void Dispose() => root.Delete(recursive: true);
    }
}
