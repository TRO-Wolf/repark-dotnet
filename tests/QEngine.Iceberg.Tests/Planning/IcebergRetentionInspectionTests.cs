using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed class IcebergRetentionInspectionTests
{
    private const string Prefix = "iceberg-fixture://v2-deletes/";
    private static readonly string Fixture = Path.Combine(AppContext.BaseDirectory, "fixtures/iceberg/v2-deletes");

    [Fact]
    public async Task SharedFilesCountOnceAndBothDeleteKindsAreIncluded()
    {
        var table = await IcebergTable.LoadAsync(new IcebergLocalFileIO(Fixture, Prefix), Prefix + "metadata/v3.metadata.json");
        var result = await IcebergRetentionInspection.InspectAsync(table, maxSnapshots: 2, maxFileVisits: 7);
        Assert.Equal(table.Metadata.TableUuid, result.TableUuid);
        Assert.Equal(table.MetadataSha256, result.MetadataSha256);
        Assert.Equal(1002L, result.SnapshotId);
        Assert.Equal(2, result.SnapshotCount);
        Assert.Equal(7, result.FileVisits);
        Assert.Equal(new IcebergRetainedFiles(3, 1920, 2, 1493), result.Current);
        Assert.Equal(new IcebergRetainedFiles(0, 0, 0, 0), result.OtherHeads);
        Assert.Equal(result.OtherHeads, result.HistoryOnly);
        Assert.DoesNotContain(Prefix, JsonSerializer.Serialize(result));
        Assert.DoesNotContain(Fixture, JsonSerializer.Serialize(result));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("branch")]
    [InlineData("tag")]
    public async Task CurrentWinsOverOtherHeadsAndHistoryIncludesDetachedSnapshots(string? refType)
    {
        string root = Directory.CreateTempSubdirectory("qengine-retention-").FullName;
        try
        {
            string folder = Directory.CreateDirectory(Path.Combine(root, "metadata")).FullName;
            foreach (string path in Directory.GetFiles(Path.Combine(Fixture, "metadata"), "*.avro"))
                File.Copy(path, Path.Combine(folder, Path.GetFileName(path)));
            string json = await File.ReadAllTextAsync(Path.Combine(Fixture, "metadata/v3.metadata.json"));
            var metadata = JsonNode.Parse(json)!.AsObject();
            metadata["current-snapshot-id"] = 1001;
            metadata["snapshot-log"]!.AsArray().RemoveAt(1);
            metadata["refs"]!["main"]!["snapshot-id"] = 1001;
            if (refType is not null)
                metadata["refs"]!["saved"] = new JsonObject { ["type"] = refType, ["snapshot-id"] = 1002 };
            string location = Path.Combine(folder, "retention.json");
            await File.WriteAllTextAsync(location, metadata.ToJsonString());
            var table = await IcebergTable.LoadAsync(new IcebergLocalFileIO(root, Prefix), Prefix + "metadata/retention.json");
            File.Delete(location); // The inventory must stay pinned to the loaded metadata.
            var result = await IcebergRetentionInspection.InspectAsync(table);
            Assert.Equal(new IcebergRetainedFiles(2, 1287, 0, 0), result.Current);
            var extra = new IcebergRetainedFiles(1, 633, 2, 1493);
            var empty = new IcebergRetainedFiles(0, 0, 0, 0);
            Assert.Equal(refType is null ? empty : extra, result.OtherHeads);
            Assert.Equal(refType is null ? extra : empty, result.HistoryOnly);
            File.Delete(Path.Combine(folder, "snap-1002-1.avro"));
            await Assert.ThrowsAnyAsync<IOException>(() => IcebergRetentionInspection.InspectAsync(table));
        }
        finally { Directory.Delete(root, recursive: true); }
    }

    [Fact]
    public async Task InspectionFailsClosedOnCancellationAndEachBound()
    {
        var table = await IcebergTable.LoadAsync(new IcebergLocalFileIO(Fixture, Prefix), Prefix + "metadata/v3.metadata.json");
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            IcebergRetentionInspection.InspectAsync(table, cancellationToken: new CancellationToken(true)));
        await Assert.ThrowsAsync<InvalidDataException>(() => IcebergRetentionInspection.InspectAsync(table, maxSnapshots: 1));
        await Assert.ThrowsAsync<InvalidDataException>(() => IcebergRetentionInspection.InspectAsync(table, maxFileVisits: 6));
        await Assert.ThrowsAsync<InvalidDataException>(() => IcebergRetentionInspection.InspectAsync(table, maxIndexBytes: 1));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => IcebergRetentionInspection.InspectAsync(table, maxIndexBytes: 0));
    }
}
