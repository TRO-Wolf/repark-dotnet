using System.Text.Json;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed class IcebergPlannerTests
{
    private const string Prefix = "iceberg-fixture://v2-deletes/";
    private static readonly string Root = Path.Combine(AppContext.BaseDirectory, "fixtures/iceberg/v2-deletes");

    [Theory]
    [InlineData(1001L, "historical")]
    [InlineData(1002L, "current")]
    public async Task LiveTasksAndDeleteApplicabilityMatchJava(long snapshot, string section)
    {
        var files = new IcebergLocalFileIO(Root, Prefix);
        var table = await IcebergTable.LoadAsync(files, Prefix + "metadata/v3.metadata.json");
        using var doc = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(Root, "expected.json")));
        var expected = doc.RootElement.GetProperty(section).GetProperty("tasks").EnumerateArray()
            .ToDictionary(t => t.GetProperty("file").GetProperty("path").GetString()!);
        await foreach (var task in new IcebergScanPlanner().PlanAsync(table, snapshot))
        {
            Assert.True(expected.Remove(task.Data.DataFile.FilePath, out var oracle));
            Assert.Equal(oracle.GetProperty("file").GetProperty("dataSequenceNumber").GetInt64(), task.Data.SequenceNumber);
            Assert.Equal(oracle.GetProperty("deletes").EnumerateArray().Select(d => d.GetProperty("path").GetString()).Order(),
                task.Deletes.Select(d => d.DataFile.FilePath).Order());
        }
        Assert.Empty(expected);
    }

    [Fact]
    public async Task PinChecksMetadataContentAndIdentity()
    {
        var files = new IcebergLocalFileIO(Root, Prefix);
        var table = await IcebergTable.LoadAsync(files, Prefix + "metadata/v3.metadata.json");
        var pin = IcebergScanPin.Create(table, asOfTimestampMs: 1710000001000);
        Assert.Equal(1001L, pin.SnapshotId);
        Assert.Equal(table.MetadataSha256, (await pin.ReopenAsync(files)).MetadataSha256);
        await Assert.ThrowsAsync<InvalidDataException>(() => (pin with { MetadataSha256 = "abc" }).ReopenAsync(files).AsTask());
        await Assert.ThrowsAsync<InvalidDataException>(() => (pin with { TableUuid = "bad" }).ReopenAsync(files).AsTask());
        Assert.Throws<ArgumentException>(() => IcebergScanPin.Create(table, reference: "main", referenceType: "tag"));
    }

    [Fact]
    public void DeleteScopeUsesDataSequenceAndPartitionValues()
    {
        var index = new IcebergDeleteIndex();
        static IcebergManifestEntry Entry(string path, long seq, IcebergFileContent content, byte[]? partition = null,
            string? referenced = null) => new(IcebergEntryStatus.Added, 1, seq, 9, new()
            {
                FilePath = path, FileFormat = "PARQUET", Content = content, FileSizeInBytes = 1, RecordCount = 1,
                Partition = partition == null ? new Dictionary<int, object?>() : new Dictionary<int, object?> { [1000] = partition },
                ReferencedDataFile = referenced
            });
        index.Add(1, Entry("eq", 5, IcebergFileContent.EqualityDeletes, [1]));
        index.Add(1, Entry("pos", 5, IcebergFileContent.PositionDeletes, [1], "A"));
        index.Add(0, Entry("global", 6, IcebergFileContent.EqualityDeletes));
        string[] Match(int spec, string path, long seq, byte value) => index
            .Match(spec, Entry(path, seq, IcebergFileContent.Data, [value]), default).Select(e => e.DataFile.FilePath).Order().ToArray();
        Assert.Equal(["eq", "global", "pos"], Match(1, "A", 4, 1));
        Assert.Equal(["global", "pos"], Match(1, "A", 5, 1));
        Assert.Equal(["eq", "global"], Match(1, "B", 4, 1));
        Assert.Equal(["global"], Match(2, "A", 4, 1));
        Assert.Equal(["global"], Match(1, "A", 4, 2));
        Assert.Empty(Match(1, "A", 6, 1));
    }
}
