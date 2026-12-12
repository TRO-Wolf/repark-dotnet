using System.Security.Cryptography;
using System.Text.Json;
using Xunit;

namespace QEngine.Iceberg.Tests.Partitions;

public sealed class JavaPartitionFixtureTests
{
    internal const string Prefix = "iceberg-fixture://partition-evolution/";
    internal static readonly string Root = Path.Combine(AppContext.BaseDirectory, "fixtures", "iceberg", "partition-evolution");

    [Fact]
    public void VerifiesIndependentFixtureDigests()
    {
        foreach (var line in File.ReadLines(Path.Combine(Root, "SHA256SUMS")))
        {
            var parts = line.Split("  ", 2, StringSplitOptions.None);
            Assert.Equal(parts[0], Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(Path.Combine(Root, parts[1])))));
        }
    }

    [Fact]
    public async Task MixedWriterSpecsAndStatisticsMatchJavaPlans()
    {
        var table = await Table(8);
        var tasks = await Tasks(table);
        using var expected = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(Root, "expected.json")));
        var json = expected.RootElement;
        Assert.Equal(Paths(json.GetProperty("current").GetProperty("tasks")), tasks.Select(task => task.Data.DataFile.FilePath).Order());
        Assert.Equal(new[] { 0, 1, 2, 3 }, tasks.Select(task => task.SpecId).Distinct().Order());
        var predicate = new IcebergIntegralPredicate(2, IcebergComparison.Equal, Days(2024, 2, 29), "date");
        var specs = table.Metadata.PartitionSpecs.ToDictionary(spec => spec.SpecId);
        var filtered = tasks.Where(task => predicate.MayMatch(task.Data.DataFile, specs[task.SpecId])).ToArray();
        Assert.Equal(Paths(json.GetProperty("filtered").GetProperty("tasks")), filtered.Select(task => task.Data.DataFile.FilePath).Order());
        Assert.Equal(new[] { 0, 1, 3 }, filtered.Select(task => task.SpecId).Distinct().Order());
        var partitionOnly = tasks.Where(task => predicate.MayMatch(task.Data.DataFile with { LowerBounds = null, UpperBounds = null }, specs[task.SpecId])).ToArray();
        Assert.Equal(json.GetProperty("partitionOnlyPaths").EnumerateArray().Select(path => path.GetString()).Order(), partitionOnly.Select(task => task.Data.DataFile.FilePath).Order());
        Assert.Equal(new[] { 0, 1, 2, 3 }, partitionOnly.Select(task => task.SpecId).Distinct().Order());
        var bucket = new IcebergIntegralPredicate(1, IcebergComparison.Equal, 9, "long");
        Assert.Equal(json.GetProperty("bucketPartitionOnlyPaths").EnumerateArray().Select(path => path.GetString()).Order(),
            tasks.Where(task => bucket.MayMatchPartition(task.Data.DataFile, specs[task.SpecId])).Select(task => task.Data.DataFile.FilePath).Order());
        Assert.Contains(tasks, task => task.SpecId == 1 && task.Data.DataFile.Partition.Values.Any(value => value is null));
        Assert.Contains(tasks, task => task.SpecId == 2 && task.Data.DataFile.Partition.Values.Any(value => value is null));
    }

    [Fact]
    public async Task HistoricalAndSpecOnlyRevisionsKeepOriginalWriterSpecBindings()
    {
        var historical = await Table(2);
        var original = await Table(8);
        var renamed = await Table(9);
        var oldTasks = await Tasks(historical);
        Assert.Single(oldTasks);
        Assert.Equal(0, oldTasks[0].SpecId);
        Assert.Equal(2, oldTasks[0].Data.DataFile.RecordCount);
        Assert.Equal(7001, historical.Metadata.CurrentSnapshotId);
        Assert.Equal(original.Metadata.CurrentSnapshotId, renamed.Metadata.CurrentSnapshotId);
        Assert.NotEqual(original.Metadata.DefaultSpecId, renamed.Metadata.DefaultSpecId);
        Assert.Equal("bucket_renamed", renamed.Metadata.PartitionSpecs.Single(spec => spec.SpecId == renamed.Metadata.DefaultSpecId).Fields[0].Name);
        Assert.Equal("id_bucket", renamed.Metadata.PartitionSpecs.Single(spec => spec.SpecId == 3).Fields[0].Name);
        Assert.Equal((await Tasks(original)).Select(task => (task.SpecId, task.Data.DataFile.FilePath)).Order(),
            (await Tasks(renamed)).Select(task => (task.SpecId, task.Data.DataFile.FilePath)).Order());
    }

    internal static ValueTask<IcebergTable> Table(int revision) => IcebergTable.LoadAsync(new IcebergLocalFileIO(Root, Prefix), Prefix + $"metadata/v{revision}.metadata.json");
    internal static async Task<List<IcebergScanTask>> Tasks(IcebergTable table)
    {
        var result = new List<IcebergScanTask>();
        await foreach (var task in new IcebergScanPlanner().PlanAsync(table)) result.Add(task);
        return result;
    }
    private static IEnumerable<string?> Paths(JsonElement tasks) => tasks.EnumerateArray().Select(task => task.GetProperty("path").GetString()).Order();
    internal static int Days(int year, int month, int day) => new DateOnly(year, month, day).DayNumber - new DateOnly(1970, 1, 1).DayNumber;
}
