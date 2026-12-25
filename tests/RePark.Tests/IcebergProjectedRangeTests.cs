using System.Text.Json;
using Apache.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergProjectedRangeTests
{
    [Theory]
    [InlineData("id")]
    [InlineData("day")]
    [InlineData("and")]
    public async Task NativeSparseTransfersUseIndependentJavaGroupsAndPreserveRequiredPredicateColumns(string kind)
    {
        await using var fixture = await RemoteIcebergLoopback.CreateAsync(true, 150_000, 1 << 20);
        fixture.MetadataRelative = "contracts/ranges/v2.metadata.json";
        var table = await fixture.Catalog.LoadTableAsync(["ns", "table"]);
        string predicate = kind switch
        {
            "day" => """{"op":"ge","left":{"col":"day"},"right":{"lit":{"type":"date32","days":25430}}}""",
            "and" => """{"op":"and","left":{"op":"ge","left":{"col":"id"},"right":{"lit":7168}},"right":{"op":"lt","left":{"col":"id"},"right":{"lit":9999}}}""",
            _ => """{"op":"ge","left":{"col":"id"},"right":{"lit":7168}}"""
        };
        using var expression = JsonDocument.Parse(predicate);
        var options = new EngineOptions(BatchSize: 256);
        var bound = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), options,
            new(StringComparer.Ordinal) { kind == "day" ? "day" : "id", "value" }, expression.RootElement);
        QueryMetrics? metrics = null;
        var values = new List<string?>();
        int value = bound.Schema.GetFieldIndex("value", StringComparer.Ordinal);
        foreach (var batch in QueryResources.Execute(bound, options, default, done => metrics = done))
        {
            using (batch) for (int row = 0; row < batch.Length; row++) values.Add(((StringArray)batch.Column(value)).GetString(row));
        }
        Assert.Equal(Enumerable.Range(7168, 1024).Select(id => id.ToString()), values);
        Assert.NotNull(metrics);
        Assert.Equal(7, metrics.ParquetRowGroupsSkipped);
        Assert.Equal(2, metrics.ParquetColumnChunksRead);
        Assert.InRange(metrics.S3FetchedBytes, 1, 149_999);
        Assert.True(metrics.S3ObjectBytes > 4_000_000);
        Assert.Equal(metrics.S3GetRequests, fixture.S3.Requests.Count(r => r.Method == "GET" && r.Target.Contains("contracts/ranges/data.parquet", StringComparison.Ordinal)));
        Assert.Equal(0, fixture.RemoteFiles!.ReservedScratchBytes);
        Assert.True(fixture.ScratchEmpty);
    }

    [Fact]
    public async Task ProjectionOmitsTheWideColumnAndUnderbudgetStopsAfterTheFooter()
    {
        await using var fixture = await RemoteIcebergLoopback.CreateAsync(true, 150_000, 1 << 20);
        fixture.MetadataRelative = "contracts/ranges/v2.metadata.json";
        var table = await fixture.Catalog.LoadTableAsync(["ns", "table"]);
        var options = new EngineOptions();
        var bound = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), options, new(StringComparer.Ordinal) { "id" });
        QueryMetrics? metrics = null;
        int rows = 0;
        foreach (var batch in QueryResources.Execute(bound, options, default, done => metrics = done)) { using (batch) rows += batch.Length; }
        Assert.Equal(8192, rows);
        Assert.NotNull(metrics);
        Assert.True(metrics.S3FetchedBytes < metrics.S3ObjectBytes / 10);
        Assert.True(fixture.ScratchEmpty);

        await using var small = await RemoteIcebergLoopback.CreateAsync(true, 70_000, 1 << 20);
        small.MetadataRelative = "contracts/ranges/v2.metadata.json";
        var pinned = await small.Catalog.LoadTableAsync(["ns", "table"]);
        var insufficient = NativeIcebergScan.Bind(pinned, IcebergScanPin.Create(pinned), options, new(StringComparer.Ordinal) { "id" });
        Assert.Throws<InvalidDataException>(() => QueryResources.Execute(insufficient, options, default, null).ToArray());
        Assert.Single(small.S3.Requests, r => r.Method == "GET" && r.Target.Contains("contracts/ranges/data.parquet", StringComparison.Ordinal));
        Assert.Equal(0, small.RemoteFiles!.ReservedScratchBytes);
        Assert.True(small.ScratchEmpty);
    }
}
