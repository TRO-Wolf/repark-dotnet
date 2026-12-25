using System.Diagnostics;
using System.Text;
using System.Text.Json;
using QEngine.Iceberg;
using Xunit;
using Xunit.Abstractions;

namespace QEngine.Tests;

public sealed class IcebergPredicatePlanningTests(ITestOutputHelper output)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WideSchemaPredicatePlanningHasBoundedAllocation(bool filtered)
    {
        const int width = 128, terms = 64, repeats = 20;
        var (table, files) = await Table(width);
        var pin = IcebergScanPin.Create(table);
        using var predicate = JsonDocument.Parse(Tree(terms));
        JsonElement? expression = filtered ? predicate.RootElement : null;
        var options = new EngineOptions();
        for (int i = 0; i < 5; i++) Bind();
        long before = GC.GetAllocatedBytesForCurrentThread();
        long start = Stopwatch.GetTimestamp();
        for (int i = 0; i < repeats; i++) Bind();
        double elapsed = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        long allocated = (GC.GetAllocatedBytesForCurrentThread() - before) / repeats;
        output.WriteLine($"filtered={filtered}, fields={width}, terms={terms}: {allocated:N0} bytes/bind, {elapsed / repeats:F3} ms/bind");
        // The former per-term field dictionaries use over 380,000 bytes for the
        // filtered case. Leave room for runtime variation without accepting that work.
        Assert.InRange(allocated, 0, filtered ? 200_000 : 140_000);
        Assert.Equal(1, files.Reads);

        void Bind()
        {
            var relation = NativeIcebergScan.Bind(table, pin, options, predicate: expression);
            Assert.Equal(width, relation.Schema.FieldsList.Count);
        }

        static string Tree(int count) => count == 1
            ? """{"op":"ge","left":{"col":"c128"},"right":{"lit":1}}"""
            : $$"""{"op":"and","left":{{Tree(count / 2)}},"right":{{Tree(count - count / 2)}}}""";
    }

    [Fact]
    public async Task PredicateFreeEstimateStillValidatesProjectionAndFilterReferences()
    {
        var (table, files) = await Table(2);
        var pin = IcebergScanPin.Create(table);
        var estimate = await NativeIcebergScan.EstimateAsync(table, pin, null, null, 1 << 20, default);
        Assert.Equal(["c1", "c2"], estimate.OutputColumns);
        Assert.Equal(0, estimate.DataFiles);
        await Assert.ThrowsAsync<ArgumentException>(() => NativeIcebergScan.EstimateAsync(
            table, pin, ["missing"], null, 1 << 20, default));
        await Assert.ThrowsAsync<ArgumentException>(() => NativeIcebergScan.EstimateAsync(
            table, pin, ["c1", "c1"], null, 1 << 20, default));
        using var predicate = JsonDocument.Parse("""
            {"op":"between","arg":{"col":"missing"},"left":{"lit":1},"right":{"lit":2}}
            """);
        var error = await Assert.ThrowsAsync<ArgumentException>(() => NativeIcebergScan.EstimateAsync(
            table, pin, null, predicate.RootElement, 1 << 20, default));
        Assert.Equal("Unknown Iceberg filter column.", error.Message);
        Assert.Equal(1, files.Reads);
    }

    private static async Task<(IcebergTable Table, MetadataFileIO Files)> Table(int width)
    {
        var fields = string.Join(',', Enumerable.Range(1, width).Select(id =>
            $$"""{"id":{{id}},"name":"c{{id}}","required":false,"type":"long"}"""));
        var metadata = Encoding.UTF8.GetBytes($$"""
            {"format-version":2,"table-uuid":"12345678-1234-4321-8765-123456789abc","location":"memory://planning",
            "last-sequence-number":0,"last-updated-ms":0,"last-column-id":{{width}},"current-schema-id":0,
            "schemas":[{"schema-id":0,"type":"struct","fields":[{{fields}}]}],
            "default-spec-id":0,"last-partition-id":999,"partition-specs":[{"spec-id":0,"fields":[]}],
            "default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}]}
            """.Trim());
        var files = new MetadataFileIO(metadata);
        return (await IcebergTable.LoadAsync(files, "memory://planning/metadata.json"), files);
    }

    private sealed class MetadataFileIO(byte[] metadata) : IIcebergFileIO
    {
        internal int Reads { get; private set; }
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Reads++;
            return ValueTask.FromResult<Stream>(new MemoryStream(metadata, false));
        }
    }
}
