using System.Text.Json;
using Apache.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class RemoteIcebergScanTests
{
    [Theory]
    [InlineData(false, null, "current")]
    [InlineData(false, 1001L, "historical")]
    [InlineData(true, null, "current")]
    [InlineData(true, 1001L, "historical")]
    public async Task RestBoundNativeReadsMatchIndependentJavaRows(bool remote, long? snapshot, string expected)
    {
        await using var fixture = await RemoteIcebergLoopback.CreateAsync(remote);
        var scan = await QueryEngine.BindIcebergAsync(fixture.Catalog, ["ns", "table"], new(BatchSize: 2), snapshotId: snapshot);
        Assert.Equal(new[] { "id", "value" }, scan.Schema.FieldsList.Select(field => field.Name));
        Assert.Equal(new[] { "1", "2" }, scan.Schema.FieldsList.Select(field => field.Metadata["PARQUET:field_id"]));
        Assert.DoesNotContain(fixture.S3.Requests, request => request.Target.Contains(".parquet", StringComparison.Ordinal));
        for (int action = 0; action < 2; action++)
        {
            Assert.Equal(Expected(expected), Rows(scan));
            Assert.True(fixture.ScratchEmpty);
            if (remote) Assert.Equal(0, fixture.RemoteFiles!.ReservedScratchBytes);
        }
        Assert.All(fixture.Rest.Requests, request =>
        {
            Assert.Equal("Bearer catalog-scope-fixture-token", request.Headers["Authorization"]);
            Assert.False(request.Headers.ContainsKey("x-amz-security-token"));
        });
        Assert.All(fixture.S3.Requests, request =>
        {
            Assert.StartsWith("AWS4-HMAC-SHA256 ", request.Headers["Authorization"], StringComparison.Ordinal);
            Assert.DoesNotContain("catalog-scope-fixture-token", request.Headers["Authorization"]);
            Assert.Equal("s3-only-session-token", request.Headers["x-amz-security-token"]);
        });
        if (remote && snapshot is null)
            foreach (string delete in new[] { "equality", "position" })
                Assert.Equal(2, fixture.S3.Requests.Count(request => request.Method == "HEAD" && request.Target.EndsWith($"delete/{delete}.parquet", StringComparison.Ordinal)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RefreshObservesANewerHeadWhileBoundAndReopenedPinsStayHistorical(bool remote)
    {
        await using var fixture = await RemoteIcebergLoopback.CreateAsync(remote);
        fixture.HeadVersion = 2;
        var table = await fixture.Catalog.LoadTableAsync(["ns", "table"]);
        var pin = IcebergScanPin.Create(table);
        var before = QueryEngine.BindIceberg(table, new(BatchSize: 2));
        fixture.HeadVersion = 3;
        var after = await QueryEngine.BindIcebergAsync(fixture.Catalog, ["ns", "table"]);
        var reopened = await QueryEngine.BindIcebergAsync(pin, fixture.Files);
        Assert.Equal(Expected("historical"), Rows(before));
        Assert.Equal(Expected("current"), Rows(after));
        Assert.Equal(Expected("historical"), Rows(reopened));
        string serialized = JsonSerializer.Serialize(pin);
        Assert.DoesNotContain("token", serialized, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("secret", serialized, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("ACCESS", serialized, StringComparison.Ordinal);
        Assert.True(fixture.ScratchEmpty);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EarlyIteratorDisposalAndMidScanCancellationReleaseAllStagedFiles(bool cancel)
    {
        await using var fixture = await RemoteIcebergLoopback.CreateAsync(remote: true);
        var scan = await QueryEngine.BindIcebergAsync(fixture.Catalog, ["ns", "table"], new(BatchSize: 2));
        using var stop = new CancellationTokenSource();
        using (var rows = scan.Read(stop.Token).GetEnumerator())
        {
            Assert.True(rows.MoveNext());
            rows.Current.Dispose();
            Assert.True(fixture.RemoteFiles!.ReservedScratchBytes > 0);
            if (cancel)
            {
                await stop.CancelAsync();
                Assert.ThrowsAny<OperationCanceledException>(() => rows.MoveNext());
            }
        }
        Assert.Equal(0, fixture.RemoteFiles!.ReservedScratchBytes);
        Assert.True(fixture.ScratchEmpty);
        Assert.Equal(Expected("current"), Rows(scan));
        Assert.True(fixture.ScratchEmpty);
    }

    [Fact]
    public async Task ScratchQuotaFailurePublishesNoRowsAndCleansEveryLease()
    {
        await using var fixture = await RemoteIcebergLoopback.CreateAsync(remote: true, scratchLimit: 1000);
        var scan = await QueryEngine.BindIcebergAsync(fixture.Catalog, ["ns", "table"]);
        using var rows = scan.Read(default).GetEnumerator();
        Assert.Throws<InvalidDataException>(() => rows.MoveNext());
        Assert.Equal(0, fixture.RemoteFiles!.ReservedScratchBytes);
        Assert.True(fixture.ScratchEmpty);
    }

    [Fact]
    public async Task CorruptedDeleteFencePublishesNoRowsAndReleasesStaging()
    {
        await using var fixture = await RemoteIcebergLoopback.CreateAsync(remote: true);
        fixture.CorruptETagOn = "delete/equality.parquet";
        var scan = await QueryEngine.BindIcebergAsync(fixture.Catalog, ["ns", "table"]);
        using var rows = scan.Read(default).GetEnumerator();
        Assert.Throws<InvalidDataException>(() => rows.MoveNext());
        Assert.Equal(0, fixture.RemoteFiles!.ReservedScratchBytes);
        Assert.True(fixture.ScratchEmpty);
    }

    [Fact]
    public async Task StorageAuthorizationIsRecheckedWhenTheBoundScanExecutes()
    {
        await using var fixture = await RemoteIcebergLoopback.CreateAsync(remote: true);
        var scan = await QueryEngine.BindIcebergAsync(fixture.Catalog, ["ns", "table"]);
        fixture.Credentials.Deny = true;
        using var rows = scan.Read(default).GetEnumerator();
        Assert.Throws<UnauthorizedAccessException>(() => rows.MoveNext());
        Assert.True(fixture.ScratchEmpty);
        Assert.Equal(0, fixture.RemoteFiles!.ReservedScratchBytes);
    }

    [Fact]
    public async Task AChangedMetadataObjectCannotSilentlyRebindAnExistingPin()
    {
        await using var fixture = await RemoteIcebergLoopback.CreateAsync(remote: true);
        fixture.HeadVersion = 2;
        var table = await fixture.Catalog.LoadTableAsync(["ns", "table"]);
        var pin = IcebergScanPin.Create(table);
        fixture.ReplaceMetadataObject(2, 3);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await QueryEngine.BindIcebergAsync(pin, fixture.Files));
        Assert.True(fixture.ScratchEmpty);
        Assert.DoesNotContain(fixture.S3.Requests, request => request.Target.Contains(".parquet", StringComparison.Ordinal));
    }

    private static (int, string?)[] Expected(string section)
    {
        using var expected = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(RemoteIcebergLoopback.Fixture, "expected.json")));
        return expected.RootElement.GetProperty(section).GetProperty("orderedRows").EnumerateArray()
            .Select(row => (row[0].GetInt32(), row[1].GetString())).ToArray();
    }
    private static (int, string?)[] Rows(Relation scan)
    {
        var rows = new List<(int, string?)>();
        foreach (var batch in scan.Read(default))
        {
            using (batch)
            {
                var ids = (Int32Array)batch.Column(0);
                var values = (StringArray)batch.Column(1);
                for (int row = 0; row < batch.Length; row++) rows.Add((ids.GetValue(row)!.Value, values.GetString(row)));
            }
        }
        return rows.OrderBy(row => row.Item1).ThenBy(row => row.Item2, StringComparer.Ordinal).ToArray();
    }
}
