using System.Net;
using System.Security.Cryptography;
using Xunit;

namespace QEngine.Iceberg.Tests.IO.S3;

public sealed partial class IcebergS3FileIOTests
{
    private const string Version = """
        <Version><Key>allowed/a.parquet</Key><IsLatest>true</IsLatest><VersionId>id+1</VersionId>
        <Size>5</Size><ETag>"immutable-etag"</ETag></Version>
        """;

    private static string Listing(string contents) => $"""
        <ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Name>fixture-bucket</Name><Prefix>allowed/a.parquet</Prefix><IsTruncated>false</IsTruncated>
        {contents}</ListVersionsResult>
        """;

    [Fact]
    public async Task InventoryUsesTheExactKeyAndHashesOnlyThePinnedVersionInBoundedRanges()
    {
        var xml = Listing(Version +
            "<Version><Key>allowed/a.parquet.bak</Key></Version>" +
            "<DeleteMarker><Key>allowed/a.parquet</Key><VersionId>x</VersionId><IsLatest>false</IsLatest></DeleteMarker>");
        var handler = new Stub((r, i) => i == 0 ? new(HttpStatusCode.OK) { Content = new StringContent(xml) }
            : ObjectResponse(r, "12345"u8.ToArray(), "id+1"));
        using var http = new HttpClient(handler);
        using var files = Files(http, options: Options() with { MaxRangeBytes = 2 });
        var versions = await files.ListVersionsAsync(Location, default);
        Assert.Equal(2, versions.Count);
        Assert.True(versions[0].IsLatest);
        Assert.Null(versions[1].Object);
        Assert.Equal(Convert.ToHexStringLower(SHA256.HashData("12345"u8)),
            await files.HashVersionAsync(versions[0].Object!, default));
        Assert.Equal(4, handler.Requests.Count);
        Assert.Contains("prefix=allowed%2Fa.parquet", handler.Requests[0].Uri, StringComparison.Ordinal);
        Assert.All(handler.Requests.Skip(1), r =>
        {
            Assert.Equal("GET", r.Method);
            Assert.EndsWith("allowed/a.parquet?versionId=id%2B1", r.Uri, StringComparison.Ordinal);
            Assert.Equal(Tag, r.IfMatch);
        });
    }

    [Theory]
    [InlineData("truncated")]
    [InlineData("bucket")]
    [InlineData("prefix")]
    [InlineData("outside")]
    [InlineData("duplicate")]
    [InlineData("latest")]
    [InlineData("size")]
    [InlineData("empty-version")]
    public async Task IncompleteOrAmbiguousVersionListingsNeverLookLikeMissingObjects(string invalid)
    {
        var xml = invalid switch
        {
            "truncated" => Listing(Version).Replace("false", "true", StringComparison.Ordinal),
            "bucket" => Listing(Version).Replace("fixture-bucket", "another", StringComparison.Ordinal),
            "prefix" => Listing(Version).Replace("<Prefix>allowed/", "<Prefix>other/", StringComparison.Ordinal),
            "outside" => Listing(Version.Replace("allowed/", "elsewhere/", StringComparison.Ordinal)),
            "duplicate" => Listing(Version + Version),
            "latest" => Listing(Version.Replace("true", "false", StringComparison.Ordinal)),
            "size" => Listing(Version.Replace(">5<", ">-5<", StringComparison.Ordinal)),
            _ => Listing(Version.Replace("id+1", "", StringComparison.Ordinal))
        };
        using var http = new HttpClient(new Stub((_, _) => new(HttpStatusCode.OK) { Content = new StringContent(xml) }));
        using var files = Files(http);
        await Assert.ThrowsAsync<InvalidDataException>(() => files.ListVersionsAsync(Location, default));
    }

    [Fact]
    public async Task UngrantedInspectionAndNullVersionsNeverReachStorage()
    {
        var handler = new Stub((_, _) => throw new Xunit.Sdk.XunitException("Unexpected request"));
        using var http = new HttpClient(handler);
        using var files = Files(http);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => files.ListVersionsAsync("s3://fixture-bucket/other/key", default));
        await Assert.ThrowsAsync<InvalidDataException>(() => files.HashVersionAsync(new(Location, 5, Tag, "null"), default));
        Assert.Empty(handler.Requests);
    }
}
