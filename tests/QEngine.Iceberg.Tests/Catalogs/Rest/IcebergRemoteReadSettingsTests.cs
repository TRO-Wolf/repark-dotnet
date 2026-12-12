using System.Text.Json;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs.Rest;

[CollectionDefinition("Remote S3 settings", DisableParallelization = true)]
public sealed class RemoteS3SettingsCollection;

[Collection("Remote S3 settings")]
public sealed class IcebergRemoteReadSettingsTests
{
    [Theory]
    [InlineData(null, 4)]
    [InlineData(1, 1)]
    [InlineData(32, 32)]
    public void ParsesTheBoundedRequestLimitAndRetainsTheDefault(int? limit, int expected)
    {
        string member = limit is null ? "" : $",\"maxConcurrentRequests\":{limit}";
        using var json = JsonDocument.Parse("""
            {"uri":"http://127.0.0.1:1/","storage":{"kind":"s3","endpoint":"http://127.0.0.1:1/",
            "region":"us-east-1","allowedLocations":["s3://fixture-bucket/allowed/"],"scratchDirectory":"/tmp/s3-tests"
            """ + member + "}}");
        var parsed = IcebergRemoteReadFactory.Parse(json.RootElement);
        Assert.Equal(expected, Assert.IsType<IcebergRemoteS3Storage>(parsed.Storage).MaxConcurrentRequests);
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(-1, false)]
    [InlineData(33, false)]
    [InlineData(int.MaxValue, false)]
    [InlineData(1, true)]
    [InlineData(4, true)]
    [InlineData(32, true)]
    public void RemotePolicyAdmitsOnlyBoundedRequestLimitsWithoutFetchingCredentialsOrOpeningConnections(int limit, bool valid)
    {
        string scratch = Directory.CreateTempSubdirectory("qengine-s3-settings-").FullName;
        Dictionary<string, string?> policy = new()
        {
            ["QENGINE_ICEBERG_GLUE_ORIGIN"] = "http://127.0.0.1:1/",
            ["QENGINE_ICEBERG_GLUE_CATALOG_ID"] = "123456789012",
            ["QENGINE_ICEBERG_S3_ORIGIN"] = "http://127.0.0.1:1/",
            ["QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS"] = "[\"s3://fixture-bucket/allowed/\"]",
            ["QENGINE_ICEBERG_SCRATCH_ROOT"] = scratch,
            ["QENGINE_ICEBERG_SCRATCH_MAX_BYTES"] = null
        };
        var previous = policy.Keys.ToDictionary(key => key, Environment.GetEnvironmentVariable);
        try
        {
            foreach (var (key, value) in policy) Environment.SetEnvironmentVariable(key, value);
            IcebergRemoteReadSettings settings = new()
            {
                Uri = "http://127.0.0.1:1/", GlueCatalogId = "123456789012",
                Storage = new IcebergRemoteS3Storage
                {
                    Endpoint = "http://127.0.0.1:1/", Region = "us-east-1",
                    AllowedLocations = ["s3://fixture-bucket/allowed/"], ScratchDirectory = scratch,
                    MaxConcurrentRequests = limit
                }
            };
            if (valid) { using var context = IcebergRemoteReadFactory.Open(settings); }
            else Assert.Throws<UnauthorizedAccessException>(() => IcebergRemoteReadFactory.Open(settings));
            Assert.Empty(Directory.EnumerateFileSystemEntries(scratch));
        }
        finally
        {
            foreach (var (key, value) in previous) Environment.SetEnvironmentVariable(key, value);
            Directory.Delete(scratch, true);
        }
    }
}
