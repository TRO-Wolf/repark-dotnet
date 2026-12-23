using System.Text.Json;
using Apache.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class CachedS3StreamAndDiskTests
{
    [Fact]
    public async Task StreamedDiskCache_ServesWarmRamWarmDiskAfterRestartSelfHealsCorruptionAndKeepsScratchEmpty()
    {
        string cacheDir = Path.Combine(Path.GetTempPath(), "qengine-e2e-cache-" + Guid.NewGuid().ToString("N"));
        try
        {
            var expectedCurrent = Expected("current");
            var cacheOpts = new IcebergRemoteCacheOptions(
                Enabled: true,
                MaxMemoryBytes: 32L << 20,
                DiskDirectory: cacheDir,
                MaxDiskBytes: 64L << 20,
                BlockSizeBytes: 64 << 10,
                ValidationMode: IcebergCacheValidationMode.Immutable,
                CatalogHeadTtlSeconds: 0);

            await using var fixture = await RemoteIcebergLoopback.CreateAsync(remote: true, rangeSize: 4096);

            // Pass 1 (Cold) + Pass 2 (Warm RAM) using IcebergCachedS3Stream (zero scratch files!)
            using (var cache1 = new IcebergRemoteCache(cacheOpts))
            {
                using var s3a = IcebergS3FileIO.Create(fixture.S3.Endpoint, "us-east-1",
                    [new("fixture-bucket", "warehouse/v2-deletes/")], fixture.Credentials,
                    new(Path.Combine(cacheDir, "unused-scratch-a"))
                    {
                        MaxRangeBytes = 4096,
                        MaxScratchBytes = 1024 * 1024,
                        MaxRetries = 0,
                        RemoteCache = cache1,
                        PrincipalScopeHash = "user-alpha"
                    });
                var filesA = new IcebergMappedFileIO(s3a, RemoteIcebergLoopback.LogicalPrefix, RemoteIcebergLoopback.StoragePrefix);
                using var catA = await IcebergRestCatalog.CreateAsync(fixture.Rest.Endpoint, filesA, new()
                {
                    BearerTokenProvider = _ => ValueTask.FromResult<string?>("catalog-scope-fixture-token"),
                    RemoteCache = cache1,
                    PrincipalScopeHash = "user-alpha"
                });

                var coldScan = await QueryEngine.BindIcebergAsync(catA, ["ns", "table"],
                    new(BatchSize: 2) { ParquetParallelism = 2, RemoteCache = cache1 });
                Assert.Equal(expectedCurrent, ReadRows(coldScan));
                Assert.Equal(0, s3a.ReservedScratchBytes);
                Assert.False(Directory.Exists(Path.Combine(cacheDir, "unused-scratch-a")));

                int s3AfterCold = fixture.S3.Requests.Count;
                Assert.True(s3AfterCold > 0);
                Assert.True(cache1.GetStats().DiskEntries > 0);

                // Pass 2: Warm RAM scan -> 0 new S3 requests!
                var warmRamScan = await QueryEngine.BindIcebergAsync(catA, ["ns", "table"],
                    new(BatchSize: 2) { ParquetParallelism = 2, RemoteCache = cache1 });
                Assert.Equal(expectedCurrent, ReadRows(warmRamScan));
                Assert.Equal(s3AfterCold, fixture.S3.Requests.Count);
                Assert.True(cache1.GetStats().RamHits > 0);
            }

            // Pass 3: Brand-new cache instance (simulating fresh worker restart) pointing at the SAME cacheDir!
            int s3GetsBeforeRestart = fixture.S3.Requests.Count(r => r.Method == "GET");
            using (var cache2 = new IcebergRemoteCache(cacheOpts))
            {
                using var s3b = IcebergS3FileIO.Create(fixture.S3.Endpoint, "us-east-1",
                    [new("fixture-bucket", "warehouse/v2-deletes/")], fixture.Credentials,
                    new(Path.Combine(cacheDir, "unused-scratch-b"))
                    {
                        MaxRangeBytes = 4096,
                        MaxScratchBytes = 1024 * 1024,
                        MaxRetries = 0,
                        RemoteCache = cache2,
                        PrincipalScopeHash = "user-alpha"
                    });
                var filesB = new IcebergMappedFileIO(s3b, RemoteIcebergLoopback.LogicalPrefix, RemoteIcebergLoopback.StoragePrefix);
                using var catB = await IcebergRestCatalog.CreateAsync(fixture.Rest.Endpoint, filesB, new()
                {
                    BearerTokenProvider = _ => ValueTask.FromResult<string?>("catalog-scope-fixture-token"),
                    RemoteCache = cache2,
                    PrincipalScopeHash = "user-alpha"
                });

                var warmDiskScan = await QueryEngine.BindIcebergAsync(catB, ["ns", "table"],
                    new(BatchSize: 2) { ParquetParallelism = 2, RemoteCache = cache2 });
                Assert.Equal(expectedCurrent, ReadRows(warmDiskScan));
                Assert.Equal(0, s3b.ReservedScratchBytes);
                Assert.False(Directory.Exists(Path.Combine(cacheDir, "unused-scratch-b")));

                // Zero S3 GET requests on warm disk restart (only initial HEADs to confirm identity on cold RAM)!
                int s3GetsAfterRestart = fixture.S3.Requests.Count(r => r.Method == "GET");
                Assert.Equal(s3GetsBeforeRestart, s3GetsAfterRestart);
                var stats2 = cache2.GetStats();
                Assert.True(stats2.DiskHits > 0);
                Assert.True(stats2.BytesFromDisk > 0);

                // Remove every RAM entry without clearing the persistent backend. The
                // historical snapshot uses the same a/b files, but must ignore the
                // current snapshot's equality and position deletes and retain duplicates.
                cache2.Configure(cacheOpts with { MaxMemoryBytes = 1 });
                Assert.Equal(0, cache2.GetStats().RamEntries);
                cache2.Configure(cacheOpts);
                int parquetGetsBeforeHistorical = fixture.S3.Requests.Count(request =>
                    request.Method == "GET" && request.Target.Contains(".parquet", StringComparison.Ordinal));
                var historicalDiskScan = await QueryEngine.BindIcebergAsync(catB, ["ns", "table"],
                    new(BatchSize: 2) { ParquetParallelism = 2, RemoteCache = cache2 }, snapshotId: 1001);
                Assert.Equal(new[] { "id", "value" }, historicalDiskScan.Schema.FieldsList.Select(field => field.Name));
                Assert.IsType<Apache.Arrow.Types.Int32Type>(historicalDiskScan.Schema.FieldsList[0].DataType);
                Assert.IsType<Apache.Arrow.Types.StringType>(historicalDiskScan.Schema.FieldsList[1].DataType);
                Assert.Equal(Expected("historical"), ReadRows(historicalDiskScan));
                Assert.Equal(parquetGetsBeforeHistorical, fixture.S3.Requests.Count(request =>
                    request.Method == "GET" && request.Target.Contains(".parquet", StringComparison.Ordinal)));
                Assert.True(cache2.GetStats().DiskHits > stats2.DiskHits);
                var currentAgain = await QueryEngine.BindIcebergAsync(catB, ["ns", "table"],
                    new(BatchSize: 2) { ParquetParallelism = 2, RemoteCache = cache2 });
                Assert.Equal(expectedCurrent, ReadRows(currentAgain));
                Assert.Equal(parquetGetsBeforeHistorical, fixture.S3.Requests.Count(request =>
                    request.Method == "GET" && request.Target.Contains(".parquet", StringComparison.Ordinal)));
                Assert.Equal(0, s3b.ReservedScratchBytes);
                Assert.False(Directory.Exists(Path.Combine(cacheDir, "unused-scratch-b")));
            }

            // Pass 4: Corrupt every cached blob file on disk -> fresh worker transparently self-heals from S3!
            var cachedBlobs = Directory.EnumerateFiles(Path.Combine(cacheDir, "blobs"), "*.bin", SearchOption.AllDirectories).ToList();
            Assert.NotEmpty(cachedBlobs);
            foreach (string blob in cachedBlobs)
            {
                byte[] tampered = File.ReadAllBytes(blob);
                tampered[0] ^= 0xAA;
                File.WriteAllBytes(blob, tampered);
            }

            using (var cache3 = new IcebergRemoteCache(cacheOpts))
            {
                using var s3c = IcebergS3FileIO.Create(fixture.S3.Endpoint, "us-east-1",
                    [new("fixture-bucket", "warehouse/v2-deletes/")], fixture.Credentials,
                    new(Path.Combine(cacheDir, "unused-scratch-c"))
                    {
                        MaxRangeBytes = 4096,
                        MaxScratchBytes = 1024 * 1024,
                        MaxRetries = 0,
                        RemoteCache = cache3,
                        PrincipalScopeHash = "user-alpha"
                    });
                var filesC = new IcebergMappedFileIO(s3c, RemoteIcebergLoopback.LogicalPrefix, RemoteIcebergLoopback.StoragePrefix);
                using var catC = await IcebergRestCatalog.CreateAsync(fixture.Rest.Endpoint, filesC, new()
                {
                    BearerTokenProvider = _ => ValueTask.FromResult<string?>("catalog-scope-fixture-token"),
                    RemoteCache = cache3,
                    PrincipalScopeHash = "user-alpha"
                });

                var healedScan = await QueryEngine.BindIcebergAsync(catC, ["ns", "table"],
                    new(BatchSize: 2) { ParquetParallelism = 2, RemoteCache = cache3 });
                Assert.Equal(expectedCurrent, ReadRows(healedScan));
                Assert.True(fixture.S3.Requests.Count(r => r.Method == "GET") > s3GetsBeforeRestart);
            }
        }
        finally
        {
            if (Directory.Exists(cacheDir)) Directory.Delete(cacheDir, recursive: true);
        }
    }

    private static (int, string?)[] Expected(string section)
    {
        using var expected = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(RemoteIcebergLoopback.Fixture, "expected.json")));
        return expected.RootElement.GetProperty(section).GetProperty("orderedRows").EnumerateArray()
            .Select(row => (row[0].GetInt32(), row[1].GetString())).ToArray();
    }

    private static (int, string?)[] ReadRows(Relation scan)
    {
        var rows = new List<(int, string?)>();
        foreach (var batch in scan.Read(default))
        {
            using (batch)
            {
                var ids = (Int32Array)batch.Column(0);
                var vals = (StringArray)batch.Column(1);
                for (int i = 0; i < batch.Length; i++)
                    rows.Add((ids.GetValue(i)!.Value, vals.GetString(i)));
            }
        }
        return rows.OrderBy(r => r.Item1).ThenBy(r => r.Item2, StringComparer.Ordinal).ToArray();
    }
}
