using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed class RemoteCacheAndDedupTests
{
    private sealed class CountingRangeFileIO(byte[] data, IcebergRemoteCache cache, string scope)
        : IIcebergRangeFileIO, IIcebergCacheAwareFileIO
    {
        public int RangeCalls;
        public int OpenCalls;
        public int AuthorizeCalls;
        public bool DenyAccess;

        IcebergRemoteCache? IIcebergCacheAwareFileIO.RemoteCache => cache;
        string IIcebergCacheAwareFileIO.StorageScope => scope;

        void IIcebergCacheAwareFileIO.AuthorizeLocation(string location)
        {
            Interlocked.Increment(ref AuthorizeCalls);
            if (DenyAccess) throw new UnauthorizedAccessException("Access revoked.");
        }

        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default)
        {
            ((IIcebergCacheAwareFileIO)this).AuthorizeLocation(location);
            Interlocked.Increment(ref OpenCalls);
            return ValueTask.FromResult<Stream>(new MemoryStream(data, writable: false));
        }

        public ValueTask<byte[]> ReadByteRangeAsync(string location, long offset, int length, CancellationToken cancellationToken = default)
        {
            ((IIcebergCacheAwareFileIO)this).AuthorizeLocation(location);
            Interlocked.Increment(ref RangeCalls);
            return ValueTask.FromResult(data.AsSpan((int)offset, length).ToArray());
        }
    }

    [Fact]
    public async Task PuffinDeletionVectors_CoalescesSlicesAndCachesWithAuthorizationRecheck()
    {
        var inputs = new List<IcebergDeletionVectorInput>();
        for (int i = 0; i < 4; i++)
        {
            var bm = new Roaring64Bitmap();
            bm.Add(i * 10L);
            bm.Add(i * 10L + 3);
            inputs.Add(new($"s3://bucket/table/data/file-{i}.parquet", bm));
        }

        using var ms = new MemoryStream();
        var dvFiles = await IcebergDeletionVector.WritePuffinAsync(ms, "s3://bucket/table/data/dvs.puffin", inputs, 100L, 1L);
        byte[] puffinBytes = ms.ToArray();

        using var cache = new IcebergRemoteCache(new(Enabled: true, MaxMemoryBytes: 8L << 20));
        var io = new CountingRangeFileIO(puffinBytes, cache, "scope-a");
        var sliceReqs = dvFiles.Select(f => (f.FilePath, f.ContentOffset!.Value, f.ContentSizeInBytes!.Value)).ToArray();

        var first = await IcebergDeletionVector.ReadSlicesAsync(io, sliceReqs);
        Assert.Equal(1, io.RangeCalls);
        Assert.Equal(4, first.Length);
        for (int i = 0; i < 4; i++)
        {
            Assert.Equal(2, first[i].Count);
            Assert.True(first[i].Contains(i * 10L));
            Assert.True(first[i].Contains(i * 10L + 3));
        }

        var second = await IcebergDeletionVector.ReadSlicesAsync(io, sliceReqs);
        Assert.Equal(1, io.RangeCalls);
        Assert.True(io.AuthorizeCalls >= 2);
        Assert.True(cache.GetStats().RamHits >= 4);
        Assert.Equal(2, second[3].Count);

        io.DenyAccess = true;
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
            await IcebergDeletionVector.ReadSlicesAsync(io, sliceReqs));
    }

    private sealed class StubHttpHandler(Func<HttpRequestMessage, HttpResponseMessage> respond) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(respond(request));
    }

    [Fact]
    public async Task RestConfigCache_DeduplicatesConfigAndIsolatesPrincipalsAndEvictsOn403()
    {
        int configCalls = 0;
        bool denyTables = false;
        using var handler = new StubHttpHandler(req =>
        {
            string path = req.RequestUri!.AbsolutePath;
            if (path == "/v1/config")
            {
                Interlocked.Increment(ref configCalls);
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("""{"defaults":{},"overrides":{"prefix":"cat"}}""", Encoding.UTF8, "application/json")
                };
            }
            if (denyTables)
                return new HttpResponseMessage(HttpStatusCode.Forbidden);
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent("""{"namespaces":[]}""", Encoding.UTF8, "application/json")
            };
        });
        using var http = new HttpClient(handler);
        var endpoint = new Uri("http://127.0.0.1:9999/");
        using var cache = new IcebergRemoteCache(new(Enabled: true));
        var dummyFiles = new CountingRangeFileIO([], cache, "unused");

        for (int i = 0; i < 3; i++)
        {
            using var cat = await IcebergRestCatalog.ConnectAsync(http, endpoint, dummyFiles, new()
            {
                Properties = new Dictionary<string, string> { ["warehouse"] = "wh1" },
                RemoteCache = cache,
                PrincipalScopeHash = "principal-A"
            });
            Assert.Equal("cat", cat.Properties["prefix"]);
        }
        Assert.Equal(1, configCalls);
        Assert.True(cache.GetStats().RamHits >= 2);

        using (var catB = await IcebergRestCatalog.ConnectAsync(http, endpoint, dummyFiles, new()
        {
            Properties = new Dictionary<string, string> { ["warehouse"] = "wh1" },
            RemoteCache = cache,
            PrincipalScopeHash = "principal-B"
        }))
        {
            Assert.Equal("cat", catB.Properties["prefix"]);
        }
        Assert.Equal(2, configCalls);

        denyTables = true;
        using (var catA = await IcebergRestCatalog.ConnectAsync(http, endpoint, dummyFiles, new()
        {
            Properties = new Dictionary<string, string> { ["warehouse"] = "wh1" },
            RemoteCache = cache,
            PrincipalScopeHash = "principal-A"
        }))
        {
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                await catA.ListNamespacesPageAsync());
        }
        // 403 evicted principal-A's cached config, so the next connect fetches /v1/config again.
        using (var catARefresh = await IcebergRestCatalog.ConnectAsync(http, endpoint, dummyFiles, new()
        {
            Properties = new Dictionary<string, string> { ["warehouse"] = "wh1" },
            RemoteCache = cache,
            PrincipalScopeHash = "principal-A"
        }))
        {
            Assert.Equal("cat", catARefresh.Properties["prefix"]);
        }
        Assert.Equal(3, configCalls);
    }

    private sealed class StaticCreds : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAEXAMPLE", "secret-example", "token-example"));
    }

    [Fact]
    public async Task S3RamCache_EliminatesHeadAndGetInImmutableModeAndValidatesHeadInETagMode()
    {
        var objects = new Dictionary<string, byte[]>(StringComparer.Ordinal)
        {
            ["/bkt/wh/obj1.bin"] = Encoding.UTF8.GetBytes(new string('A', 4096)),
            ["/bkt/wh/obj2.bin"] = Encoding.UTF8.GetBytes(new string('B', 4096)),
            ["/bkt/wh/obj3.bin"] = Encoding.UTF8.GetBytes(new string('C', 4096))
        };
        int heads = 0, gets = 0;
        using var handler = new StubHttpHandler(req =>
        {
            string path = req.RequestUri!.AbsolutePath;
            if (!objects.TryGetValue(path, out byte[]? payload))
                return new HttpResponseMessage(HttpStatusCode.NotFound);
            string etag = "\"" + Convert.ToHexStringLower(SHA256.HashData(payload)) + "\"";
            if (req.Method == HttpMethod.Head)
            {
                Interlocked.Increment(ref heads);
                var resp = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                resp.Content.Headers.ContentLength = payload.Length;
                resp.Headers.ETag = EntityTagHeaderValue.Parse(etag);
                return resp;
            }
            Interlocked.Increment(ref gets);
            var range = req.Headers.Range!.Ranges.Single();
            int start = (int)range.From!.Value, end = (int)range.To!.Value;
            byte[] slice = payload[start..(end + 1)];
            var getResp = new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = new ByteArrayContent(slice) };
            getResp.Content.Headers.ContentLength = slice.Length;
            getResp.Content.Headers.ContentRange = new ContentRangeHeaderValue(start, end, payload.Length);
            getResp.Headers.ETag = EntityTagHeaderValue.Parse(etag);
            return getResp;
        });

        string scratch = Path.Combine(Path.GetTempPath(), "qengine-ram-cache-s3-" + Guid.NewGuid().ToString("N"));
        try
        {
            using var http = new HttpClient(handler);
            using var cache = new IcebergRemoteCache(new(Enabled: true, MaxMemoryBytes: 1L << 20, ValidationMode: IcebergCacheValidationMode.Immutable));
            using var s3 = new IcebergS3FileIO(http, new Uri("http://127.0.0.1:9998/"), "us-east-1",
                [new("bkt", "wh/")], new StaticCreds(),
                new(scratch) { RemoteCache = cache, PrincipalScopeHash = "p1", MaxRetries = 0 });

            await using (var s1 = await s3.OpenReadAsync("s3://bkt/wh/obj1.bin"))
                Assert.Equal(4096, s1.Length);
            Assert.Equal(1, heads);
            Assert.Equal(1, gets);

            // Second read in Immutable mode: 0 S3 HEADs, 0 S3 GETs.
            await using (var s2 = await s3.OpenReadAsync("s3://bkt/wh/obj1.bin"))
                Assert.Equal(4096, s2.Length);
            Assert.Equal(1, heads);
            Assert.Equal(1, gets);

            // Switch to ETag mode: HEAD is issued to validate ETag, but 0 GETs.
            cache.Configure(cache.Options with { ValidationMode = IcebergCacheValidationMode.ETag });
            await using (var s3Read = await s3.OpenReadAsync("s3://bkt/wh/obj1.bin"))
                Assert.Equal(4096, s3Read.Length);
            Assert.Equal(2, heads);
            Assert.Equal(1, gets);

            // Tight RAM budget triggers LRU evictions while remaining bounded.
            cache.Configure(new(Enabled: true, MaxMemoryBytes: 9000, ValidationMode: IcebergCacheValidationMode.Immutable));
            await using (var _ = await s3.OpenReadAsync("s3://bkt/wh/obj2.bin")) { }
            await using (var _ = await s3.OpenReadAsync("s3://bkt/wh/obj3.bin")) { }
            var stats = cache.GetStats();
            Assert.True(stats.RamBytes <= 9000);
            Assert.True(stats.Evictions > 0);
            Assert.True(stats.S3HeadRequests >= 2);
            Assert.True(stats.S3GetRequests >= 1);
        }
        finally
        {
            if (Directory.Exists(scratch)) Directory.Delete(scratch, recursive: true);
        }
    }

    [Fact]
    public void RemoteCache_HeadPointerTtlAndInvalidationHonorDefaultOffAndExplicitClear()
    {
        using var cache = new IcebergRemoteCache(new(Enabled: true, CatalogHeadTtlSeconds: 0));
        var head = new IcebergCachedHeadPointer("s3://b/m1.json", "abc", "uuid-1", 10L, 0, DateTimeOffset.UtcNow.AddMinutes(5));
        cache.SetTableHead("cat1", ["ns", "t1"], "p1", head);
        Assert.False(cache.TryGetTableHead("cat1", ["ns", "t1"], "p1", out _));

        cache.Configure(cache.Options with { CatalogHeadTtlSeconds = 60 });
        cache.SetTableHead("cat1", ["ns", "t1"], "p1", head);
        Assert.True(cache.TryGetTableHead("cat1", ["ns", "t1"], "p1", out var loaded));
        Assert.Equal("s3://b/m1.json", loaded.MetadataLocation);

        cache.InvalidateTable("cat1", ["ns", "t1"]);
        Assert.False(cache.TryGetTableHead("cat1", ["ns", "t1"], "p1", out _));

        cache.SetTableHead("cat1", ["ns", "t1"], "p1", head);
        cache.Clear();
        Assert.Equal(0, cache.GetStats().RamEntries);
    }
}
