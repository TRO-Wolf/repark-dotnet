using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs.S3Tables;

public sealed class IcebergS3TablesTests
{
    private const string Arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/analytics-warehouse";
    private static readonly DateTimeOffset Now = new(2026, 12, 17, 18, 0, 0, TimeSpan.Zero);

    [Theory]
    [InlineData("arn:aws:s3tables:us-east-1:123456789012:bucket/my-bucket", "aws", "us-east-1", "123456789012", "my-bucket")]
    [InlineData("arn:aws-us-gov:s3tables:us-gov-west-1:123456789012:bucket/gov-b1", "aws-us-gov", "us-gov-west-1", "123456789012", "gov-b1")]
    [InlineData("arn:aws-cn:s3tables:cn-north-1:123456789012:bucket/cn-b1", "aws-cn", "cn-north-1", "123456789012", "cn-b1")]
    public void ParsesValidTableBucketArns(string arn, string partition, string region, string account, string bucket)
    {
        var parsed = S3TableBucketArn.Parse(arn);
        Assert.Equal(partition, parsed.Partition);
        Assert.Equal(region, parsed.Region);
        Assert.Equal(account, parsed.AccountId);
        Assert.Equal(bucket, parsed.BucketName);
    }

    [Theory]
    [InlineData("not-an-arn")]
    [InlineData("arn:aws:s3:::regular-bucket")]
    [InlineData("arn:aws:s3tables:us-west-2:123456789012:bucket/wrong-region")]
    [InlineData("arn:aws:s3tables:us-east-1:1234:bucket/short-account")]
    [InlineData("arn:aws:s3tables:us-east-1:123456789012:bucket/Bad_Upper")]
    [InlineData("arn:aws:s3tables:cn-north-1:123456789012:bucket/wrong-partition")]
    [InlineData("arn:aws-cn:s3tables:us-east-1:123456789012:bucket/wrong-partition")]
    [InlineData("arn:aws-us-gov:s3tables:us-east-1:123456789012:bucket/wrong-partition")]
    [InlineData("arn:aws:s3tables:us-gov-west-1:123456789012:bucket/wrong-partition")]
    public void RejectsInvalidOrMismatchedTableBucketArns(string badArn)
    {
        using var http = new HttpClient(new StubHandler(_ => throw new InvalidOperationException()));
        Assert.Throws<ArgumentException>(() => IcebergS3TablesControlPlane.Connect(http, new FixedCreds(), new("us-east-1", badArn)));
    }

    [Theory]
    [InlineData("https://attacker.example/iceberg/")]
    [InlineData("https://s3tables.us-west-2.amazonaws.com/iceberg/")]
    [InlineData("http://127.0.0.1:9999/iceberg/")]
    public async Task RejectsUntrustedEndpointsWithoutExplicitLoopbackAdmission(string endpoint)
    {
        using var http = new HttpClient(new StubHandler(_ => throw new InvalidOperationException()));
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await IcebergS3TablesCatalog.ConnectAsync(http, new FixedCreds(), new("us-east-1", Arn) { RestEndpoint = new(endpoint) }));
    }

    [Fact]
    public async Task S3TablesRestCatalogSignsWithS3TablesServiceAndSupportsVendedStorageAndCommits()
    {
        var metaV1 = SampleMetadata("s3://s3tables-managed-b/ns1/orders", 0);
        var metaV2 = SampleMetadata("s3://s3tables-managed-b/ns1/orders", 1);
        byte[] metaV1Bytes = Encoding.UTF8.GetBytes(metaV1);
        var requests = new List<(string Method, string Uri, string Auth)>();

        var restHandler = new StubHandler(req =>
        {
            requests.Add((req.Method.Method, req.RequestUri!.AbsoluteUri, req.Headers.Authorization!.ToString()));
            string path = req.RequestUri.AbsolutePath;
            if (path == "/iceberg/v1/config")
            {
                Assert.Contains("warehouse=arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Fanalytics-warehouse", req.RequestUri.Query);
                return Json("""
                {
                  "defaults": {},
                  "overrides": { "prefix": "tb-abc" },
                  "endpoints": [
                    "GET /v1/{prefix}/namespaces",
                    "POST /v1/{prefix}/namespaces",
                    "GET /v1/{prefix}/namespaces/{namespace}/tables",
                    "POST /v1/{prefix}/namespaces/{namespace}/tables",
                    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                    "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
                    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}"
                  ]
                }
                """);
            }
            if (req.Method == HttpMethod.Post && path == "/iceberg/v1/tb-abc/namespaces")
                return Json("""{"namespace":["finance"],"properties":{}}""");
            if (req.Method == HttpMethod.Get && path == "/iceberg/v1/tb-abc/namespaces/finance/tables/orders")
            {
                Assert.Equal("vended-credentials", req.Headers.GetValues("X-Iceberg-Access-Delegation").Single());
                return Json(new JsonObject
                {
                    ["metadata-location"] = "s3://s3tables-managed-b/ns1/orders/metadata/v1.metadata.json",
                    ["metadata"] = JsonNode.Parse(metaV1),
                    ["storage-credentials"] = new JsonArray(new JsonObject
                    {
                        ["prefix"] = "s3://s3tables-managed-b/ns1/orders",
                        ["config"] = new JsonObject
                        {
                            ["s3.access-key-id"] = "AKIAVENDED",
                            ["s3.secret-access-key"] = "vended-sec",
                            ["s3.session-token"] = "vended-tok",
                            ["s3.session-token-expires-at-ms"] = Now.AddMinutes(15).ToUnixTimeMilliseconds().ToString(),
                            ["client.region"] = "us-east-1"
                        }
                    })
                }.ToJsonString());
            }
            if (req.Method == HttpMethod.Post && path == "/iceberg/v1/tb-abc/namespaces/finance/tables/orders")
                return Json(new JsonObject { ["metadata-location"] = "s3://s3tables-managed-b/ns1/orders/metadata/v2.metadata.json", ["metadata"] = JsonNode.Parse(metaV2) }.ToJsonString());
            throw new InvalidOperationException($"Unhandled {req.Method} {req.RequestUri}");
        });

        var s3Handler = new StubHandler(req =>
        {
            if (req.Method == HttpMethod.Head)
            {
                var h = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                h.Content.Headers.ContentLength = metaV1Bytes.Length;
                h.Headers.ETag = new EntityTagHeaderValue("\"v1\"");
                return h;
            }
            var p = new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = new ByteArrayContent(metaV1Bytes) };
            p.Content.Headers.ContentRange = new ContentRangeHeaderValue(0, metaV1Bytes.Length - 1, metaV1Bytes.Length);
            p.Content.Headers.ContentLength = metaV1Bytes.Length;
            p.Headers.ETag = new EntityTagHeaderValue("\"v1\"");
            return p;
        });

        string scratch = Directory.CreateTempSubdirectory("s3tables-rest-").FullName;
        try
        {
            using var restHttp = new HttpClient(restHandler);
            using var s3Http = new HttpClient(s3Handler);
            using var catalog = await IcebergS3TablesCatalog.ConnectAsync(restHttp, new FixedCreds(),
                new("us-east-1", Arn) { Clock = new FixedClock() });

            var ns = await catalog.CreateNamespaceAsync(["finance"]);
            Assert.Equal("finance", Assert.Single(ns.Namespace));

            using var handle = await catalog.LoadTableWithVendedStorageAsync(["finance", "orders"],
                new(scratch) { Clock = new FixedClock() },
                s3Factory: (ep, reg, grants, creds, opts) => new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts));
            Assert.Equal("s3://s3tables-managed-b/ns1/orders", handle.Table.Metadata.Location);

            var updated = await catalog.CommitUpdatesAsync(["finance", "orders"],
                new JsonArray(new JsonObject { ["type"] = "assert-table-uuid", ["uuid"] = handle.Table.Metadata.TableUuid }),
                new JsonArray(new JsonObject { ["action"] = "set-properties", ["updates"] = new JsonObject { ["owner"] = "qengine" } }));
            Assert.Equal(1, updated.LastSequenceNumber);

            Assert.All(requests, r => Assert.Contains("/us-east-1/s3tables/aws4_request,", r.Auth));
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task S3TablesControlPlaneHandlesBucketsNamespacesVersionTokenCasAndMaintenance()
    {
        string currentToken = "tok-1";
        string currentMeta = "s3://managed/tbl/metadata/v1.metadata.json";
        var handler = new StubHandler(req =>
        {
            Assert.Contains("/us-east-1/s3tables/aws4_request,", req.Headers.Authorization!.ToString());
            string path = req.RequestUri!.AbsolutePath;
            if (req.Method == HttpMethod.Put && path == "/buckets")
                return Json($"{{\"arn\":\"{Arn}\"}}");
            if (req.Method == HttpMethod.Get && path == "/buckets")
                return Json($"{{\"tableBuckets\":[{{\"arn\":\"{Arn}\",\"name\":\"analytics-warehouse\",\"ownerAccountId\":\"123456789012\",\"createdAt\":\"2026-12-17T00:00:00Z\"}}]}}");
            if (req.Method == HttpMethod.Get && path.StartsWith("/buckets/arn"))
                return Json($"{{\"arn\":\"{Arn}\",\"name\":\"analytics-warehouse\",\"ownerAccountId\":\"123456789012\"}}");
            if (req.Method == HttpMethod.Put && path.StartsWith("/namespaces/"))
                return Json("""{"namespace":["core"]}""");
            if (req.Method == HttpMethod.Get && path.StartsWith("/namespaces/"))
                return Json("""{"namespaces":[{"namespace":["core"],"ownerAccountId":"123456789012"}]}""");
            if (req.Method == HttpMethod.Get && path.EndsWith("/metadata-location"))
                return Json($"{{\"versionToken\":\"{currentToken}\",\"metadataLocation\":\"{currentMeta}\",\"warehouseLocation\":\"s3://managed/tbl\"}}");
            if (req.Method == HttpMethod.Put && path.EndsWith("/metadata-location"))
            {
                var body = JsonNode.Parse(req.Content!.ReadAsStringAsync().GetAwaiter().GetResult())!.AsObject();
                if (body["versionToken"]!.GetValue<string>() != currentToken) return new(HttpStatusCode.Conflict);
                currentToken = "tok-2";
                currentMeta = body["metadataLocation"]!.GetValue<string>();
                return Json($"{{\"versionToken\":\"{currentToken}\",\"metadataLocation\":\"{currentMeta}\"}}");
            }
            if (req.Method == HttpMethod.Get && path.EndsWith("/maintenance-job-status"))
                return Json("""{"status":{"icebergCompaction":{"status":"Successful","lastRunTimestamp":"2026-12-17T12:00:00Z"}}}""");
            if (req.Method == HttpMethod.Delete)
                return new(HttpStatusCode.NoContent);
            throw new InvalidOperationException($"Unhandled {req.Method} {req.RequestUri}");
        });

        using var http = new HttpClient(handler);
        using var cp = IcebergS3TablesControlPlane.Connect(http, new FixedCreds(), new("us-east-1", Arn) { Clock = new FixedClock() });

        Assert.Equal(Arn, await cp.CreateTableBucketAsync("analytics-warehouse"));
        var buckets = new List<S3TableBucketSummary>();
        await foreach (var b in cp.ListTableBucketsAsync()) buckets.Add(b);
        Assert.Equal("analytics-warehouse", Assert.Single(buckets).Name);
        Assert.Equal(Arn, (await cp.GetTableBucketAsync()).Arn);

        Assert.Equal(["core"], await cp.CreateNamespaceAsync(["core"]));
        var namespaces = new List<S3TablesNamespaceSummary>();
        await foreach (var n in cp.ListNamespacesAsync()) namespaces.Add(n);
        Assert.Equal("core", Assert.Single(Assert.Single(namespaces).Namespace));

        var loc1 = await cp.GetTableMetadataLocationAsync("core", "events");
        Assert.Equal("tok-1", loc1.VersionToken);
        var loc2 = await cp.UpdateTableMetadataLocationAsync("core", "events", "tok-1", "s3://managed/tbl/metadata/v2.metadata.json");
        Assert.Equal("tok-2", loc2.VersionToken);
        await Assert.ThrowsAsync<IcebergConflictException>(async () =>
            await cp.UpdateTableMetadataLocationAsync("core", "events", "tok-1", "s3://managed/tbl/metadata/v3.metadata.json"));

        var jobs = await cp.GetTableMaintenanceJobStatusAsync("core", "events");
        Assert.Equal("icebergCompaction", Assert.Single(jobs).JobType);
        Assert.Equal("Successful", jobs[0].Status);

        await cp.DeleteTableAsync("core", "events", "tok-2");
        await cp.DeleteNamespaceAsync("core");
        await cp.DeleteTableBucketAsync();
    }

    [Fact]
    public async Task S3TablesVendedHandleAutoRefreshesExpiringCredentialsAndFencesOutsidePrefixes()
    {
        var clock = new MutableClock(Now);
        var metaV1 = SampleMetadata("s3://s3tables-managed-b/ns1/orders", 0);
        byte[] metaV1Bytes = Encoding.UTF8.GetBytes(metaV1);
        byte[] dataBytes = "PAR1vended-refresh-okPAR1"u8.ToArray();
        int restLoads = 0;
        var seenTokens = new List<string>();

        var restHandler = new StubHandler(req =>
        {
            string path = req.RequestUri!.AbsolutePath;
            if (path == "/iceberg/v1/config")
                return Json("""{"defaults":{},"overrides":{"prefix":"tb-ref"},"endpoints":["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}""");
            if (req.Method == HttpMethod.Get && path == "/iceberg/v1/tb-ref/namespaces/finance/tables/orders")
            {
                int loadNo = ++restLoads;
                return Json(new JsonObject
                {
                    ["metadata-location"] = "s3://s3tables-managed-b/ns1/orders/metadata/v1.metadata.json",
                    ["metadata"] = JsonNode.Parse(metaV1),
                    ["storage-credentials"] = new JsonArray(new JsonObject
                    {
                        ["prefix"] = "s3://s3tables-managed-b/ns1/orders",
                        ["config"] = new JsonObject
                        {
                            ["s3.access-key-id"] = $"AKIAVENDED{loadNo}",
                            ["s3.secret-access-key"] = $"vended-sec-{loadNo}",
                            ["s3.session-token"] = $"vended-tok-{loadNo}",
                            ["s3.session-token-expires-at-ms"] = clock.GetUtcNow().AddMinutes(15).ToUnixTimeMilliseconds().ToString(),
                            ["client.region"] = "us-east-1"
                        }
                    })
                }.ToJsonString());
            }
            throw new InvalidOperationException($"Unhandled {req.Method} {req.RequestUri}");
        });

        var s3Handler = new StubHandler(req =>
        {
            seenTokens.Add(req.Headers.GetValues("X-Amz-Security-Token").Single());
            byte[] payload = req.RequestUri!.AbsolutePath.EndsWith("data.parquet", StringComparison.Ordinal) ? dataBytes : metaV1Bytes;
            if (req.Method == HttpMethod.Head)
            {
                var h = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                h.Content.Headers.ContentLength = payload.Length;
                h.Headers.ETag = new EntityTagHeaderValue("\"e1\"");
                return h;
            }
            var p = new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = new ByteArrayContent(payload) };
            p.Content.Headers.ContentRange = new ContentRangeHeaderValue(0, payload.Length - 1, payload.Length);
            p.Content.Headers.ContentLength = payload.Length;
            p.Headers.ETag = new EntityTagHeaderValue("\"e1\"");
            return p;
        });

        string scratch = Directory.CreateTempSubdirectory("s3tables-refresh-").FullName;
        try
        {
            using var restHttp = new HttpClient(restHandler);
            using var s3Http = new HttpClient(s3Handler);
            using var catalog = await IcebergS3TablesCatalog.ConnectAsync(restHttp, new FixedCreds(),
                new("us-east-1", Arn) { Clock = clock });

            using var handle = await catalog.LoadTableWithVendedStorageAsync(["finance", "orders"],
                new(scratch) { Clock = clock },
                s3Factory: (ep, reg, grants, creds, opts) => new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts));
            Assert.Equal(1, restLoads);
            Assert.All(seenTokens, t => Assert.Equal("vended-tok-1", t));

            // Advance clock inside the 60s pre-expiry refresh window; next S3 read auto-refreshes credentials.
            clock.Advance(TimeSpan.FromMinutes(14.5));
            seenTokens.Clear();
            await using (var s = await handle.Table.Files.OpenReadAsync("s3://s3tables-managed-b/ns1/orders/data/data.parquet"))
            {
                byte[] buf = new byte[dataBytes.Length];
                await s.ReadExactlyAsync(buf);
                Assert.Equal(dataBytes, buf);
            }
            Assert.Equal(2, restLoads);
            Assert.All(seenTokens, t => Assert.Equal("vended-tok-2", t));

            // Prefix fencing strictly rejects reads outside the table's vended location with zero S3 traffic.
            seenTokens.Clear();
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                await handle.Table.Files.OpenReadAsync("s3://s3tables-managed-b/other-ns/secret.parquet"));
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                await handle.Table.Files.OpenReadAsync("s3://other-bucket/ns1/orders/data/data.parquet"));
            Assert.Empty(seenTokens);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task PreEncodedS3TablesArnPrefixPreservesWireEncodingAndDoubleEncodesSigV4CanonicalUri()
    {
        const string preEncoded = "arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Fanalytics-warehouse";
        const string expectedWirePath = "/iceberg/v1/" + preEncoded + "/namespaces";
        const string expectedCanonicalPath = "/iceberg/v1/arn%253Aaws%253As3tables%253Aus-east-1%253A123456789012%253Abucket%252Fanalytics-warehouse/namespaces";
        HttpRequestMessage? capturedListReq = null;

        var handler = new StubHandler(req =>
        {
            if (req.RequestUri!.AbsolutePath == "/iceberg/v1/config")
                return Json("{\"defaults\":{},\"overrides\":{\"prefix\":\"" + preEncoded + "\"},\"endpoints\":[\"GET /v1/{prefix}/namespaces\"]}");
            capturedListReq = req;
            Assert.Equal(expectedWirePath, req.RequestUri.AbsolutePath);
            return Json("""{"namespaces":[["finance"]]}""");
        });

        using var http = new HttpClient(handler);
        using var catalog = await IcebergS3TablesCatalog.ConnectAsync(http, new FixedCreds(),
            new("us-east-1", Arn) { Clock = new FixedClock() });

        var namespaces = new List<IReadOnlyList<string>>();
        await foreach (var ns in catalog.ListNamespacesAsync()) namespaces.Add(ns);
        Assert.Equal("finance", Assert.Single(Assert.Single(namespaces)));
        Assert.NotNull(capturedListReq);

        // Verify SigV4 signature was computed against the double-encoded canonical URI.
        string auth = capturedListReq!.Headers.Authorization!.Parameter!;
        string signedHeaders = auth.Split("SignedHeaders=")[1].Split(',')[0];
        string providedSig = auth.Split("Signature=")[1];
        var headerMap = capturedListReq.Headers.Concat(capturedListReq.Content?.Headers.AsEnumerable() ?? [])
            .GroupBy(h => h.Key.ToLowerInvariant(), StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => string.Join(',', g.SelectMany(x => x.Value)
                .Select(v => string.Join(' ', v.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries)))), StringComparer.Ordinal);
        string canonicalHeaders = string.Concat(signedHeaders.Split(';').Select(k => k + ":" + headerMap[k] + "\n"));
        string emptyHash = Convert.ToHexStringLower(SHA256.HashData([]));
        string canonical = $"GET\n{expectedCanonicalPath}\n\n{canonicalHeaders}\n{signedHeaders}\n{emptyHash}";
        string stamp = Now.UtcDateTime.ToString("yyyyMMdd'T'HHmmss'Z'");
        string date = stamp[..8];
        string scope = $"{date}/us-east-1/s3tables/aws4_request";
        string toSign = $"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)))}";
        byte[] key = Encoding.UTF8.GetBytes("AWS4s3t-secret");
        foreach (string part in new[] { date, "us-east-1", "s3tables", "aws4_request" })
            key = HMACSHA256.HashData(key, Encoding.UTF8.GetBytes(part));
        string expectedSig = Convert.ToHexStringLower(HMACSHA256.HashData(key, Encoding.UTF8.GetBytes(toSign)));
        Assert.Equal(expectedSig, providedSig);
    }

    [Fact]
    public async Task S3TablesVendedStoragePinsRegionAndAwsEndpointAndControlPlaneEnforcesBucketArnAndPageBounds()
    {
        var metaV1 = SampleMetadata("s3://s3tables-managed-b/ns1/orders", 0);
        string vendedRegion = "us-east-1";
        string? vendedEndpoint = "https://attacker.example/";

        var restHandler = new StubHandler(req =>
        {
            if (req.RequestUri!.AbsolutePath == "/iceberg/v1/config")
                return Json("""{"defaults":{},"overrides":{"prefix":"tb-pin"},"endpoints":["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}""");
            var cfg = new JsonObject
            {
                ["s3.access-key-id"] = "AKIAVENDED",
                ["s3.secret-access-key"] = "vended-sec",
                ["s3.session-token"] = "vended-tok",
                ["s3.session-token-expires-at-ms"] = Now.AddMinutes(15).ToUnixTimeMilliseconds().ToString(),
                ["client.region"] = vendedRegion
            };
            if (vendedEndpoint is not null) cfg["s3.endpoint"] = vendedEndpoint;
            return Json(new JsonObject
            {
                ["metadata-location"] = "s3://s3tables-managed-b/ns1/orders/metadata/v1.metadata.json",
                ["metadata"] = JsonNode.Parse(metaV1),
                ["storage-credentials"] = new JsonArray(new JsonObject { ["prefix"] = "s3://s3tables-managed-b/ns1/orders", ["config"] = cfg })
            }.ToJsonString());
        });

        string scratch = Directory.CreateTempSubdirectory("s3tables-pin-").FullName;
        try
        {
            using var restHttp = new HttpClient(restHandler);
            using var catalog = await IcebergS3TablesCatalog.ConnectAsync(restHttp, new FixedCreds(),
                new("us-east-1", Arn) { Clock = new FixedClock() });

            // Untrusted vended s3.endpoint is rejected.
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                await catalog.LoadTableWithVendedStorageAsync(["finance", "orders"], new(scratch) { Clock = new FixedClock() }));

            // Mismatched vended region is rejected even without s3.endpoint.
            vendedEndpoint = null;
            vendedRegion = "us-west-2";
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                await catalog.LoadTableWithVendedStorageAsync(["finance", "orders"], new(scratch) { Clock = new FixedClock() }));

            // Control plane rejects mismatched bucket ARN overrides and out-of-range page sizes before any HTTP call.
            using var cpHttp = new HttpClient(new StubHandler(_ => throw new InvalidOperationException("No HTTP expected.")));
            using var cp = IcebergS3TablesControlPlane.Connect(cpHttp, new FixedCreds(), new("us-east-1", Arn) { Clock = new FixedClock() });
            const string foreignArn = "arn:aws:s3tables:us-east-1:123456789012:bucket/other-bucket";
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await cp.GetTableBucketAsync(foreignArn));
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await cp.DeleteTableBucketAsync(foreignArn));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => { await foreach (var _ in cp.ListTableBucketsAsync(maxBuckets: 0)) { } });
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => { await foreach (var _ in cp.ListTableBucketsAsync(maxBuckets: 1001)) { } });
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => { await foreach (var _ in cp.ListNamespacesAsync(maxNamespaces: 0)) { } });
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => { await foreach (var _ in cp.ListTablesAsync(maxTables: 1001)) { } });
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task OmittedConfigEndpointsRemainReadOnlyByDefaultAndAllowExplicitWriteOptIn()
    {
        var metaV1 = SampleMetadata("s3://s3tables-managed-b/ns1/orders", 0);
        int postCount = 0;
        var restHandler = new StubHandler(req =>
        {
            if (req.RequestUri!.AbsolutePath == "/iceberg/v1/config")
                return Json("""{"defaults":{"prefix":"tb-implicit"},"overrides":{}}""");
            if (req.Method == HttpMethod.Post && req.RequestUri.AbsolutePath.EndsWith("/tables", StringComparison.Ordinal))
            {
                postCount++;
                return Json(new JsonObject
                {
                    ["metadata-location"] = "s3://s3tables-managed-b/ns1/orders/metadata/v1.metadata.json",
                    ["metadata"] = JsonNode.Parse(metaV1)
                }.ToJsonString());
            }
            return Json("""{"namespaces":[["finance"]]}""");
        });

        string tmpDir = Directory.CreateTempSubdirectory("s3t-implicit-").FullName;
        try
        {
            var localFiles = new IcebergLocalFileIO(tmpDir);
            using var http = new HttpClient(restHandler);
            // Default read-only connection rejects write endpoints when /v1/config omits "endpoints".
            using var readOnly = await IcebergS3TablesCatalog.ConnectAsync(http, new FixedCreds(),
                new("us-east-1", Arn) { Clock = new FixedClock(), AllowImplicitWriteEndpoints = false }, localFiles);
            var nsList = new List<IReadOnlyList<string>>();
            await foreach (var ns in readOnly.ListNamespacesAsync()) nsList.Add(ns);
            Assert.Single(nsList);
            await Assert.ThrowsAsync<NotSupportedException>(async () =>
                await readOnly.CreateTableAsync(["finance", "orders"], IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(metaV1)).CurrentSchema, stageCreate: true));
            Assert.Equal(0, postCount);

            // Authorized write connection enables standard implicit REST write endpoints when "endpoints" is omitted.
            using var writable = await IcebergS3TablesCatalog.ConnectAsync(http, new FixedCreds(),
                new("us-east-1", Arn) { Clock = new FixedClock(), AllowImplicitWriteEndpoints = true }, localFiles);
            var created = await writable.CreateTableAsync(["finance", "orders"],
                IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(metaV1)).CurrentSchema, stageCreate: true);
            Assert.Equal(1, postCount);
            Assert.Equal("33333333-3333-3333-3333-333333333333", created.Table.Metadata.TableUuid);
        }
        finally { Directory.Delete(tmpDir, recursive: true); }
    }

    [Fact]
    public void LocalCatalogListsNamespacesAcrossEmptyAndPopulatedDatabases()
    {
        string dir = Directory.CreateTempSubdirectory("local-list-ns-").FullName;
        try
        {
            Directory.CreateDirectory(Path.Combine(dir, "warehouse"));
            var ro = new IcebergLocalCatalog(dir, "lab");
            Assert.Empty(ro.ListNamespaces());

            var rw = IcebergLocalCatalog.OpenWritable(dir, ["sales", "sales.eu", "analytics"], "lab");
            rw.CreateNamespace("sales");
            rw.CreateNamespace("sales.eu");
            rw.CreateNamespace("analytics");

            var all = ro.ListNamespaces().Select(parts => string.Join('.', parts)).ToArray();
            Assert.Equal(["analytics", "sales", "sales.eu"], all);

            var children = ro.ListNamespaces(["sales"]).Select(parts => string.Join('.', parts)).ToArray();
            Assert.Equal(["sales.eu"], children);
        }
        finally { Directory.Delete(dir, recursive: true); }
    }

    [Fact]
    public async Task S3TablesAmbientFallbackSupportsManagedTableS3BucketAndRejectsGeneralPurposeBuckets()
    {
        const string managedBucket = "a1b2c3d4-e5f6-7890-abcd--table-s3";
        const string managedLoc = $"s3://{managedBucket}";
        const string managedMetaLoc = $"s3://{managedBucket}/metadata/v1.metadata.json";
        string managedMeta = SampleMetadata(managedLoc, 0);
        string generalMeta = SampleMetadata("s3://general-purpose-bucket/ns1/orders", 0);

        var restHandler = new StubHandler(req =>
        {
            if (req.RequestUri!.AbsolutePath == "/iceberg/v1/config")
                return Json("""{"defaults":{"prefix":"tb-ambient"},"overrides":{}}""");
            if (req.RequestUri.AbsolutePath.EndsWith("/tables/managed_orders", StringComparison.Ordinal))
                return Json(new JsonObject
                {
                    ["metadata-location"] = managedMetaLoc,
                    ["metadata"] = JsonNode.Parse(managedMeta)
                }.ToJsonString());
            return Json(new JsonObject
            {
                ["metadata-location"] = "s3://general-purpose-bucket/ns1/orders/metadata/v1.metadata.json",
                ["metadata"] = JsonNode.Parse(generalMeta)
            }.ToJsonString());
        });

        byte[] managedBytes = Encoding.UTF8.GetBytes(managedMeta);
        int s3Calls = 0;
        var s3Handler = new StubHandler(req =>
        {
            s3Calls++;
            Assert.Equal($"{managedBucket}.s3.us-east-1.amazonaws.com", req.RequestUri!.Host);
            Assert.Equal("/metadata/v1.metadata.json", req.RequestUri!.AbsolutePath);
            if (req.Method == HttpMethod.Head)
            {
                var head = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                head.Content.Headers.ContentLength = managedBytes.Length;
                head.Headers.ETag = new EntityTagHeaderValue("\"meta-etag\"");
                return head;
            }
            var get = new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = new ByteArrayContent(managedBytes) };
            get.Content.Headers.ContentRange = new ContentRangeHeaderValue(0, managedBytes.Length - 1, managedBytes.Length);
            get.Content.Headers.ContentLength = managedBytes.Length;
            get.Headers.ETag = new EntityTagHeaderValue("\"meta-etag\"");
            return get;
        });

        string scratch = Directory.CreateTempSubdirectory("s3tables-ambient-").FullName;
        try
        {
            using var restHttp = new HttpClient(restHandler);
            using var s3Http = new HttpClient(s3Handler);
            using var catalog = await IcebergS3TablesCatalog.ConnectAsync(restHttp, new FixedCreds(),
                new("us-east-1", Arn) { Clock = new FixedClock(), RequestVendedCredentials = true });

            // Direct S3 Tables response without storage-credentials falls back to ambient IAM creds for *--table-s3 buckets.
            using var handle = await catalog.LoadTableWithManagedStorageAsync(
                ["finance", "managed_orders"],
                new(scratch) { Clock = new FixedClock() },
                fallbackS3Endpoint: new Uri("https://s3.us-east-1.amazonaws.com/"),
                ambientS3Credentials: new FixedCreds(),
                s3Factory: (ep, reg, grants, creds, opts) => new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts));
            Assert.Null(handle.VendedCredentials);
            Assert.Equal("33333333-3333-3333-3333-333333333333", handle.Table.Metadata.TableUuid);
            Assert.True(s3Calls >= 2);

            // General-purpose non-*--table-s3 buckets MUST STILL fail closed when credentials are not vended.
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                await catalog.LoadTableWithManagedStorageAsync(
                    ["finance", "general_orders"],
                    new(scratch) { Clock = new FixedClock() },
                    fallbackS3Endpoint: new Uri("https://s3.us-east-1.amazonaws.com/"),
                    ambientS3Credentials: new FixedCreds(),
                    s3Factory: (ep, reg, grants, creds, opts) => new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts)));
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    private sealed class MutableClock(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset current = start;
        public override DateTimeOffset GetUtcNow() => current;
        public void Advance(TimeSpan delta) => current += delta;
    }

    private static string SampleMetadata(string location, long seq) => new JsonObject
    {
        ["format-version"] = 2,
        ["table-uuid"] = "33333333-3333-3333-3333-333333333333",
        ["location"] = location,
        ["last-sequence-number"] = seq,
        ["last-updated-ms"] = 1700000000000 + seq,
        ["last-column-id"] = 1,
        ["schemas"] = new JsonArray(new JsonObject
        {
            ["type"] = "struct", ["schema-id"] = 0,
            ["fields"] = new JsonArray(new JsonObject { ["id"] = 1, ["name"] = "id", ["required"] = true, ["type"] = "long" })
        }),
        ["current-schema-id"] = 0,
        ["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = new JsonArray() }),
        ["default-spec-id"] = 0, ["last-partition-id"] = 999,
        ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() }),
        ["default-sort-order-id"] = 0, ["properties"] = new JsonObject()
    }.ToJsonString();

    private static HttpResponseMessage Json(string body) => new(HttpStatusCode.OK) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
    private sealed class FixedClock : TimeProvider { public override DateTimeOffset GetUtcNow() => Now; }
    private sealed class FixedCreds : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAS3TABLES", "s3t-secret", "s3t-tok", Now.AddHours(1)));
    }
    private sealed class StubHandler(Func<HttpRequestMessage, HttpResponseMessage> respond) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var r = respond(request); r.RequestMessage = request; return Task.FromResult(r);
        }
    }
}
