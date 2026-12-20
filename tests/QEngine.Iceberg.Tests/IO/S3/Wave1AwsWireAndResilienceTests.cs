using System.IO.Compression;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.IO.S3;

public sealed class Wave1AwsWireAndResilienceTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 19, 18, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task S3AddressingUsesVirtualHostedByDefaultAndPathStyleForLoopbackDotsAndOverride()
    {
        string scratch = Directory.CreateTempSubdirectory("w1-vhost-").FullName;
        try
        {
            var seen = new List<Uri>();
            using var http = new HttpClient(new StubHandler(req =>
            {
                seen.Add(req.RequestUri!);
                var resp = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                resp.Content.Headers.ContentLength = 0;
                resp.Headers.ETag = new EntityTagHeaderValue("\"e1\"");
                return resp;
            }));

            // 1. Standard DNS endpoint + dedicated S3 Tables bucket -> virtual-hosted style.
            using (var io = new IcebergS3FileIO(http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("abc123def456--table-s3", "")], new FixedCreds(), new(scratch) { Clock = new FixedClock(), MaxRetries = 0 }))
            {
                await io.InspectAsync("s3://abc123def456--table-s3/metadata/v1.metadata.json");
            }
            Assert.Equal("https://abc123def456--table-s3.s3.us-east-1.amazonaws.com/metadata/v1.metadata.json", seen[^1].AbsoluteUri);

            // 2. HTTPS dot-containing bucket -> path-style automatically to avoid wildcard TLS mismatch.
            using (var io = new IcebergS3FileIO(http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("my.dotted.bucket", "tbl/")], new FixedCreds(), new(scratch) { Clock = new FixedClock(), MaxRetries = 0 }))
            {
                await io.InspectAsync("s3://my.dotted.bucket/tbl/a.parquet");
            }
            Assert.Equal("https://s3.us-east-1.amazonaws.com/my.dotted.bucket/tbl/a.parquet", seen[^1].AbsoluteUri);

            // 3. Explicit ForcePathStyle=true -> path-style on DNS endpoint.
            using (var io = new IcebergS3FileIO(http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("warehouse", "tbl/")], new FixedCreds(), new(scratch) { Clock = new FixedClock(), MaxRetries = 0, ForcePathStyle = true }))
            {
                await io.InspectAsync("s3://warehouse/tbl/a.parquet");
            }
            Assert.Equal("https://s3.us-east-1.amazonaws.com/warehouse/tbl/a.parquet", seen[^1].AbsoluteUri);

            // 4. Loopback endpoint -> path-style automatically.
            using (var io = new IcebergS3FileIO(http, new("http://127.0.0.1:9000/"), "us-east-1",
                [new("warehouse", "tbl/")], new FixedCreds(), new(scratch) { Clock = new FixedClock(), MaxRetries = 0 }))
            {
                await io.InspectAsync("s3://warehouse/tbl/a.parquet");
            }
            Assert.Equal("http://127.0.0.1:9000/warehouse/tbl/a.parquet", seen[^1].AbsoluteUri);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task LosslessS3KeySlicingPreservesHivePercentEncodedPartitionPaths()
    {
        string scratch = Directory.CreateTempSubdirectory("w1-keys-").FullName;
        try
        {
            Uri? capturedUri = null;
            using var http = new HttpClient(new StubHandler(req =>
            {
                capturedUri = req.RequestUri;
                var resp = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                resp.Content.Headers.ContentLength = 0;
                resp.Headers.ETag = new EntityTagHeaderValue("\"e1\"");
                return resp;
            }));
            using var io = new IcebergS3FileIO(http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("warehouse", "db/tbl/")], new FixedCreds(), new(scratch) { Clock = new FixedClock(), MaxRetries = 0 });

            string hiveKey = "s3://warehouse/db/tbl/data/ts=2026-06-15+12%3A00%3A00/name=a%2Fb/pct=100%25/part 0.parquet";
            await io.InspectAsync(hiveKey);
            Assert.NotNull(capturedUri);
            Assert.Equal("warehouse.s3.us-east-1.amazonaws.com", capturedUri!.Host);
            Assert.Equal(
                "/db/tbl/data/ts%3D2026-06-15%2B12%253A00%253A00/name%3Da%252Fb/pct%3D100%2525/part%200.parquet",
                capturedUri.AbsolutePath);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task RestCatalogOmitsEmptyPageTokenHandlesEmptyNextTokenOptionalConfigAndLakeFormationEnclosingPrefix()
    {
        string scratch = Directory.CreateTempSubdirectory("w1-lf-").FullName;
        try
        {
            string tableLocation = "s3://lake-bucket/warehouse/analytics/orders";
            string metaLocation = tableLocation + "/metadata/v1.metadata.json";
            // Storage metadata contains optional empty arrays & trailing slash; REST inline omits them and uses current-snapshot-id: -1.
            string storageMeta = new JsonObject
            {
                ["format-version"] = 2,
                ["table-uuid"] = "11111111-1111-1111-1111-111111111111",
                ["location"] = tableLocation + "/",
                ["last-sequence-number"] = 0,
                ["last-updated-ms"] = 1700000000000,
                ["last-column-id"] = 1,
                ["schemas"] = new JsonArray(new JsonObject
                {
                    ["type"] = "struct",
                    ["schema-id"] = 0,
                    ["fields"] = new JsonArray(new JsonObject { ["id"] = 1, ["name"] = "id", ["required"] = true, ["type"] = "long" })
                }),
                ["current-schema-id"] = 0,
                ["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = new JsonArray() }),
                ["default-spec-id"] = 0,
                ["last-partition-id"] = 999,
                ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() }),
                ["default-sort-order-id"] = 0,
                ["properties"] = new JsonObject(),
                ["snapshots"] = new JsonArray(),
                ["snapshot-log"] = new JsonArray(),
                ["metadata-log"] = new JsonArray(),
                ["statistics"] = new JsonArray(),
                ["partition-statistics"] = new JsonArray()
            }.ToJsonString();

            var inlineMeta = new JsonObject
            {
                ["format-version"] = 2,
                ["table-uuid"] = "11111111-1111-1111-1111-111111111111",
                ["location"] = tableLocation,
                ["last-sequence-number"] = 0,
                ["last-updated-ms"] = 1700000000000,
                ["last-column-id"] = 1,
                ["schemas"] = new JsonArray(new JsonObject
                {
                    ["type"] = "struct",
                    ["schema-id"] = 0,
                    ["fields"] = new JsonArray(new JsonObject { ["id"] = 1, ["name"] = "id", ["required"] = true, ["type"] = "long" })
                }),
                ["current-schema-id"] = 0,
                ["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = new JsonArray() }),
                ["default-spec-id"] = 0,
                ["last-partition-id"] = 999,
                ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() }),
                ["default-sort-order-id"] = 0,
                ["current-snapshot-id"] = -1
            };

            byte[] storageBytes = Encoding.UTF8.GetBytes(storageMeta);
            var seenRestQueries = new List<string>();
            var restHandler = new StubHandler(req =>
            {
                string path = req.RequestUri!.AbsolutePath;
                if (path.EndsWith("/v1/config"))
                    return Json("""{"endpoints":["GET /v1/{prefix}/namespaces","GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}""");
                if (path.EndsWith("/v1/namespaces"))
                {
                    seenRestQueries.Add(req.RequestUri.Query);
                    return Json("""{"namespaces":[["analytics"]],"next-page-token":""}""");
                }
                if (path.EndsWith("/v1/namespaces/analytics/tables/orders"))
                {
                    return Json(new JsonObject
                    {
                        ["metadata-location"] = metaLocation,
                        ["metadata"] = inlineMeta.DeepClone(),
                        ["storage-credentials"] = new JsonArray(new JsonObject
                        {
                            // Lake Formation enclosing warehouse prefix (wider than table location).
                            ["prefix"] = "s3://lake-bucket/warehouse/",
                            ["config"] = new JsonObject
                            {
                                ["s3.access-key-id"] = "AKIALF1",
                                ["s3.secret-access-key"] = "lf-secret",
                                ["s3.session-token"] = "lf-session",
                                ["client.region"] = "us-east-1",
                                ["s3.sse.type"] = "kms",
                                ["s3.sse.key"] = "arn:aws:kms:us-east-1:123456789012:key/test-key"
                            }
                        })
                    }.ToJsonString());
                }
                throw new InvalidOperationException($"Unexpected REST request {req.RequestUri}");
            });

            var s3Handler = new StubHandler(req =>
            {
                if (req.Method == HttpMethod.Head)
                {
                    var h = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                    h.Content.Headers.ContentLength = storageBytes.Length;
                    h.Headers.ETag = new EntityTagHeaderValue("\"m1\"");
                    return h;
                }
                var g = new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = new ByteArrayContent(storageBytes) };
                g.Content.Headers.ContentRange = new ContentRangeHeaderValue(0, storageBytes.Length - 1, storageBytes.Length);
                g.Content.Headers.ContentLength = storageBytes.Length;
                g.Headers.ETag = new EntityTagHeaderValue("\"m1\"");
                return g;
            });

            using var restHttp = new HttpClient(restHandler);
            using var s3Http = new HttpClient(s3Handler);
            using var catalog = await IcebergRestCatalog.ConnectAsync(restHttp, new("https://glue.us-east-1.amazonaws.com/iceberg/"), null, new()
            {
                SigV4 = new("us-east-1", "glue", new FixedCreds(), new FixedClock()),
                RequestVendedCredentials = true,
                Clock = new FixedClock()
            });

            var namespaces = new List<IReadOnlyList<string>>();
            await foreach (var ns in catalog.ListNamespacesAsync()) namespaces.Add(ns);
            Assert.Single(namespaces);
            Assert.Equal("", Assert.Single(seenRestQueries));

            IcebergS3ReadOptions? capturedS3Opts = null;
            using var handle = await catalog.LoadTableWithVendedStorageAsync(
                ["analytics", "orders"], new(scratch) { Clock = new FixedClock() }, "us-east-1",
                s3Factory: (ep, reg, grants, creds, opts) =>
                {
                    capturedS3Opts = opts;
                    return new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts);
                });

            // Clamped strictly to table prefix; sibling table in same Lake Formation warehouse is blocked.
            Assert.Equal(["s3://lake-bucket/warehouse/analytics/orders/"], handle.VendedCredentials.Prefixes);
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                await handle.Storage.InspectAsync("s3://lake-bucket/warehouse/analytics/other/metadata/v1.metadata.json"));
            // Conservative 45-minute default expiry applied when session-token lacks explicit expiry.
            Assert.Equal(Now.AddMinutes(45), handle.VendedCredentials.Credentials.ExpiresAt);
            // Server-vended SSE-KMS config automatically adopted.
            Assert.NotNull(capturedS3Opts);
            Assert.Equal("aws:kms", capturedS3Opts!.SseType);
            Assert.Equal("arn:aws:kms:us-east-1:123456789012:key/test-key", capturedS3Opts.SseKmsKeyId);
            Assert.True(capturedS3Opts.SseBucketKeyEnabled);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task LoadsGzipCompressedMetadataAndPinsRawDigest()
    {
        string rawJson = new JsonObject
        {
            ["format-version"] = 2,
            ["table-uuid"] = "22222222-2222-2222-2222-222222222222",
            ["location"] = "s3://bucket/db/tbl",
            ["last-sequence-number"] = 0,
            ["last-updated-ms"] = 1700000000000,
            ["last-column-id"] = 1,
            ["schemas"] = new JsonArray(new JsonObject
            {
                ["type"] = "struct",
                ["schema-id"] = 0,
                ["fields"] = new JsonArray(new JsonObject { ["id"] = 1, ["name"] = "id", ["required"] = true, ["type"] = "long" })
            }),
            ["current-schema-id"] = 0,
            ["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = new JsonArray() }),
            ["default-spec-id"] = 0,
            ["last-partition-id"] = 999,
            ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() }),
            ["default-sort-order-id"] = 0
        }.ToJsonString();

        byte[] gzBytes;
        using (var ms = new MemoryStream())
        {
            using (var gz = new GZipStream(ms, CompressionLevel.Optimal, leaveOpen: true))
                gz.Write(Encoding.UTF8.GetBytes(rawJson));
            gzBytes = ms.ToArray();
        }
        string expectedSha = Convert.ToHexStringLower(SHA256.HashData(gzBytes));
        var loaded = await IcebergTable.LoadAsync(new MemoryFileIO(gzBytes), "s3://bucket/db/tbl/metadata/v1.gz.metadata.json", expectedSha);
        Assert.Equal("22222222-2222-2222-2222-222222222222", loaded.Metadata.TableUuid);
        Assert.Equal(expectedSha, loaded.MetadataSha256);
    }

    [Fact]
    public async Task S3PublicationSendsSseKmsRetriesSlowDownRecoversLostAck412AndHandlesMultipart200Error()
    {
        string scratch = Directory.CreateTempSubdirectory("w1-pub-").FullName;
        string source = Path.Combine(scratch, "data.parquet");
        byte[] payload = Encoding.UTF8.GetBytes("synthetic-parquet-payload-bytes");
        await File.WriteAllBytesAsync(source, payload);
        string expectedSha256B64 = Convert.ToBase64String(SHA256.HashData(payload));
        try
        {
            // 1. PutNewAsync: attempt 0 -> 503 SlowDown with Retry-After, attempt 1 -> 412 lost ACK -> HEAD verifies SHA-256!
            int putCalls = 0, headCalls = 0;
            string? seenSse = null, seenKms = null, seenBucketKey = null;
            using (var http = new HttpClient(new StubHandler(req =>
            {
                if (req.Method == HttpMethod.Put)
                {
                    putCalls++;
                    seenSse = req.Headers.GetValues("x-amz-server-side-encryption").Single();
                    seenKms = req.Headers.GetValues("x-amz-server-side-encryption-aws-kms-key-id").Single();
                    seenBucketKey = req.Headers.GetValues("x-amz-server-side-encryption-bucket-key-enabled").Single();
                    if (putCalls == 1)
                    {
                        var slow = new HttpResponseMessage(HttpStatusCode.ServiceUnavailable);
                        slow.Headers.RetryAfter = new RetryConditionHeaderValue(TimeSpan.FromMilliseconds(1));
                        return slow;
                    }
                    return new HttpResponseMessage(HttpStatusCode.PreconditionFailed);
                }
                if (req.Method == HttpMethod.Head)
                {
                    headCalls++;
                    var h = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                    h.Content.Headers.ContentLength = payload.Length;
                    h.Headers.ETag = new EntityTagHeaderValue("\"k1\"");
                    h.Headers.Add("x-amz-checksum-sha256", expectedSha256B64);
                    return h;
                }
                throw new InvalidOperationException();
            })))
            using (var io = new IcebergS3FileIO(http, new("http://127.0.0.1:9000/"), "us-east-1",
                [new("warehouse", "tbl/")], new FixedCreds(), new(scratch)
                {
                    Clock = new FixedClock(),
                    MaxRetries = 2,
                    RetryDelay = TimeSpan.FromMilliseconds(1),
                    SseType = "aws:kms",
                    SseKmsKeyId = "alias/my-iceberg-key",
                    SseBucketKeyEnabled = true
                }))
            {
                await io.PutNewAsync("s3://warehouse/tbl/data.parquet", source, CancellationToken.None);
            }
            Assert.Equal(2, putCalls);
            Assert.Equal(1, headCalls);
            Assert.Equal("aws:kms", seenSse);
            Assert.Equal("alias/my-iceberg-key", seenKms);
            Assert.Equal("true", seenBucketKey);

            // 2. Multipart: SSE headers ONLY on InitiateMultipart, and CompleteMultipart retries HTTP 200 <Error><Code>InternalError</Code></Error>.
            string bigSource = Path.Combine(scratch, "big.parquet");
            byte[] bigPayload = new byte[3000];
            RandomNumberGenerator.Fill(bigPayload);
            await File.WriteAllBytesAsync(bigSource, bigPayload);
            int completeCalls = 0;
            bool initHasSse = false, partHasSse = false, completeHasSse = false;
            using (var mpHttp = new HttpClient(new StubHandler(req =>
            {
                string q = req.RequestUri!.Query;
                if (req.Method == HttpMethod.Post && q == "?uploads=")
                {
                    initHasSse = req.Headers.Contains("x-amz-server-side-encryption");
                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new StringContent("<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>", Encoding.UTF8, "application/xml")
                    };
                }
                if (req.Method == HttpMethod.Put && q.Contains("partNumber="))
                {
                    partHasSse |= req.Headers.Contains("x-amz-server-side-encryption");
                    var resp = new HttpResponseMessage(HttpStatusCode.OK);
                    resp.Headers.ETag = new EntityTagHeaderValue("\"p1\"");
                    return resp;
                }
                if (req.Method == HttpMethod.Post && q == "?uploadId=u1")
                {
                    completeHasSse |= req.Headers.Contains("x-amz-server-side-encryption");
                    completeCalls++;
                    string xml = completeCalls == 1
                        ? "<Error><Code>InternalError</Code><Message>try again</Message></Error>"
                        : "<CompleteMultipartUploadResult><ETag>\"done-2\"</ETag></CompleteMultipartUploadResult>";
                    return new HttpResponseMessage(HttpStatusCode.OK) { Content = new StringContent(xml, Encoding.UTF8, "application/xml") };
                }
                throw new InvalidOperationException($"Unexpected {req.Method} {req.RequestUri}");
            })))
            using (var io = new IcebergS3FileIO(mpHttp, new("http://127.0.0.1:9000/"), "us-east-1",
                [new("warehouse", "tbl/")], new FixedCreds(), new(scratch)
                {
                    Clock = new FixedClock(),
                    MaxRetries = 2,
                    RetryDelay = TimeSpan.FromMilliseconds(1),
                    MultipartThresholdBytes = 1024,
                    MultipartPartBytes = 1500,
                    SseType = "AES256"
                }))
            {
                await io.PutNewAsync("s3://warehouse/tbl/big.parquet", bigSource, CancellationToken.None);
            }
            Assert.True(initHasSse);
            Assert.False(partHasSse);
            Assert.False(completeHasSse);
            Assert.Equal(2, completeCalls);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task ReactiveExpiredTokenInvalidatesAndRetriesAndRefCountedVendedRefreshSurvivesCatalogDispose()
    {
        string scratch = Directory.CreateTempSubdirectory("w1-exp-").FullName;
        try
        {
            string tableLocation = "s3://lake-bucket/db/tbl";
            string metaLocation = tableLocation + "/metadata/v1.metadata.json";
            string metaJson = new JsonObject
            {
                ["format-version"] = 2,
                ["table-uuid"] = "33333333-3333-3333-3333-333333333333",
                ["location"] = tableLocation,
                ["last-sequence-number"] = 0,
                ["last-updated-ms"] = 1700000000000,
                ["last-column-id"] = 1,
                ["schemas"] = new JsonArray(new JsonObject
                {
                    ["type"] = "struct",
                    ["schema-id"] = 0,
                    ["fields"] = new JsonArray(new JsonObject { ["id"] = 1, ["name"] = "id", ["required"] = true, ["type"] = "long" })
                }),
                ["current-schema-id"] = 0,
                ["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = new JsonArray() }),
                ["default-spec-id"] = 0,
                ["last-partition-id"] = 999,
                ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() }),
                ["default-sort-order-id"] = 0
            }.ToJsonString();
            byte[] metaBytes = Encoding.UTF8.GetBytes(metaJson);

            int restLoads = 0;
            var restHandler = new StubHandler(req =>
            {
                if (req.RequestUri!.AbsolutePath.EndsWith("/v1/config"))
                    return Json("""{"endpoints":["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}""");
                restLoads++;
                return Json(new JsonObject
                {
                    ["metadata-location"] = metaLocation,
                    ["metadata"] = JsonNode.Parse(metaJson),
                    ["storage-credentials"] = new JsonArray(new JsonObject
                    {
                        ["prefix"] = tableLocation,
                        ["config"] = new JsonObject
                        {
                            ["s3.access-key-id"] = $"AKIAVENDED{restLoads}",
                            ["s3.secret-access-key"] = "vended-sec",
                            ["s3.session-token"] = $"tok-{restLoads}",
                            ["expiration-time"] = Now.AddHours(1).ToUnixTimeMilliseconds().ToString(),
                            ["client.region"] = "us-east-1"
                        }
                    })
                }.ToJsonString());
            });

            int s3Requests = 0;
            bool expireNext = false;
            string? lastAccessKey = null;
            var s3Handler = new StubHandler(req =>
            {
                s3Requests++;
                lastAccessKey = req.Headers.Authorization!.Parameter!.Split("Credential=")[1].Split('/')[0];
                if (expireNext)
                {
                    expireNext = false;
                    return new HttpResponseMessage(HttpStatusCode.BadRequest)
                    {
                        Content = new StringContent("<Error><Code>ExpiredToken</Code></Error>", Encoding.UTF8, "application/xml")
                    };
                }
                if (req.Method == HttpMethod.Head)
                {
                    var h = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                    h.Content.Headers.ContentLength = metaBytes.Length;
                    h.Headers.ETag = new EntityTagHeaderValue("\"m1\"");
                    return h;
                }
                var g = new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = new ByteArrayContent(metaBytes) };
                g.Content.Headers.ContentRange = new ContentRangeHeaderValue(0, metaBytes.Length - 1, metaBytes.Length);
                g.Content.Headers.ContentLength = metaBytes.Length;
                g.Headers.ETag = new EntityTagHeaderValue("\"m1\"");
                return g;
            });

            using var restHttp = new HttpClient(restHandler);
            using var s3Http = new HttpClient(s3Handler);
            var catalog = await IcebergRestCatalog.ConnectAsync(restHttp, new("https://glue.us-east-1.amazonaws.com/iceberg/"), null, new()
            {
                SigV4 = new("us-east-1", "glue", new FixedCreds(), new FixedClock()),
                RequestVendedCredentials = true,
                Clock = new FixedClock()
            });

            using var handle = await catalog.LoadTableWithVendedStorageAsync(
                ["db", "tbl"], new(scratch) { Clock = new FixedClock(), MaxRetries = 0 }, "us-east-1",
                s3Factory: (ep, reg, grants, creds, opts) => new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts));

            // Dispose the REST catalog early; handle's ref-counted RefreshingVendedCredentialProvider must still refresh on ExpiredToken!
            catalog.Dispose();
            expireNext = true;
            _ = await handle.Storage.InspectAsync(metaLocation);
            Assert.Equal(2, restLoads);
            Assert.Equal("AKIAVENDED2", lastAccessKey);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task AwsSsoProviderRefreshesExpiredAccessTokenViaOidcRefreshToken()
    {
        string home = Directory.CreateTempSubdirectory("w1-sso-").FullName;
        try
        {
            string awsDir = Path.Combine(home, ".aws");
            string cacheDir = Path.Combine(awsDir, "sso", "cache");
            Directory.CreateDirectory(cacheDir);
            File.WriteAllText(Path.Combine(awsDir, "config"), """
                [default]
                sso_session = my-sso
                sso_account_id = 123456789012
                sso_role_name = DataEngineer
                region = us-east-1

                [sso-session my-sso]
                sso_start_url = https://example.awsapps.com/start
                sso_region = us-east-1
                """);
            string cacheHash = Convert.ToHexStringLower(SHA1.HashData(Encoding.UTF8.GetBytes("my-sso")));
            string cacheFile = Path.Combine(cacheDir, cacheHash + ".json");
            File.WriteAllText(cacheFile, new JsonObject
            {
                ["startUrl"] = "https://example.awsapps.com/start",
                ["region"] = "us-east-1",
                ["accessToken"] = "expired-sso-token",
                ["expiresAt"] = Now.AddMinutes(-5).UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'"),
                ["clientId"] = "client-123",
                ["clientSecret"] = "client-sec",
                ["refreshToken"] = "refresh-tok-1"
            }.ToJsonString());

            int oidcCalls = 0, portalCalls = 0;
            using var http = new HttpClient(new StubHandler(req =>
            {
                if (req.RequestUri!.AbsolutePath == "/token")
                {
                    oidcCalls++;
                    string body = req.Content!.ReadAsStringAsync().GetAwaiter().GetResult();
                    Assert.Contains("refresh-tok-1", body);
                    return Json("""{"accessToken":"fresh-sso-token","expiresIn":3600,"refreshToken":"refresh-tok-2"}""");
                }
                if (req.RequestUri.AbsolutePath == "/federation/credentials")
                {
                    portalCalls++;
                    Assert.Equal("fresh-sso-token", req.Headers.GetValues("x-amz-sso_bearer_token").Single());
                    return Json(new JsonObject
                    {
                        ["roleCredentials"] = new JsonObject
                        {
                            ["accessKeyId"] = "ASIASSOFRESH",
                            ["secretAccessKey"] = "sso-secret",
                            ["sessionToken"] = "sso-session",
                            ["expiration"] = Now.AddHours(1).ToUnixTimeMilliseconds()
                        }
                    }.ToJsonString());
                }
                throw new InvalidOperationException($"Unexpected {req.RequestUri}");
            }));

            using var provider = new AwsDefaultCredentialProvider(new AwsDefaultCredentialOptions
            {
                GetEnvironmentVariable = _ => null,
                HomeDirectory = home,
                Clock = new FixedClock(),
                AllowImds = false,
                HttpClient = http,
                SsoOidcEndpointOverride = new("https://oidc.us-east-1.amazonaws.com/"),
                SsoPortalEndpointOverride = new("https://portal.sso.us-east-1.amazonaws.com/")
            });

            var creds = await provider.GetCredentialsAsync();
            Assert.Equal("ASIASSOFRESH", creds.AccessKeyId);
            Assert.Equal(1, oidcCalls);
            Assert.Equal(1, portalCalls);

            // Updated token persisted back to cache file.
            using var persisted = JsonDocument.Parse(File.ReadAllText(cacheFile));
            Assert.Equal("fresh-sso-token", persisted.RootElement.GetProperty("accessToken").GetString());
            Assert.Equal("refresh-tok-2", persisted.RootElement.GetProperty("refreshToken").GetString());
        }
        finally { Directory.Delete(home, recursive: true); }
    }

    [Fact]
    public async Task S3TablesEnforcesVirtualHostOmitsVersionIdQueryUsesCanonicalSigV4AndSurfacesSafeErrorDiagnostics()
    {
        string scratch = Directory.CreateTempSubdirectory("w1-s3t-hardening-").FullName;
        try
        {
            const string bucket = "d54a0689-3d7c-46cd-z8n7jfkzndm1g3xyoeca81w7jzidause2b--table-s3";
            const string location = $"s3://{bucket}/metadata/00000-test.metadata.json";
            byte[] payload = Encoding.UTF8.GetBytes("{\"ok\":true}");
            var seen = new List<(string Method, Uri Uri, string Auth, string? IfMatch)>();

            // 1. Dedicated --table-s3 bucket ignores ForcePathStyle=true on DNS endpoints, omits ?versionId= on GET
            //    even when HEAD returns x-amz-version-id, and emits canonical spaced SigV4 Authorization headers.
            using (var http = new HttpClient(new StubHandler(req =>
            {
                seen.Add((req.Method.Method, req.RequestUri!, req.Headers.Authorization!.ToString(),
                    req.Headers.IfMatch.SingleOrDefault()?.ToString()));
                if (req.Method == HttpMethod.Head)
                {
                    var h = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                    h.Content.Headers.ContentLength = payload.Length;
                    h.Headers.ETag = new EntityTagHeaderValue("\"etag-1\"");
                    h.Headers.Add("x-amz-version-id", "internal-ver-1");
                    return h;
                }
                var g = new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = new ByteArrayContent(payload) };
                g.Content.Headers.ContentRange = new ContentRangeHeaderValue(0, payload.Length - 1, payload.Length);
                g.Content.Headers.ContentLength = payload.Length;
                g.Headers.ETag = new EntityTagHeaderValue("\"etag-1\"");
                g.Headers.Add("x-amz-version-id", "internal-ver-1");
                return g;
            })))
            using (var io = new IcebergS3FileIO(http, new("https://s3.us-east-2.amazonaws.com/"), "us-east-2",
                [new(bucket, "")], new FixedCreds(), new(scratch) { Clock = new FixedClock(), MaxRetries = 0, ForcePathStyle = true }))
            {
                await using var stream = await io.OpenReadAsync(location);
                using var ms = new MemoryStream();
                await stream.CopyToAsync(ms);
                Assert.Equal(payload, ms.ToArray());
            }

            Assert.Equal(2, seen.Count);
            Assert.Equal($"https://{bucket}.s3.us-east-2.amazonaws.com/metadata/00000-test.metadata.json", seen[0].Uri.AbsoluteUri);
            Assert.Equal($"https://{bucket}.s3.us-east-2.amazonaws.com/metadata/00000-test.metadata.json", seen[1].Uri.AbsoluteUri);
            Assert.Equal("", seen[1].Uri.Query);
            Assert.Equal("\"etag-1\"", seen[1].IfMatch);
            Assert.All(seen, r =>
            {
                Assert.Contains(", SignedHeaders=", r.Auth);
                Assert.Contains(", Signature=", r.Auth);
            });

            // 2. General-purpose bucket omits ?versionId=null (suspended versioning sentinel) while keeping real versionIds.
            var generalQueries = new List<string>();
            using (var http = new HttpClient(new StubHandler(req =>
            {
                if (req.Method == HttpMethod.Get) generalQueries.Add(req.RequestUri!.Query);
                if (req.Method == HttpMethod.Head)
                {
                    var h = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                    h.Content.Headers.ContentLength = payload.Length;
                    h.Headers.ETag = new EntityTagHeaderValue("\"etag-null\"");
                    h.Headers.Add("x-amz-version-id", "null");
                    return h;
                }
                var g = new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = new ByteArrayContent(payload) };
                g.Content.Headers.ContentRange = new ContentRangeHeaderValue(0, payload.Length - 1, payload.Length);
                g.Content.Headers.ContentLength = payload.Length;
                g.Headers.ETag = new EntityTagHeaderValue("\"etag-null\"");
                g.Headers.Add("x-amz-version-id", "null");
                return g;
            })))
            using (var io = new IcebergS3FileIO(http, new("https://s3.us-east-2.amazonaws.com/"), "us-east-2",
                [new("general-warehouse", "tbl/")], new FixedCreds(), new(scratch) { Clock = new FixedClock(), MaxRetries = 0 }))
            {
                await using var _ = await io.OpenReadAsync("s3://general-warehouse/tbl/meta.json");
            }
            Assert.Equal([""], generalQueries);

            // 3. Safe S3 error diagnostics surface method, XML <Code>, and x-amz-bucket-region without leaking <Message>.
            using (var http = new HttpClient(new StubHandler(req =>
            {
                if (req.Method == HttpMethod.Head)
                {
                    var h = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                    h.Content.Headers.ContentLength = payload.Length;
                    h.Headers.ETag = new EntityTagHeaderValue("\"etag-1\"");
                    return h;
                }
                var err = new HttpResponseMessage(HttpStatusCode.BadRequest)
                {
                    Content = new StringContent(
                        "<Error><Code>InvalidArgument</Code><Message>do-not-leak-private-key-or-arn</Message></Error>",
                        Encoding.UTF8, "application/xml")
                };
                err.Headers.Add("x-amz-bucket-region", "us-west-2");
                return err;
            })))
            using (var io = new IcebergS3FileIO(http, new("https://s3.us-east-2.amazonaws.com/"), "us-east-2",
                [new(bucket, "")], new FixedCreds(), new(scratch) { Clock = new FixedClock(), MaxRetries = 0 }))
            {
                var ex = await Assert.ThrowsAsync<InvalidDataException>(async () => await io.OpenReadAsync(location));
                Assert.Contains("S3 GET response has an unexpected status", ex.Message);
                Assert.Contains("HTTP 400", ex.Message);
                Assert.Contains("Code=InvalidArgument", ex.Message);
                Assert.Contains("BucketRegion=us-west-2", ex.Message);
                Assert.DoesNotContain("do-not-leak-private-key-or-arn", ex.Message);
            }

            // 4. HEAD 400 with empty body refreshes credentials once (recovering expired token on bodyless HEAD).
            int headAttempts = 0;
            int invalidations = 0;
            using (var http = new HttpClient(new StubHandler(req =>
            {
                headAttempts++;
                if (headAttempts == 1)
                    return new HttpResponseMessage(HttpStatusCode.BadRequest);
                var h = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                h.Content.Headers.ContentLength = payload.Length;
                h.Headers.ETag = new EntityTagHeaderValue("\"etag-refreshed\"");
                return h;
            })))
            using (var io = new IcebergS3FileIO(http, new("https://s3.us-east-2.amazonaws.com/"), "us-east-2",
                [new(bucket, "")], new CountingCreds(() => invalidations++), new(scratch) { Clock = new FixedClock(), MaxRetries = 0 }))
            {
                var id = await io.InspectAsync(location);
                Assert.Equal("\"etag-refreshed\"", id.ETag);
            }
            Assert.Equal(2, headAttempts);
            Assert.Equal(1, invalidations);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task S3TablesDropTableRequestsPurgeByDefault()
    {
        string? capturedDeleteQuery = null;
        var handler = new StubHandler(req =>
        {
            string path = req.RequestUri!.AbsolutePath;
            if (path == "/iceberg/v1/config")
                return Json("""{"overrides":{"prefix":"tb-drop"},"endpoints":["DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}""");
            if (req.Method == HttpMethod.Delete && path == "/iceberg/v1/tb-drop/namespaces/testing_ns/tables/demo")
            {
                capturedDeleteQuery = req.RequestUri.Query;
                return new HttpResponseMessage(HttpStatusCode.NoContent);
            }
            throw new InvalidOperationException($"Unexpected {req.Method} {req.RequestUri}");
        });

        using var http = new HttpClient(handler);
        using var catalog = await IcebergS3TablesCatalog.ConnectAsync(http, new FixedCreds(),
            new("us-east-2", "arn:aws:s3tables:us-east-2:123456789012:bucket/demo-bucket") { Clock = new FixedClock() });
        await catalog.DropTableAsync(["testing_ns", "demo"]);
        Assert.Equal("?purgeRequested=true", capturedDeleteQuery);
    }

    [Fact]
    public async Task S3TablesBucketRejectsListObjectsV2WithoutHttpCallAndRoaring64TracksBoundsAndMemory()
    {
        int calls = 0;
        string scratch = Path.Combine(Path.GetTempPath(), $"qengine-s3t-nolist-{Guid.NewGuid():N}");
        Directory.CreateDirectory(scratch);
        try
        {
            const string bucket = "d54a0689-3d7c-46cd-z8n7jfkzndm1g3xyoeca81w7jzidause2b--table-s3";
            using var http = new HttpClient(new StubHandler(_ =>
            {
                calls++;
                return new HttpResponseMessage(HttpStatusCode.OK);
            }));
            using var io = new IcebergS3FileIO(http, new("https://s3.us-east-2.amazonaws.com/"), "us-east-2",
                [new(bucket, "")], new FixedCreds(), new(scratch) { Clock = new FixedClock() });

            await Assert.ThrowsAsync<NotSupportedException>(() => io.ListObjectsV2Async($"s3://{bucket}/data/", 100, default));
            Assert.Equal(0, calls);
        }
        finally { Directory.Delete(scratch, recursive: true); }

        var a = new Roaring64Bitmap();
        for (long i = 0; i < 70_000; i++) a.Add(i);
        var b = new Roaring64Bitmap();
        for (long i = 65_000; i < 100_000; i++) b.Add(i);
        var copy = a.Clone();
        copy.UnionWith(b);
        Assert.Equal(100_000, copy.Count);
        Assert.True(copy.TryGetMinMax(out long min, out long max));
        Assert.Equal(0, min);
        Assert.Equal(99_999, max);
        Assert.InRange(copy.EstimatedMemoryBytes, 8_000, 64_000);
        Assert.Equal(70_000, a.Count);
    }

    private sealed class CountingCreds(Action onInvalidate) : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAEXAMPLE", "secret-key", "tok", Now.AddHours(2)));
        public ValueTask InvalidateAsync(CancellationToken ct = default) { onInvalidate(); return ValueTask.CompletedTask; }
    }

    private static HttpResponseMessage Json(string body) =>
        new(HttpStatusCode.OK) { Content = new StringContent(body, Encoding.UTF8, "application/json") };

    private sealed class FixedClock : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => Now;
    }

    private sealed class FixedCreds : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAEXAMPLE", "secret-key", "tok", Now.AddHours(2)));
    }

    private sealed class MemoryFileIO(byte[] data) : IIcebergFileIO
    {
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken ct = default) =>
            ValueTask.FromResult<Stream>(new MemoryStream(data, writable: false));
    }

    private sealed class StubHandler(Func<HttpRequestMessage, HttpResponseMessage> respond) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var r = respond(request);
            r.RequestMessage = request;
            return Task.FromResult(r);
        }
    }
}
