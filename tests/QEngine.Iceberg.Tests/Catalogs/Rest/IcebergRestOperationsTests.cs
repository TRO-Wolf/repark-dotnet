using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs.Rest;

public sealed class IcebergRestOperationsTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 17, 16, 0, 0, TimeSpan.Zero);
    private static readonly Uri Endpoint = new("https://s3tables.us-east-1.amazonaws.com/iceberg/");

    private static string FullConfig => """
        {
          "defaults": {},
          "overrides": { "prefix": "tb-1" },
          "endpoints": [
            "GET /v1/{prefix}/namespaces",
            "POST /v1/{prefix}/namespaces",
            "GET /v1/{prefix}/namespaces/{namespace}",
            "HEAD /v1/{prefix}/namespaces/{namespace}",
            "DELETE /v1/{prefix}/namespaces/{namespace}",
            "POST /v1/{prefix}/namespaces/{namespace}/properties",
            "GET /v1/{prefix}/namespaces/{namespace}/tables",
            "POST /v1/{prefix}/namespaces/{namespace}/tables",
            "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
            "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
            "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}",
            "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
            "POST /v1/{prefix}/tables/rename",
            "POST /v1/{prefix}/namespaces/{namespace}/register",
            "POST /v1/{prefix}/transactions/commit"
          ]
        }
        """;

    [Fact]
    public async Task SigV4RestNamespaceAndTableLifecycleOperationsSucceed()
    {
        var clock = new MutableClock(Now);
        var seen = new List<(string Method, string Path, string Auth)>();
        var metadata = SampleMetadata("s3://tb-bucket/ns/events");
        var handler = new StubHandler(req =>
        {
            seen.Add((req.Method.Method, req.RequestUri!.AbsolutePath + req.RequestUri.Query, req.Headers.Authorization!.ToString()));
            string p = req.RequestUri.AbsolutePath;
            if (p.EndsWith("/v1/config")) return Json(FullConfig);
            if (req.Method == HttpMethod.Post && p.EndsWith("/v1/tb-1/namespaces"))
                return Json("""{"namespace":["analytics"],"properties":{"owner":"data"}}""");
            if (req.Method == HttpMethod.Head && p.EndsWith("/v1/tb-1/namespaces/analytics"))
                return new(HttpStatusCode.NoContent);
            if (req.Method == HttpMethod.Get && p.EndsWith("/v1/tb-1/namespaces/analytics"))
                return Json("""{"namespace":["analytics"],"properties":{"owner":"data"}}""");
            if (req.Method == HttpMethod.Post && p.EndsWith("/v1/tb-1/namespaces/analytics/properties"))
                return Json("""{"updated":["tier"],"removed":["old"],"missing":[]}""");
            if (req.Method == HttpMethod.Post && p.EndsWith("/v1/tb-1/namespaces/analytics/tables"))
            {
                Assert.Equal("vended-credentials", req.Headers.GetValues("X-Iceberg-Access-Delegation").Single());
                return Json(new JsonObject
                {
                    ["metadata-location"] = "s3://tb-bucket/ns/events/metadata/v1.metadata.json",
                    ["metadata"] = JsonNode.Parse(metadata),
                    ["config"] = new JsonObject { ["client.region"] = "us-east-1" }
                }.ToJsonString());
            }
            if (req.Method == HttpMethod.Head && p.EndsWith("/v1/tb-1/namespaces/analytics/tables/events"))
                return new(HttpStatusCode.NoContent);
            if (req.Method == HttpMethod.Head && p.EndsWith("/v1/tb-1/namespaces/analytics/tables/missing"))
                return new(HttpStatusCode.NotFound);
            if (req.Method == HttpMethod.Post && p.EndsWith("/v1/tb-1/tables/rename"))
                return new(HttpStatusCode.NoContent);
            if (req.Method == HttpMethod.Delete && p.EndsWith("/v1/tb-1/namespaces/analytics/tables/events_v2"))
                return new(HttpStatusCode.NoContent);
            if (req.Method == HttpMethod.Delete && p.EndsWith("/v1/tb-1/namespaces/analytics"))
                return new(HttpStatusCode.NoContent);
            throw new InvalidOperationException($"Unhandled {req.Method} {req.RequestUri}");
        });

        using var http = new HttpClient(handler);
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, new StubFiles(metadata), new()
        {
            SigV4 = new("us-east-1", "s3tables", new FixedCreds(Now), clock),
            RequestVendedCredentials = true,
            Clock = clock
        });

        var createdNs = await catalog.CreateNamespaceAsync(["analytics"], new Dictionary<string, string> { ["owner"] = "data" });
        Assert.Equal("data", createdNs.Properties["owner"]);
        Assert.True(await catalog.NamespaceExistsAsync(["analytics"]));
        var loadedNs = await catalog.LoadNamespaceMetadataAsync(["analytics"]);
        Assert.Equal("analytics", Assert.Single(loadedNs.Namespace));
        var propRes = await catalog.UpdateNamespacePropertiesAsync(["analytics"], ["old"], new Dictionary<string, string> { ["tier"] = "gold" });
        Assert.Equal(["tier"], propRes.Updated);

        var schema = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(metadata)).CurrentSchema;
        var created = await catalog.CreateTableAsync(["analytics", "events"], schema, stageCreate: true);
        Assert.Equal("s3://tb-bucket/ns/events", created.Table.Metadata.Location);
        Assert.True(await catalog.TableExistsAsync(["analytics", "events"]));
        Assert.False(await catalog.TableExistsAsync(["analytics", "missing"]));
        await catalog.RenameTableAsync(["analytics", "events"], ["analytics", "events_v2"]);
        await catalog.DropTableAsync(["analytics", "events_v2"], purgeRequested: false);
        await catalog.DropNamespaceAsync(["analytics"]);

        Assert.All(seen, item => Assert.Contains("/us-east-1/s3tables/aws4_request,", item.Auth));
    }

    [Fact]
    public async Task VendedCredentialsScopeS3StorageAndAutoRefreshBeforeExpiry()
    {
        var clock = new MutableClock(Now);
        int restLoads = 0;
        var seenAccessKeys = new List<string>();
        string metadata = SampleMetadata("s3://managed-tb-bucket/table-1");
        string metaLoc = "s3://managed-tb-bucket/table-1/metadata/v1.metadata.json";
        byte[] metaBytes = Encoding.UTF8.GetBytes(metadata);

        var restHandler = new StubHandler(req =>
        {
            if (req.RequestUri!.AbsolutePath.EndsWith("/v1/config")) return Json(FullConfig);
            restLoads++;
            Assert.Equal("vended-credentials", req.Headers.GetValues("X-Iceberg-Access-Delegation").Single());
            long expMs = clock.GetUtcNow().AddMinutes(5).ToUnixTimeMilliseconds();
            return Json(new JsonObject
            {
                ["metadata-location"] = metaLoc,
                ["metadata"] = JsonNode.Parse(metadata),
                ["storage-credentials"] = new JsonArray(new JsonObject
                {
                    ["prefix"] = "s3://managed-tb-bucket/table-1",
                    ["config"] = new JsonObject
                    {
                        ["s3.access-key-id"] = $"AKIAVENDED{restLoads}",
                        ["s3.secret-access-key"] = "vended-secret",
                        ["s3.session-token"] = $"vended-tok-{restLoads}",
                        ["s3.session-token-expires-at-ms"] = expMs.ToString(),
                        ["client.region"] = "us-east-1",
                        ["s3.endpoint"] = "https://s3.us-east-1.amazonaws.com"
                    }
                })
            }.ToJsonString());
        });

        var s3Handler = new StubHandler(req =>
        {
            string cred = req.Headers.Authorization!.Parameter!.Split("Credential=")[1].Split('/')[0];
            seenAccessKeys.Add(cred);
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

        string scratch = Directory.CreateTempSubdirectory("vended-s3-").FullName;
        try
        {
            using var restHttp = new HttpClient(restHandler);
            using var s3Http = new HttpClient(s3Handler);
            using var catalog = await IcebergRestCatalog.ConnectAsync(restHttp, Endpoint, null, new()
            {
                SigV4 = new("us-east-1", "s3tables", new FixedCreds(Now), clock),
                RequestVendedCredentials = true,
                Clock = clock
            });

            using var handle = await catalog.LoadTableWithVendedStorageAsync(
                ["ns", "events"], new(scratch) { Clock = clock }, "us-east-1",
                s3Factory: (ep, reg, grants, creds, opts) => new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts));

            Assert.Equal("AKIAVENDED1", seenAccessKeys[0]);
            Assert.DoesNotContain("s3.secret-access-key", handle.VendedCredentials.Config.Keys);
            // Cross-table access outside vended prefix must fail before any HTTP call.
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                await handle.Storage.InspectAsync("s3://managed-tb-bucket/other-table/metadata/v1.metadata.json"));

            // Advance past refresh margin (5 min expiry - 1 min margin = 4 min).
            clock.Advance(TimeSpan.FromMinutes(4.5));
            _ = await handle.Storage.InspectAsync(metaLoc);
            Assert.Equal(2, restLoads);
            Assert.Equal("AKIAVENDED2", seenAccessKeys[^1]);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task VendedStorageRejectsUntrustedEndpointsBadPrefixesConflictsAndIdentityDriftOnRefresh()
    {
        var clock = new MutableClock(Now);
        string metadata = SampleMetadata("s3://managed-tb-bucket/table-1");
        string metaLoc = "s3://managed-tb-bucket/table-1/metadata/v1.metadata.json";
        byte[] metaBytes = Encoding.UTF8.GetBytes(metadata);
        Func<HttpRequestMessage, HttpResponseMessage> respond = _ => throw new InvalidOperationException();

        var restHandler = new StubHandler(req =>
            req.RequestUri!.AbsolutePath.EndsWith("/v1/config") ? Json(FullConfig) : respond(req));
        var s3Handler = new StubHandler(req =>
        {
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

        string scratch = Directory.CreateTempSubdirectory("vended-sec-").FullName;
        try
        {
            using var restHttp = new HttpClient(restHandler);
            using var s3Http = new HttpClient(s3Handler);
            using var catalog = await IcebergRestCatalog.ConnectAsync(restHttp, Endpoint, null, new()
            {
                SigV4 = new("us-east-1", "s3tables", new FixedCreds(Now), clock),
                RequestVendedCredentials = true,
                Clock = clock
            });

            // 1. Untrusted vended s3.endpoint is rejected by default.
            respond = _ => Json(VendedEnvelope(metaLoc, metadata, "s3://managed-tb-bucket/table-1",
                endpoint: "https://attacker.example/", expiresMs: Now.AddMinutes(5).ToUnixTimeMilliseconds().ToString()));
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                await catalog.LoadTableWithVendedStorageAsync(["ns", "events"], new(scratch) { Clock = clock }, "us-east-1",
                    s3Factory: (ep, reg, grants, creds, opts) => new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts)));

            // 2. Explicit trustedS3Origin allows matching loopback endpoint.
            var customOrigin = new Uri("http://127.0.0.1:9099/");
            respond = _ => Json(VendedEnvelope(metaLoc, metadata, "s3://managed-tb-bucket/table-1",
                endpoint: customOrigin.AbsoluteUri, expiresMs: Now.AddMinutes(5).ToUnixTimeMilliseconds().ToString()));
            using (var customHandle = await catalog.LoadTableWithVendedStorageAsync(["ns", "events"], new(scratch) { Clock = clock },
                "us-east-1", trustedS3Origin: customOrigin,
                s3Factory: (ep, reg, grants, creds, opts) =>
                {
                    Assert.Equal(customOrigin, ep);
                    return new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts);
                }))
            {
                Assert.DoesNotContain("s3.access-key-id", customHandle.Config.Keys);
                Assert.DoesNotContain("s3.secret-access-key", customHandle.Config.Keys);
                Assert.DoesNotContain("s3.session-token", customHandle.Config.Keys);
            }

            // 3. Whole-bucket, foreign-table, and traversal prefixes are rejected.
            foreach (string badPrefix in new[]
            {
                "s3://managed-tb-bucket/",
                "s3://managed-tb-bucket/other-table/",
                "s3://managed-tb-bucket/table-1-evil/",
                "s3://managed-tb-bucket/table-1/../other/",
                "s3://managed-tb-bucket/table-1/%2e%2e/other/",
                "s3://managed-tb-bucket/table-1\\other/"
            })
            {
                respond = _ => Json(VendedEnvelope(metaLoc, metadata, badPrefix, expiresMs: Now.AddMinutes(5).ToUnixTimeMilliseconds().ToString()));
                await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                    await catalog.LoadTableWithVendedStorageAsync(["ns", "events"], new(scratch) { Clock = clock }, "us-east-1",
                        s3Factory: (ep, reg, grants, creds, opts) => new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts)));
            }

            // 4. Conflicting multi-entry storage-credentials are rejected.
            respond = _ => Json(new JsonObject
            {
                ["metadata-location"] = metaLoc,
                ["metadata"] = JsonNode.Parse(metadata),
                ["storage-credentials"] = new JsonArray(
                    new JsonObject
                    {
                        ["prefix"] = "s3://managed-tb-bucket/table-1/data",
                        ["config"] = new JsonObject { ["s3.access-key-id"] = "AKIA1", ["s3.secret-access-key"] = "sec1" }
                    },
                    new JsonObject
                    {
                        ["prefix"] = "s3://managed-tb-bucket/table-1/metadata",
                        ["config"] = new JsonObject { ["s3.access-key-id"] = "AKIA2", ["s3.secret-access-key"] = "sec2" }
                    })
            }.ToJsonString());
            await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await catalog.LoadTableWithVendedStorageAsync(["ns", "events"], new(scratch) { Clock = clock }, "us-east-1",
                    s3Factory: (ep, reg, grants, creds, opts) => new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts)));

            // 5. Malformed or out-of-range expiry fails closed; negative refreshMargin rejected.
            foreach (string badExp in new[] { "not-a-number", "-5", "999999999999999999" })
            {
                respond = _ => Json(VendedEnvelope(metaLoc, metadata, "s3://managed-tb-bucket/table-1", expiresMs: badExp));
                await Assert.ThrowsAsync<InvalidDataException>(async () =>
                    await catalog.LoadTableWithVendedStorageAsync(["ns", "events"], new(scratch) { Clock = clock }, "us-east-1",
                        s3Factory: (ep, reg, grants, creds, opts) => new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts)));
            }
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
                await catalog.LoadTableWithVendedStorageAsync(["ns", "events"], new(scratch) { Clock = clock }, "us-east-1",
                    refreshMargin: TimeSpan.FromSeconds(-1)));

            // 6. Top-level config redacts secrets AND refresh rejects table UUID or location drift.
            int call = 0;
            respond = _ =>
            {
                call++;
                string meta = call == 1 ? metadata : SampleMetadata("s3://managed-tb-bucket/table-1", uuid: "99999999-9999-9999-9999-999999999999");
                return Json(new JsonObject
                {
                    ["metadata-location"] = metaLoc,
                    ["metadata"] = JsonNode.Parse(meta),
                    ["config"] = new JsonObject
                    {
                        ["s3.access-key-id"] = $"AKIAVENDED{call}",
                        ["s3.secret-access-key"] = "top-level-secret",
                        ["s3.session-token"] = "top-level-token",
                        ["s3.session-token-expires-at-ms"] = clock.GetUtcNow().AddMinutes(5).ToUnixTimeMilliseconds().ToString(),
                        ["client.region"] = "us-east-1"
                    }
                }.ToJsonString());
            };
            using var handle = await catalog.LoadTableWithVendedStorageAsync(["ns", "events"], new(scratch) { Clock = clock }, "us-east-1",
                s3Factory: (ep, reg, grants, creds, opts) => new IcebergS3FileIO(s3Http, ep, reg, grants, creds, opts));
            Assert.DoesNotContain("s3.access-key-id", handle.Config.Keys);
            Assert.DoesNotContain("s3.secret-access-key", handle.Config.Keys);
            Assert.DoesNotContain("s3.session-token", handle.Config.Keys);
            Assert.Equal("us-east-1", handle.Config["client.region"]);

            clock.Advance(TimeSpan.FromMinutes(4.5));
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await handle.Storage.InspectAsync(metaLoc));
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task CreateTableSerializesMultiSourceSortOrderValidatesPropertiesAndCommitRequiresMetadata()
    {
        var clock = new MutableClock(Now);
        string metadata = SampleMetadata("s3://tb-bucket/ns/events");
        JsonObject? capturedCreateBody = null;
        var handler = new StubHandler(req =>
        {
            string p = req.RequestUri!.AbsolutePath;
            if (p.EndsWith("/v1/config")) return Json(FullConfig);
            if (req.Method == HttpMethod.Post && p.EndsWith("/v1/tb-1/namespaces/analytics/tables"))
            {
                capturedCreateBody = JsonNode.Parse(req.Content!.ReadAsStringAsync().GetAwaiter().GetResult())!.AsObject();
                return Json(new JsonObject
                {
                    ["metadata-location"] = "s3://tb-bucket/ns/events/metadata/v1.metadata.json",
                    ["metadata"] = JsonNode.Parse(metadata),
                    ["config"] = new JsonObject
                    {
                        ["s3.access-key-id"] = "AKIALEAK",
                        ["s3.secret-access-key"] = "secret-leak",
                        ["s3.session-token"] = "tok-leak",
                        ["client.region"] = "us-east-1"
                    }
                }.ToJsonString());
            }
            if (req.Method == HttpMethod.Post && p.EndsWith("/v1/tb-1/namespaces/analytics/tables/events"))
                return Json("""{"metadata-location":"s3://tb-bucket/ns/events/metadata/v2.metadata.json"}""");
            throw new InvalidOperationException($"Unhandled {req.Method} {req.RequestUri}");
        });

        using var http = new HttpClient(handler);
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, new StubFiles(metadata), new()
        {
            SigV4 = new("us-east-1", "s3tables", new FixedCreds(Now), clock),
            Clock = clock
        });

        var parsed = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(metadata));
        var multiSort = new IcebergSortOrder(1, [new IcebergSortField(1, "identity", "asc", "nulls-first", [1, 2])]);
        var loaded = await catalog.CreateTableAsync(["analytics", "events"], parsed.CurrentSchema, sortOrder: multiSort,
            properties: new Dictionary<string, string> { ["owner"] = "qengine" }, stageCreate: true);
        Assert.NotNull(capturedCreateBody);
        var sortField = capturedCreateBody!["write-order"]!["fields"]![0]!.AsObject();
        Assert.Null(sortField["source-id"]);
        Assert.Equal([1, 2], sortField["source-ids"]!.AsArray().Select(n => n!.GetValue<int>()).ToArray());
        Assert.DoesNotContain("s3.secret-access-key", loaded.Config.Keys);
        Assert.DoesNotContain("s3.access-key-id", loaded.Config.Keys);
        Assert.DoesNotContain("s3.session-token", loaded.Config.Keys);

        await Assert.ThrowsAsync<NotSupportedException>(async () =>
            await catalog.CreateTableAsync(["analytics", "events"], parsed.CurrentSchema,
                properties: new Dictionary<string, string> { ["token"] = "smuggled" }, stageCreate: true));

        await Assert.ThrowsAsync<InvalidDataException>(async () =>
            await catalog.CommitUpdatesAsync(["analytics", "events"], new JsonArray(), new JsonArray()));
    }

    private static string VendedEnvelope(string metaLoc, string metadata, string prefix, string? endpoint = null, string? expiresMs = null)
    {
        var cfg = new JsonObject
        {
            ["s3.access-key-id"] = "AKIAVENDED1",
            ["s3.secret-access-key"] = "vended-secret",
            ["s3.session-token"] = "vended-tok",
            ["client.region"] = "us-east-1"
        };
        if (endpoint is not null) cfg["s3.endpoint"] = endpoint;
        if (expiresMs is not null) cfg["s3.session-token-expires-at-ms"] = expiresMs;
        return new JsonObject
        {
            ["metadata-location"] = metaLoc,
            ["metadata"] = JsonNode.Parse(metadata),
            ["storage-credentials"] = new JsonArray(new JsonObject { ["prefix"] = prefix, ["config"] = cfg })
        }.ToJsonString();
    }

    private static string SampleMetadata(string location, string uuid = "11111111-1111-1111-1111-111111111111") => new JsonObject
    {
        ["format-version"] = 2,
        ["table-uuid"] = uuid,
        ["location"] = location,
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
        ["properties"] = new JsonObject()
    }.ToJsonString();

    private static HttpResponseMessage Json(string body) => new(HttpStatusCode.OK) { Content = new StringContent(body, Encoding.UTF8, "application/json") };
    private sealed class MutableClock(DateTimeOffset start) : TimeProvider
    {
        private DateTimeOffset now = start;
        public override DateTimeOffset GetUtcNow() => now;
        public void Advance(TimeSpan delta) => now += delta;
    }
    private sealed class FixedCreds(DateTimeOffset now) : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAEXAMPLE", "secret", "tok", now.AddHours(2)));
    }
    private sealed class StubFiles(string json) : IIcebergFileIO
    {
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken ct = default) =>
            ValueTask.FromResult<Stream>(new MemoryStream(Encoding.UTF8.GetBytes(json), writable: false));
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

    [Fact]
    public async Task VendedCredentialsAllowDedicatedS3TablesManagedBucketRootWhileRejectingGeneralWholeBucket()
    {
        string managedBucket = "s3://abc123def456--table-s3";
        string managedMetaLoc = $"{managedBucket}/metadata/v1.metadata.json";
        string managedMeta = SampleMetadata(managedBucket);
        string generalBucket = "s3://general-warehouse";
        string generalMetaLoc = $"{generalBucket}/metadata/v1.metadata.json";
        string generalMeta = SampleMetadata(generalBucket);

        using var http = new HttpClient(new StubHandler(req =>
        {
            string path = req.RequestUri!.AbsolutePath;
            if (path == "/v1/config") return Json("""{"defaults":{},"overrides":{},"endpoints":["GET /v1/{prefix}/namespaces/{namespace}/tables/{table}"]}""");
            if (path == "/v1/namespaces/db/tables/s3t_managed")
                return Json(VendedEnvelope(managedMetaLoc, managedMeta, managedBucket));
            if (path == "/v1/namespaces/db/tables/general_root")
                return Json(VendedEnvelope(generalMetaLoc, generalMeta, generalBucket));
            return new HttpResponseMessage(HttpStatusCode.NotFound);
        }));
        using var rest = await IcebergRestCatalog.ConnectAsync(http, new Uri("https://s3tables.us-east-1.amazonaws.com/"),
            new StubFiles(managedMeta), new IcebergRestCatalogOptions { RequestVendedCredentials = true });

        // Dedicated S3 Tables managed internal bucket (--table-s3) root grant is accepted.
        var loaded = await rest.LoadTableWithConfigAsync(["db", "s3t_managed"]);
        Assert.NotNull(loaded.VendedCredentials);
        Assert.Equal(["s3://abc123def456--table-s3/"], loaded.VendedCredentials!.Prefixes);

        // General-purpose S3 whole-bucket root grant remains strictly rejected.
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
            await rest.LoadTableWithConfigAsync(["db", "general_root"]));
    }
}
