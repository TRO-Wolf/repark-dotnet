using System.Net;
using System.Text;
using System.Text.Json;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs.Rest;

[Collection("Remote S3 settings")]
public sealed class MultiCatalogHostPolicyTests
{
    private const string BucketArnEast2A = "arn:aws:s3tables:us-east-2:123456789012:bucket/dev-tables-a";
    private const string BucketArnWest2B = "arn:aws:s3tables:us-west-2:123456789012:bucket/dev-tables-b";
    private const string BucketArnUntrusted = "arn:aws:s3tables:us-east-2:123456789012:bucket/untrusted-bucket";

    [Fact]
    public void MultiCatalogPolicyAdmitsMultipleS3TablesArnsMultiRegionOriginsAndSelfGlueWhileFailingClosedOnUntrusted()
    {
        string scratch = Directory.CreateTempSubdirectory("qengine-multicat-policy-").FullName;
        var policy = new Dictionary<string, string?>
        {
            ["QENGINE_ICEBERG_S3TABLES_ORIGIN"] = null,
            ["QENGINE_ICEBERG_S3TABLES_ORIGINS"] = JsonSerializer.Serialize(new[]
            {
                "https://s3tables.us-east-2.amazonaws.com/",
                "https://s3tables.us-west-2.amazonaws.com/"
            }),
            ["QENGINE_ICEBERG_S3TABLES_BUCKET_ARN"] = null,
            ["QENGINE_ICEBERG_S3TABLES_BUCKET_ARNS"] = JsonSerializer.Serialize(new[]
            {
                BucketArnEast2A,
                BucketArnWest2B
            }),
            ["QENGINE_ICEBERG_S3_ORIGIN"] = null,
            ["QENGINE_ICEBERG_S3_ORIGINS"] = JsonSerializer.Serialize(new[]
            {
                "https://s3.us-east-2.amazonaws.com/",
                "https://s3.us-west-2.amazonaws.com/"
            }),
            ["QENGINE_ICEBERG_GLUE_ORIGIN"] = null,
            ["QENGINE_ICEBERG_GLUE_ORIGINS"] = JsonSerializer.Serialize(new[]
            {
                "https://glue.us-east-2.amazonaws.com/"
            }),
            ["QENGINE_ICEBERG_GLUE_CATALOG_ID"] = null,
            ["QENGINE_ICEBERG_GLUE_CATALOG_IDS"] = JsonSerializer.Serialize(new[]
            {
                IcebergGlueCatalog.CallerAccountCatalogId
            }),
            ["QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS"] = null,
            ["QENGINE_ICEBERG_SCRATCH_ROOT"] = scratch,
            ["QENGINE_ICEBERG_SCRATCH_MAX_BYTES"] = null,
            ["QENGINE_ICEBERG_REMOTE_CATALOG_WRITE"] = "1"
        };
        var previous = policy.Keys.ToDictionary(k => k, Environment.GetEnvironmentVariable);
        try
        {
            foreach (var (k, v) in policy) Environment.SetEnvironmentVariable(k, v);

            // Both S3 Tables buckets open with empty AllowedLocations and unset QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS.
            using (var ctxA = IcebergRemoteReadFactory.Open(new()
            {
                Uri = "https://s3tables.us-east-2.amazonaws.com/iceberg/",
                S3TableBucketArn = BucketArnEast2A,
                Storage = new IcebergRemoteS3Storage
                {
                    Endpoint = "https://s3.us-east-2.amazonaws.com/",
                    Region = "us-east-2",
                    AllowedLocations = [],
                    ScratchDirectory = scratch
                }
            }))
            {
                // Base Files fails closed on arbitrary general-purpose S3 reads when AllowedLocations is empty.
                Assert.Throws<UnauthorizedAccessException>(() =>
                    ctxA.Files.OpenReadAsync("s3://general-bucket/metadata/v1.metadata.json").AsTask().GetAwaiter().GetResult());
            }

            using (var ctxB = IcebergRemoteReadFactory.Open(new()
            {
                Uri = "https://s3tables.us-west-2.amazonaws.com/iceberg/",
                S3TableBucketArn = BucketArnWest2B,
                Storage = new IcebergRemoteS3Storage
                {
                    Endpoint = "https://s3.us-west-2.amazonaws.com/",
                    Region = "us-west-2",
                    AllowedLocations = [],
                    ScratchDirectory = scratch
                }
            })) { }

            // Untrusted 3rd ARN fails closed.
            Assert.Throws<UnauthorizedAccessException>(() => IcebergRemoteReadFactory.Open(new()
            {
                Uri = "https://s3tables.us-east-2.amazonaws.com/iceberg/",
                S3TableBucketArn = BucketArnUntrusted,
                Storage = new IcebergRemoteS3Storage
                {
                    Endpoint = "https://s3.us-east-2.amazonaws.com/",
                    Region = "us-east-2",
                    AllowedLocations = [],
                    ScratchDirectory = scratch
                }
            }));

            // Untrusted region origin fails closed.
            Assert.Throws<UnauthorizedAccessException>(() => IcebergRemoteReadFactory.Open(new()
            {
                Uri = "https://s3tables.eu-west-1.amazonaws.com/iceberg/",
                S3TableBucketArn = "arn:aws:s3tables:eu-west-1:123456789012:bucket/dev-tables-a",
                Storage = new IcebergRemoteS3Storage
                {
                    Endpoint = "https://s3.eu-west-1.amazonaws.com/",
                    Region = "eu-west-1",
                    AllowedLocations = [],
                    ScratchDirectory = scratch
                }
            }));

            // Glue STILL requires non-empty AllowedLocations and trusted S3 grants.
            Assert.Throws<UnauthorizedAccessException>(() => IcebergRemoteReadFactory.Open(new()
            {
                Uri = "https://glue.us-east-2.amazonaws.com/",
                GlueCatalogId = IcebergGlueCatalog.CallerAccountCatalogId,
                Storage = new IcebergRemoteS3Storage
                {
                    Endpoint = "https://s3.us-east-2.amazonaws.com/",
                    Region = "us-east-2",
                    AllowedLocations = [],
                    ScratchDirectory = scratch
                }
            }));

            // With explicit warehouse grant, Glue with CatalogId="self" and Warehouse opens cleanly.
            Environment.SetEnvironmentVariable("QENGINE_ICEBERG_S3_ALLOWED_LOCATIONS", "[\"s3://glue-warehouse/\"]");
            using (var glueCtx = IcebergRemoteReadFactory.Open(new()
            {
                Uri = "https://glue.us-east-2.amazonaws.com/",
                GlueCatalogId = IcebergGlueCatalog.CallerAccountCatalogId,
                Warehouse = "s3://glue-warehouse/",
                Storage = new IcebergRemoteS3Storage
                {
                    Endpoint = "https://s3.us-east-2.amazonaws.com/",
                    Region = "us-east-2",
                    AllowedLocations = ["s3://glue-warehouse/"],
                    ScratchDirectory = scratch
                }
            }))
            {
                using var glue = glueCtx.OpenGlueCatalog();
                Assert.Equal(IcebergGlueCatalog.CallerAccountCatalogId, glue.CatalogId);
            }

            // Glue warehouse outside AllowedLocations fails closed.
            Assert.Throws<UnauthorizedAccessException>(() => IcebergRemoteReadFactory.Open(new()
            {
                Uri = "https://glue.us-east-2.amazonaws.com/",
                GlueCatalogId = IcebergGlueCatalog.CallerAccountCatalogId,
                Warehouse = "s3://other-bucket/",
                Storage = new IcebergRemoteS3Storage
                {
                    Endpoint = "https://s3.us-east-2.amazonaws.com/",
                    Region = "us-east-2",
                    AllowedLocations = ["s3://glue-warehouse/"],
                    ScratchDirectory = scratch
                }
            }));

            // Wildcard "*" write namespace grant authorizes any namespace; explicit list restricts.
            IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(["any_ns", "tbl"], ["*"]);
            IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(["sales", "tbl"], ["sales"]);
            Assert.Throws<UnauthorizedAccessException>(() =>
                IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(["other", "tbl"], ["sales"]));
            Assert.Throws<UnauthorizedAccessException>(() =>
                IcebergRemoteReadFactory.RequireRemoteCatalogWriteAllowed(["sales", "tbl"], []));
        }
        finally
        {
            foreach (var (k, v) in previous) Environment.SetEnvironmentVariable(k, v);
            Directory.Delete(scratch, recursive: true);
        }
    }

    [Fact]
    public async Task GlueSelfCatalogIdOmitsCatalogIdInJsonRpcPayloadsAndAcceptsAccountIdInResponses()
    {
        var capturedBodies = new List<string>();
        using var handler = new StubHandler(req =>
        {
            string body = req.Content!.ReadAsStringAsync().GetAwaiter().GetResult();
            capturedBodies.Add(body);
            string target = req.Headers.GetValues("X-Amz-Target").Single();
            if (target == "AWSGlue.GetDatabases")
                return Json("""{"DatabaseList":[{"Name":"analytics","LocationUri":"s3://wh/analytics/"}]}""");
            if (target == "AWSGlue.GetTables")
                return Json("""{"TableList":[]}""");
            return Json("""{"Table":{"CatalogId":"600211469453","DatabaseName":"analytics","Name":"t1","Parameters":{"table_type":"ICEBERG","metadata_location":"file:///missing"}}}""");
        });
        using var http = new HttpClient(handler);
        using var glue = IcebergGlueCatalog.Connect(
            http,
            new StubFileIO(),
            new FixedCreds(),
            new("us-east-2", IcebergGlueCatalog.CallerAccountCatalogId)
            {
                Endpoint = new Uri("http://127.0.0.1:9/"),
                AllowLoopbackEndpoint = true
            });

        var dbs = new List<IcebergGlueDatabase>();
        await foreach (var db in glue.ListDatabasesAsync()) dbs.Add(db);
        Assert.Single(dbs);
        Assert.Equal("analytics", dbs[0].Name);

        var tables = new List<IcebergGlueTableSummary>();
        await foreach (var t in glue.ListTablesAsync("analytics")) tables.Add(t);
        Assert.Empty(tables);

        // Neither RPC payload should contain a "CatalogId" field when CatalogId == "self".
        Assert.Equal(2, capturedBodies.Count);
        foreach (string payload in capturedBodies)
        {
            using var doc = JsonDocument.Parse(payload);
            Assert.False(doc.RootElement.TryGetProperty("CatalogId", out _), $"Unexpected CatalogId in {payload}");
        }
    }

    [Fact]
    public void LocalCatalogSupportsWildcardWriteGrantAndUninitializedReads()
    {
        string root = Directory.CreateTempSubdirectory("qengine-local-wildcard-").FullName;
        try
        {
            Directory.CreateDirectory(Path.Combine(root, "warehouse"));
            var reader = new IcebergLocalCatalog(root, "lab");
            Assert.Empty(reader.ListNamespaces());
            Assert.Empty(reader.ListTables("demo"));
            Assert.False(reader.TableExists(["demo", "orders"]));

            var writer = IcebergLocalCatalog.OpenWritable(root, ["*"], "lab");
            writer.CreateNamespace("demo", ifNotExists: true);
            writer.CreateNamespace("analytics", ifNotExists: true);
            Assert.Equal(["analytics", "demo"], reader.ListNamespaces().Select(n => string.Join('.', n)).ToArray());
            Assert.Empty(reader.ListTables("demo"));

            // Child namespace blocks dropping parent namespace
            writer.CreateNamespace("demo.sub", ifNotExists: true);
            Assert.Throws<IcebergConflictException>(() => writer.DropNamespace("demo"));
            writer.DropNamespace("demo.sub");
            writer.DropNamespace("demo");
            Assert.False(reader.NamespaceExists("demo"));
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public void PluralScratchRootsAndLocalWarehousesAuthorizeMultipleDisjointDirectories()
    {
        string rootA = Directory.CreateTempSubdirectory("qengine-root-a-").FullName;
        string rootB = Directory.CreateTempSubdirectory("qengine-root-b-").FullName;
        string rootOutside = Directory.CreateTempSubdirectory("qengine-root-out-").FullName;
        var previous = new Dictionary<string, string?>();
        void SetEnv(string name, string? value)
        {
            if (!previous.ContainsKey(name)) previous[name] = Environment.GetEnvironmentVariable(name);
            Environment.SetEnvironmentVariable(name, value);
        }
        try
        {
            SetEnv("QENGINE_ICEBERG_S3_ORIGIN", null);
            SetEnv("QENGINE_ICEBERG_S3_ORIGINS", """["https://s3.us-east-2.amazonaws.com/"]""");
            SetEnv("QENGINE_ICEBERG_S3TABLES_ORIGIN", null);
            SetEnv("QENGINE_ICEBERG_S3TABLES_ORIGINS", """["https://s3tables.us-east-2.amazonaws.com/"]""");
            SetEnv("QENGINE_ICEBERG_S3TABLES_BUCKET_ARN", null);
            SetEnv("QENGINE_ICEBERG_S3TABLES_BUCKET_ARNS", """["arn:aws:s3tables:us-east-2:600211469453:bucket/bucket-a"]""");
            SetEnv("QENGINE_ICEBERG_SCRATCH_ROOT", null);
            SetEnv("QENGINE_ICEBERG_SCRATCH_ROOTS", JsonSerializer.Serialize(new[] { rootA, rootB }));

            var okSettings = new IcebergRemoteReadSettings
            {
                Uri = "https://s3tables.us-east-2.amazonaws.com/iceberg/",
                S3TableBucketArn = "arn:aws:s3tables:us-east-2:600211469453:bucket/bucket-a",
                Storage = new IcebergRemoteS3Storage
                {
                    Endpoint = "https://s3.us-east-2.amazonaws.com/",
                    Region = "us-east-2",
                    AllowedLocations = [],
                    ScratchDirectory = rootB
                }
            };
            using (var ctx = IcebergRemoteReadFactory.Open(okSettings))
                Assert.NotNull(ctx.Files);

            var badSettings = new IcebergRemoteReadSettings
            {
                Uri = "https://s3tables.us-east-2.amazonaws.com/iceberg/",
                S3TableBucketArn = "arn:aws:s3tables:us-east-2:600211469453:bucket/bucket-a",
                Storage = new IcebergRemoteS3Storage
                {
                    Endpoint = "https://s3.us-east-2.amazonaws.com/",
                    Region = "us-east-2",
                    AllowedLocations = [],
                    ScratchDirectory = rootOutside
                }
            };
            Assert.Throws<UnauthorizedAccessException>(() => IcebergRemoteReadFactory.Open(badSettings));
        }
        finally
        {
            foreach (var (k, v) in previous) Environment.SetEnvironmentVariable(k, v);
            Directory.Delete(rootA, recursive: true);
            Directory.Delete(rootB, recursive: true);
            Directory.Delete(rootOutside, recursive: true);
        }
    }

    [Fact]
    public void LocalDropTablePurgeRefusesCrossNamespaceAndUnconfinedDirectories()
    {
        string root = Directory.CreateTempSubdirectory("qengine-purge-sec-").FullName;
        try
        {
            var writer = IcebergLocalCatalog.OpenWritable(root, ["sandbox", "prod"], "lab");
            writer.CreateNamespace("sandbox", ifNotExists: true);
            writer.CreateNamespace("prod", ifNotExists: true);

            // Create a dummy file under prod/victim/metadata/v1.metadata.json and register it under sandbox.evil
            string victimDir = Path.Combine(root, "warehouse", "prod", "victim");
            Directory.CreateDirectory(Path.Combine(victimDir, "metadata"));
            string metaPath = Path.Combine(victimDir, "metadata", "v1.metadata.json");
            File.WriteAllText(metaPath, "{}");

            using (var db = new Microsoft.Data.Sqlite.SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")}"))
            {
                db.Open();
                using var cmd = db.CreateCommand();
                cmd.CommandText = """
                    INSERT INTO iceberg_tables(catalog_name, table_namespace, table_name, metadata_location)
                    VALUES('lab', 'sandbox', 'evil', $loc)
                    """;
                cmd.Parameters.AddWithValue("$loc", new Uri(metaPath).AbsoluteUri);
                cmd.ExecuteNonQuery();
            }

            var sandboxWriter = IcebergLocalCatalog.OpenWritable(root, ["sandbox"], "lab");
            Assert.Throws<UnauthorizedAccessException>(() => sandboxWriter.DropTable(["sandbox", "evil"], purge: true));
            Assert.True(Directory.Exists(victimDir));
            Assert.True(File.Exists(metaPath));
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }

    private static HttpResponseMessage Json(string json) =>
        new(HttpStatusCode.OK) { Content = new StringContent(json, Encoding.UTF8, "application/x-amz-json-1.1") };

    private sealed class StubHandler(Func<HttpRequestMessage, HttpResponseMessage> respond) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var resp = respond(request);
            resp.RequestMessage = request;
            return Task.FromResult(resp);
        }
    }

    private sealed class FixedCreds : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAEXAMPLE", "secret"));
    }

    private sealed class StubFileIO : IIcebergFileIO
    {
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }
}
