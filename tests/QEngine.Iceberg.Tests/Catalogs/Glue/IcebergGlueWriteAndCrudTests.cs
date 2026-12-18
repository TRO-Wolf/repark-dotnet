using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs.Glue;

public sealed class IcebergGlueWriteAndCrudTests
{
    private const string Account = "123456789012";
    private static readonly DateTimeOffset Now = new(2026, 12, 17, 17, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task GlueDatabaseTableLifecycleVersionIdCasAndReconciliationWorkEndToEnd()
    {
        var emulator = new InMemoryGlueEmulator(Account);
        var s3Store = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        string scratch = Directory.CreateTempSubdirectory("glue-crud-").FullName;
        try
        {
            using var s3Http = new HttpClient(new InMemoryS3Handler(s3Store));
            using var s3 = new IcebergS3FileIO(s3Http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("warehouse", "sales/")], new FixedCreds(), new(scratch) { Clock = new FixedClock() });
            using var glueHttp = new HttpClient(emulator);
            using var glue = IcebergGlueCatalog.Connect(glueHttp, s3, new FixedCreds(),
                new("us-east-1", Account) { Clock = new FixedClock() });

            await glue.CreateDatabaseAsync("sales", "s3://warehouse/sales/", "Sales DB", new Dictionary<string, string> { ["env"] = "test" });
            Assert.True(await glue.DatabaseExistsAsync("sales"));
            var db = await glue.GetDatabaseAsync("sales");
            Assert.Equal("s3://warehouse/sales/", db.LocationUri);
            Assert.Equal("test", db.Parameters["env"]);

            await glue.UpdateDatabaseAsync("sales", "s3://warehouse/sales/", "Updated DB");
            Assert.Equal("Updated DB", (await glue.GetDatabaseAsync("sales")).Description);

            var allDbs = new List<IcebergGlueDatabase>();
            await foreach (var item in glue.ListDatabasesAsync(maxResults: 1)) allDbs.Add(item);
            Assert.Single(allDbs);

            var v1Meta = SampleMetadata("11111111-1111-1111-1111-111111111111", "s3://warehouse/sales/orders", seq: 0);
            string v1Loc = "s3://warehouse/sales/orders/metadata/v1.metadata.json";
            var created = await glue.CreateTableAsync(["sales", "orders"], v1Meta, v1Loc, writerStorage: s3);
            Assert.Equal("1", created.VersionId);
            Assert.Equal(v1Loc, created.Table.MetadataLocation);
            Assert.True(await glue.TableExistsAsync(["sales", "orders"]));

            // Duplicate CreateTable must map AlreadyExistsException to IcebergConflictException.
            await Assert.ThrowsAsync<IcebergConflictException>(async () =>
                await glue.CreateTableAsync(["sales", "orders"], v1Meta, v1Loc));

            var tables = new List<IcebergGlueTableSummary>();
            await foreach (var t in glue.ListTablesAsync("sales")) tables.Add(t);
            Assert.Equal("orders", Assert.Single(tables).Name);

            // Advance with valid VersionId CAS.
            var v2Meta = SampleMetadata("11111111-1111-1111-1111-111111111111", "s3://warehouse/sales/orders", seq: 1, prevMeta: v1Loc);
            string v2Loc = "s3://warehouse/sales/orders/metadata/v2.metadata.json";
            var committed = await glue.CommitMetadataAsync(["sales", "orders"], created, v2Meta, v2Loc, writerStorage: s3);
            Assert.Equal("2", committed.VersionId);
            Assert.Equal(v1Loc, committed.Parameters["previous_metadata_location"]);

            // Stale VersionId CAS must fail with IcebergConflictException.
            var v3Meta = SampleMetadata("11111111-1111-1111-1111-111111111111", "s3://warehouse/sales/orders", seq: 2, prevMeta: v2Loc);
            string v3Loc = "s3://warehouse/sales/orders/metadata/v3.metadata.json";
            await Assert.ThrowsAsync<IcebergConflictException>(async () =>
                await glue.CommitMetadataAsync(["sales", "orders"], created, v3Meta, v3Loc));

            // Commit v3 on top of v2, then reconcile v2 (simulating lost ack after another writer advanced head).
            _ = await glue.CommitMetadataAsync(["sales", "orders"], committed, v3Meta, v3Loc, writerStorage: s3);
            Assert.True(await glue.ReconcileCommitAsync(["sales", "orders"], "11111111-1111-1111-1111-111111111111", v2Loc));
            Assert.False(await glue.ReconcileCommitAsync(["sales", "orders"], "11111111-1111-1111-1111-111111111111", "s3://warehouse/sales/orders/metadata/never.metadata.json"));

            var versions = await glue.GetTableVersionsAsync(["sales", "orders"]);
            Assert.Equal(3, versions.Count);

            await glue.DeleteTableAsync(["sales", "orders"]);
            Assert.False(await glue.TableExistsAsync(["sales", "orders"]));
            await glue.DeleteDatabaseAsync("sales");
            Assert.False(await glue.DatabaseExistsAsync("sales"));
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task GlueRetriesTransientReadThrottlingNeverRetriesUpdateTable()
    {
        int getCalls = 0, updateCalls = 0;
        var v1Meta = SampleMetadata("22222222-2222-2222-2222-222222222222", "s3://warehouse/db/t", seq: 0);
        var handler = new StubHandler(req =>
        {
            string target = req.Headers.GetValues("X-Amz-Target").Single();
            if (target == "AWSGlue.GetDatabase")
            {
                if (++getCalls == 1)
                    return new(HttpStatusCode.BadRequest)
                    {
                        Content = new StringContent("""{"__type":"com.amazonaws.glue#ThrottlingException","Message":"Rate exceeded"}""", Encoding.UTF8, "application/x-amz-json-1.1")
                    };
                return new(HttpStatusCode.OK)
                {
                    Content = new StringContent("""{"Database":{"Name":"db"}}""", Encoding.UTF8, "application/x-amz-json-1.1")
                };
            }
            if (target == "AWSGlue.UpdateTable")
            {
                updateCalls++;
                return new(HttpStatusCode.ServiceUnavailable)
                {
                    Content = new StringContent("""{"__type":"com.amazonaws.glue#InternalServiceException"}""", Encoding.UTF8, "application/x-amz-json-1.1")
                };
            }
            throw new InvalidOperationException(target);
        });

        using var http = new HttpClient(handler);
        using var files = new StubFileIO(JsonSerializer.SerializeToUtf8Bytes(v1Meta.RawJson));
        using var glue = IcebergGlueCatalog.Connect(http, files, new FixedCreds(),
            new("us-east-1", Account) { MaxRetries = 2, RetryDelay = TimeSpan.FromMilliseconds(1), Clock = new FixedClock() });

        var db = await glue.GetDatabaseAsync("db");
        Assert.Equal("db", db.Name);
        Assert.Equal(2, getCalls);

        var table = IcebergTable.FromInline(files, "s3://warehouse/db/t/metadata/v1.metadata.json",
            JsonSerializer.SerializeToUtf8Bytes(v1Meta.RawJson), v1Meta);
        var prior = new IcebergGlueTableRecord(table, "1", new Dictionary<string, string>());
        await Assert.ThrowsAsync<HttpRequestException>(async () =>
            await glue.CommitMetadataAsync(["db", "t"], prior, v1Meta, "s3://warehouse/db/t/metadata/v2.metadata.json"));
        Assert.Equal(1, updateCalls);
    }

    [Fact]
    public void GlueTypeStringMapsPrimitiveAndNestedIcebergTypes()
    {
        var schema = new IcebergSchemaReader().Read(JsonDocument.Parse("""
        {
          "type": "struct", "schema-id": 0,
          "fields": [
            {"id": 1, "name": "a", "required": true, "type": "long"},
            {"id": 2, "name": "b", "required": false, "type": "decimal(12, 2)"},
            {"id": 3, "name": "c", "required": false, "type": {"type": "list", "element-id": 4, "element-required": false, "element": "string"}},
            {"id": 5, "name": "d", "required": false, "type": {"type": "map", "key-id": 6, "key": "string", "value-id": 7, "value-required": false, "value": "int"}}
          ]
        }
        """).RootElement);
        Assert.Equal("bigint", IcebergGlueCatalog.GlueTypeString(schema.Fields[0].Type));
        Assert.Equal("decimal(12,2)", IcebergGlueCatalog.GlueTypeString(schema.Fields[1].Type));
        Assert.Equal("array<string>", IcebergGlueCatalog.GlueTypeString(schema.Fields[2].Type));
        Assert.Equal("map<string,int>", IcebergGlueCatalog.GlueTypeString(schema.Fields[3].Type));
    }

    [Fact]
    public async Task GlueUpdateTablePreservesNonIcebergAttributesAndOmitsNullColumnComment()
    {
        var v1Meta = SampleMetadata("55555555-5555-5555-5555-555555555555", "s3://warehouse/sales/orders", seq: 0);
        var v2Meta = SampleMetadata("55555555-5555-5555-5555-555555555555", "s3://warehouse/sales/orders", seq: 1,
            prevMeta: "s3://warehouse/sales/orders/metadata/v1.metadata.json");
        JsonObject? capturedUpdateInput = null;
        string currentMetaLoc = "s3://warehouse/sales/orders/metadata/v1.metadata.json";
        int version = 1;

        var handler = new StubHandler(req =>
        {
            string target = req.Headers.GetValues("X-Amz-Target").Single();
            if (target == "AWSGlue.GetTable")
            {
                return new(HttpStatusCode.OK)
                {
                    Content = new StringContent(new JsonObject
                    {
                        ["Table"] = new JsonObject
                        {
                            ["CatalogId"] = Account,
                            ["DatabaseName"] = "sales",
                            ["Name"] = "orders",
                            ["VersionId"] = version.ToString(),
                            ["TableType"] = "EXTERNAL_TABLE",
                            ["Description"] = "Core orders table",
                            ["Owner"] = "data-platform",
                            ["Retention"] = 30,
                            ["PartitionKeys"] = new JsonArray(new JsonObject { ["Name"] = "dt", ["Type"] = "string" }),
                            ["Parameters"] = new JsonObject { ["table_type"] = "ICEBERG", ["metadata_location"] = currentMetaLoc },
                            ["StorageDescriptor"] = new JsonObject
                            {
                                ["Location"] = "s3://warehouse/sales/orders",
                                ["InputFormat"] = "org.apache.hadoop.mapred.FileInputFormat",
                                ["OutputFormat"] = "org.apache.hadoop.mapred.FileOutputFormat",
                                ["SerdeInfo"] = new JsonObject { ["SerializationLibrary"] = "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe" },
                                ["Parameters"] = new JsonObject { ["custom.sd"] = "keep-me" }
                            }
                        }
                    }.ToJsonString(), Encoding.UTF8, "application/x-amz-json-1.1")
                };
            }
            if (target == "AWSGlue.UpdateTable")
            {
                var body = JsonNode.Parse(req.Content!.ReadAsStringAsync().GetAwaiter().GetResult())!.AsObject();
                capturedUpdateInput = (JsonObject)body["TableInput"]!.DeepClone();
                currentMetaLoc = capturedUpdateInput["Parameters"]!["metadata_location"]!.GetValue<string>();
                version++;
                return new(HttpStatusCode.OK) { Content = new StringContent("{}", Encoding.UTF8, "application/x-amz-json-1.1") };
            }
            throw new InvalidOperationException(target);
        });

        using var http = new HttpClient(handler);
        using var files = new StubFileIO(JsonSerializer.SerializeToUtf8Bytes(v1Meta.RawJson));
        using var glue = IcebergGlueCatalog.Connect(http, files, new FixedCreds(), new("us-east-1", Account) { Clock = new FixedClock() });

        var loaded = await glue.LoadTableRecordAsync(["sales", "orders"]);
        _ = await glue.CommitMetadataAsync(["sales", "orders"], loaded, v2Meta, "s3://warehouse/sales/orders/metadata/v2.metadata.json");

        Assert.NotNull(capturedUpdateInput);
        Assert.Equal("Core orders table", capturedUpdateInput!["Description"]!.GetValue<string>());
        Assert.Equal("data-platform", capturedUpdateInput["Owner"]!.GetValue<string>());
        Assert.Equal(30, capturedUpdateInput["Retention"]!.GetValue<int>());
        Assert.Equal("dt", capturedUpdateInput["PartitionKeys"]![0]!["Name"]!.GetValue<string>());
        var sd = capturedUpdateInput["StorageDescriptor"]!.AsObject();
        Assert.Equal("org.apache.hadoop.mapred.FileInputFormat", sd["InputFormat"]!.GetValue<string>());
        Assert.Equal("org.apache.hadoop.mapred.FileOutputFormat", sd["OutputFormat"]!.GetValue<string>());
        Assert.Equal("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe", sd["SerdeInfo"]!["SerializationLibrary"]!.GetValue<string>());
        Assert.Equal("keep-me", sd["Parameters"]!["custom.sd"]!.GetValue<string>());
        var cols = sd["Columns"]!.AsArray();
        Assert.False(cols[0]!.AsObject().ContainsKey("Comment"));
        Assert.Equal("Order total", cols[1]!["Comment"]!.GetValue<string>());
    }

    [Fact]
    public async Task ReconcileCommitPaginatesTableVersionsAndThrowsUnknownWhenTruncated()
    {
        var headMeta = SampleMetadata("66666666-6666-6666-6666-666666666666", "s3://warehouse/sales/orders", seq: 4);
        var pages = new[]
        {
            ("s3://warehouse/sales/orders/metadata/v4.metadata.json", (string?)"p2"),
            ("s3://warehouse/sales/orders/metadata/v3.metadata.json", (string?)"p3"),
            ("s3://warehouse/sales/orders/metadata/v2.metadata.json", (string?)null)
        };
        var handler = new StubHandler(req =>
        {
            string target = req.Headers.GetValues("X-Amz-Target").Single();
            var body = JsonNode.Parse(req.Content!.ReadAsStringAsync().GetAwaiter().GetResult())!.AsObject();
            if (target == "AWSGlue.GetTable")
            {
                return new(HttpStatusCode.OK)
                {
                    Content = new StringContent(new JsonObject
                    {
                        ["Table"] = new JsonObject
                        {
                            ["CatalogId"] = Account, ["DatabaseName"] = "sales", ["Name"] = "orders", ["VersionId"] = "4",
                            ["Parameters"] = new JsonObject { ["table_type"] = "ICEBERG", ["metadata_location"] = "s3://warehouse/sales/orders/metadata/v4.metadata.json" }
                        }
                    }.ToJsonString(), Encoding.UTF8, "application/x-amz-json-1.1")
                };
            }
            if (target == "AWSGlue.GetTableVersions")
            {
                int idx = body["NextToken"]?.GetValue<string>() switch { null => 0, "p2" => 1, "p3" => 2, _ => throw new InvalidOperationException() };
                var (loc, next) = pages[idx];
                var resp = new JsonObject
                {
                    ["TableVersions"] = new JsonArray(new JsonObject
                    {
                        ["VersionId"] = (4 - idx).ToString(),
                        ["Table"] = new JsonObject { ["Parameters"] = new JsonObject { ["metadata_location"] = loc } }
                    })
                };
                if (next is not null) resp["NextToken"] = next;
                return new(HttpStatusCode.OK) { Content = new StringContent(resp.ToJsonString(), Encoding.UTF8, "application/x-amz-json-1.1") };
            }
            throw new InvalidOperationException(target);
        });

        using var http = new HttpClient(handler);
        using var files = new StubFileIO(JsonSerializer.SerializeToUtf8Bytes(headMeta.RawJson));
        using var glueFull = IcebergGlueCatalog.Connect(http, files, new FixedCreds(), new("us-east-1", Account) { MaxPages = 5, Clock = new FixedClock() });
        Assert.True(await glueFull.ReconcileCommitAsync(["sales", "orders"], "66666666-6666-6666-6666-666666666666", "s3://warehouse/sales/orders/metadata/v2.metadata.json"));
        Assert.False(await glueFull.ReconcileCommitAsync(["sales", "orders"], "66666666-6666-6666-6666-666666666666", "s3://warehouse/sales/orders/metadata/missing.metadata.json"));

        using var glueTruncated = IcebergGlueCatalog.Connect(http, files, new FixedCreds(), new("us-east-1", Account) { MaxPages = 2, Clock = new FixedClock() });
        await Assert.ThrowsAsync<IcebergCommitUnknownException>(async () =>
            await glueTruncated.ReconcileCommitAsync(["sales", "orders"], "66666666-6666-6666-6666-666666666666", "s3://warehouse/sales/orders/metadata/v2.metadata.json"));
    }

    private static IcebergTableMetadata SampleMetadata(string uuid, string location, long seq, string? prevMeta = null)
    {
        var log = new JsonArray();
        if (prevMeta is not null) log.Add(new JsonObject { ["timestamp-ms"] = 1700000000000, ["metadata-file"] = prevMeta });
        var root = new JsonObject
        {
            ["format-version"] = 2,
            ["table-uuid"] = uuid,
            ["location"] = location,
            ["last-sequence-number"] = seq,
            ["last-updated-ms"] = 1700000000000 + seq,
            ["last-column-id"] = 2,
            ["schemas"] = new JsonArray(new JsonObject
            {
                ["type"] = "struct",
                ["schema-id"] = 0,
                ["fields"] = new JsonArray(
                    new JsonObject { ["id"] = 1, ["name"] = "id", ["required"] = true, ["type"] = "long" },
                    new JsonObject { ["id"] = 2, ["name"] = "amount", ["required"] = false, ["type"] = "decimal(10, 2)", ["doc"] = "Order total" })
            }),
            ["current-schema-id"] = 0,
            ["partition-specs"] = new JsonArray(new JsonObject { ["spec-id"] = 0, ["fields"] = new JsonArray() }),
            ["default-spec-id"] = 0,
            ["last-partition-id"] = 999,
            ["sort-orders"] = new JsonArray(new JsonObject { ["order-id"] = 0, ["fields"] = new JsonArray() }),
            ["default-sort-order-id"] = 0,
            ["properties"] = new JsonObject(),
            ["metadata-log"] = log
        };
        return IcebergTableMetadata.Parse(JsonSerializer.SerializeToUtf8Bytes(root));
    }

    private sealed class FixedClock : TimeProvider { public override DateTimeOffset GetUtcNow() => Now; }
    private sealed class FixedCreds : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAGLUE", "glue-secret", "glue-tok", Now.AddHours(1)));
    }
    private sealed class StubFileIO(byte[] data) : IIcebergFileIO, IDisposable
    {
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken ct = default) =>
            ValueTask.FromResult<Stream>(new MemoryStream(data, writable: false));
        public void Dispose() { }
    }
    private sealed class StubHandler(Func<HttpRequestMessage, HttpResponseMessage> respond) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            var r = respond(request); r.RequestMessage = request; return Task.FromResult(r);
        }
    }

    private sealed class InMemoryS3Handler(Dictionary<string, byte[]> objects) : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            string key = request.RequestUri!.AbsolutePath.TrimStart('/');
            if (request.Method == HttpMethod.Put)
            {
                if (request.Headers.IfNoneMatch.ToString() == "*" && objects.ContainsKey(key))
                    return Resp(request, HttpStatusCode.PreconditionFailed, []);
                objects[key] = await request.Content!.ReadAsByteArrayAsync(ct);
                var ok = Resp(request, HttpStatusCode.OK, []);
                ok.Headers.ETag = new EntityTagHeaderValue($"\"e{objects.Count}\"");
                return ok;
            }
            if (!objects.TryGetValue(key, out byte[]? data)) return Resp(request, HttpStatusCode.NotFound, []);
            if (request.Method == HttpMethod.Head)
            {
                var head = Resp(request, HttpStatusCode.OK, []);
                head.Content.Headers.ContentLength = data.Length;
                head.Headers.ETag = new EntityTagHeaderValue("\"e1\"");
                return head;
            }
            var range = request.Headers.Range!.Ranges.Single();
            int from = (int)range.From!.Value, to = (int)range.To!.Value;
            byte[] slice = data[from..(to + 1)];
            var part = Resp(request, HttpStatusCode.PartialContent, slice);
            part.Content.Headers.ContentRange = new ContentRangeHeaderValue(from, to, data.Length);
            part.Content.Headers.ContentLength = slice.Length;
            part.Headers.ETag = new EntityTagHeaderValue("\"e1\"");
            return part;
        }
        private static HttpResponseMessage Resp(HttpRequestMessage req, HttpStatusCode status, byte[] body) =>
            new(status) { RequestMessage = req, Content = new ByteArrayContent(body) };
    }

    private sealed class InMemoryGlueEmulator(string account) : HttpMessageHandler
    {
        private readonly Dictionary<string, JsonObject> databases = new(StringComparer.Ordinal);
        private readonly Dictionary<(string Db, string Name), List<JsonObject>> tables = new();

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken ct)
        {
            string target = request.Headers.GetValues("X-Amz-Target").Single();
            var body = JsonNode.Parse(await request.Content!.ReadAsStringAsync(ct))!.AsObject();
            Assert.Equal(account, body["CatalogId"]!.GetValue<string>());
            return target switch
            {
                "AWSGlue.CreateDatabase" => CreateDatabase(request, body),
                "AWSGlue.UpdateDatabase" => UpdateDatabase(request, body),
                "AWSGlue.GetDatabase" => GetDatabase(request, body),
                "AWSGlue.GetDatabases" => GetDatabases(request, body),
                "AWSGlue.DeleteDatabase" => DeleteDatabase(request, body),
                "AWSGlue.CreateTable" => CreateTable(request, body),
                "AWSGlue.GetTable" => GetTable(request, body),
                "AWSGlue.GetTables" => GetTables(request, body),
                "AWSGlue.UpdateTable" => UpdateTable(request, body),
                "AWSGlue.GetTableVersions" => GetTableVersions(request, body),
                "AWSGlue.DeleteTable" => DeleteTable(request, body),
                _ => throw new InvalidOperationException(target)
            };
        }

        private HttpResponseMessage CreateDatabase(HttpRequestMessage req, JsonObject body)
        {
            var input = (JsonObject)body["DatabaseInput"]!.DeepClone();
            string name = input["Name"]!.GetValue<string>();
            if (!databases.TryAdd(name, input)) return Err(req, "AlreadyExistsException");
            return Ok(req, "{}");
        }
        private HttpResponseMessage UpdateDatabase(HttpRequestMessage req, JsonObject body)
        {
            string name = body["Name"]!.GetValue<string>();
            if (!databases.ContainsKey(name)) return Err(req, "EntityNotFoundException");
            databases[name] = (JsonObject)body["DatabaseInput"]!.DeepClone();
            return Ok(req, "{}");
        }
        private HttpResponseMessage GetDatabase(HttpRequestMessage req, JsonObject body)
        {
            string name = body["Name"]!.GetValue<string>();
            if (!databases.TryGetValue(name, out var db)) return Err(req, "EntityNotFoundException");
            return Ok(req, new JsonObject { ["Database"] = db.DeepClone() }.ToJsonString());
        }
        private HttpResponseMessage GetDatabases(HttpRequestMessage req, JsonObject body)
        {
            int offset = body["NextToken"] is { } tok ? int.Parse(tok.GetValue<string>()) : 0;
            int max = body["MaxResults"] is { } m ? m.GetValue<int>() : 100;
            var ordered = databases.Values.Skip(offset).Take(max).Select(d => d.DeepClone()).ToArray();
            var res = new JsonObject { ["DatabaseList"] = new JsonArray(ordered) };
            if (offset + ordered.Length < databases.Count) res["NextToken"] = (offset + ordered.Length).ToString();
            return Ok(req, res.ToJsonString());
        }
        private HttpResponseMessage DeleteDatabase(HttpRequestMessage req, JsonObject body)
        {
            string name = body["Name"]!.GetValue<string>();
            return databases.Remove(name) ? Ok(req, "{}") : Err(req, "EntityNotFoundException");
        }
        private HttpResponseMessage CreateTable(HttpRequestMessage req, JsonObject body)
        {
            string db = body["DatabaseName"]!.GetValue<string>();
            if (!databases.ContainsKey(db)) return Err(req, "EntityNotFoundException");
            var input = (JsonObject)body["TableInput"]!.DeepClone();
            string name = input["Name"]!.GetValue<string>();
            if (tables.ContainsKey((db, name))) return Err(req, "AlreadyExistsException");
            input["CatalogId"] = account;
            input["DatabaseName"] = db;
            input["VersionId"] = "1";
            tables[(db, name)] = [input];
            return Ok(req, "{}");
        }
        private HttpResponseMessage GetTable(HttpRequestMessage req, JsonObject body)
        {
            var key = (body["DatabaseName"]!.GetValue<string>(), body["Name"]!.GetValue<string>());
            if (!tables.TryGetValue(key, out var list)) return Err(req, "EntityNotFoundException");
            return Ok(req, new JsonObject { ["Table"] = list[^1].DeepClone() }.ToJsonString());
        }
        private HttpResponseMessage GetTables(HttpRequestMessage req, JsonObject body)
        {
            string db = body["DatabaseName"]!.GetValue<string>();
            var list = tables.Where(kv => kv.Key.Db == db).Select(kv => kv.Value[^1].DeepClone()).ToArray();
            return Ok(req, new JsonObject { ["TableList"] = new JsonArray(list) }.ToJsonString());
        }
        private HttpResponseMessage UpdateTable(HttpRequestMessage req, JsonObject body)
        {
            var input = (JsonObject)body["TableInput"]!.DeepClone();
            var key = (body["DatabaseName"]!.GetValue<string>(), input["Name"]!.GetValue<string>());
            if (!tables.TryGetValue(key, out var list)) return Err(req, "EntityNotFoundException");
            string currentVersion = list[^1]["VersionId"]!.GetValue<string>();
            if (body["VersionId"]?.GetValue<string>() != currentVersion) return Err(req, "ConcurrentModificationException");
            input["CatalogId"] = account;
            input["DatabaseName"] = key.Item1;
            input["VersionId"] = (list.Count + 1).ToString();
            list.Add(input);
            return Ok(req, "{}");
        }
        private HttpResponseMessage GetTableVersions(HttpRequestMessage req, JsonObject body)
        {
            var key = (body["DatabaseName"]!.GetValue<string>(), body["TableName"]!.GetValue<string>());
            if (!tables.TryGetValue(key, out var list)) return Err(req, "EntityNotFoundException");
            var arr = new JsonArray(list.Select(v => (JsonNode)new JsonObject
            {
                ["VersionId"] = v["VersionId"]!.GetValue<string>(),
                ["Table"] = v.DeepClone()
            }).ToArray());
            return Ok(req, new JsonObject { ["TableVersions"] = arr }.ToJsonString());
        }
        private HttpResponseMessage DeleteTable(HttpRequestMessage req, JsonObject body)
        {
            var key = (body["DatabaseName"]!.GetValue<string>(), body["Name"]!.GetValue<string>());
            return tables.Remove(key) ? Ok(req, "{}") : Err(req, "EntityNotFoundException");
        }
        private static HttpResponseMessage Ok(HttpRequestMessage req, string json) =>
            new(HttpStatusCode.OK) { RequestMessage = req, Content = new StringContent(json, Encoding.UTF8, "application/x-amz-json-1.1") };
        private static HttpResponseMessage Err(HttpRequestMessage req, string type) =>
            new(HttpStatusCode.BadRequest) { RequestMessage = req, Content = new StringContent($"{{\"__type\":\"com.amazonaws.glue#{type}\"}}", Encoding.UTF8, "application/x-amz-json-1.1") };
    }
}
