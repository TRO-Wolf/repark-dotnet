using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Xml.Linq;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs;

[Collection("Remote S3 settings")]
public sealed class Wave2StreamingS3GlueAndCommitRetryTests
{
    private const string TableUuid = "44444444-4444-4444-4444-444444444444";

    [Fact]
    public async Task ParallelMultipartUploadsConcurrentlyAndReassemblesExactPayload()
    {
        var receivedParts = new ConcurrentDictionary<int, byte[]>();
        var partChecksums = new ConcurrentDictionary<int, string>();
        int inflight = 0, maxInflight = 0;

        var handler = new AsyncStubHandler(async (req, ct) =>
        {
            string query = req.RequestUri!.Query;
            if (req.Method == HttpMethod.Post && query.Contains("uploads"))
                return new(HttpStatusCode.OK)
                {
                    RequestMessage = req,
                    Content = new StringContent("<InitiateMultipartUploadResult><UploadId>up-par</UploadId></InitiateMultipartUploadResult>", Encoding.UTF8, "application/xml")
                };
            if (req.Method == HttpMethod.Put && query.Contains("partNumber="))
            {
                int now = Interlocked.Increment(ref inflight);
                int prev;
                do { prev = maxInflight; } while (now > prev && Interlocked.CompareExchange(ref maxInflight, now, prev) != prev);
                try
                {
                    await Task.Delay(25, ct);
                    int part = int.Parse(query.Split("partNumber=")[1].Split('&')[0]);
                    byte[] body = await req.Content!.ReadAsByteArrayAsync(ct);
                    string checksum = Convert.ToBase64String(SHA256.HashData(body));
                    Assert.Equal(checksum, req.Headers.GetValues("x-amz-checksum-sha256").Single());
                    receivedParts[part] = body;
                    partChecksums[part] = checksum;
                    var resp = new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = req };
                    resp.Headers.ETag = new EntityTagHeaderValue($"\"p{part}\"");
                    return resp;
                }
                finally { Interlocked.Decrement(ref inflight); }
            }
            if (req.Method == HttpMethod.Post && query.Contains("uploadId=up-par"))
            {
                byte[] xmlBytes = await req.Content!.ReadAsByteArrayAsync(ct);
                var xml = XElement.Parse(Encoding.UTF8.GetString(xmlBytes));
                var partEls = xml.Elements("Part").ToArray();
                Assert.Equal(6, partEls.Length);
                foreach (var p in partEls)
                {
                    int num = int.Parse(p.Element("PartNumber")!.Value);
                    Assert.Equal(partChecksums[num], p.Element("ChecksumSHA256")!.Value);
                }
                return new(HttpStatusCode.OK)
                {
                    RequestMessage = req,
                    Content = new StringContent("<CompleteMultipartUploadResult><ETag>\"final-6\"</ETag></CompleteMultipartUploadResult>", Encoding.UTF8, "application/xml")
                };
            }
            throw new InvalidOperationException($"Unexpected {req.Method} {req.RequestUri}");
        });

        string scratch = Directory.CreateTempSubdirectory("wave2-mp-").FullName;
        string source = Path.Combine(scratch, "big.parquet");
        byte[] payload = new byte[12_000];
        RandomNumberGenerator.Fill(payload);
        await File.WriteAllBytesAsync(source, payload);
        try
        {
            using var http = new HttpClient(handler);
            using var io = new IcebergS3FileIO(http, new("http://127.0.0.1:9000/"), "us-east-1",
                [new("warehouse", "tbl/")], new FixedCreds(), new(scratch)
                {
                    Clock = new FixedClock(),
                    MaxRetries = 0,
                    MaxConcurrentRequests = 4,
                    MultipartThresholdBytes = 2048,
                    MultipartPartBytes = 2048
                });
            await io.PutNewAsync("s3://warehouse/tbl/big.parquet", source, CancellationToken.None);
            Assert.True(maxInflight >= 2, $"Expected concurrent multipart uploads, observed maxInflight={maxInflight}.");
            byte[] reassembled = receivedParts.OrderBy(kv => kv.Key).SelectMany(kv => kv.Value).ToArray();
            Assert.Equal(payload, reassembled);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task ProjectedSparseReadUsesDownloadedBytesNotLogicalObjectLength()
    {
        if (OperatingSystem.IsWindows()) return;
        // 300 KiB logical Parquet-like object, but MaxStagedObjectBytes is 96 KiB; projecting 64 KiB tail + 2 KiB range (~66 KiB) must succeed!
        byte[] blob = new byte[300 * 1024];
        RandomNumberGenerator.Fill(blob);
        "PAR1"u8.CopyTo(blob.AsSpan(0, 4));
        System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(blob.AsSpan(blob.Length - 8, 4), 128);
        "PAR1"u8.CopyTo(blob.AsSpan(blob.Length - 4, 4));
        string etag = "\"sparse-etag\"";
        var handler = new AsyncStubHandler((req, _) =>
        {
            if (req.Method == HttpMethod.Head)
            {
                var h = new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = req, Content = new ByteArrayContent([]) };
                h.Content.Headers.ContentLength = blob.Length;
                h.Headers.ETag = new EntityTagHeaderValue(etag);
                return Task.FromResult(h);
            }
            var range = req.Headers.Range!.Ranges.Single();
            int from = (int)range.From!.Value, to = (int)range.To!.Value;
            byte[] slice = blob[from..(to + 1)];
            var r = new HttpResponseMessage(HttpStatusCode.PartialContent) { RequestMessage = req, Content = new ByteArrayContent(slice) };
            r.Content.Headers.ContentRange = new ContentRangeHeaderValue(from, to, blob.Length);
            r.Content.Headers.ContentLength = slice.Length;
            r.Headers.ETag = new EntityTagHeaderValue(etag);
            return Task.FromResult(r);
        });

        string scratch = Directory.CreateTempSubdirectory("wave2-sparse-").FullName;
        try
        {
            using var http = new HttpClient(handler);
            using var io = new IcebergS3FileIO(http, new("http://127.0.0.1:9000/"), "us-east-1",
                [new("warehouse", "tbl/")], new FixedCreds(), new(scratch)
                {
                    Clock = new FixedClock(),
                    MaxRetries = 0,
                    MaxStagedObjectBytes = 96 * 1024,
                    MaxScratchBytes = 128 * 1024
                });
            var identity = new IcebergS3ObjectIdentity("s3://warehouse/tbl/wide.parquet", blob.Length, etag, null);
            var plan = new IcebergSparseReadPlan([new(0, 4), new(1024, 2048)], new HashSet<int> { 0 });
            using var staged = (await io.StageProjectedAsync(identity, (_, _) => plan, CancellationToken.None)).File;
            Assert.Equal(blob.Length, new FileInfo(staged.Path).Length);
            Assert.True(io.ReservedScratchBytes <= 96 * 1024);
            byte[] check = new byte[2048];
            using var fs = File.OpenRead(staged.Path);
            fs.Position = 1024;
            fs.ReadExactly(check);
            Assert.Equal(blob.AsSpan(1024, 2048).ToArray(), check);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task PuffinDeletionVectorRangeReadsThroughMappedFileIO()
    {
        var positions = new Roaring64Bitmap();
        positions.Add(0); positions.Add(3); positions.Add(7); positions.Add(42);
        using var ms = new MemoryStream();
        var entries = await IcebergDeletionVector.WritePuffinAsync(ms, "s3://logical/tbl/data/dv.puffin",
            [new("s3://logical/tbl/data/f1.parquet", positions)], snapshotId: 100, sequenceNumber: 1);
        byte[] puffinBytes = ms.ToArray();
        var entry = Assert.Single(entries);

        var rangesSeen = new List<(long From, long To)>();
        var handler = new AsyncStubHandler((req, _) =>
        {
            string etag = "\"puffin-etag\"";
            if (req.Method == HttpMethod.Head)
            {
                var h = new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = req, Content = new ByteArrayContent([]) };
                h.Content.Headers.ContentLength = puffinBytes.Length;
                h.Headers.ETag = new EntityTagHeaderValue(etag);
                return Task.FromResult(h);
            }
            var range = req.Headers.Range!.Ranges.Single();
            long from = range.From!.Value, to = range.To!.Value;
            rangesSeen.Add((from, to));
            byte[] slice = puffinBytes[(int)from..((int)to + 1)];
            var r = new HttpResponseMessage(HttpStatusCode.PartialContent) { RequestMessage = req, Content = new ByteArrayContent(slice) };
            r.Content.Headers.ContentRange = new ContentRangeHeaderValue(from, to, puffinBytes.Length);
            r.Content.Headers.ContentLength = slice.Length;
            r.Headers.ETag = new EntityTagHeaderValue(etag);
            return Task.FromResult(r);
        });

        string scratch = Directory.CreateTempSubdirectory("wave2-dv-").FullName;
        try
        {
            using var http = new HttpClient(handler);
            using var s3 = new IcebergS3FileIO(http, new("http://127.0.0.1:9000/"), "us-east-1",
                [new("phys-bucket", "mapped/")], new FixedCreds(), new(scratch) { Clock = new FixedClock(), MaxRetries = 0 });
            var mapped = new IcebergMappedFileIO(s3, "s3://logical/tbl/", "s3://phys-bucket/mapped/");
            Assert.IsAssignableFrom<IIcebergRangeFileIO>(mapped);

            var read = await IcebergDeletionVector.ReadSliceAsync(mapped, "s3://logical/tbl/data/dv.puffin",
                entry.ContentOffset!.Value, entry.ContentSizeInBytes!.Value, cancellationToken: CancellationToken.None);
            Assert.Equal(4, read.Count);
            Assert.True(read.Contains(0) && read.Contains(3) && read.Contains(7) && read.Contains(42) && !read.Contains(1));
            // Range-read fetched the DV slice directly without staging the full Puffin object into scratch.
            Assert.Single(rangesSeen);
            Assert.Equal((entry.ContentOffset.Value, entry.ContentOffset.Value + entry.ContentSizeInBytes.Value - 1), rangesSeen[0]);
            Assert.Empty(Directory.EnumerateFiles(scratch));
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task GlueCatalogPreservesUnknownFieldsAthenaTypesMetadataLogFederatedIdAndPagination()
    {
        Assert.True(IcebergGlueCatalog.IsValidCatalogId("self"));
        Assert.True(IcebergGlueCatalog.IsValidCatalogId("123456789012"));
        Assert.True(IcebergGlueCatalog.IsValidCatalogId("123456789012:s3tablescatalog/my-bucket"));
        Assert.False(IcebergGlueCatalog.IsValidCatalogId("bad:catalog"));

        var objects = new ConcurrentDictionary<string, byte[]>(StringComparer.Ordinal);
        JsonObject? lastUpdateTableInput = null;
        JsonObject? lastUpdateDatabaseInput = null;
        string? seenCatalogId = null;

        var s3Handler = new AsyncStubHandler(async (req, ct) =>
        {
            string key = req.RequestUri!.AbsolutePath.TrimStart('/');
            if (req.Method == HttpMethod.Put)
            {
                byte[] body = await req.Content!.ReadAsByteArrayAsync(ct);
                objects[key] = body;
                var ok = new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = req };
                ok.Headers.ETag = new EntityTagHeaderValue($"\"{Convert.ToHexStringLower(SHA256.HashData(body))[..16]}\"");
                return ok;
            }
            if (!objects.TryGetValue(key, out var data)) return new(HttpStatusCode.NotFound) { RequestMessage = req };
            string etag = $"\"{Convert.ToHexStringLower(SHA256.HashData(data))[..16]}\"";
            if (req.Method == HttpMethod.Head)
            {
                var h = new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = req, Content = new ByteArrayContent([]) };
                h.Content.Headers.ContentLength = data.Length;
                h.Headers.ETag = new EntityTagHeaderValue(etag);
                return h;
            }
            var range = req.Headers.Range!.Ranges.Single();
            int from = (int)range.From!.Value, to = (int)range.To!.Value;
            byte[] slice = data[from..(to + 1)];
            var r = new HttpResponseMessage(HttpStatusCode.PartialContent) { RequestMessage = req, Content = new ByteArrayContent(slice) };
            r.Content.Headers.ContentRange = new ContentRangeHeaderValue(from, to, data.Length);
            r.Content.Headers.ContentLength = slice.Length;
            r.Headers.ETag = new EntityTagHeaderValue(etag);
            return r;
        });

        string v0Loc = "s3://warehouse/sales/events/metadata/00000-init.metadata.json";
        string schemaJson = """
            {
              "type":"struct","schema-id":0,
              "fields":[
                {"id":1,"name":"id","required":true,"type":"long"},
                {"id":2,"name":"ts_ns","required":false,"type":"timestamp_ns"},
                {"id":3,"name":"tz_ns","required":false,"type":"timestamptz_ns"},
                {"id":4,"name":"unk","required":false,"type":"unknown"}
              ]
            }
            """;
        var initialMeta = IcebergGlueCatalog.CreateInitialMetadata("s3://warehouse/sales/events", schemaJson, null, 3,
            new Dictionary<string, string> { ["comment"] = "Athena visible description", ["write.metadata.previous-versions-max"] = "2", ["custom.prop"] = "v1" });
        objects["warehouse/sales/events/metadata/00000-init.metadata.json"] = JsonSerializer.SerializeToUtf8Bytes(initialMeta.RawJson);

        JsonObject storedTable = new()
        {
            ["CatalogId"] = "123456789012:s3tablescatalog",
            ["DatabaseName"] = "sales",
            ["Name"] = "events",
            ["VersionId"] = "1",
            ["Owner"] = "data-eng",
            ["TableType"] = "EXTERNAL_TABLE",
            ["Retention"] = 7,
            ["Parameters"] = new JsonObject
            {
                ["table_type"] = "ICEBERG",
                ["metadata_location"] = v0Loc,
                ["lf.custom.tag"] = "keep-me"
            },
            ["StorageDescriptor"] = new JsonObject
            {
                ["Location"] = "s3://warehouse/sales/events",
                ["AdditionalLocations"] = new JsonArray("s3://warehouse/sales/events/extra")
            }
        };

        var glueHandler = new AsyncStubHandler(async (req, ct) =>
        {
            string target = req.Headers.GetValues("X-Amz-Target").Single();
            var body = JsonNode.Parse(await req.Content!.ReadAsStringAsync(ct))!.AsObject();
            seenCatalogId = body["CatalogId"]?.GetValue<string>();
            switch (target)
            {
                case "AWSGlue.GetTable":
                    return GlueOk(req, new JsonObject { ["Table"] = storedTable.DeepClone() }.ToJsonString());
                case "AWSGlue.UpdateTable":
                    lastUpdateTableInput = (JsonObject)body["TableInput"]!.DeepClone();
                    storedTable = (JsonObject)lastUpdateTableInput.DeepClone();
                    storedTable["VersionId"] = "2";
                    return GlueOk(req, "{}");
                case "AWSGlue.GetDatabase":
                    return GlueOk(req, new JsonObject
                    {
                        ["Database"] = new JsonObject
                        {
                            ["Name"] = "sales",
                            ["LocationUri"] = "s3://warehouse/sales",
                            ["CreateTableDefaultPermissions"] = new JsonArray(new JsonObject { ["Permissions"] = new JsonArray("ALL") }),
                            ["Parameters"] = new JsonObject { ["existing"] = "yes" }
                        }
                    }.ToJsonString());
                case "AWSGlue.UpdateDatabase":
                    lastUpdateDatabaseInput = (JsonObject)body["DatabaseInput"]!.DeepClone();
                    return GlueOk(req, "{}");
                case "AWSGlue.GetTableVersions":
                {
                    string? tok = body["NextToken"]?.GetValue<string>();
                    if (tok is null)
                        return GlueOk(req, new JsonObject
                        {
                            ["TableVersions"] = new JsonArray(new JsonObject { ["VersionId"] = "2", ["Table"] = storedTable.DeepClone() }),
                            ["NextToken"] = "page-2"
                        }.ToJsonString());
                    return GlueOk(req, new JsonObject
                    {
                        ["TableVersions"] = new JsonArray(new JsonObject { ["VersionId"] = "1", ["Table"] = storedTable.DeepClone() })
                    }.ToJsonString());
                }
                default:
                    throw new InvalidOperationException(target);
            }
        });

        string scratch = Directory.CreateTempSubdirectory("wave2-glue-").FullName;
        try
        {
            using var s3Http = new HttpClient(s3Handler);
            using var glueHttp = new HttpClient(glueHandler);
            using var s3 = new IcebergS3FileIO(s3Http, new("http://127.0.0.1:9000/"), "us-east-1",
                [new("warehouse", "sales/")], new FixedCreds(), new(scratch) { Clock = new FixedClock(), MaxRetries = 0 });
            using var glue = IcebergGlueCatalog.Connect(glueHttp, s3, new FixedCreds(),
                new("us-east-1", "123456789012:s3tablescatalog") { Clock = new FixedClock(), MaxRetries = 0 });

            var loaded = await glue.LoadTableRecordAsync(["sales", "events"]);
            Assert.Equal("123456789012:s3tablescatalog", seenCatalogId);

            // Commit metadata with older LastUpdatedMs via writerStorage — verifies metadata-log append, monotonic timestamp, Athena types, and preserved fields.
            var nextNode = JsonNode.Parse(loaded.Table.Metadata.RawJson.GetRawText())!.AsObject();
            nextNode["last-updated-ms"] = loaded.Table.Metadata.LastUpdatedMs - 5000;
            var nextMeta = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes(nextNode.ToJsonString()));
            string v1Loc = "s3://warehouse/sales/events/metadata/00001-next.metadata.json";
            var committed = await glue.CommitMetadataAsync(["sales", "events"], loaded, nextMeta, v1Loc, writerStorage: s3);

            Assert.True(committed.Table.Metadata.LastUpdatedMs > loaded.Table.Metadata.LastUpdatedMs);
            Assert.Single(committed.Table.Metadata.MetadataLog);
            Assert.Equal(v0Loc, committed.Table.Metadata.MetadataLog[0].MetadataFile);

            Assert.NotNull(lastUpdateTableInput);
            Assert.Equal("Athena visible description", lastUpdateTableInput!["Description"]?.GetValue<string>());
            Assert.Equal("data-eng", lastUpdateTableInput["Owner"]?.GetValue<string>());
            Assert.Equal(7, lastUpdateTableInput["Retention"]?.GetValue<int>());
            Assert.Equal("keep-me", lastUpdateTableInput["Parameters"]!["lf.custom.tag"]?.GetValue<string>());
            Assert.Equal("v1", lastUpdateTableInput["Parameters"]!["custom.prop"]?.GetValue<string>());
            Assert.Equal("s3://warehouse/sales/events/extra",
                lastUpdateTableInput["StorageDescriptor"]!["AdditionalLocations"]![0]?.GetValue<string>());

            var cols = lastUpdateTableInput["StorageDescriptor"]!["Columns"]!.AsArray().Select(c => c!.AsObject()).ToList();
            Assert.Equal("bigint", cols[0]["Type"]!.GetValue<string>());
            Assert.Equal("1", cols[0]["Parameters"]!["iceberg.field.id"]!.GetValue<string>());
            Assert.Equal("false", cols[0]["Parameters"]!["iceberg.field.optional"]!.GetValue<string>());
            Assert.Equal("true", cols[0]["Parameters"]!["iceberg.field.current"]!.GetValue<string>());
            Assert.Equal("timestamp", cols[1]["Type"]!.GetValue<string>());
            Assert.Equal("timestamp", cols[2]["Type"]!.GetValue<string>());
            Assert.Equal("string", cols[3]["Type"]!.GetValue<string>());

            await glue.UpdateDatabaseAsync("sales", description: "Updated db");
            Assert.NotNull(lastUpdateDatabaseInput!["CreateTableDefaultPermissions"]);

            var versions = new List<string>();
            await foreach (var v in glue.ListTableVersionsAsync(["sales", "events"]))
                versions.Add(v.VersionId);
            Assert.Equal(["2", "1"], versions);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task S3TablesControlPlaneSupportsGetRenameMaintenanceEncryptionAndStrictIdentifiers()
    {
        string bucketArn = "arn:aws:s3tables:us-east-2:123456789012:bucket/demo-bucket";
        var calls = new List<(string Method, string Path)>();
        var handler = new AsyncStubHandler((req, _) =>
        {
            calls.Add((req.Method.Method, req.RequestUri!.AbsolutePath));
            string path = req.RequestUri.AbsolutePath;
            if (req.Method == HttpMethod.Get && path.EndsWith("/maintenance", StringComparison.Ordinal))
                return Task.FromResult(JsonOk(req, """{"tableARN":"arn:t","configuration":{"icebergCompaction":{"status":"enabled"}}}"""));
            if (req.Method == HttpMethod.Get && path.EndsWith("/encryption", StringComparison.Ordinal))
                return Task.FromResult(JsonOk(req, """{"encryptionConfiguration":{"sseAlgorithm":"aws:kms","kmsKeyArn":"arn:aws:kms:us-east-2:123456789012:key/k1"}}"""));
            if (req.Method == HttpMethod.Get && path == "/get-table")
                return Task.FromResult(JsonOk(req, """{"name":"orders","tableARN":"arn:t","namespace":["finance"],"versionToken":"vt-1","format":"ICEBERG","warehouseLocation":"s3://x--table-s3","metadataLocation":"s3://x--table-s3/metadata/v1.metadata.json"}"""));
            if (req.Method == HttpMethod.Put)
                return Task.FromResult(new HttpResponseMessage(HttpStatusCode.NoContent) { RequestMessage = req });
            throw new InvalidOperationException($"Unexpected {req.Method} {req.RequestUri}");
        });

        using var http = new HttpClient(handler);
        using var cp = IcebergS3TablesControlPlane.Connect(http, new FixedCreds(),
            new("us-east-2", bucketArn) { Clock = new FixedClock(), MaxRetries = 0 });

        var table = await cp.GetTableAsync("finance", "orders");
        Assert.Equal("vt-1", table.VersionToken);
        await cp.RenameTableAsync("finance", "orders", newName: "orders_v2", versionToken: "vt-1");
        var tm = await cp.GetTableMaintenanceConfigurationAsync("finance", "orders_v2");
        Assert.Contains("icebergCompaction", tm.ConfigurationJson, StringComparison.Ordinal);
        await cp.PutTableMaintenanceConfigurationAsync("finance", "orders_v2", "icebergCompaction",
            new JsonObject { ["status"] = "enabled" });
        var bm = await cp.GetTableBucketMaintenanceConfigurationAsync();
        Assert.Contains("icebergCompaction", bm.ConfigurationJson, StringComparison.Ordinal);
        await cp.PutTableBucketMaintenanceConfigurationAsync("icebergUnreferencedFileRemoval",
            new JsonObject { ["status"] = "enabled" });
        var enc = await cp.GetTableBucketEncryptionAsync();
        Assert.Equal("aws:kms", enc.SseAlgorithm);
        await cp.PutTableBucketEncryptionAsync("AES256");

        // Strict S3 Tables identifier validation (1-level lowercase alphanumeric + internal underscores only)
        await Assert.ThrowsAsync<ArgumentException>(async () => await cp.CreateNamespaceAsync(["a", "b"]));
        await Assert.ThrowsAsync<ArgumentException>(async () => await cp.GetTableAsync("BadUpper", "orders"));
        await Assert.ThrowsAsync<ArgumentException>(async () => await cp.GetTableAsync("finance", "_leading"));
        await Assert.ThrowsAsync<ArgumentException>(async () => await cp.GetTableAsync("finance", "trailing_"));
        await Assert.ThrowsAsync<ArgumentException>(async () => await cp.GetTableAsync("finance", "bad-dash"));
    }

    [Fact]
    public async Task GlueWriterRebasesUnpinnedAppendWithoutReuploadingParquet()
    {
        string temp = Directory.CreateTempSubdirectory("wave2-glue-retry-").FullName;
        string journalDir = Path.Combine(temp, "journal");
        string scratchDir = Path.Combine(temp, "scratch");
        Directory.CreateDirectory(journalDir);
        Directory.CreateDirectory(scratchDir);
        string? priorJournal = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_REST_JOURNAL");
        Environment.SetEnvironmentVariable("QENGINE_ICEBERG_REST_JOURNAL", journalDir);

        var objects = new ConcurrentDictionary<string, byte[]>(StringComparer.Ordinal);
        int parquetPuts = 0;
        var deletedKeys = new ConcurrentBag<string>();
        var s3Handler = new AsyncStubHandler(async (req, ct) =>
        {
            string key = req.RequestUri!.AbsolutePath.TrimStart('/');
            if (req.Method == HttpMethod.Put)
            {
                if (key.EndsWith(".parquet", StringComparison.Ordinal)) Interlocked.Increment(ref parquetPuts);
                objects[key] = await req.Content!.ReadAsByteArrayAsync(ct);
                var ok = new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = req };
                ok.Headers.ETag = new EntityTagHeaderValue($"\"{Convert.ToHexStringLower(SHA256.HashData(objects[key]))[..16]}\"");
                return ok;
            }
            if (req.Method == HttpMethod.Delete)
            {
                deletedKeys.Add(key);
                objects.TryRemove(key, out _);
                return new(HttpStatusCode.NoContent) { RequestMessage = req };
            }
            if (!objects.TryGetValue(key, out var data)) return new(HttpStatusCode.NotFound) { RequestMessage = req };
            string etag = $"\"{Convert.ToHexStringLower(SHA256.HashData(data))[..16]}\"";
            if (req.Method == HttpMethod.Head)
            {
                var h = new HttpResponseMessage(HttpStatusCode.OK) { RequestMessage = req, Content = new ByteArrayContent([]) };
                h.Content.Headers.ContentLength = data.Length;
                h.Headers.ETag = new EntityTagHeaderValue(etag);
                return h;
            }
            var range = req.Headers.Range!.Ranges.Single();
            int from = (int)range.From!.Value, to = (int)range.To!.Value;
            byte[] slice = data[from..(to + 1)];
            var r = new HttpResponseMessage(HttpStatusCode.PartialContent) { RequestMessage = req, Content = new ByteArrayContent(slice) };
            r.Content.Headers.ContentRange = new ContentRangeHeaderValue(from, to, data.Length);
            r.Content.Headers.ContentLength = slice.Length;
            r.Headers.ETag = new EntityTagHeaderValue(etag);
            return r;
        });

        int updateAttempts = 0;
        var tables = new Dictionary<(string, string), JsonObject>();
        int versionCounter = 1;
        var glueHandler = new AsyncStubHandler(async (req, ct) =>
        {
            string target = req.Headers.GetValues("X-Amz-Target").Single();
            var body = JsonNode.Parse(await req.Content!.ReadAsStringAsync(ct))!.AsObject();
            switch (target)
            {
                case "AWSGlue.CreateDatabase":
                    return GlueOk(req, "{}");
                case "AWSGlue.CreateTable":
                {
                    string db = body["DatabaseName"]!.GetValue<string>();
                    var input = (JsonObject)body["TableInput"]!.DeepClone();
                    input["CatalogId"] = "123456789012";
                    input["DatabaseName"] = db;
                    input["VersionId"] = "1";
                    tables[(db, input["Name"]!.GetValue<string>())] = input;
                    return GlueOk(req, "{}");
                }
                case "AWSGlue.GetTable":
                {
                    var k = (body["DatabaseName"]!.GetValue<string>(), body["Name"]!.GetValue<string>());
                    if (!tables.TryGetValue(k, out var t)) return GlueErr(req, "EntityNotFoundException");
                    return GlueOk(req, new JsonObject { ["Table"] = t.DeepClone() }.ToJsonString());
                }
                case "AWSGlue.UpdateTable":
                {
                    int attempt = Interlocked.Increment(ref updateAttempts);
                    var input = (JsonObject)body["TableInput"]!.DeepClone();
                    var k = (body["DatabaseName"]!.GetValue<string>(), input["Name"]!.GetValue<string>());
                    if (attempt == 1)
                    {
                        tables[k]["VersionId"] = (++versionCounter).ToString();
                        return GlueErr(req, "ConcurrentModificationException");
                    }
                    if (body["VersionId"]?.GetValue<string>() != tables[k]["VersionId"]!.GetValue<string>())
                        return GlueErr(req, "ConcurrentModificationException");
                    input["CatalogId"] = "123456789012";
                    input["DatabaseName"] = k.Item1;
                    input["VersionId"] = (++versionCounter).ToString();
                    tables[k] = input;
                    return GlueOk(req, "{}");
                }
                default:
                    throw new InvalidOperationException(target);
            }
        });

        try
        {
            using var s3Http = new HttpClient(s3Handler);
            using var glueHttp = new HttpClient(glueHandler);
            using var s3 = new IcebergS3FileIO(s3Http, new("http://127.0.0.1:9000/"), "us-east-1",
                [new("warehouse", "sales/")], new FixedCreds(), new(scratchDir) { Clock = new FixedClock(), MaxRetries = 0 });
            using var glue = IcebergGlueCatalog.Connect(glueHttp, s3, new FixedCreds(),
                new("us-east-1", "123456789012") { Clock = new FixedClock(), MaxRetries = 0 });

            string schemaJson = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}""";
            var initMeta = IcebergGlueCatalog.CreateInitialMetadata("s3://warehouse/sales/orders", schemaJson, null, 2,
                new Dictionary<string, string> { ["commit.retry.min-wait-ms"] = "1", ["commit.retry.max-wait-ms"] = "5" });
            await glue.CreateTableAsync(["sales", "orders"], initMeta, "s3://warehouse/sales/orders/metadata/00000-init.metadata.json", writerStorage: s3);

            using var writer = IcebergGlueWriter.Open(glue, s3, ["sales", "orders"], initMeta.TableUuid, "s3://warehouse/sales/orders");
            Guid op = Guid.NewGuid();
            var receipt = await writer.WriteAsync(
                new(["sales", "orders"], IcebergWriteMode.Append, op, schemaJson, ExpectedTableUuid: initMeta.TableUuid),
                (schema, dataDir, ct) => StageDummyParquet(dataDir, 10, "a".PadRight(64, 'a')));

            Assert.Equal(2, updateAttempts); // 1st failed with ConcurrentModificationException, 2nd rebased & succeeded
            Assert.Equal(1, parquetPuts);    // Parquet file uploaded ONCE, never re-uploaded on rebase!
            Assert.NotEmpty(deletedKeys);    // Rejected attempt's metadata artifacts cleaned up best-effort
            Assert.All(deletedKeys, k => Assert.Contains("/metadata/", k, StringComparison.Ordinal));
            Assert.Equal(10, receipt.Rows);
        }
        finally
        {
            Environment.SetEnvironmentVariable("QENGINE_ICEBERG_REST_JOURNAL", priorJournal);
            Directory.Delete(temp, recursive: true);
        }
    }

    [Fact]
    public void RestSchemaStrictAndStructuralNestedComparisonAndJournalMetadataOpReplay()
    {
        var nestedClient = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes("""
            {
              "format-version":2,"table-uuid":"44444444-4444-4444-4444-444444444444",
              "location":"s3://b/t","last-sequence-number":0,"last-updated-ms":1,"last-column-id":3,
              "schemas":[{"type":"struct","schema-id":0,"fields":[
                {"id":1,"name":"id","required":true,"type":"long"},
                {"id":2,"name":"meta","required":false,"type":{"type":"struct","fields":[
                  {"id":3,"name":"k","required":false,"type":"string"}
                ]}}
              ]}],
              "current-schema-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,
              "last-partition-id":999,"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,"properties":{}
            }
            """)).CurrentSchema;
        var nestedServerReassigned = IcebergTableMetadata.Parse(Encoding.UTF8.GetBytes("""
            {
              "format-version":2,"table-uuid":"44444444-4444-4444-4444-444444444444",
              "location":"s3://b/t","last-sequence-number":0,"last-updated-ms":1,"last-column-id":99,
              "schemas":[{"type":"struct","schema-id":0,"fields":[
                {"id":1,"name":"id","required":true,"type":"long"},
                {"id":2,"name":"meta","required":false,"type":{"type":"struct","fields":[
                  {"id":99,"name":"k","required":false,"type":"string"}
                ]}}
              ]}],
              "current-schema-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,
              "last-partition-id":999,"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,"properties":{}
            }
            """)).CurrentSchema;

        Assert.False(IcebergRestWriter.SchemasStrictlyMatch(nestedClient, nestedServerReassigned));
        Assert.True(IcebergRestWriter.SchemasStructurallyCompatible(nestedClient, nestedServerReassigned));

        string temp = Directory.CreateTempSubdirectory("wave2-journal-").FullName;
        string journalDir = Path.Combine(temp, "journal");
        Directory.CreateDirectory(journalDir);
        string? prior = Environment.GetEnvironmentVariable("QENGINE_ICEBERG_REST_JOURNAL");
        Environment.SetEnvironmentVariable("QENGINE_ICEBERG_REST_JOURNAL", journalDir);
        try
        {
            var journal = new IcebergRestJournal();
            Guid opId = Guid.NewGuid();
            string fp = new string('a', 64);
            var orig = new IcebergWriteReceipt(TableUuid, 55L, opId, 0, false);
            journal.RecordMetadataOp(opId, fp, orig);

            var replayed = journal.TryReadMetadataOp(opId, fp);
            Assert.NotNull(replayed);
            Assert.True(replayed!.Replayed);
            Assert.Equal(55L, replayed.SnapshotId);
            Assert.Throws<IcebergConflictException>(() => journal.TryReadMetadataOp(opId, new string('b', 64)));
        }
        finally
        {
            Environment.SetEnvironmentVariable("QENGINE_ICEBERG_REST_JOURNAL", prior);
            Directory.Delete(temp, recursive: true);
        }
    }

    private static IcebergStagedData StageDummyParquet(string dataDir, long rows, string sha)
    {
        string path = Path.Combine(dataDir, $"part-{Guid.NewGuid():N}.parquet");
        byte[] bytes = Encoding.UTF8.GetBytes("PAR1-dummy-wave2-content-PAR1");
        File.WriteAllBytes(path, bytes);
        return new([new IcebergDataFile
        {
            Content = IcebergFileContent.Data,
            FilePath = new Uri(path).AbsoluteUri,
            FileFormat = "PARQUET",
            RecordCount = rows,
            FileSizeInBytes = bytes.Length,
            Partition = new Dictionary<int, object?>().AsReadOnly()
        }], sha);
    }

    private static HttpResponseMessage GlueOk(HttpRequestMessage req, string json) =>
        new(HttpStatusCode.OK) { RequestMessage = req, Content = new StringContent(json, Encoding.UTF8, "application/x-amz-json-1.1") };

    private static HttpResponseMessage GlueErr(HttpRequestMessage req, string type) =>
        new(HttpStatusCode.BadRequest) { RequestMessage = req, Content = new StringContent($"{{\"__type\":\"com.amazonaws.glue#{type}\"}}", Encoding.UTF8, "application/x-amz-json-1.1") };

    private static HttpResponseMessage JsonOk(HttpRequestMessage req, string json) =>
        new(HttpStatusCode.OK) { RequestMessage = req, Content = new StringContent(json, Encoding.UTF8, "application/json") };

    private sealed class AsyncStubHandler(Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> fn) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            fn(request, cancellationToken);
    }

    private sealed class FixedClock : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
    }

    private sealed class FixedCreds : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAWAVE2", "wave2-secret", "wave2-tok", new(2026, 6, 1, 13, 0, 0, TimeSpan.Zero)));
    }
}
