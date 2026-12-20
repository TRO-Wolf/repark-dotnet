using System.Collections.Concurrent;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg.Tests.Catalogs.Rest;
using Xunit;

namespace QEngine.Iceberg.Tests;

[Collection("Remote S3 settings")]
public sealed class Wave5AwsWireAndRebaseTests
{
    private sealed class StubHandler(Func<HttpRequestMessage, Task<HttpResponseMessage>> handle) : HttpMessageHandler
    {
        public StubHandler(Func<HttpRequestMessage, HttpResponseMessage> sync)
            : this(req => Task.FromResult(sync(req))) { }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            var response = await handle(request).ConfigureAwait(false);
            response.RequestMessage ??= request;
            return response;
        }
    }

    private sealed class RotatingCreds : IIcebergS3CredentialProvider
    {
        public int Generation { get; private set; } = 1;
        public int Invalidations { get; private set; }

        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(new IcebergS3Credentials(
                $"AKIAEXAMPLE{Generation:D6}",
                $"secret-gen-{Generation}",
                $"session-token-gen-{Generation}"));

        public ValueTask InvalidateAsync(CancellationToken cancellationToken = default)
        {
            Invalidations++;
            Generation++;
            return ValueTask.CompletedTask;
        }
    }

    [Fact]
    public async Task S3ListObjectsV2_PaginatesEnforcesGuardsAndBlocksDedicatedTableS3()
    {
        string scratch = Path.Combine(Path.GetTempPath(), "qengine-w5-list-" + Guid.NewGuid().ToString("N"));
        try
        {
            int calls = 0;
            string mode = "paginate";
            using var handler = new StubHandler(req =>
            {
                Interlocked.Increment(ref calls);
                string query = req.RequestUri!.Query;
                if (mode == "paginate")
                {
                    if (!query.Contains("continuation-token=", StringComparison.Ordinal))
                    {
                        return XmlResp("""
                            <?xml version="1.0" encoding="UTF-8"?>
                            <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                              <Name>wh-bucket</Name><Prefix>tbl/</Prefix><IsTruncated>true</IsTruncated>
                              <NextContinuationToken>tok-2</NextContinuationToken>
                              <Contents><Key>tbl/data/a.parquet</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><Size>128</Size></Contents>
                              <Contents><Key>tbl/data/</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><Size>0</Size></Contents>
                            </ListBucketResult>
                            """);
                    }
                    return XmlResp("""
                        <?xml version="1.0" encoding="UTF-8"?>
                        <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                          <Name>wh-bucket</Name><Prefix>tbl/</Prefix><IsTruncated>false</IsTruncated>
                          <Contents><Key>tbl/data/b.parquet</Key><LastModified>2026-01-02T00:00:00.000Z</LastModified><Size>256</Size></Contents>
                        </ListBucketResult>
                        """);
                }
                if (mode == "repeat-token")
                {
                    return XmlResp("""
                        <?xml version="1.0" encoding="UTF-8"?>
                        <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                          <Name>wh-bucket</Name><Prefix>tbl/</Prefix><IsTruncated>true</IsTruncated>
                          <NextContinuationToken>stuck-tok</NextContinuationToken>
                          <Contents><Key>tbl/data/x.parquet</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><Size>10</Size></Contents>
                        </ListBucketResult>
                        """);
                }
                if (mode == "missing-token")
                {
                    return XmlResp("""
                        <?xml version="1.0" encoding="UTF-8"?>
                        <ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
                          <Name>wh-bucket</Name><Prefix>tbl/</Prefix><IsTruncated>true</IsTruncated>
                        </ListBucketResult>
                        """);
                }
                return XmlResp("<UnexpectedRoot/>");
            });

            using var http = new HttpClient(handler);
            var creds = new RotatingCreds();
            using var s3 = new IcebergS3FileIO(http, new Uri("http://127.0.0.1:9997/"), "us-east-1",
                [new("wh-bucket", "tbl/"), new("abc1234567890--table-s3", "")], creds,
                new(scratch) { MaxRetries = 0 });

            // Multi-page listing succeeds and skips directory markers.
            var listed = await s3.ListObjectsV2Async("s3://wh-bucket/tbl/", maxObjects: 10, CancellationToken.None);
            Assert.Equal(2, listed.Count);
            Assert.Equal("s3://wh-bucket/tbl/data/a.parquet", listed[0].Location);
            Assert.Equal("s3://wh-bucket/tbl/data/b.parquet", listed[1].Location);
            Assert.Equal(2, calls);

            // maxObjects ceiling is enforced.
            await Assert.ThrowsAsync<InvalidDataException>(() =>
                s3.ListObjectsV2Async("s3://wh-bucket/tbl/", maxObjects: 1, CancellationToken.None));

            // Repeated continuation token fails closed.
            mode = "repeat-token";
            await Assert.ThrowsAsync<InvalidDataException>(() =>
                s3.ListObjectsV2Async("s3://wh-bucket/tbl/", maxObjects: 100, CancellationToken.None));

            // Truncated page missing NextContinuationToken fails closed.
            mode = "missing-token";
            await Assert.ThrowsAsync<InvalidDataException>(() =>
                s3.ListObjectsV2Async("s3://wh-bucket/tbl/", maxObjects: 100, CancellationToken.None));

            // Malformed XML root fails closed.
            mode = "bad-root";
            await Assert.ThrowsAsync<InvalidDataException>(() =>
                s3.ListObjectsV2Async("s3://wh-bucket/tbl/", maxObjects: 100, CancellationToken.None));

            // Dedicated --table-s3 bucket refuses ListObjectsV2 with ZERO HTTP calls.
            int beforeTableS3 = calls;
            await Assert.ThrowsAsync<NotSupportedException>(() =>
                s3.ListObjectsV2Async("s3://abc1234567890--table-s3/data/", maxObjects: 100, CancellationToken.None));
            Assert.Equal(beforeTableS3, calls);
        }
        finally
        {
            if (Directory.Exists(scratch)) Directory.Delete(scratch, recursive: true);
        }
    }

    [Fact]
    public async Task GlueCatalog_PaginatesDatabasesAndTablesAndRejectsRepeatedNextToken()
    {
        bool repeatToken = false;
        using var handler = new StubHandler(async req =>
        {
            string target = req.Headers.GetValues("X-Amz-Target").Single();
            string body = await req.Content!.ReadAsStringAsync();
            using var doc = JsonDocument.Parse(body);
            string? nextToken = doc.RootElement.TryGetProperty("NextToken", out var nt) ? nt.GetString() : null;

            if (target == "AWSGlue.GetDatabases")
            {
                if (repeatToken)
                    return JsonResp("""{"DatabaseList":[{"Name":"db1"}],"NextToken":"loop"}""");
                if (nextToken is null)
                    return JsonResp("""{"DatabaseList":[{"Name":"db1"}],"NextToken":"p2"}""");
                return JsonResp("""{"DatabaseList":[{"Name":"db2"}]}""");
            }
            if (target == "AWSGlue.GetTables")
            {
                if (nextToken is null)
                    return JsonResp("""{"TableList":[{"DatabaseName":"db1","Name":"t1","Parameters":{"table_type":"ICEBERG","metadata_location":"s3://b/m1.json"}}],"NextToken":"tp2"}""");
                return JsonResp("""{"TableList":[{"DatabaseName":"db1","Name":"t2","Parameters":{"table_type":"ICEBERG","metadata_location":"s3://b/m2.json"}}]}""");
            }
            return new HttpResponseMessage(HttpStatusCode.BadRequest);
        });

        string tmpDir = Path.Combine(Path.GetTempPath(), "qengine-w5-glue-page-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(tmpDir);
        try
        {
            using var http = new HttpClient(handler);
            var files = new IcebergLocalFileIO(tmpDir);
            using var glue = IcebergGlueCatalog.Connect(http, files, new RotatingCreds(),
                new("us-east-1", "123456789012") { Endpoint = new Uri("http://127.0.0.1:9996/"), AllowLoopbackEndpoint = true, MaxRetries = 0 });

            var dbs = new List<string>();
            await foreach (var db in glue.ListDatabasesAsync()) dbs.Add(db.Name);
            Assert.Equal(["db1", "db2"], dbs);

            var tables = new List<string>();
            await foreach (var t in glue.ListTablesAsync("db1")) tables.Add(t.Name);
            Assert.Equal(["t1", "t2"], tables);

            repeatToken = true;
            await Assert.ThrowsAsync<InvalidDataException>(async () =>
            {
                await foreach (var _ in glue.ListDatabasesAsync()) { }
            });
        }
        finally
        {
            if (Directory.Exists(tmpDir)) Directory.Delete(tmpDir, recursive: true);
        }
    }

    [Fact]
    public async Task S3FileIO_Surfaces301RegionRedactsKmsErrorsAndRefreshesExpiredTokensMidScanAndMultipart()
    {
        string scratch = Path.Combine(Path.GetTempPath(), "qengine-w5-faults-" + Guid.NewGuid().ToString("N"));
        string localFile = Path.Combine(scratch, "upload.bin");
        Directory.CreateDirectory(scratch);
        try
        {
            byte[] data = new byte[12 * 1024];
            new Random(42).NextBytes(data);
            await File.WriteAllBytesAsync(localFile, data);
            string etag = "\"" + Convert.ToHexStringLower(SHA256.HashData(data)) + "\"";

            string scenario = "redirect";
            int part2Attempts = 0;
            bool scanExpiredOnce = false;
            var parts = new ConcurrentDictionary<int, byte[]>();

            using var handler = new StubHandler(async req =>
            {
                string? token = req.Headers.TryGetValues("x-amz-security-token", out var vals) ? vals.Single() : null;
                if (scenario == "redirect")
                {
                    var resp = new HttpResponseMessage(HttpStatusCode.MovedPermanently);
                    resp.Headers.TryAddWithoutValidation("x-amz-bucket-region", "us-west-2");
                    return resp;
                }
                if (scenario == "kms-denied")
                {
                    return new HttpResponseMessage(HttpStatusCode.Forbidden)
                    {
                        Content = new StringContent(
                            "<Error><Code>KMS.DisabledException</Code><Message>arn:aws:kms:us-east-1:123456789012:key/secret-key-id is disabled</Message></Error>",
                            Encoding.UTF8, "application/xml")
                    };
                }
                if (scenario == "mid-scan-expire")
                {
                    if (req.Method == HttpMethod.Head)
                    {
                        var head = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                        head.Content.Headers.ContentLength = data.Length;
                        head.Headers.ETag = EntityTagHeaderValue.Parse(etag);
                        return head;
                    }
                    if (!scanExpiredOnce && token == "session-token-gen-1")
                    {
                        scanExpiredOnce = true;
                        return new HttpResponseMessage(HttpStatusCode.BadRequest)
                        {
                            Content = new StringContent("<Error><Code>ExpiredToken</Code><Message>Token expired</Message></Error>",
                                Encoding.UTF8, "application/xml")
                        };
                    }
                    Assert.Equal("session-token-gen-2", token);
                    var r = req.Headers.Range!.Ranges.Single();
                    int start = (int)r.From!.Value, end = (int)r.To!.Value;
                    byte[] slice = data[start..(end + 1)];
                    var get = new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = new ByteArrayContent(slice) };
                    get.Content.Headers.ContentLength = slice.Length;
                    get.Content.Headers.ContentRange = new ContentRangeHeaderValue(start, end, data.Length);
                    get.Headers.ETag = EntityTagHeaderValue.Parse(etag);
                    return get;
                }
                // mid-multipart-expire
                string q = req.RequestUri!.Query;
                if (req.Method == HttpMethod.Post && q.Contains("uploads", StringComparison.Ordinal))
                {
                    return XmlResp("<InitiateMultipartUploadResult><Bucket>wh-bucket</Bucket><Key>tbl/mp.bin</Key><UploadId>up-1</UploadId></InitiateMultipartUploadResult>");
                }
                if (req.Method == HttpMethod.Put && q.Contains("partNumber=", StringComparison.Ordinal))
                {
                    int partNum = int.Parse(q.Split("partNumber=")[1].Split('&')[0]);
                    if (partNum == 2 && Interlocked.Increment(ref part2Attempts) == 1)
                    {
                        return new HttpResponseMessage(HttpStatusCode.BadRequest)
                        {
                            Content = new StringContent("<Error><Code>ExpiredToken</Code><Message>Token expired on part 2</Message></Error>",
                                Encoding.UTF8, "application/xml")
                        };
                    }
                    byte[] body = await req.Content!.ReadAsByteArrayAsync();
                    parts[partNum] = body;
                    var resp = new HttpResponseMessage(HttpStatusCode.OK);
                    resp.Headers.ETag = EntityTagHeaderValue.Parse($"\"etag-p{partNum}\"");
                    return resp;
                }
                if (req.Method == HttpMethod.Post && q.Contains("uploadId=", StringComparison.Ordinal))
                {
                    return XmlResp("<CompleteMultipartUploadResult><ETag>\"mp-final\"</ETag></CompleteMultipartUploadResult>");
                }
                return new HttpResponseMessage(HttpStatusCode.NotFound);
            });

            using var http = new HttpClient(handler);
            var creds = new RotatingCreds();
            using var s3 = new IcebergS3FileIO(http, new Uri("http://127.0.0.1:9995/"), "us-east-1",
                [new("wh-bucket", "tbl/")], creds,
                new(scratch) { MaxRetries = 0, MultipartThresholdBytes = 4096, MultipartPartBytes = 4096 });

            // 1. 301 Redirect surfaces BucketRegion=us-west-2 clearly
            var redirectErr = await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await s3.InspectAsync("s3://wh-bucket/tbl/obj.bin"));
            Assert.Contains("BucketRegion=us-west-2", redirectErr.Message, StringComparison.Ordinal);

            // 2. KMS error surfaces code without leaking raw secret/ARN message body
            scenario = "kms-denied";
            var kmsErr = await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                await s3.InspectAsync("s3://wh-bucket/tbl/obj.bin"));
            Assert.Contains("KMS.DisabledException", kmsErr.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("secret-key-id", kmsErr.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("secret-gen-", kmsErr.Message, StringComparison.Ordinal);

            // 3. Mid-scan ExpiredToken invalidates creds, refreshes to gen-2, and completes cleanly
            scenario = "mid-scan-expire";
            await using (var stream = await s3.OpenReadAsync("s3://wh-bucket/tbl/obj.bin"))
            {
                using var ms = new MemoryStream();
                await stream.CopyToAsync(ms);
                Assert.Equal(data, ms.ToArray());
            }
            Assert.Equal(1, creds.Invalidations);
            Assert.Equal(2, creds.Generation);

            // 4. Mid-multipart ExpiredToken on part 2 refreshes to gen-3 and completes cleanly
            scenario = "mid-multipart-expire";
            await s3.UploadPlannedAsync([("s3://wh-bucket/tbl/mp.bin", localFile, SHA256.HashData(data))], CancellationToken.None);
            Assert.Equal(2, creds.Invalidations);
            Assert.Equal(3, creds.Generation);
            Assert.Equal(3, parts.Count);
            Assert.Equal(data, parts[1].Concat(parts[2]).Concat(parts[3]).ToArray());
        }
        finally
        {
            if (Directory.Exists(scratch)) Directory.Delete(scratch, recursive: true);
        }
    }

    [Fact]
    public async Task RestWriter_OptimisticAppendRebase_KeepsUploadedDataFilesAndSucceedsAfter409()
    {
        await using var fixture = new RestPublicationFixture { ConcurrentRequests = true };
        using var writer = await fixture.OpenAsync();
        using var competing = await fixture.OpenAsync();
        int injectedConflict = 0;
        fixture.BeforeCommitAsync = async () =>
        {
            if (Interlocked.Exchange(ref injectedConflict, 1) == 0)
            {
                await competing.WriteAsync(
                    fixture.Request() with { RequireExpectedSnapshot = false, ExpectedSnapshotId = null },
                    (schema, dir, token) =>
                    {
                        string path = Path.Combine(dir, "competing.parquet");
                        byte[] bytes = Encoding.UTF8.GetBytes("PAR1competing-append-for-rebase-testPAR1");
                        File.WriteAllBytes(path, bytes);
                        return new([
                            new IcebergDataFile
                            {
                                Content = IcebergFileContent.Data,
                                FilePath = path,
                                FileFormat = "PARQUET",
                                Partition = new Dictionary<int, object?>().AsReadOnly(),
                                RecordCount = 3,
                                FileSizeInBytes = bytes.Length
                            }
                        ], RestPublicationFixture.InputDigest);
                    }, CancellationToken.None, fixture.Digest);
            }
        };

        var req = fixture.Request() with { RequireExpectedSnapshot = false, ExpectedSnapshotId = null };
        var receipt = await writer.WriteAsync(req, (schema, dir, token) =>
        {
            string dataPath = Path.Combine(dir, "d1.parquet");
            byte[] fakeParquet = Encoding.UTF8.GetBytes("PAR1fake-parquet-payload-for-rebase-testPAR1");
            File.WriteAllBytes(dataPath, fakeParquet);
            return new([
                new IcebergDataFile
                {
                    Content = IcebergFileContent.Data,
                    FilePath = dataPath,
                    FileFormat = "PARQUET",
                    Partition = new Dictionary<int, object?>().AsReadOnly(),
                    RecordCount = 5,
                    FileSizeInBytes = fakeParquet.Length
                }
            ], RestPublicationFixture.InputDigest);
        }, CancellationToken.None, fixture.Digest);

        Assert.False(receipt.Replayed);
        Assert.Equal(3, fixture.Posts); // attempt 1 (409) + competing (200) + rebased attempt 2 (200)
        Assert.True(fixture.Deletes >= 2); // Stale manifest & manifest list cleaned up
        // Exactly 2 data parquet files uploaded total (1 competing + 1 from writer, NOT re-uploaded on rebase!)
        Assert.Equal(2, fixture.UploadedObjects.Keys.Count(k => k.EndsWith(".parquet", StringComparison.Ordinal)));
        Assert.Equal(2, fixture.SnapshotCount); // Competing snapshot + our rebased snapshot
    }

    [Fact]
    public async Task RestWriter_DisjointMorDeleteRebase_SucceedsOnDisjointAppendAndRejectsOverlappingDelete()
    {
        await using var fixture = new RestPublicationFixture { ConcurrentRequests = true };
        using var writer = await fixture.OpenAsync();

        // Commit initial data file d0.parquet
        var r0 = await writer.WriteAsync(fixture.Request() with { RequireExpectedSnapshot = false, ExpectedSnapshotId = null },
            (schema, dir, token) =>
            {
                string path = Path.Combine(dir, "d0.parquet");
                byte[] bytes = Encoding.UTF8.GetBytes("PAR1initial-data-file-payload-for-mor-rebasePAR1");
                File.WriteAllBytes(path, bytes);
                return new([
                    new IcebergDataFile
                    {
                        Content = IcebergFileContent.Data,
                        FilePath = path,
                        FileFormat = "PARQUET",
                        Partition = new Dictionary<int, object?>().AsReadOnly(),
                        RecordCount = 10,
                        FileSizeInBytes = bytes.Length
                    }
                ], RestPublicationFixture.InputDigest);
            }, CancellationToken.None, fixture.Digest);

        // Locate the uploaded data file URI in S3
        string targetDataUri = fixture.UploadedObjects.Keys.Single(k => k.EndsWith(".parquet", StringComparison.Ordinal));

        // Run a MOR position-delete commit targeting d0.parquet, while a competing disjoint append lands during commit #1!
        int injectedDisjointAppend = 0;
        using var competingWriter = await fixture.OpenAsync();
        fixture.BeforeCommitAsync = async () =>
        {
            if (Interlocked.Exchange(ref injectedDisjointAppend, 1) != 0) return;
            // Land a real disjoint append on a separate writer so the manifest list contains both d0 and d1.
            await competingWriter.WriteAsync(
                fixture.Request() with { RequireExpectedSnapshot = false, ExpectedSnapshotId = null },
                (schema, dir, token) =>
                {
                    string path = Path.Combine(dir, "d1.parquet");
                    byte[] bytes = Encoding.UTF8.GetBytes("PAR1disjoint-competing-append-payloadPAR1");
                    File.WriteAllBytes(path, bytes);
                    return new([
                        new IcebergDataFile
                        {
                            Content = IcebergFileContent.Data,
                            FilePath = path,
                            FileFormat = "PARQUET",
                            Partition = new Dictionary<int, object?>().AsReadOnly(),
                            RecordCount = 5,
                            FileSizeInBytes = bytes.Length
                        }
                    ], RestPublicationFixture.InputDigest);
                }, CancellationToken.None, fixture.Digest);
        };

        var delReq = new IcebergDeleteCommitRequest(["lab", "orders"], Guid.NewGuid(), r0.TableUuid, ExpectedSnapshotId: null);
        var delReceipt = await writer.CommitDeletesAsync(delReq, (prior, dir, snapId, token) =>
        {
            string delPath = Path.Combine(dir, "pos-del.parquet");
            byte[] bytes = Encoding.UTF8.GetBytes("PAR1position-delete-payload-for-rebasePAR1");
            File.WriteAllBytes(delPath, bytes);
            var delFile = new IcebergDataFile
            {
                Content = IcebergFileContent.PositionDeletes,
                FilePath = delPath,
                FileFormat = "PARQUET",
                Partition = new Dictionary<int, object?>().AsReadOnly(),
                RecordCount = 2,
                FileSizeInBytes = bytes.Length,
                ReferencedDataFile = targetDataUri
            };
            return Task.FromResult(new IcebergStagedDeletes([delFile], RestPublicationFixture.InputDigest));
        });

        Assert.False(delReceipt.Replayed);
        Assert.Equal(3, fixture.SnapshotCount); // d0 + competing d1 + rebased position delete

        // Now verify overlapping delete on the SAME data file fails rebase with IcebergConflictException!
        int injectedOverlap = 0;
        fixture.BeforeCommitAsync = async () =>
        {
            if (Interlocked.Exchange(ref injectedOverlap, 1) != 0) return;
            await competingWriter.CommitDeletesAsync(
                new IcebergDeleteCommitRequest(["lab", "orders"], Guid.NewGuid(), r0.TableUuid, ExpectedSnapshotId: null),
                (prior, dir, snapId, token) =>
                {
                    string p = Path.Combine(dir, "competing-del.parquet");
                    byte[] bytes = Encoding.UTF8.GetBytes("PAR1competing-overlap-delete-payloadPAR1");
                    File.WriteAllBytes(p, bytes);
                    return Task.FromResult(new IcebergStagedDeletes([
                        new IcebergDataFile
                        {
                            Content = IcebergFileContent.PositionDeletes,
                            FilePath = p,
                            FileFormat = "PARQUET",
                            Partition = new Dictionary<int, object?>().AsReadOnly(),
                            RecordCount = 1,
                            FileSizeInBytes = bytes.Length,
                            ReferencedDataFile = targetDataUri
                        }
                    ], RestPublicationFixture.InputDigest));
                });
        };

        await Assert.ThrowsAsync<IcebergConflictException>(() => writer.CommitDeletesAsync(
            new IcebergDeleteCommitRequest(["lab", "orders"], Guid.NewGuid(), r0.TableUuid, ExpectedSnapshotId: null),
            (prior, dir, snapId, token) =>
            {
                string p = Path.Combine(dir, "rejected-del.parquet");
                byte[] bytes = Encoding.UTF8.GetBytes("PAR1rejected-overlap-delete-payloadPAR1");
                File.WriteAllBytes(p, bytes);
                return Task.FromResult(new IcebergStagedDeletes([
                    new IcebergDataFile
                    {
                        Content = IcebergFileContent.PositionDeletes,
                        FilePath = p,
                        FileFormat = "PARQUET",
                        Partition = new Dictionary<int, object?>().AsReadOnly(),
                        RecordCount = 1,
                        FileSizeInBytes = bytes.Length,
                        ReferencedDataFile = targetDataUri
                    }
                ], RestPublicationFixture.InputDigest));
            }));
    }

    private static HttpResponseMessage XmlResp(string xml) => new(HttpStatusCode.OK)
    {
        Content = new StringContent(xml.Trim(), Encoding.UTF8, "application/xml")
    };

    [Fact]
    public async Task S3FileIO_VirtualHostedAddressingAndMidCommitTokenExpiry_WorksForS3TablesAndStandardBuckets()
    {
        string scratch = Path.Combine(Path.GetTempPath(), "qengine-w5-vhost-" + Guid.NewGuid().ToString("N"));
        string localFile = Path.Combine(scratch, "commit.parquet");
        Directory.CreateDirectory(scratch);
        try
        {
            byte[] data = Encoding.UTF8.GetBytes("PAR1virtual-hosted-sigv4-and-token-expiry-payloadPAR1");
            await File.WriteAllBytesAsync(localFile, data);
            string etag = "\"" + Convert.ToHexStringLower(SHA256.HashData(data)) + "\"";

            var seenHosts = new ConcurrentQueue<string>();
            var seenPaths = new ConcurrentQueue<string>();
            var seenQueries = new ConcurrentQueue<string>();
            int putAttempts = 0;

            using var handler = new StubHandler(req =>
            {
                seenHosts.Enqueue(req.RequestUri!.Host);
                seenPaths.Enqueue(req.RequestUri.AbsolutePath);
                seenQueries.Enqueue(req.RequestUri.Query);

                // Verify Authorization header is valid SigV4 referencing exact virtual-hosted host
                Assert.True(req.Headers.TryGetValues("Authorization", out var authVals));
                string auth = authVals.Single();
                Assert.Contains("AWS4-HMAC-SHA256 Credential=", auth, StringComparison.Ordinal);
                Assert.Contains("/us-east-1/s3/aws4_request", auth, StringComparison.Ordinal);
                Assert.Contains("host;", auth, StringComparison.Ordinal);

                if (req.Method == HttpMethod.Put)
                {
                    if (Interlocked.Increment(ref putAttempts) == 1)
                    {
                        return Task.FromResult(new HttpResponseMessage(HttpStatusCode.BadRequest)
                        {
                            Content = new StringContent("<Error><Code>ExpiredToken</Code><Message>Expired mid-commit</Message></Error>",
                                Encoding.UTF8, "application/xml")
                        });
                    }
                    var putOk = new HttpResponseMessage(HttpStatusCode.OK);
                    putOk.Headers.ETag = EntityTagHeaderValue.Parse(etag);
                    return Task.FromResult(putOk);
                }
                if (req.Method == HttpMethod.Head)
                {
                    var head = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                    head.Content.Headers.ContentLength = data.Length;
                    head.Headers.ETag = EntityTagHeaderValue.Parse(etag);
                    head.Headers.TryAddWithoutValidation("x-amz-version-id", "v-should-be-omitted-on-s3t");
                    return Task.FromResult(head);
                }
                var r = req.Headers.Range!.Ranges.Single();
                int start = (int)r.From!.Value, end = (int)r.To!.Value;
                byte[] slice = data[start..(end + 1)];
                var get = new HttpResponseMessage(HttpStatusCode.PartialContent) { Content = new ByteArrayContent(slice) };
                get.Content.Headers.ContentLength = slice.Length;
                get.Content.Headers.ContentRange = new ContentRangeHeaderValue(start, end, data.Length);
                get.Headers.ETag = EntityTagHeaderValue.Parse(etag);
                get.Headers.TryAddWithoutValidation("x-amz-version-id", "v-should-be-omitted-on-s3t");
                return Task.FromResult(get);
            });

            using var http = new HttpClient(handler);
            var creds = new RotatingCreds();
            // Even with ForcePathStyle=true, dedicated --table-s3 buckets MUST use virtual-hosted addressing!
            using var s3tIo = new IcebergS3FileIO(http, new Uri("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("abc12345--table-s3", "")], creds,
                new(scratch) { MaxRetries = 0, ForcePathStyle = true });

            // Mid-commit PUT hits ExpiredToken on gen-1 -> invalidates -> refreshes to gen-2 -> succeeds!
            await s3tIo.PutNewAsync("s3://abc12345--table-s3/data/p0.parquet", localFile, CancellationToken.None);
            Assert.Equal(1, creds.Invalidations);
            Assert.Equal(2, creds.Generation);

            // Read back on --table-s3: MUST use virtual host and MUST NOT include ?versionId= on GET!
            await using (var s = await s3tIo.OpenReadAsync("s3://abc12345--table-s3/data/p0.parquet"))
            {
                using var ms = new MemoryStream();
                await s.CopyToAsync(ms);
                Assert.Equal(data, ms.ToArray());
            }

            Assert.All(seenHosts, h => Assert.Equal("abc12345--table-s3.s3.us-east-1.amazonaws.com", h));
            Assert.All(seenPaths, p => Assert.Equal("/data/p0.parquet", p));
            Assert.DoesNotContain(seenQueries, q => q.Contains("versionId=", StringComparison.Ordinal));

            // Standard warehouse bucket with ForcePathStyle=false also uses virtual-hosted addressing!
            seenHosts.Clear();
            using var stdIo = new IcebergS3FileIO(http, new Uri("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("wh-bucket", "tbl/")], creds,
                new(scratch) { MaxRetries = 0, ForcePathStyle = false });
            var id = await stdIo.InspectAsync("s3://wh-bucket/tbl/f.parquet");
            Assert.Equal(data.Length, id.Length);
            Assert.Equal("wh-bucket.s3.us-east-1.amazonaws.com", Assert.Single(seenHosts));
        }
        finally
        {
            if (Directory.Exists(scratch)) Directory.Delete(scratch, recursive: true);
        }
    }

    private static HttpResponseMessage JsonResp(string json) => new(HttpStatusCode.OK)
    {
        Content = new StringContent(json, Encoding.UTF8, "application/json")
    };
}
