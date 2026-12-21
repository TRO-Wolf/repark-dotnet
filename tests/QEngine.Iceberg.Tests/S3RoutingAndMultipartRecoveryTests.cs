using System.Net;
using System.Security.Cryptography;
using System.Text;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.IO.S3;

public sealed class S3RoutingAndMultipartRecoveryTests : IDisposable
{
    private readonly string scratch = Directory.CreateTempSubdirectory("qengine-s3-routing-").FullName;

    public void Dispose()
    {
        if (Directory.Exists(scratch)) Directory.Delete(scratch, recursive: true);
    }

    [Fact]
    public async Task EnforcesVirtualHostedS3RoutingAndFallsBackToPathStyleForDottedBucketsOrForced()
    {
        var seen = new List<(string Host, string PathAndQuery)>();
        var handler = new StubHandler((req, _) =>
        {
            seen.Add((req.RequestUri!.Authority, req.RequestUri.PathAndQuery));
            if (req.Method == HttpMethod.Head)
            {
                var head = new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new ByteArrayContent([])
                };
                head.Content.Headers.ContentLength = 2;
                head.Headers.TryAddWithoutValidation("ETag", "\"etag-1\"");
                return head;
            }
            var resp = new HttpResponseMessage(HttpStatusCode.PartialContent)
            {
                Content = new ByteArrayContent("ok"u8.ToArray())
            };
            resp.Content.Headers.ContentRange = new System.Net.Http.Headers.ContentRangeHeaderValue(0, 1, 2);
            resp.Headers.TryAddWithoutValidation("ETag", "\"etag-1\"");
            return resp;
        });
        using var http = new HttpClient(handler);
        var creds = new RotatingProvider();

        // Standard bucket over HTTPS with ForcePathStyle=false -> virtual-hosted routing
        using (var vhost = new IcebergS3FileIO(http, new Uri("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
            [new IcebergS3LocationGrant("analytics-bucket", "warehouse/")], creds,
            new IcebergS3ReadOptions(scratch) { ForcePathStyle = false }))
        {
            await using var stream = await vhost.OpenReadAsync("s3://analytics-bucket/warehouse/part%3A0/file+1.parquet");
            using var ms = new MemoryStream();
            await stream.CopyToAsync(ms);
            Assert.Equal("ok"u8.ToArray(), ms.ToArray());
        }
        Assert.Equal(2, seen.Count); // HEAD + ranged GET
        Assert.All(seen, s =>
        {
            Assert.Equal("analytics-bucket.s3.us-east-1.amazonaws.com", s.Host);
            Assert.StartsWith("/warehouse/", s.PathAndQuery, StringComparison.Ordinal);
        });

        // Dotted bucket over HTTPS -> falls back to path-style to avoid wildcard TLS mismatch
        seen.Clear();
        using (var dotted = new IcebergS3FileIO(http, new Uri("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
            [new IcebergS3LocationGrant("analytics.dotted.bucket", "warehouse/")], creds,
            new IcebergS3ReadOptions(scratch) { ForcePathStyle = false }))
        {
            await using var stream = await dotted.OpenReadAsync("s3://analytics.dotted.bucket/warehouse/meta.json");
        }
        Assert.Equal(2, seen.Count);
        Assert.All(seen, s =>
        {
            Assert.Equal("s3.us-east-1.amazonaws.com", s.Host);
            Assert.StartsWith("/analytics.dotted.bucket/warehouse/", s.PathAndQuery, StringComparison.Ordinal);
        });
    }

    [Fact]
    public async Task MultipartUploadHonorsSseKmsRetries503AndExpiredTokenAndAbortsOnFailure()
    {
        var payload = new byte[4096];
        RandomNumberGenerator.Fill(payload);
        string srcFile = Path.Combine(scratch, "large.parquet");
        await File.WriteAllBytesAsync(srcFile, payload);
        byte[] sha = SHA256.HashData(payload);

        var parts = new System.Collections.Concurrent.ConcurrentDictionary<int, byte[]>();
        int initiateCalls = 0;
        int uploadPartCalls = 0;
        int completeCalls = 0;
        int abortCalls = 0;
        int injected503 = 0;
        int injectedExpired = 0;
        string? seenSse = null;
        string? seenKmsKey = null;
        string? seenBucketKey = null;

        var handler = new StubHandler((req, body) =>
        {
            string query = req.RequestUri!.Query;
            if (req.Method == HttpMethod.Post && query.Contains("uploads", StringComparison.Ordinal))
            {
                Interlocked.Increment(ref initiateCalls);
                if (req.Headers.TryGetValues("x-amz-server-side-encryption", out var sseVals))
                    seenSse = sseVals.Single();
                if (req.Headers.TryGetValues("x-amz-server-side-encryption-aws-kms-key-id", out var kmsVals))
                    seenKmsKey = kmsVals.Single();
                if (req.Headers.TryGetValues("x-amz-server-side-encryption-bucket-key-enabled", out var bkVals))
                    seenBucketKey = bkVals.Single();
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent(
                        "<InitiateMultipartUploadResult><UploadId>up-123</UploadId></InitiateMultipartUploadResult>",
                        Encoding.UTF8, "application/xml")
                };
            }
            if (req.Method == HttpMethod.Put && query.Contains("partNumber=", StringComparison.Ordinal))
            {
                Interlocked.Increment(ref uploadPartCalls);
                if (Interlocked.CompareExchange(ref injected503, 1, 0) == 0)
                {
                    return new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)
                    {
                        Content = new StringContent("<Error><Code>SlowDown</Code></Error>", Encoding.UTF8, "application/xml")
                    };
                }
                if (Interlocked.CompareExchange(ref injectedExpired, 1, 0) == 0)
                {
                    return new HttpResponseMessage(HttpStatusCode.BadRequest)
                    {
                        Content = new StringContent("<Error><Code>ExpiredToken</Code></Error>", Encoding.UTF8, "application/xml")
                    };
                }
                var qs = System.Web.HttpUtility.ParseQueryString(query);
                int partNum = int.Parse(qs["partNumber"]!);
                parts[partNum] = body;
                var resp = new HttpResponseMessage(HttpStatusCode.OK);
                resp.Headers.TryAddWithoutValidation("ETag", $"\"part-{partNum}\"");
                return resp;
            }
            if (req.Method == HttpMethod.Post && query.Contains("uploadId=up-123", StringComparison.Ordinal))
            {
                Interlocked.Increment(ref completeCalls);
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("<CompleteMultipartUploadResult><ETag>\"final-etag\"</ETag></CompleteMultipartUploadResult>",
                        Encoding.UTF8, "application/xml")
                };
            }
            if (req.Method == HttpMethod.Delete && query.Contains("uploadId=", StringComparison.Ordinal))
            {
                Interlocked.Increment(ref abortCalls);
                return new HttpResponseMessage(HttpStatusCode.NoContent);
            }
            return new HttpResponseMessage(HttpStatusCode.NotFound);
        });

        using var http = new HttpClient(handler);
        var creds = new RotatingProvider();
        using var files = new IcebergS3FileIO(http, new Uri("http://127.0.0.1:19999/"), "us-east-1",
            [new IcebergS3LocationGrant("qengine-bucket", "tables/")], creds,
            new IcebergS3ReadOptions(scratch)
            {
                ForcePathStyle = true,
                RetryDelay = TimeSpan.FromMilliseconds(1),
                MultipartThresholdBytes = 2048,
                MultipartPartBytes = 1024,
                SseType = "aws:kms",
                SseKmsKeyId = "arn:aws:kms:us-east-1:123456789012:key/test-key",
                SseBucketKeyEnabled = true,
            });

        await files.UploadPlannedAsync([("s3://qengine-bucket/tables/t1/data/large.parquet", srcFile, sha)], CancellationToken.None);
        Assert.Equal(1, initiateCalls);
        Assert.Equal(1, completeCalls);
        Assert.Equal(0, abortCalls);
        Assert.True(uploadPartCalls >= 6); // 4 parts + 1 SlowDown retry + 1 ExpiredToken refresh retry
        Assert.True(creds.Invalidations >= 1);
        Assert.Equal("aws:kms", seenSse);
        Assert.Equal("arn:aws:kms:us-east-1:123456789012:key/test-key", seenKmsKey);
        Assert.Equal("true", seenBucketKey);
        Assert.Equal(payload, parts.OrderBy(kv => kv.Key).SelectMany(kv => kv.Value).ToArray());

        // Now force a hard 403 AccessDenied on part 2 and verify AbortMultipartUpload fires cleanly!
        var abortHandler = new StubHandler((req, _) =>
        {
            string q = req.RequestUri!.Query;
            if (req.Method == HttpMethod.Post && q.Contains("uploads", StringComparison.Ordinal))
                return new HttpResponseMessage(HttpStatusCode.OK)
                {
                    Content = new StringContent("<InitiateMultipartUploadResult><UploadId>up-abort</UploadId></InitiateMultipartUploadResult>",
                        Encoding.UTF8, "application/xml")
                };
            if (req.Method == HttpMethod.Put && q.Contains("partNumber=1", StringComparison.Ordinal))
            {
                var ok = new HttpResponseMessage(HttpStatusCode.OK);
                ok.Headers.TryAddWithoutValidation("ETag", "\"p1\"");
                return ok;
            }
            if (req.Method == HttpMethod.Put && q.Contains("partNumber=2", StringComparison.Ordinal))
                return new HttpResponseMessage(HttpStatusCode.Forbidden)
                {
                    Content = new StringContent("<Error><Code>AccessDenied</Code></Error>", Encoding.UTF8, "application/xml")
                };
            if (req.Method == HttpMethod.Delete && q.Contains("uploadId=up-abort", StringComparison.Ordinal))
            {
                abortCalls++;
                return new HttpResponseMessage(HttpStatusCode.NoContent);
            }
            return new HttpResponseMessage(HttpStatusCode.NotFound);
        });
        using var abortHttp = new HttpClient(abortHandler);
        using var abortFiles = new IcebergS3FileIO(abortHttp, new Uri("http://127.0.0.1:19999/"), "us-east-1",
            [new IcebergS3LocationGrant("qengine-bucket", "tables/")], creds,
            new IcebergS3ReadOptions(scratch)
            {
                ForcePathStyle = true,
                MaxRetries = 0,
                MultipartThresholdBytes = 2048,
                MultipartPartBytes = 1024,
            });
        await Assert.ThrowsAnyAsync<Exception>(() =>
            abortFiles.UploadPlannedAsync([("s3://qengine-bucket/tables/t1/data/fail.parquet", srcFile, sha)], CancellationToken.None));
        Assert.Equal(1, abortCalls);
    }

    private sealed class RotatingProvider : IIcebergS3CredentialProvider
    {
        private int version = 1;
        public int Invalidations { get; private set; }
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(new IcebergS3Credentials($"ASIATESTKEY{version:D8}", $"secret-{version}", $"token-{version}"));
        public ValueTask InvalidateAsync(CancellationToken cancellationToken = default) { Invalidations++; version++; return ValueTask.CompletedTask; }
    }

    private sealed class StubHandler(Func<HttpRequestMessage, byte[], HttpResponseMessage> respond) : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            byte[] body = request.Content is null ? [] : await request.Content.ReadAsByteArrayAsync(cancellationToken).ConfigureAwait(false);
            var response = respond(request, body);
            response.RequestMessage = request;
            return response;
        }
    }
}
