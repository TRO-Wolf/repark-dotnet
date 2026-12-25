using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Xml.Linq;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.IO.S3;

public sealed class IcebergS3MultipartAndSignerTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 17, 15, 0, 0, TimeSpan.Zero);

    [Fact]
    public void SigV4DoubleEncodesRestPathsForS3TablesAndGlueButSingleEncodesS3()
    {
        var creds = new IcebergS3Credentials("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "tok-123");
        using var s3Req = new HttpRequestMessage(HttpMethod.Get, "https://s3.us-east-1.amazonaws.com/bucket/a%20b/c%1Fd");
        using var tablesReq = new HttpRequestMessage(HttpMethod.Get, "https://s3tables.us-east-1.amazonaws.com/iceberg/v1/namespaces/a%1Fb/tables/t%201");
        using var glueReq = new HttpRequestMessage(HttpMethod.Get, "https://glue.us-east-1.amazonaws.com/iceberg/v1/namespaces/a%1Fb/tables/t%201");

        IcebergS3Signer.Sign(s3Req, "us-east-1", creds, Now, service: "s3");
        IcebergS3Signer.Sign(tablesReq, "us-east-1", creds, Now, service: "s3tables");
        IcebergS3Signer.Sign(glueReq, "us-east-1", creds, Now, service: "glue");

        VerifySignature(s3Req, "us-east-1", "s3", "/bucket/a%20b/c%1Fd", []);
        VerifySignature(tablesReq, "us-east-1", "s3tables", "/iceberg/v1/namespaces/a%251Fb/tables/t%25201", []);
        VerifySignature(glueReq, "us-east-1", "glue", "/iceberg/v1/namespaces/a%251Fb/tables/t%25201", []);
    }

    [Fact]
    public void SigV4RejectsUnsupportedService()
    {
        using var req = new HttpRequestMessage(HttpMethod.Get, "https://example.com/");
        Assert.Throws<ArgumentException>(() => IcebergS3Signer.Sign(req, "us-east-1", new("AKIA123", "secret"), Now, service: "dynamodb"));
    }

    [Fact]
    public async Task PutBytesSupportsConditionalIfNoneMatchIfMatchAndConflict()
    {
        string? seenIfNoneMatch = null;
        string? seenIfMatch = null;
        int call = 0;
        var handler = new StubHandler(req =>
        {
            call++;
            seenIfNoneMatch = req.Headers.IfNoneMatch.ToString();
            seenIfMatch = req.Headers.IfMatch.ToString();
            if (call == 3) return new HttpResponseMessage(HttpStatusCode.PreconditionFailed);
            var resp = new HttpResponseMessage(HttpStatusCode.OK);
            resp.Headers.ETag = new EntityTagHeaderValue($"\"etag-{call}\"");
            resp.Headers.Add("x-amz-version-id", $"v{call}");
            return resp;
        });
        string scratch = Directory.CreateTempSubdirectory("s3-put-").FullName;
        try
        {
            using var http = new HttpClient(handler);
            using var io = new IcebergS3FileIO(http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("warehouse", "tbl/")], new FixedCreds(), new(scratch) { Clock = new FixedClock() });

            var first = await io.PutBytesAsync("s3://warehouse/tbl/meta.json", "{}"u8.ToArray(), "application/json", ifNoneMatch: true);
            Assert.Equal("*", seenIfNoneMatch);
            Assert.Equal("\"etag-1\"", first.ETag);
            Assert.Equal("v1", first.VersionId);

            var second = await io.PutBytesAsync("s3://warehouse/tbl/meta.json", "{}"u8.ToArray(), "application/json", ifNoneMatch: false, ifMatchETag: "\"etag-1\"");
            Assert.Equal("\"etag-1\"", seenIfMatch);
            Assert.Equal("\"etag-2\"", second.ETag);

            await Assert.ThrowsAsync<IcebergConflictException>(async () =>
                await io.PutBytesAsync("s3://warehouse/tbl/meta.json", "{}"u8.ToArray(), "application/json", ifNoneMatch: true));
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public async Task MultipartUploadStreamsPartsConditionallyCompletesAndAbortsOnFailure()
    {
        var events = new List<string>();
        var receivedParts = new Dictionary<int, byte[]>();
        var expectedPartChecksums = new Dictionary<int, string>();
        bool failSecondPart = false;
        var handler = new StubHandler(req =>
        {
            string query = req.RequestUri!.Query;
            if (req.Method == HttpMethod.Post && query.Contains("uploads="))
            {
                events.Add("init");
                Assert.Equal("SHA256", req.Headers.GetValues("x-amz-checksum-algorithm").Single());
                return new(HttpStatusCode.OK)
                {
                    Content = new StringContent("<InitiateMultipartUploadResult><UploadId>up-1</UploadId></InitiateMultipartUploadResult>", Encoding.UTF8, "application/xml")
                };
            }
            if (req.Method == HttpMethod.Put && query.Contains("partNumber="))
            {
                int part = int.Parse(query.Split("partNumber=")[1].Split('&')[0]);
                events.Add($"part-{part}");
                if (failSecondPart && part == 2) return new(HttpStatusCode.InternalServerError);
                byte[] partBytes = req.Content!.ReadAsByteArrayAsync().GetAwaiter().GetResult();
                string checksum = Convert.ToBase64String(SHA256.HashData(partBytes));
                Assert.Equal(checksum, req.Headers.GetValues("x-amz-checksum-sha256").Single());
                receivedParts[part] = partBytes;
                expectedPartChecksums[part] = checksum;
                var r = new HttpResponseMessage(HttpStatusCode.OK);
                r.Headers.ETag = new EntityTagHeaderValue($"\"p{part}\"");
                return r;
            }
            if (req.Method == HttpMethod.Post && query.Contains("uploadId=up-1"))
            {
                events.Add("complete");
                Assert.Equal("*", req.Headers.IfNoneMatch.ToString());
                Assert.False(req.Headers.Contains("x-amz-checksum-sha256"));
                byte[] xmlBytes = req.Content!.ReadAsByteArrayAsync().GetAwaiter().GetResult();
                Assert.Equal(Convert.ToHexStringLower(SHA256.HashData(xmlBytes)),
                    req.Headers.GetValues("x-amz-content-sha256").Single());
                var xml = XElement.Parse(Encoding.UTF8.GetString(xmlBytes));
                var partEls = xml.Elements("Part").ToArray();
                Assert.Equal(3, partEls.Length);
                foreach (var p in partEls)
                {
                    int num = int.Parse(p.Element("PartNumber")!.Value);
                    Assert.Equal(expectedPartChecksums[num], p.Element("ChecksumSHA256")!.Value);
                }
                return new(HttpStatusCode.OK)
                {
                    Content = new StringContent("<CompleteMultipartUploadResult><ETag>\"final-3\"</ETag></CompleteMultipartUploadResult>", Encoding.UTF8, "application/xml")
                };
            }
            if (req.Method == HttpMethod.Delete && query.Contains("uploadId=up-1"))
            {
                events.Add("abort");
                return new(HttpStatusCode.NoContent);
            }
            throw new InvalidOperationException($"Unexpected request {req.Method} {req.RequestUri}");
        });

        string scratch = Directory.CreateTempSubdirectory("s3-mp-").FullName;
        string source = Path.Combine(scratch, "data.parquet");
        byte[] payload = new byte[5000];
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
                    MaxConcurrentRequests = 1,
                    MultipartThresholdBytes = 2048,
                    MultipartPartBytes = 2048
                });

            await io.PutNewAsync("s3://warehouse/tbl/data.parquet", source, CancellationToken.None);
            Assert.Equal(["init", "part-1", "part-2", "part-3", "complete"], events);
            byte[] reassembled = receivedParts.OrderBy(kv => kv.Key).SelectMany(kv => kv.Value).ToArray();
            Assert.Equal(payload, reassembled);

            events.Clear();
            failSecondPart = true;
            await Assert.ThrowsAsync<IOException>(() => io.PutNewAsync("s3://warehouse/tbl/data2.parquet", source, CancellationToken.None));
            Assert.Equal(["init", "part-1", "part-2", "abort"], events);
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Fact]
    public void SigV4CanonicalizesMultiValueAndDuplicateHeadersWithoutSpacesAroundCommas()
    {
        var creds = new IcebergS3Credentials("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY");
        using var req = new HttpRequestMessage(HttpMethod.Put, "https://s3.us-east-1.amazonaws.com/bucket/key")
        {
            Content = new ByteArrayContent([])
        };
        req.Headers.TryAddWithoutValidation("X-Custom-Multi", ["  foo   bar  ", "  baz  "]);
        req.Headers.TryAddWithoutValidation("x-dup", "  first  ");
        req.Content.Headers.TryAddWithoutValidation("X-Dup", "  second   val  ");

        IcebergS3Signer.Sign(req, "us-east-1", creds, Now, service: "s3");

        string auth = req.Headers.Authorization!.Parameter!;
        string signedHeaders = auth.Split("SignedHeaders=")[1].Split(',')[0];
        Assert.Equal(signedHeaders.Split(';').Distinct().Count(), signedHeaders.Split(';').Length);

        var grouped = req.Headers.Concat(req.Content.Headers)
            .GroupBy(h => h.Key.ToLowerInvariant(), StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => string.Join(',', g.SelectMany(x => x.Value)
                .Select(v => string.Join(' ', v.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries)))), StringComparer.Ordinal);
        Assert.Equal("foo bar,baz", grouped["x-custom-multi"]);
        Assert.Equal("first,second val", grouped["x-dup"]);
        VerifySignatureWithHeaders(req, "us-east-1", "s3", "/bucket/key", [], grouped);
    }

    [Fact]
    public void EnforcesFiveMiBMinimumMultipartPartSizeOnNonLoopbackEndpoints()
    {
        string scratch = Directory.CreateTempSubdirectory("s3-minpart-").FullName;
        try
        {
            using var http = new HttpClient(new StubHandler(_ => new(HttpStatusCode.OK)));
            Assert.Throws<ArgumentOutOfRangeException>(() => new IcebergS3FileIO(
                http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("warehouse", "tbl/")], new FixedCreds(), new(scratch) { MultipartPartBytes = 2048 }));
            using var valid = new IcebergS3FileIO(
                http, new("https://s3.us-east-1.amazonaws.com/"), "us-east-1",
                [new("warehouse", "tbl/")], new FixedCreds(), new(scratch) { MultipartPartBytes = 5 * 1024 * 1024 });
            valid.Dispose();
            valid.Dispose();
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Theory]
    [InlineData(HttpStatusCode.Conflict)]
    [InlineData(HttpStatusCode.PreconditionFailed)]
    public async Task MapsConflictAndPreconditionFailedOnPutNewPutBytesAndMultipartComplete(HttpStatusCode status)
    {
        var handler = new StubHandler(req =>
        {
            string q = req.RequestUri!.Query;
            if (req.Method == HttpMethod.Post && q.Contains("uploads="))
                return new(HttpStatusCode.OK) { Content = new StringContent("<InitiateMultipartUploadResult><UploadId>up-c</UploadId></InitiateMultipartUploadResult>", Encoding.UTF8, "application/xml") };
            if (req.Method == HttpMethod.Put && q.Contains("partNumber="))
            {
                var r = new HttpResponseMessage(HttpStatusCode.OK);
                r.Headers.ETag = new EntityTagHeaderValue("\"p1\"");
                return r;
            }
            if (req.Method == HttpMethod.Delete && q.Contains("uploadId=up-c"))
                return new(HttpStatusCode.NoContent);
            return new(status);
        });
        string scratch = Directory.CreateTempSubdirectory("s3-conflict-").FullName;
        string smallFile = Path.Combine(scratch, "small.bin");
        string largeFile = Path.Combine(scratch, "large.bin");
        await File.WriteAllBytesAsync(smallFile, new byte[100]);
        await File.WriteAllBytesAsync(largeFile, new byte[3000]);
        try
        {
            using var http = new HttpClient(handler);
            using var io = new IcebergS3FileIO(http, new("http://127.0.0.1:9001/"), "us-east-1",
                [new("warehouse", "tbl/")], new FixedCreds(), new(scratch)
                {
                    Clock = new FixedClock(),
                    MultipartThresholdBytes = 1024,
                    MultipartPartBytes = 2048
                });
            await Assert.ThrowsAsync<IcebergConflictException>(async () =>
                await io.PutBytesAsync("s3://warehouse/tbl/a.json", "{}"u8.ToArray(), "application/json", ifNoneMatch: true));
            await Assert.ThrowsAsync<IcebergConflictException>(() =>
                io.PutNewAsync("s3://warehouse/tbl/small.bin", smallFile, CancellationToken.None));
            await Assert.ThrowsAsync<IcebergConflictException>(() =>
                io.PutNewAsync("s3://warehouse/tbl/large.bin", largeFile, CancellationToken.None));
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    [Theory]
    [InlineData(HttpStatusCode.Unauthorized)]
    [InlineData(HttpStatusCode.Forbidden)]
    public async Task MapsUnauthorizedAndForbiddenOnPublicationWritesAndRejectsDefaultHeaders(HttpStatusCode status)
    {
        var handler = new StubHandler(_ => new(status));
        string scratch = Directory.CreateTempSubdirectory("s3-denied-").FullName;
        string smallFile = Path.Combine(scratch, "small.bin");
        await File.WriteAllBytesAsync(smallFile, new byte[64]);
        try
        {
            using var http = new HttpClient(handler);
            using var io = new IcebergS3FileIO(http, new("http://127.0.0.1:9002/"), "us-east-1",
                [new("warehouse", "tbl/")], new FixedCreds(), new(scratch) { Clock = new FixedClock() });
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
                await io.PutBytesAsync("s3://warehouse/tbl/a.json", "{}"u8.ToArray(), "application/json"));
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                io.PutNewAsync("s3://warehouse/tbl/small.bin", smallFile, CancellationToken.None));

            http.DefaultRequestHeaders.Add("X-Leak", "bad");
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await io.PutBytesAsync("s3://warehouse/tbl/a.json", "{}"u8.ToArray(), "application/json"));
        }
        finally { Directory.Delete(scratch, recursive: true); }
    }

    private static void VerifySignature(HttpRequestMessage req, string region, string service, string expectedCanonicalPath, byte[] body)
    {
        var allHeaders = req.Headers.Concat(req.Content?.Headers.AsEnumerable() ?? [])
            .GroupBy(h => h.Key.ToLowerInvariant(), StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => string.Join(',', g.SelectMany(h => h.Value)
                .Select(v => string.Join(' ', v.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries)))), StringComparer.Ordinal);
        VerifySignatureWithHeaders(req, region, service, expectedCanonicalPath, body, allHeaders);
    }

    private static void VerifySignatureWithHeaders(HttpRequestMessage req, string region, string service,
        string expectedCanonicalPath, byte[] body, IReadOnlyDictionary<string, string> allHeaders)
    {
        string auth = req.Headers.Authorization!.Parameter!;
        Assert.Contains($"/{region}/{service}/aws4_request,", auth);
        string signedHeaders = auth.Split("SignedHeaders=")[1].Split(',')[0];
        string providedSig = auth.Split("Signature=")[1];
        string canonicalHeaders = string.Concat(signedHeaders.Split(';').Select(k => k + ":" + allHeaders[k] + "\n"));
        string payloadHash = Convert.ToHexStringLower(SHA256.HashData(body));
        string canonical = $"{req.Method.Method}\n{expectedCanonicalPath}\n\n{canonicalHeaders}\n{signedHeaders}\n{payloadHash}";
        string stamp = Now.UtcDateTime.ToString("yyyyMMdd'T'HHmmss'Z'");
        string date = stamp[..8];
        string scope = $"{date}/{region}/{service}/aws4_request";
        string toSign = $"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)))}";
        byte[] kDate = HMACSHA256.HashData(Encoding.UTF8.GetBytes("AWS4wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"), Encoding.UTF8.GetBytes(date));
        byte[] kRegion = HMACSHA256.HashData(kDate, Encoding.UTF8.GetBytes(region));
        byte[] kService = HMACSHA256.HashData(kRegion, Encoding.UTF8.GetBytes(service));
        byte[] kSigning = HMACSHA256.HashData(kService, Encoding.UTF8.GetBytes("aws4_request"));
        string expectedSig = Convert.ToHexStringLower(HMACSHA256.HashData(kSigning, Encoding.UTF8.GetBytes(toSign)));
        Assert.Equal(expectedSig, providedSig);
    }

    private sealed class FixedClock : TimeProvider { public override DateTimeOffset GetUtcNow() => Now; }
    private sealed class FixedCreds : IIcebergS3CredentialProvider
    {
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken ct = default) =>
            ValueTask.FromResult(new IcebergS3Credentials("AKIAEXAMPLE", "secret-key", "session-tok", Now.AddHours(1)));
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
