using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Text;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.IO.S3;

public sealed partial class IcebergS3FileIOTests : IDisposable
{
    private const string Location = "s3://fixture-bucket/allowed/a.parquet";
    private const string Tag = "\"immutable-etag\"";
    private readonly string scratch = Path.Combine(Path.GetTempPath(), "qengine-s3-tests-" + Guid.NewGuid().ToString("N"));
    private static readonly Uri Endpoint = new("https://objects.example/");
    private static readonly DateTimeOffset ExampleTime = new(2013, 5, 24, 0, 0, 0, TimeSpan.Zero);

    // Public AWS examples, not live credentials. Source contains exact independent expected signatures.
    // https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sig-v4-header-based-auth.html
    [Theory]
    [InlineData("https://examplebucket.s3.amazonaws.com/test.txt", true, "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41")]
    [InlineData("https://examplebucket.s3.amazonaws.com/?lifecycle", false, "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543")]
    [InlineData("https://examplebucket.s3.amazonaws.com/?prefix=J&max-keys=2", false, "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7")]
    public void MatchesPublishedAwsS3SignatureVectors(string uri, bool range, string signature)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, uri);
        if (range) request.Headers.Range = new(0, 9);
        IcebergS3Signer.Sign(request, "us-east-1", new("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"), ExampleTime);
        Assert.EndsWith("Signature=" + signature, request.Headers.Authorization!.ToString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("s3://other-bucket/allowed/a.parquet")]
    [InlineData("s3://fixture-bucket/allowed-other/a.parquet")]
    [InlineData("s3://fixture-bucket/allowed/../outside")]
    [InlineData("s3://fixture-bucket/allowed/%2e%2e/outside")]
    [InlineData("s3://fixture-bucket/allowed%2fa.parquet")]
    [InlineData("s3://fixture-bucket/allowed/a.parquet?versionId=unsafe")]
    [InlineData("https://objects.example/fixture-bucket/allowed/a.parquet")]
    public async Task RejectsUngrantedAndAmbiguousLocationsBeforeCredentialsOrHttp(string location)
    {
        var provider = new Provider();
        var handler = new Stub((request, index) => throw new Xunit.Sdk.XunitException("Unexpected request"));
        using var http = new HttpClient(handler);
        using var files = Files(http, provider);
        await Assert.ThrowsAnyAsync<UnauthorizedAccessException>(async () => await files.InspectAsync(location));
        Assert.Equal(0, provider.Calls);
        Assert.Empty(handler.Requests);
    }

    [Fact]
    public async Task ReadsRealJavaParquetThroughPinnedValidatedRangesAndStagesIt()
    {
        byte[] data = File.ReadAllBytes(Path.Combine(AppContext.BaseDirectory, "fixtures", "iceberg", "v2-deletes", "data", "a.parquet"));
        var handler = new Stub((request, index) => ObjectResponse(request, data, "version+/?one"));
        using var http = new HttpClient(handler);
        var provider = new Provider();
        using var files = Files(http, provider, Options() with { MaxRangeBytes = 128 });
        var identity = await files.InspectAsync(Location);
        Assert.Equal(data.Length, identity.Length);
        Assert.Equal(Tag, identity.ETag);
        Assert.Equal("version+/?one", identity.VersionId);
        Assert.Equal(data[2..9], await files.ReadRangeAsync(identity, 2, 7));
        await using (var stream = await files.OpenReadAsync(Location))
        {
            using var result = new MemoryStream();
            await stream.CopyToAsync(result);
            Assert.Equal(data, result.ToArray());
        }
        string path;
        await using (var staged = await files.StageAsync(identity))
        {
            path = staged.Path;
            Assert.Equal(data, await File.ReadAllBytesAsync(path));
            Assert.Equal(data.Length, files.ReservedScratchBytes);
        }
        Assert.False(File.Exists(path));
        Assert.Equal(0, files.ReservedScratchBytes);
        Assert.All(handler.Requests.Where(r => r.Method == "GET"), request =>
        {
            Assert.Contains("versionId=version%2B%2F%3Fone", request.Uri);
            Assert.Equal(Tag, request.IfMatch);
            Assert.Contains("if-match", request.Authorization);
        });
        Assert.Equal(handler.Requests.Count, provider.Calls);
    }

    [Fact]
    public async Task MetadataReadsLeaveNoScratchAndConcurrentStagesCreateAPrivateDirectory()
    {
        using var http = new HttpClient(new ConcurrentStub());
        using var files = Files(http);
        await using (var metadata = await files.OpenReadAsync(Location)) Assert.Equal(3, metadata.Length);
        Assert.False(Directory.Exists(scratch));
        var stages = await Task.WhenAll(Enumerable.Range(0, 2).Select(_ => Task.Run(async () => await files.StageAsync(new(Location, 3, Tag, "v1")))));
        try
        {
            Assert.Equal(2, Directory.EnumerateFiles(scratch).Count());
            if (!OperatingSystem.IsWindows())
                Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute, File.GetUnixFileMode(scratch));
        }
        finally { foreach (var stage in stages) stage.Dispose(); }
        Assert.Empty(Directory.EnumerateFiles(scratch));
        Assert.Equal(0, files.ReservedScratchBytes);
    }

    [Fact]
    public async Task LazyStagingRechecksLinksAndReleasesItsReservation()
    {
        if (OperatingSystem.IsWindows()) return;
        using var target = new TemporaryDirectory();
        using var http = new HttpClient(new Stub((request, index) => throw new Xunit.Sdk.XunitException("Links must fail before HTTP")));
        using var files = Files(http);
        Directory.CreateSymbolicLink(scratch, target.Path);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await files.StageAsync(new(Location, 3, Tag, "v1")));
        Assert.Empty(Directory.EnumerateFileSystemEntries(target.Path));
        Assert.Equal(0, files.ReservedScratchBytes);
        Directory.Delete(scratch);
    }

    [Theory]
    [InlineData("status")]
    [InlineData("offset")]
    [InlineData("end")]
    [InlineData("total")]
    [InlineData("etag")]
    [InlineData("weak-etag")]
    [InlineData("version")]
    [InlineData("length")]
    [InlineData("extra")]
    [InlineData("encoding")]
    public async Task RejectsUnfencedOrInexactRangeResponses(string corruption)
    {
        var handler = new Stub((request, index) =>
        {
            var response = ObjectResponse(request, [0, 1, 2, 3, 4], "v1");
            switch (corruption)
            {
                case "status": response.StatusCode = HttpStatusCode.OK; break;
                case "offset": response.Content.Headers.ContentRange = new(1, 3, 5); break;
                case "end": response.Content.Headers.ContentRange = new(2, 4, 5); break;
                case "total": response.Content.Headers.ContentRange = new(2, 3, 6); break;
                case "etag": response.Headers.ETag = new("\"changed\""); break;
                case "weak-etag": response.Headers.ETag = new(Tag, isWeak: true); break;
                case "version": response.Headers.Remove("x-amz-version-id"); response.Headers.Add("x-amz-version-id", "v2"); break;
                case "length": response.Content.Headers.ContentLength = 3; break;
                case "extra": response.Content = new ByteArrayContent([2, 3, 4]); response.Content.Headers.ContentLength = 2; response.Content.Headers.ContentRange = new(2, 3, 5); break;
                case "encoding": response.Content.Headers.ContentEncoding.Add("gzip"); break;
            }
            return response;
        });
        using var http = new HttpClient(handler);
        using var files = Files(http);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await files.ReadRangeAsync(new(Location, 5, Tag, "v1"), 2, 2));
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task RetriesTransientReadsWithFreshSessionCredentials()
    {
        var handler = new Stub((request, index) => index == 0 ? new(HttpStatusCode.ServiceUnavailable) : ObjectResponse(request, [1, 2, 3], "v1"));
        var provider = new Provider(index => new("ACCESS" + index, "fake-secret", "session-" + index));
        using var http = new HttpClient(handler);
        using var files = Files(http, provider, Options() with { MaxRetries = 1, RetryDelay = TimeSpan.Zero });
        Assert.Equal(new byte[] { 1, 2, 3 }, await files.ReadRangeAsync(new(Location, 3, Tag, "v1"), 0, 3));
        Assert.Equal(2, provider.Calls);
        Assert.Contains("Credential=ACCESS1/", handler.Requests[0].Authorization);
        Assert.Contains("Credential=ACCESS2/", handler.Requests[1].Authorization);
        Assert.Equal(new[] { "session-1", "session-2" }, handler.Requests.Select(request => request.SessionToken));
        Assert.All(handler.Requests, request => Assert.Contains("x-amz-security-token", request.Authorization));
    }

    [Fact]
    public async Task RetriesPinnedShortReadsButNeverReturnsPartialBytes()
    {
        var handler = new Stub((request, index) =>
        {
            var response = ObjectResponse(request, [1, 2, 3], "v1");
            if (index == 0)
            {
                response.Content = new ByteArrayContent([1]);
                response.Content.Headers.ContentLength = 3;
                response.Content.Headers.ContentRange = new(0, 2, 3);
            }
            return response;
        });
        using var http = new HttpClient(handler);
        using var files = Files(http, options: Options() with { MaxRetries = 1, RetryDelay = TimeSpan.Zero });
        Assert.Equal(new byte[] { 1, 2, 3 }, await files.ReadRangeAsync(new(Location, 3, Tag, "v1"), 0, 3));
        Assert.Equal(2, handler.Requests.Count);
    }

    [Fact]
    public async Task BoundsScratchAcrossLiveStagedFilesAndCleansFailedStaging()
    {
        bool corrupt = false;
        var handler = new Stub((request, index) =>
        {
            var response = ObjectResponse(request, [1, 2, 3, 4, 5], "v1");
            if (corrupt && request.Headers.Range!.Ranges.Single().From == 2) response.Headers.ETag = new("\"changed\"");
            return response;
        });
        using var http = new HttpClient(handler);
        using var files = Files(http, options: Options() with { MaxRangeBytes = 2, MaxScratchBytes = 5 });
        var identity = new IcebergS3ObjectIdentity(Location, 5, Tag, "v1");
        var first = await files.StageAsync(identity);
        Assert.Equal(5, files.ReservedScratchBytes);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await files.StageAsync(identity));
        first.Dispose(); first.Dispose();
        Assert.Equal(0, files.ReservedScratchBytes);
        Assert.Empty(Directory.EnumerateFiles(scratch));
        corrupt = true;
        await Assert.ThrowsAsync<InvalidDataException>(async () => await files.StageAsync(identity));
        Assert.Equal(0, files.ReservedScratchBytes);
        Assert.Empty(Directory.EnumerateFiles(scratch));
    }

    [Fact]
    public async Task MemoryRangeAndStagingLimitsFailBeforeDownloadingData()
    {
        var handler = new Stub((request, index) => ObjectResponse(request, [1, 2, 3, 4, 5], "v1"));
        using var http = new HttpClient(handler);
        using var files = Files(http, options: Options() with { MaxRangeBytes = 2, MaxInMemoryObjectBytes = 4, MaxStagedObjectBytes = 4 });
        var identity = new IcebergS3ObjectIdentity(Location, 5, Tag, "v1");
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await files.ReadRangeAsync(identity, 0, 3));
        await Assert.ThrowsAsync<InvalidDataException>(async () => await files.StageAsync(identity));
        Assert.Empty(handler.Requests);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await files.OpenReadAsync(Location));
        Assert.Single(handler.Requests);
        Assert.Equal("HEAD", handler.Requests[0].Method);
    }

    [Fact]
    public async Task ExpiredCredentialsAndCancellationNeverReachTheHttpTransport()
    {
        var handler = new Stub((request, index) => ObjectResponse(request, [1], null));
        using var http = new HttpClient(handler);
        using var files = Files(http, new Provider(_ => new("EXPIRED", "fake-secret", expiresAt: DateTimeOffset.UnixEpoch)));
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await files.InspectAsync(Location));
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await files.InspectAsync(Location, cancelled.Token));
        Assert.Empty(handler.Requests);
        Assert.DoesNotContain("fake-secret", new IcebergS3Credentials("ACCESS", "fake-secret").ToString());
    }

    [Fact]
    public async Task CancellingAStagedBodyReadReleasesQuotaAndDeletesThePartialFile()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handler = new Stub((request, index) =>
        {
            var response = ObjectResponse(request, [1], null);
            response.Content = new StreamContent(new BlockingStream(started));
            response.Content.Headers.ContentLength = 1;
            response.Content.Headers.ContentRange = new(0, 0, 1);
            return response;
        });
        using var http = new HttpClient(handler);
        using var files = Files(http);
        using var cancelled = new CancellationTokenSource();
        var stage = files.StageAsync(new(Location, 1, Tag, null), cancelled.Token).AsTask();
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, files.ReservedScratchBytes);
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await stage);
        Assert.Equal(0, files.ReservedScratchBytes);
        Assert.Empty(Directory.EnumerateFiles(scratch));
        Assert.Single(handler.Requests);
    }

    [Fact]
    public async Task FileIODisposalCancelsAnActiveRead()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handler = new Stub((request, index) =>
        {
            var response = ObjectResponse(request, [1], null);
            response.Content = new StreamContent(new BlockingStream(started));
            response.Content.Headers.ContentLength = 1;
            response.Content.Headers.ContentRange = new(0, 0, 1);
            return response;
        });
        using var http = new HttpClient(handler);
        using var files = Files(http);
        var read = files.ReadRangeAsync(new(Location, 1, Tag, null), 0, 1).AsTask();
        await started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        files.Dispose();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await read);
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await files.InspectAsync(Location));
    }

    [Fact]
    public async Task ZeroLengthStagesStillConsumeTheFileCountQuota()
    {
        using var http = new HttpClient(new Stub((request, index) => throw new Xunit.Sdk.XunitException("Empty ranges require no HTTP request")));
        using var files = Files(http, options: Options() with { MaxStagedFiles = 1, MaxScratchBytes = 0 });
        var identity = new IcebergS3ObjectIdentity(Location, 0, Tag, null);
        using (var first = await files.StageAsync(identity))
            await Assert.ThrowsAsync<InvalidDataException>(async () => await files.StageAsync(identity));
        using var second = await files.StageAsync(identity);
        Assert.Equal(0, new FileInfo(second.Path).Length);
    }

    [Fact]
    public async Task RejectsRedirectsPreconditionsAndDeniedAccessWithoutRetryingOrEchoingErrors()
    {
        var handler = new Stub((request, index) => new(index == 0 ? HttpStatusCode.TemporaryRedirect : index == 1 ? HttpStatusCode.PreconditionFailed : HttpStatusCode.Forbidden)
        { Content = new StringContent("private-secret"), Headers = { Location = new Uri("https://hostile.invalid/") } });
        using var http = new HttpClient(handler);
        using var files = Files(http, options: Options() with { MaxRetries = 2 });
        var identity = new IcebergS3ObjectIdentity(Location, 1, Tag, null);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await files.ReadRangeAsync(identity, 0, 1));
        await Assert.ThrowsAsync<InvalidDataException>(async () => await files.ReadRangeAsync(identity, 0, 1));
        var error = await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await files.ReadRangeAsync(identity, 0, 1));
        Assert.DoesNotContain("private-secret", error.ToString());
        Assert.Equal(3, handler.Requests.Count);
        Assert.All(handler.Requests, request => Assert.StartsWith("https://fixture-bucket.objects.example/", request.Uri, StringComparison.Ordinal));
    }

    [Fact]
    public async Task OwnedTransportRefusesAnOffOriginRedirect()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        try
        {
            using var files = IcebergS3FileIO.Create(new Uri($"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}/"), "us-east-1",
                [new("fixture-bucket", "allowed/")], new Provider(), Options());
            var inspect = files.InspectAsync(Location, timeout.Token).AsTask();
            using var connection = await listener.AcceptTcpClientAsync(timeout.Token);
            await using var stream = connection.GetStream();
            using var reader = new StreamReader(stream, Encoding.ASCII, leaveOpen: true);
            var headers = new List<string>();
            while (await reader.ReadLineAsync(timeout.Token) is { Length: > 0 } line) headers.Add(line);
            Assert.Contains(headers, header => header.StartsWith("Authorization: AWS4-HMAC-SHA256", StringComparison.Ordinal));
            await stream.WriteAsync(Encoding.ASCII.GetBytes("HTTP/1.1 307 Temporary Redirect\r\nLocation: https://hostile.invalid/secret\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"), timeout.Token);
            await Assert.ThrowsAsync<InvalidDataException>(async () => await inspect);
        }
        finally { listener.Stop(); }
    }

    private IcebergS3ReadOptions Options() => new(scratch) { MaxRetries = 0 };
    private IcebergS3FileIO Files(HttpClient http, Provider? provider = null, IcebergS3ReadOptions? options = null) =>
        new(http, Endpoint, "us-east-1", [new("fixture-bucket", "allowed/")], provider ?? new(), options ?? Options());

    private static HttpResponseMessage ObjectResponse(HttpRequestMessage request, byte[] data, string? version)
    {
        var range = request.Headers.Range?.Ranges.Single();
        long start = range?.From ?? 0, end = range?.To ?? data.Length - 1;
        byte[] body = request.Method == HttpMethod.Head ? [] : data[(int)start..((int)end + 1)];
        var response = new HttpResponseMessage(request.Method == HttpMethod.Head ? HttpStatusCode.OK : HttpStatusCode.PartialContent)
        { Content = new ByteArrayContent(body), Headers = { ETag = new(Tag) } };
        response.Content.Headers.ContentLength = request.Method == HttpMethod.Head ? data.Length : body.Length;
        if (request.Method != HttpMethod.Head) response.Content.Headers.ContentRange = new(start, end, data.Length);
        if (version is not null) response.Headers.Add("x-amz-version-id", version);
        return response;
    }

    private sealed class Provider(Func<int, IcebergS3Credentials>? provide = null) : IIcebergS3CredentialProvider
    {
        internal int Calls;
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default)
        { cancellationToken.ThrowIfCancellationRequested(); return ValueTask.FromResult(provide?.Invoke(++Calls) ?? Default()); }
        private IcebergS3Credentials Default() { Calls++; return new("FAKEACCESS", "fake-secret"); }
    }
    private sealed class TemporaryDirectory : IDisposable
    {
        public string Path { get; } = Directory.CreateTempSubdirectory("qengine-s3-link-target-").FullName;
        public void Dispose() => Directory.Delete(Path, recursive: true);
    }
    private sealed class ConcurrentStub : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            Task.FromResult(ObjectResponse(request, [1, 2, 3], "v1"));
    }
    private sealed class Stub(Func<HttpRequestMessage, int, HttpResponseMessage> respond) : HttpMessageHandler
    {
        internal List<(string Method, string Uri, string Authorization, string? SessionToken, string? IfMatch)> Requests { get; } = [];
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int index = Requests.Count;
            Requests.Add((request.Method.Method, request.RequestUri!.AbsoluteUri, request.Headers.Authorization!.ToString(),
                request.Headers.TryGetValues("x-amz-security-token", out var session) ? session.Single() : null, request.Headers.IfMatch.SingleOrDefault()?.ToString()));
            var response = respond(request, index); response.RequestMessage ??= request; return Task.FromResult(response);
        }
    }

    private sealed class BlockingStream(TaskCompletionSource started) : Stream
    {
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        { started.TrySetResult(); await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken); return 0; }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override void Flush() => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
    public void Dispose() { if (Directory.Exists(scratch)) Directory.Delete(scratch, recursive: true); }
}
