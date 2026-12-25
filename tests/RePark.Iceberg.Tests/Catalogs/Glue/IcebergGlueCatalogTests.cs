using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs.Glue;

public sealed class IcebergGlueCatalogTests
{
    private const string Prefix = "iceberg-fixture://v2-deletes/";
    private const string Account = "123456789012";
    private static readonly DateTimeOffset Now = new(2026, 12, 6, 12, 30, 0, TimeSpan.Zero);
    private static IcebergLocalFileIO Files() => new(Path.Combine(AppContext.BaseDirectory, "fixtures/iceberg/v2-deletes"), Prefix);
    private static IcebergGlueCatalogOptions Options() => new("us-east-1", Account) { Clock = new FixedClock() };
    private static JsonObject Definition() => new()
    {
        ["Table"] = new JsonObject
        {
            ["CatalogId"] = Account, ["DatabaseName"] = "sales", ["Name"] = "orders", ["TableType"] = "EXTERNAL_TABLE",
            ["Parameters"] = new JsonObject { ["table_type"] = "ICEBERG", ["metadata_location"] = Prefix + "metadata/v3.metadata.json" }
        }
    };

    [Fact]
    public async Task RealSignedLoopbackPostLoadsIndependentJavaMetadata()
    {
        var source = new TcpListener(IPAddress.Loopback, 0); source.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        try
        {
            int port = ((IPEndPoint)source.LocalEndpoint).Port;
            var endpoint = new Uri($"http://127.0.0.1:{port}/");
            var provider = new Provider();
            using var catalog = IcebergGlueCatalog.Create(Files(), provider, Options() with { Endpoint = endpoint, AllowLoopbackEndpoint = true });
            var load = catalog.LoadTableAsync(["sales", "orders"], timeout.Token).AsTask();
            using var connection = await source.AcceptTcpClientAsync(timeout.Token);
            await using var stream = connection.GetStream();
            var (headers, body) = await ReadRequest(stream, timeout.Token);
            Assert.Equal("POST / HTTP/1.1", headers[""]);
            Assert.Equal("AWSGlue.GetTable", headers["x-amz-target"]);
            Assert.Equal("test-session-token", headers["x-amz-security-token"]);
            using var json = JsonDocument.Parse(body);
            Assert.Equal(Account, json.RootElement.GetProperty("CatalogId").GetString());
            Assert.Equal("sales", json.RootElement.GetProperty("DatabaseName").GetString());
            Assert.Equal("orders", json.RootElement.GetProperty("Name").GetString());
            AssertSignature(headers, body, "glue");
            byte[] response = Encoding.UTF8.GetBytes(Definition().ToJsonString());
            await stream.WriteAsync(Encoding.ASCII.GetBytes($"HTTP/1.1 200 OK\r\nContent-Type: application/x-amz-json-1.1\r\nContent-Length: {response.Length}\r\nConnection: close\r\n\r\n"), timeout.Token);
            await stream.WriteAsync(response, timeout.Token);
            var table = await load;
            Assert.Equal(1002, table.Metadata.CurrentSnapshotId);
            Assert.Equal(Prefix + "metadata/v3.metadata.json", table.MetadataLocation);
            Assert.Equal(64, table.MetadataSha256.Length);
            Assert.Equal(1, provider.Calls);
        }
        finally { source.Stop(); }
    }

    [Fact]
    public void BodySigningAlsoSupportsS3PutWithoutChangingDefaultService()
    {
        byte[] body = "native iceberg body\n"u8.ToArray();
        using var request = new HttpRequestMessage(HttpMethod.Put, "https://bucket.s3.us-east-1.amazonaws.com/object")
        {
            Content = new ByteArrayContent(body)
        };
        request.Content.Headers.ContentType = new("application/octet-stream");
        IcebergS3Signer.Sign(request, "us-east-1", new("ACCESSKEY", "test-secret", "test-session-token"), Now,
            payloadSha256: Convert.ToHexStringLower(SHA256.HashData(body)));
        var headers = request.Headers.Concat(request.Content.Headers).ToDictionary(pair => pair.Key.ToLowerInvariant(), pair => string.Join(',', pair.Value), StringComparer.OrdinalIgnoreCase);
        AssertSignature(headers, body, "s3", method: "PUT", path: "/object");
    }

    [Theory]
    [InlineData("http://glue.us-east-1.amazonaws.com/")]
    [InlineData("https://glue.us-west-2.amazonaws.com/")]
    [InlineData("https://attacker.example/")]
    [InlineData("https://glue.us-east-1.amazonaws.com/path")]
    [InlineData("https://glue.us-east-1.amazonaws.com/?account=other")]
    [InlineData("https://user@glue.us-east-1.amazonaws.com/")]
    [InlineData("http://127.0.0.1:1234/")]
    public void RejectsUntrustedEndpointBeforeCredentialsOrHttp(string endpoint)
    {
        var provider = new Provider();
        using var http = new HttpClient(new Stub(_ => throw new InvalidOperationException("Unexpected HTTP.")));
        Assert.Throws<ArgumentException>(() => IcebergGlueCatalog.Connect(http, Files(), provider, Options() with { Endpoint = new(endpoint) }));
        Assert.Equal(0, provider.Calls);
    }

    [Theory]
    [InlineData("https://attacker.example/iceberg/")]
    [InlineData("https://glue.us-west-2.amazonaws.com/iceberg/")]
    [InlineData("http://glue.us-east-1.amazonaws.com/iceberg/")]
    [InlineData("https://glue.us-east-1.amazonaws.com:8443/iceberg/")]
    [InlineData("https://glue.us-east-1.amazonaws.com/iceberg/iceberg/")]
    [InlineData("https://glue.us-east-1.amazonaws.com/other/")]
    [InlineData("http://127.0.0.1:1234/iceberg/")]
    public async Task CreateRestRejectsUntrustedEndpointsAndInvalidPaths(string endpoint)
    {
        var provider = new Provider();
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await IcebergGlueCatalog.CreateRestAsync(Files(), provider, Options() with { Endpoint = new(endpoint) }));
        Assert.Equal(0, provider.Calls);
    }

    [Theory]
    [InlineData("https://glue.us-east-1.amazonaws.com/", false, "https://glue.us-east-1.amazonaws.com/iceberg/")]
    [InlineData("https://glue.us-east-1.amazonaws.com/iceberg", false, "https://glue.us-east-1.amazonaws.com/iceberg/")]
    [InlineData("https://glue.us-east-1.amazonaws.com/iceberg/", false, "https://glue.us-east-1.amazonaws.com/iceberg/")]
    [InlineData("https://glue-fips.us-east-1.api.aws/iceberg/", false, "https://glue-fips.us-east-1.api.aws/iceberg/")]
    [InlineData("http://127.0.0.1:8080/", true, "http://127.0.0.1:8080/iceberg/")]
    [InlineData("http://127.0.0.1:8080/iceberg/", true, "http://127.0.0.1:8080/iceberg/")]
    public void ValidateAndResolveRestEndpointNormalizesWithoutDuplicateIcebergSegment(string input, bool allowLoopback, string expected)
    {
        var resolved = IcebergGlueCatalog.ValidateAndResolveEndpoint(
            Options() with { Endpoint = new(input), AllowLoopbackEndpoint = allowLoopback }, isRest: true);
        Assert.Equal(expected, resolved.AbsoluteUri);
    }

    [Theory]
    [InlineData("US-EAST-1", Account)]
    [InlineData("us-east-1/other", Account)]
    [InlineData("us-east-1", "123")]
    [InlineData("us-east-1", "abcdefghijkl")]
    public void RejectsUnqualifiedRegionAndAccount(string region, string account)
    {
        Assert.Throws<ArgumentException>(() => IcebergGlueCatalog.Create(Files(), new Provider(), new(region, account)));
    }

    [Theory]
    [InlineData("account")]
    [InlineData("database")]
    [InlineData("name")]
    [InlineData("link")]
    [InlineData("federated")]
    [InlineData("view")]
    [InlineData("not-iceberg")]
    [InlineData("missing-location")]
    public async Task RejectsMismatchedOrUnsupportedDefinitionBeforeStorageAccess(string fault)
    {
        var json = Definition(); var table = json["Table"]!;
        switch (fault)
        {
            case "account": table["CatalogId"] = "999999999999"; break;
            case "database": table["DatabaseName"] = "other"; break;
            case "name": table["Name"] = "other"; break;
            case "link": table["TargetTable"] = new JsonObject { ["CatalogId"] = "999999999999" }; break;
            case "federated": table["FederatedTable"] = new JsonObject(); break;
            case "view": table["TableType"] = "VIRTUAL_VIEW"; break;
            case "not-iceberg": table["Parameters"]!["table_type"] = "DELTA"; break;
            case "missing-location": table["Parameters"]!.AsObject().Remove("metadata_location"); break;
        }
        var files = new CountingFiles(Files());
        using var http = new HttpClient(new Stub(_ => Json(json.ToJsonString())));
        using var catalog = IcebergGlueCatalog.Connect(http, files, new Provider(), Options());
        if (fault is "link" or "federated" or "view" or "not-iceberg")
            await Assert.ThrowsAsync<NotSupportedException>(async () => await catalog.LoadTableAsync(["sales", "orders"]));
        else await Assert.ThrowsAsync<InvalidDataException>(async () => await catalog.LoadTableAsync(["sales", "orders"]));
        Assert.Equal(0, files.Opens);
    }

    [Fact]
    public async Task RedirectNeverForwardsSignedHeadersToAnotherListener()
    {
        var source = new TcpListener(IPAddress.Loopback, 0); source.Start();
        var target = new TcpListener(IPAddress.Loopback, 0); target.Start();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            int sourcePort = ((IPEndPoint)source.LocalEndpoint).Port, targetPort = ((IPEndPoint)target.LocalEndpoint).Port;
            var targetAccept = target.AcceptTcpClientAsync(timeout.Token).AsTask();
            using var catalog = IcebergGlueCatalog.Create(Files(), new Provider(), Options() with
            { Endpoint = new($"http://127.0.0.1:{sourcePort}/"), AllowLoopbackEndpoint = true });
            var load = catalog.LoadTableAsync(["sales", "orders"], timeout.Token).AsTask();
            using var connection = await source.AcceptTcpClientAsync(timeout.Token);
            await using var stream = connection.GetStream();
            _ = await ReadRequest(stream, timeout.Token);
            await stream.WriteAsync(Encoding.ASCII.GetBytes($"HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:{targetPort}/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"), timeout.Token);
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await load);
            Assert.False(targetAccept.IsCompletedSuccessfully);
            await timeout.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await targetAccept);
        }
        finally { source.Stop(); target.Stop(); }
    }

    [Fact]
    public async Task PerRequestCredentialsCancellationAndExpiryAreEnforced()
    {
        var provider = new Provider();
        var handler = new Stub(_ => Json(Definition().ToJsonString()));
        using var http = new HttpClient(handler);
        using var catalog = IcebergGlueCatalog.Connect(http, Files(), provider, Options());
        await catalog.LoadTableAsync(["sales", "orders"]);
        await catalog.LoadTableAsync(["sales", "orders"]);
        Assert.Equal(2, provider.Calls); Assert.Equal(2, handler.Calls);
        using var cancelled = new CancellationTokenSource(); cancelled.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await catalog.LoadTableAsync(["sales", "orders"], cancelled.Token));
        Assert.Equal(2, provider.Calls);
        provider.Expired = true;
        await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await catalog.LoadTableAsync(["sales", "orders"]));
        Assert.Equal(2, handler.Calls);
    }

    [Theory]
    [InlineData("EntityNotFoundException", 400)]
    [InlineData("AccessDeniedException", 400)]
    [InlineData("ignored", 403)]
    public async Task ErrorMappingDoesNotEchoServerSecrets(string error, int status)
    {
        using var http = new HttpClient(new Stub(_ => new((HttpStatusCode)status)
        { Content = new StringContent(JsonSerializer.Serialize(new { __type = "com.amazonaws.glue#" + error, Message = "secret-from-server" })) }));
        using var catalog = IcebergGlueCatalog.Connect(http, Files(), new Provider(), Options());
        Exception failure = error == "EntityNotFoundException"
            ? await Assert.ThrowsAsync<KeyNotFoundException>(async () => await catalog.LoadTableAsync(["sales", "orders"]))
            : await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await catalog.LoadTableAsync(["sales", "orders"]));
        Assert.DoesNotContain("secret-from-server", failure.ToString());
    }

    [Fact]
    public async Task ResponseLimitsDuplicateFieldsAndDefaultAuthorizationAreRejected()
    {
        using var http = new HttpClient(new Stub(_ => Json(Definition().ToJsonString())));
        using var bounded = IcebergGlueCatalog.Connect(http, Files(), new Provider(), Options() with { MaxResponseBytes = 4 });
        await Assert.ThrowsAsync<InvalidDataException>(async () => await bounded.LoadTableAsync(["sales", "orders"]));
        using var duplicateHttp = new HttpClient(new Stub(_ => Json("""{"Table":{},"Table":{}}""")));
        using var duplicate = IcebergGlueCatalog.Connect(duplicateHttp, Files(), new Provider(), Options());
        await Assert.ThrowsAsync<InvalidDataException>(async () => await duplicate.LoadTableAsync(["sales", "orders"]));
        http.DefaultRequestHeaders.Authorization = new("Bearer", "wrong-scope");
        Assert.Throws<ArgumentException>(() => IcebergGlueCatalog.Connect(http, Files(), new Provider(), Options()));
    }

    private static HttpResponseMessage Json(string json) => new(HttpStatusCode.OK) { Content = new StringContent(json, Encoding.UTF8, "application/x-amz-json-1.1") };
    private sealed class FixedClock : TimeProvider { public override DateTimeOffset GetUtcNow() => Now; }
    private sealed class Provider : IIcebergS3CredentialProvider
    {
        public int Calls; public bool Expired;
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default)
        { cancellationToken.ThrowIfCancellationRequested(); Calls++; return ValueTask.FromResult(new IcebergS3Credentials("ACCESSKEY", "test-secret", "test-session-token", Expired ? Now.AddMinutes(-1) : Now.AddMinutes(10))); }
    }
    private sealed class CountingFiles(IIcebergFileIO inner) : IIcebergFileIO
    {
        public int Opens;
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default)
        { Opens++; return inner.OpenReadAsync(location, cancellationToken); }
    }
    private sealed class Stub(Func<HttpRequestMessage, HttpResponseMessage> respond) : HttpMessageHandler
    {
        public int Calls;
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        { cancellationToken.ThrowIfCancellationRequested(); Calls++; var response = respond(request); response.RequestMessage = request; return Task.FromResult(response); }
    }

    private static async Task<(Dictionary<string, string> Headers, byte[] Body)> ReadRequest(Stream stream, CancellationToken token)
    {
        // Read exactly through CRLF CRLF; StreamReader buffering would consume part of the POST body.
        List<byte> headerBytes = []; byte[] one = new byte[1];
        while (headerBytes.Count < 16 * 1024)
        {
            if (await stream.ReadAsync(one, token) != 1) throw new EndOfStreamException();
            headerBytes.Add(one[0]);
            if (headerBytes.Count >= 4 && headerBytes.TakeLast(4).SequenceEqual("\r\n\r\n"u8.ToArray())) break;
        }
        string[] lines = Encoding.ASCII.GetString(headerBytes.ToArray()).Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
        var headers = lines.Skip(1).Select(line => line.Split(':', 2)).ToDictionary(pair => pair[0], pair => pair[1].Trim(), StringComparer.OrdinalIgnoreCase);
        headers[""] = lines[0];
        int length = int.Parse(headers["Content-Length"], System.Globalization.CultureInfo.InvariantCulture);
        Assert.InRange(length, 1, 1024);
        byte[] body = new byte[length]; await stream.ReadExactlyAsync(body, token);
        return (headers, body);
    }

    private static void AssertSignature(IReadOnlyDictionary<string, string> headers, byte[] body, string service, string method = "POST", string path = "/")
    {
        string authorization = headers["Authorization"];
        string signed = authorization.Split("SignedHeaders=", StringSplitOptions.None)[1].Split(',')[0];
        string bodyHash = Convert.ToHexStringLower(SHA256.HashData(body));
        Assert.Equal(bodyHash, headers["x-amz-content-sha256"]);
        string canonicalHeaders = string.Concat(signed.Split(';').Select(name => name + ":" + headers[name].Trim() + "\n"));
        string canonical = method + "\n" + path + "\n\n" + canonicalHeaders + "\n" + signed + "\n" + bodyHash;
        string date = headers["x-amz-date"][..8];
        string scope = date + "/us-east-1/" + service + "/aws4_request";
        string toSign = "AWS4-HMAC-SHA256\n" + headers["x-amz-date"] + "\n" + scope + "\n" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));
        byte[] key = Encoding.UTF8.GetBytes("AWS4test-secret");
        foreach (string part in new[] { date, "us-east-1", service, "aws4_request" }) key = HMACSHA256.HashData(key, Encoding.UTF8.GetBytes(part));
        string signature = Convert.ToHexStringLower(HMACSHA256.HashData(key, Encoding.UTF8.GetBytes(toSign)));
        Assert.Equal("AWS4-HMAC-SHA256 Credential=ACCESSKEY/" + scope + ", SignedHeaders=" + signed + ", Signature=" + signature, authorization);
    }
}
