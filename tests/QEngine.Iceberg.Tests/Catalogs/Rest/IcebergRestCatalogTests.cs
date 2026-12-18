using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs.Rest;

public sealed class IcebergRestCatalogTests
{
    private const string Config = """{"defaults":{},"overrides":{}}""";
    private const string Prefix = "iceberg-fixture://v2-deletes/";
    private static readonly Uri Endpoint = new("https://catalog.example/api/");
    private static string Fixture => Path.Combine(AppContext.BaseDirectory, "fixtures", "iceberg", "v2-deletes");

    [Fact]
    public async Task NegotiatesDefaultsClientOverridesAndScopedFreshTokens()
    {
        var handler = new Stub((request, index) => Json(index == 0
            ? """{"defaults":{"clients":"1","prefix":"default","default-only":"yes"},"overrides":{"clients":"3","prefix":"tenant/v2"}}"""
            : """{"namespaces":[["sales"]]}"""));
        using var http = new HttpClient(handler);
        int tokens = 0;
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files(), new()
        {
            Properties = new Dictionary<string, string> { ["warehouse"] = "s3://bucket/a b?x=1", ["clients"] = "2" },
            BearerTokenProvider = _ => ValueTask.FromResult<string?>("scope-" + ++tokens)
        });
        Assert.Equal("3", catalog.Properties["clients"]);
        Assert.Equal("yes", catalog.Properties["default-only"]);
        var page = await catalog.ListNamespacesPageAsync();
        Assert.Equal("sales", Assert.Single(Assert.Single(page.Items)));
        Assert.Equal("https://catalog.example/api/v1/config?warehouse=s3%3A%2F%2Fbucket%2Fa%20b%3Fx%3D1", handler.Requests[0].Uri);
        Assert.Equal("https://catalog.example/api/v1/tenant/v2/namespaces?pageToken=", handler.Requests[1].Uri);
        Assert.Equal(new[] { "Bearer scope-1", "Bearer scope-2" }, handler.Requests.Select(r => r.Authorization));
        Assert.Null(http.DefaultRequestHeaders.Authorization);
    }

    [Fact]
    public async Task LoadsIndependentFixtureAndAcceptsReorderedMetadataProperties()
    {
        string metadata = File.ReadAllText(Path.Combine(Fixture, "metadata/v3.metadata.json"));
        using var original = JsonDocument.Parse(metadata);
        using var reordered = new MemoryStream();
        using (var writer = new Utf8JsonWriter(reordered))
        {
            writer.WriteStartObject();
            foreach (var property in original.RootElement.EnumerateObject().Reverse()) property.WriteTo(writer);
            writer.WriteEndObject();
        }
        string envelope = "{\"metadata-location\":\"" + Prefix + "metadata/v3.metadata.json\",\"metadata\":" + Encoding.UTF8.GetString(reordered.ToArray()) + "}";
        var handler = new Stub((request, index) => Json(index == 0 ? Config : envelope));
        using var http = new HttpClient(handler);
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files());
        var table = await catalog.LoadTableAsync(["sales tax", "a/b", "orders?#"]);
        Assert.Equal(1002, table.Metadata.CurrentSnapshotId);
        Assert.Equal(Prefix + "metadata/v3.metadata.json", table.MetadataLocation);
        Assert.Equal(64, table.MetadataSha256.Length);
        Assert.Equal("https://catalog.example/api/v1/namespaces/sales%20tax%1Fa%2Fb/tables/orders%3F%23", handler.Requests[1].Uri);
        Assert.IsType<IcebergLocalFileIO>(table.Files);
    }

    [Fact]
    public async Task RejectsDifferentOrUnsupportedInlineMetadataBeforeReturningATable()
    {
        var metadata = JsonNode.Parse(File.ReadAllText(Path.Combine(Fixture, "metadata/v3.metadata.json")))!;
        metadata["table-uuid"] = "ffffffff-ffff-ffff-ffff-ffffffffffff";
        var envelope = new JsonObject { ["metadata-location"] = Prefix + "metadata/v3.metadata.json", ["metadata"] = metadata };
        var files = new CountingFiles(Files());
        var handler = new Stub((request, index) => Json(index == 0 ? Config : envelope.ToJsonString()));
        using var http = new HttpClient(handler);
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, files);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await catalog.LoadTableAsync(["ns", "table"]));
        Assert.Equal(1, files.Opens);
        metadata["format-version"] = 4;
        await Assert.ThrowsAsync<NotSupportedException>(async () => await catalog.LoadTableAsync(["ns", "table"]));
        Assert.Equal(1, files.Opens);
    }

    [Fact]
    public async Task AdvertisedEndpointsConstrainRequestsBeforeAnyFileOrHttpAccess()
    {
        var handler = new Stub((request, index) => Json("""{"defaults":{},"overrides":{},"endpoints":["GET /v1/{prefix}/namespaces"]}"""));
        using var http = new HttpClient(handler);
        var files = new CountingFiles(Files());
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, files);
        await Assert.ThrowsAsync<NotSupportedException>(async () => await catalog.LoadTableAsync(["ns", "table"]));
        await Assert.ThrowsAsync<NotSupportedException>(async () => await catalog.ListTablesPageAsync(["ns"]));
        Assert.Single(handler.Requests);
        Assert.Equal(0, files.Opens);
    }

    [Fact]
    public async Task NamespacePagesEncodeOpaqueTokensAndParentSegments()
    {
        var handler = new Stub((request, index) => Json(index switch
        {
            0 => Config,
            1 => """{"namespaces":[["sales tax","europe"]],"next-page-token":"https://other.invalid/?a=1&b=2"}""",
            _ => """{"namespaces":[["sales tax","asia"]],"next-page-token":null}"""
        }));
        using var http = new HttpClient(handler);
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files());
        var names = new List<string>();
        await foreach (var ns in catalog.ListNamespacesAsync(["sales tax"], 2)) names.Add(ns[^1]);
        Assert.Equal(new[] { "europe", "asia" }, names);
        Assert.Equal("https://catalog.example/api/v1/namespaces?pageToken=&pageSize=2&parent=sales%20tax", handler.Requests[1].Uri);
        Assert.Contains("pageToken=https%3A%2F%2Fother.invalid%2F%3Fa%3D1%26b%3D2", handler.Requests[2].Uri);
        Assert.All(handler.Requests, r => Assert.StartsWith(Endpoint.AbsoluteUri, r.Uri, StringComparison.Ordinal));
    }

    [Fact]
    public async Task TablePagesStreamAndRemainScopedToTheRequestedNamespace()
    {
        var handler = new Stub((request, index) => Json(index switch
        {
            0 => Config,
            1 => """{"identifiers":[{"namespace":["a","b"],"name":"first"}],"next-page-token":"more"}""",
            _ => """{"identifiers":[{"namespace":["a","b"],"name":"second"}]}"""
        }));
        using var http = new HttpClient(handler);
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files());
        var names = new List<string>();
        await foreach (var table in catalog.ListTablesAsync(["a", "b"])) names.Add(table.Name);
        Assert.Equal(new[] { "first", "second" }, names);
        Assert.Contains("namespaces/a%1Fb/tables?pageToken=more", handler.Requests[2].Uri);
    }

    [Theory]
    [InlineData("{\"namespaces\":[[\"ns\"],[\"ns\"]]}")]
    [InlineData("{\"namespaces\":[[\"too\",\"deep\"]]}")]
    [InlineData("{\"namespaces\":[],\"namespaces\":[]}")]
    [InlineData("{\"namespaces\":[],\"next-page-token\":12}")]
    [InlineData("{\"namespaces\":[[\"bad\\u001fpart\"]]}")]
    public async Task RejectsMalformedOrDuplicatedNamespacePages(string body)
    {
        using var http = new HttpClient(new Stub((request, index) => Json(index == 0 ? Config : body)));
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files());
        var error = await Record.ExceptionAsync(async () => await catalog.ListNamespacesPageAsync());
        Assert.True(error is InvalidDataException or ArgumentException);
    }

    [Theory]
    [InlineData("{\"identifiers\":[{\"namespace\":[\"other\"],\"name\":\"table\"}]}")]
    [InlineData("{\"identifiers\":[{\"namespace\":[\"ns\"],\"name\":\"table\"},{\"namespace\":[\"ns\"],\"name\":\"table\"}]}")]
    public async Task RejectsCrossNamespaceOrDuplicateTableIdentifiers(string body)
    {
        using var http = new HttpClient(new Stub((request, index) => Json(index == 0 ? Config : body)));
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files());
        await Assert.ThrowsAsync<InvalidDataException>(async () => await catalog.ListTablesPageAsync(["ns"]));
    }

    [Theory]
    [InlineData(100, "repeat", 3)]
    [InlineData(1, "continue", 2)]
    public async Task StopsRepeatedTokensAndPageLimit(int limit, string next, int expectedCalls)
    {
        var handler = new Stub((request, index) => Json(index == 0 ? Config : "{\"namespaces\":[],\"next-page-token\":\"" + next + "\"}"));
        using var http = new HttpClient(handler);
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files(), new() { MaxPages = limit });
        await Assert.ThrowsAsync<InvalidDataException>(async () => { await foreach (var item in catalog.ListNamespacesAsync()) { } });
        Assert.Equal(expectedCalls, handler.Requests.Count);
    }

    [Theory]
    [InlineData("https://hostile.invalid/")]
    [InlineData("https://catalog.example/different/")]
    public async Task ConfigCannotRedirectTheAuthorizedCatalog(string uri)
    {
        var handler = new Stub((request, index) => Json("{\"defaults\":{},\"overrides\":{\"uri\":\"" + uri + "\"}}"));
        using var http = new HttpClient(handler);
        await Assert.ThrowsAsync<NotSupportedException>(async () => await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files()));
        Assert.Single(handler.Requests);
    }

    [Theory]
    [InlineData("../outside")]
    [InlineData("/outside")]
    [InlineData("https://hostile.invalid")]
    [InlineData("%2e%2e")]
    [InlineData("%2E")]
    [InlineData("foo%2F..%2Fbar")]
    [InlineData("bad%2")]
    [InlineData("bad%ZZ")]
    [InlineData("bad%00x")]
    [InlineData("bad%5cx")]
    [InlineData("bad\\x")]
    public async Task ConfigRejectsUnsafePrefixes(string prefix)
    {
        using var http = new HttpClient(new Stub((request, index) => Json("{\"defaults\":{},\"overrides\":{\"prefix\":" + JsonSerializer.Serialize(prefix) + "}}")));
        await Assert.ThrowsAsync<ArgumentException>(async () => await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files()));
    }

    [Fact]
    public async Task DoesNotRetryInvalidDataResponsesEvenWhenRetriesEnabled()
    {
        var handler = new Stub((request, index) => index == 0 ? Json(Config) : Json("not-valid-json"));
        using var http = new HttpClient(handler);
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files(), new() { MaxRetries = 3, RetryDelay = TimeSpan.Zero });
        await Assert.ThrowsAsync<InvalidDataException>(async () => await catalog.ListNamespacesPageAsync());
        Assert.Equal(2, handler.Requests.Count);
    }

    [Fact]
    public async Task RejectsRedirectResponsesWithoutSendingASecondRequest()
    {
        var handler = new Stub((request, index) => index == 0 ? Json(Config) : new(HttpStatusCode.TemporaryRedirect)
        { Headers = { Location = new Uri("https://hostile.invalid/steal") } });
        using var http = new HttpClient(handler);
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files(), new()
        { BearerTokenProvider = _ => ValueTask.FromResult<string?>("private-token") });
        var error = await Assert.ThrowsAsync<InvalidDataException>(async () => await catalog.ListNamespacesPageAsync());
        Assert.DoesNotContain("private-token", error.ToString());
        Assert.Equal(2, handler.Requests.Count);
    }

    [Fact]
    public async Task OwnedTransportDoesNotFollowOffOriginRedirects()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var source = new TcpListener(IPAddress.Loopback, 0);
        var target = new TcpListener(IPAddress.Loopback, 0);
        source.Start(); target.Start();
        try
        {
            int sourcePort = ((IPEndPoint)source.LocalEndpoint).Port;
            int targetPort = ((IPEndPoint)target.LocalEndpoint).Port;
            var targetAccept = target.AcceptTcpClientAsync(timeout.Token).AsTask();
            var connect = IcebergRestCatalog.CreateAsync(new Uri($"http://127.0.0.1:{sourcePort}/"), Files(), new()
            { BearerTokenProvider = _ => ValueTask.FromResult<string?>("origin-token") }, timeout.Token).AsTask();
            using var connection = await source.AcceptTcpClientAsync(timeout.Token);
            await using var stream = connection.GetStream();
            using var reader = new StreamReader(stream, Encoding.ASCII, leaveOpen: true);
            var headers = new List<string>();
            while (await reader.ReadLineAsync(timeout.Token) is { Length: > 0 } line) headers.Add(line);
            Assert.Contains("Authorization: Bearer origin-token", headers);
            await stream.WriteAsync(Encoding.ASCII.GetBytes($"HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:{targetPort}/secret\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"), timeout.Token);
            await Assert.ThrowsAsync<InvalidDataException>(async () => await connect);
            Assert.False(targetAccept.IsCompletedSuccessfully);
            await timeout.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await targetAccept);
        }
        finally { source.Stop(); target.Stop(); }
    }

    [Theory]
    [InlineData(401)]
    [InlineData(403)]
    [InlineData(419)]
    public async Task MapsDeniedRequestsWithoutEchoingTheServerBody(int status)
    {
        using var http = new HttpClient(new Stub((request, index) => index == 0 ? Json(Config) : new((HttpStatusCode)status)
        { Content = new StringContent("secret-token-from-server") }));
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files());
        var error = await Assert.ThrowsAsync<UnauthorizedAccessException>(async () => await catalog.ListNamespacesPageAsync());
        Assert.DoesNotContain("secret-token", error.ToString());
    }

    [Fact]
    public async Task MapsMissingObjectsAndDoesNotCacheAuthorizationFailures()
    {
        var handler = new Stub((request, index) => index switch { 0 => Json(Config), 1 => new(HttpStatusCode.NotFound), _ => Json("""{"namespaces":[]}""") });
        using var http = new HttpClient(handler);
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files());
        await Assert.ThrowsAsync<KeyNotFoundException>(async () => await catalog.ListNamespacesPageAsync());
        Assert.Empty((await catalog.ListNamespacesPageAsync()).Items);
        Assert.Equal(3, handler.Requests.Count);
    }

    [Fact]
    public async Task EnforcesResponseAndPageBounds()
    {
        var handler = new Stub((request, index) => Json(index == 0 ? Config : "{\"namespaces\":[],\"padding\":\"" + new string('x', 100) + "\"}"));
        using var http = new HttpClient(handler);
        using var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files(), new() { MaxResponseBytes = 64, MaxItemsPerPage = 1 });
        await Assert.ThrowsAsync<InvalidDataException>(async () => await catalog.ListNamespacesPageAsync());
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await catalog.ListNamespacesPageAsync(pageSize: 2));
        Assert.Equal(2, handler.Requests.Count);
    }

    [Fact]
    public async Task CancellationAndDefaultAuthorizationFailBeforeRequests()
    {
        var handler = new Stub((request, index) => Json(Config));
        using var http = new HttpClient(handler);
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files(), cancellationToken: cancelled.Token));
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "wrong-scope");
        await Assert.ThrowsAsync<ArgumentException>(async () => await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files()));
        Assert.Empty(handler.Requests);
    }

    [Fact]
    public async Task CatalogDisposalPreservesTheCallerOwnedHttpClient()
    {
        using var http = new HttpClient(new Stub((request, index) => Json(Config)));
        var catalog = await IcebergRestCatalog.ConnectAsync(http, Endpoint, Files());
        catalog.Dispose();
        await Assert.ThrowsAsync<ObjectDisposedException>(async () => await catalog.ListNamespacesPageAsync());
        using var response = await http.GetAsync(Endpoint);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    private static IcebergLocalFileIO Files() => new(Fixture, Prefix);
    private static HttpResponseMessage Json(string body) => new(HttpStatusCode.OK) { Content = new StringContent(body, Encoding.UTF8, "application/json") };

    private sealed class CountingFiles(IIcebergFileIO inner) : IIcebergFileIO
    {
        internal int Opens;
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default)
        { Opens++; return inner.OpenReadAsync(location, cancellationToken); }
    }

    private sealed class Stub(Func<HttpRequestMessage, int, HttpResponseMessage> respond) : HttpMessageHandler
    {
        internal List<(string Uri, string? Authorization)> Requests { get; } = [];
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int index = Requests.Count;
            Requests.Add((request.RequestUri!.AbsoluteUri, request.Headers.Authorization?.ToString()));
            var response = respond(request, index);
            response.RequestMessage ??= request;
            return Task.FromResult(response);
        }
    }
}
