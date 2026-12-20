using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using QEngine.Iceberg;

namespace QEngine.Tests;

/// <summary>Independent checked-in Java objects behind deterministic local REST and S3 protocol mocks.</summary>
internal sealed class RemoteIcebergLoopback : IAsyncDisposable
{
    internal const string LogicalPrefix = "iceberg-fixture://v2-deletes/";
    internal const string StoragePrefix = "s3://fixture-bucket/warehouse/v2-deletes/";
    private const string ObjectPath = "/fixture-bucket/warehouse/v2-deletes/";
    private readonly ConcurrentDictionary<string, byte[]> objects = new(StringComparer.Ordinal);
    private readonly string scratch = Path.Combine(Path.GetTempPath(), "qengine-remote-scan-" + Guid.NewGuid().ToString("N"));
    internal static string Fixture => Path.Combine(AppContext.BaseDirectory, "fixtures", "iceberg", "v2-deletes");
    internal int HeadVersion = 3;
    internal string? MetadataRelative;
    internal string? CorruptETagOn;
    internal readonly CredentialProvider Credentials = new();
    internal LoopbackHttp Rest { get; }
    internal LoopbackHttp S3 { get; }
    internal IcebergS3FileIO? RemoteFiles { get; private set; }
    internal IIcebergFileIO Files { get; private set; } = null!;
    internal IcebergRestCatalog Catalog { get; private set; } = null!;
    private RemoteIcebergLoopback()
    {
        foreach (string path in Directory.EnumerateFiles(Fixture, "*", SearchOption.AllDirectories))
            objects[Path.GetRelativePath(Fixture, path).Replace('\\', '/')] = File.ReadAllBytes(path);
        Rest = new(HandleRest);
        S3 = new(HandleS3);
    }
    internal static async Task<RemoteIcebergLoopback> CreateAsync(bool remote, long scratchLimit = 16 * 1024, int rangeSize = 256,
        IcebergRemoteCache? cache = null, string? principalScope = null)
    {
        var fixture = new RemoteIcebergLoopback();
        try
        {
            if (remote)
            {
                fixture.RemoteFiles = IcebergS3FileIO.Create(fixture.S3.Endpoint, "us-east-1",
                    [new("fixture-bucket", "warehouse/v2-deletes/")], fixture.Credentials,
                    new(fixture.scratch)
                    {
                        MaxRangeBytes = rangeSize,
                        MaxScratchBytes = scratchLimit,
                        MaxStagedFiles = 8,
                        MaxRetries = 0,
                        RemoteCache = cache,
                        PrincipalScopeHash = principalScope
                    });
                fixture.Files = new IcebergMappedFileIO(fixture.RemoteFiles, LogicalPrefix, StoragePrefix);
            }
            else fixture.Files = new IcebergLocalFileIO(Fixture, LogicalPrefix);
            fixture.Catalog = await IcebergRestCatalog.CreateAsync(fixture.Rest.Endpoint, fixture.Files, new()
            {
                BearerTokenProvider = _ => ValueTask.FromResult<string?>("catalog-scope-fixture-token"),
                RemoteCache = cache,
                PrincipalScopeHash = principalScope
            });
            return fixture;
        }
        catch { await fixture.DisposeAsync(); throw; }
    }
    internal bool ScratchEmpty => !Directory.Exists(scratch) || !Directory.EnumerateFileSystemEntries(scratch).Any();
    internal void ReplaceMetadataObject(int version, int withVersion) =>
        objects[$"metadata/v{version}.metadata.json"] = objects[$"metadata/v{withVersion}.metadata.json"].ToArray();

    private LoopbackResponse HandleRest(LoopbackRequest request)
    {
        if (request.Method != "GET" || request.Headers.GetValueOrDefault("Authorization") != "Bearer catalog-scope-fixture-token")
            return Error(403);
        if (request.Target.Split('?')[0] == "/v1/config")
            return Json("""{"defaults":{},"overrides":{"prefix":"catalog"}}""");
        if (request.Target == "/v1/catalog/namespaces/ns/tables/table")
        {
            int version = Volatile.Read(ref HeadVersion);
            string relative = MetadataRelative ?? $"metadata/v{version}.metadata.json";
            string location = LogicalPrefix + relative;
            string metadata = Encoding.UTF8.GetString(objects[relative]);
            return Json("{\"metadata-location\":" + JsonSerializer.Serialize(location) + ",\"metadata\":" + metadata + "}");
        }
        return Error(404);
    }

    private LoopbackResponse HandleS3(LoopbackRequest request)
    {
        if (!request.Headers.GetValueOrDefault("Authorization", "").StartsWith("AWS4-HMAC-SHA256 ", StringComparison.Ordinal) ||
            request.Headers.GetValueOrDefault("x-amz-security-token") != "s3-only-session-token") return Error(403);
        string path = request.Target.Split('?')[0];
        if (!path.StartsWith(ObjectPath, StringComparison.Ordinal)) return Error(403);
        string relative = Uri.UnescapeDataString(path[ObjectPath.Length..]);
        if (!objects.TryGetValue(relative, out byte[]? bytes)) return Error(404);
        string etag = "\"" + Convert.ToHexStringLower(SHA256.HashData(bytes)) + "\"";
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["ETag"] = etag, ["x-amz-version-id"] = "version-" + etag[1..9],
            ["Content-Type"] = relative.EndsWith(".json", StringComparison.Ordinal) ? "application/json" : "application/octet-stream"
        };
        if (request.Method == "HEAD") { headers["Content-Length"] = bytes.Length.ToString(); return new(200, headers, []); }
        if (request.Method != "GET") return Error(405);
        if (request.Headers.GetValueOrDefault("If-Match") != etag) return Error(412);
        var query = request.Target.Split('?', 2);
        string expectedQuery = "versionId=" + Uri.EscapeDataString(headers["x-amz-version-id"]);
        if (query.Length != 2 || query[1] != expectedQuery) return Error(404);
        if (!request.Headers.TryGetValue("Range", out string? range) || !range.StartsWith("bytes=", StringComparison.Ordinal)) return Error(400);
        string[] interval = range[6..].Split('-');
        int start = int.Parse(interval[0]), end = int.Parse(interval[1]);
        if (start < 0 || end < start || end >= bytes.Length) return Error(416);
        headers["Content-Range"] = $"bytes {start}-{end}/{bytes.Length}";
        if (relative == Volatile.Read(ref CorruptETagOn)) headers["ETag"] = "\"changed-after-pin\"";
        return new(206, headers, bytes[start..(end + 1)]);
    }

    private static LoopbackResponse Json(string text) => new(200, new Dictionary<string, string> { ["Content-Type"] = "application/json" }, Encoding.UTF8.GetBytes(text));
    private static LoopbackResponse Error(int status) => new(status, new Dictionary<string, string>(), []);
    public async ValueTask DisposeAsync()
    {
        Catalog?.Dispose(); RemoteFiles?.Dispose();
        await Rest.DisposeAsync(); await S3.DisposeAsync();
        if (Directory.Exists(scratch)) Directory.Delete(scratch, recursive: true);
    }

    internal sealed class CredentialProvider : IIcebergS3CredentialProvider
    {
        internal bool Deny;
        public ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (Volatile.Read(ref Deny)) throw new UnauthorizedAccessException("Fixture storage access was revoked.");
            return ValueTask.FromResult(new IcebergS3Credentials("FIXTUREACCESS", "fixture-only-secret", "s3-only-session-token"));
        }
    }
}

internal sealed record LoopbackRequest(string Method, string Target, IReadOnlyDictionary<string, string> Headers);
internal sealed record LoopbackResponse(int Status, IReadOnlyDictionary<string, string> Headers, byte[] Body);

/// <summary>One bounded HTTP/1.1 request per socket. No external service or credentials are contacted.</summary>
internal sealed class LoopbackHttp : IAsyncDisposable
{
    private readonly TcpListener listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource stop = new();
    private readonly Task server;
    private readonly ConcurrentQueue<Exception> errors = new();
    internal ConcurrentQueue<LoopbackRequest> Requests { get; } = new();
    internal Uri Endpoint { get; }
    internal LoopbackHttp(Func<LoopbackRequest, LoopbackResponse> respond)
    {
        listener.Start();
        Endpoint = new($"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}/");
        server = RunAsync(respond);
    }
    private async Task RunAsync(Func<LoopbackRequest, LoopbackResponse> respond)
    {
        try
        {
            while (!stop.IsCancellationRequested)
            {
                using var connection = await listener.AcceptTcpClientAsync(stop.Token);
                await using var stream = connection.GetStream();
                using var reader = new StreamReader(stream, Encoding.ASCII, leaveOpen: true);
                string[] first = (await reader.ReadLineAsync(stop.Token) ?? throw new InvalidDataException("Missing fixture request")).Split(' ');
                var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                int headerBytes = 0;
                while (await reader.ReadLineAsync(stop.Token) is { Length: > 0 } line)
                {
                    headerBytes += line.Length;
                    if (headerBytes > 16 * 1024) throw new InvalidDataException("Fixture request headers exceed the test limit.");
                    int colon = line.IndexOf(':');
                    if (colon < 1) throw new InvalidDataException("Invalid fixture header.");
                    headers.Add(line[..colon], line[(colon + 1)..].Trim());
                }
                var request = new LoopbackRequest(first[0], first[1], headers);
                Requests.Enqueue(request);
                var response = respond(request);
                var output = new StringBuilder($"HTTP/1.1 {response.Status} Fixture\r\nConnection: close\r\n");
                foreach (var header in response.Headers) output.Append(header.Key).Append(": ").Append(header.Value).Append("\r\n");
                if (!response.Headers.ContainsKey("Content-Length")) output.Append("Content-Length: ").Append(response.Body.Length).Append("\r\n");
                output.Append("\r\n");
                await stream.WriteAsync(Encoding.ASCII.GetBytes(output.ToString()), stop.Token);
                if (request.Method != "HEAD") await stream.WriteAsync(response.Body, stop.Token);
            }
        }
        catch (Exception error) when (stop.IsCancellationRequested && error is OperationCanceledException or SocketException or IOException) { }
        catch (Exception error) { errors.Enqueue(error); }
    }
    public async ValueTask DisposeAsync()
    {
        await stop.CancelAsync(); listener.Stop();
        await server;
        stop.Dispose();
        if (errors.TryDequeue(out var error)) throw new InvalidOperationException("Loopback protocol mock failed.", error);
    }
}
