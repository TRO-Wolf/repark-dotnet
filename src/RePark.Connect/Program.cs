using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using RePark.Connect;
using RePark.Iceberg;

var singleToken = ReParkEnv.Get("REPARK_CONNECT_TOKEN");
var tokenList = ReParkEnv.Get("REPARK_CONNECT_TOKENS");
if (singleToken is not null && tokenList is not null)
    throw new ArgumentException("Use REPARK_CONNECT_TOKEN or REPARK_CONNECT_TOKENS.");
var tokens = tokenList?.Split(',') ?? (singleToken is null ? [] : new[] { singleToken });
if (tokens.Length is < 1 or > 32 || tokens.Distinct(StringComparer.Ordinal).Count() != tokens.Length ||
    tokens.Any(token => token.Length < 32 || token.Any(c => c is < '!' or > '~')))
    throw new ArgumentException("Configure one to 32 distinct random printable ASCII tokens of at least 32 characters.");
var expected = tokens.Select(token => SHA256.HashData(Encoding.UTF8.GetBytes("Bearer " + token))).ToArray();
var tables = new Dictionary<string, string>(StringComparer.Ordinal);
var icebergCatalogs = new Dictionary<string, string>(StringComparer.Ordinal);
var remoteIcebergCatalogs = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
var writableIcebergCatalogs = new HashSet<string>(StringComparer.Ordinal);
IPAddress listenAddress = IPAddress.Loopback;
string? tlsCertPath = null;
string? tlsKeyPath = null;
string? tlsPasswordEnv = null;
string? tokenPolicyPath = null;
int port = 15002;
int batchSize = 2048;
long maxMemoryBytes = 268_435_456;
string? spillDir = null;
string? icebergCacheDir = null;
long icebergCacheBytes = 1L << 30;
bool icebergCacheBytesSet = false;
for (int i = 0; i < args.Length; i += 2)
{
    if (i + 1 >= args.Length) throw new ArgumentException("Missing option value.");
    switch (args[i])
    {
        case "--listen":
            if (!IPAddress.TryParse(args[i + 1], out listenAddress!))
                throw new ArgumentException($"Invalid --listen IP address '{args[i + 1]}'.");
            break;
        case "--tls-cert":
            tlsCertPath = Path.GetFullPath(args[i + 1]);
            break;
        case "--tls-key":
            tlsKeyPath = Path.GetFullPath(args[i + 1]);
            break;
        case "--tls-password-env":
            tlsPasswordEnv = args[i + 1];
            if (string.IsNullOrWhiteSpace(tlsPasswordEnv))
                throw new ArgumentException("--tls-password-env must name a non-empty environment variable.");
            break;
        case "--token-policy":
            tokenPolicyPath = Path.GetFullPath(args[i + 1]);
            if (!File.Exists(tokenPolicyPath))
                throw new ArgumentException($"--token-policy file not found: '{tokenPolicyPath}'.");
            break;
        case "--port":
            port = int.Parse(args[i + 1], System.Globalization.CultureInfo.InvariantCulture);
            if (port is < 0 or > 65535)
                throw new ArgumentException("--port must be between 0 and 65535.");
            break;
        case "--batch-size":
            batchSize = int.Parse(args[i + 1], System.Globalization.CultureInfo.InvariantCulture);
            if (batchSize is < 1 or > 1_048_576)
                throw new ArgumentException("--batch-size must be between 1 and 1048576.");
            break;
        case "--max-memory-bytes":
            maxMemoryBytes = long.Parse(args[i + 1], System.Globalization.CultureInfo.InvariantCulture);
            if (maxMemoryBytes <= 0)
                throw new ArgumentException("--max-memory-bytes must be positive.");
            break;
        case "--spill-dir":
            spillDir = Path.GetFullPath(args[i + 1]);
            Directory.CreateDirectory(spillDir);
            break;
        case "--iceberg-cache":
            icebergCacheDir = Path.GetFullPath(args[i + 1]);
            Directory.CreateDirectory(icebergCacheDir);
            break;
        case "--iceberg-cache-bytes":
            icebergCacheBytes = long.Parse(args[i + 1], System.Globalization.CultureInfo.InvariantCulture);
            if (icebergCacheBytes <= 0)
                throw new ArgumentException("--iceberg-cache-bytes must be positive.");
            icebergCacheBytesSet = true;
            break;
        case "--table":
            var pair = args[i + 1].Split('=', 2);
            if (pair.Length != 2 || string.IsNullOrWhiteSpace(pair[0]) || !File.Exists(pair[1]))
                throw new ArgumentException("Expected --table name=existing-file.parquet");
            tables.Add(pair[0], Path.GetFullPath(pair[1]));
            break;
        case "--iceberg-catalog":
        {
            var mount = args[i + 1].Split('=', 2);
            if (mount.Length != 2 || !ConnectService.IsValidCatalogAlias(mount[0]) || !Directory.Exists(mount[1]))
                throw new ArgumentException("Expected --iceberg-catalog alias=existing-catalog-root");
            if (remoteIcebergCatalogs.ContainsKey(mount[0]))
                throw new ArgumentException($"Duplicate Iceberg catalog alias {mount[0]}.");
            icebergCatalogs.Add(mount[0], Path.GetFullPath(mount[1]));
            break;
        }
        case "--iceberg-remote":
        {
            var mount = args[i + 1].Split('=', 2);
            if (mount.Length != 2 || !ConnectService.IsValidCatalogAlias(mount[0]) || !File.Exists(mount[1]))
                throw new ArgumentException("Expected --iceberg-remote alias=existing-config.json");
            if (icebergCatalogs.ContainsKey(mount[0]))
                throw new ArgumentException($"Duplicate Iceberg catalog alias {mount[0]}.");
            using var doc = JsonDocument.Parse(File.ReadAllText(mount[1]));
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
                throw new ArgumentException("Expected a JSON object in --iceberg-remote config.");
            remoteIcebergCatalogs.Add(mount[0], doc.RootElement.Clone());
            break;
        }
        case "--iceberg-writable":
        {
            string alias = args[i + 1];
            if (!ConnectService.IsValidCatalogAlias(alias))
                throw new ArgumentException("Expected --iceberg-writable alias");
            writableIcebergCatalogs.Add(alias);
            break;
        }
        default: throw new ArgumentException($"Unexpected option {args[i]}.");
    }
}
foreach (var alias in writableIcebergCatalogs)
    if (!icebergCatalogs.ContainsKey(alias) && !remoteIcebergCatalogs.ContainsKey(alias))
        throw new ArgumentException($"Writable Iceberg catalog '{alias}' is not mounted.");
if (icebergCacheBytesSet && icebergCacheDir is null)
    throw new ArgumentException("--iceberg-cache-bytes requires --iceberg-cache.");

using var tlsCert = ConnectAccessPolicy.LoadTlsCertificate(listenAddress, tlsCertPath, tlsKeyPath, tlsPasswordEnv);
var accessPolicy = tokenPolicyPath is not null
    ? ConnectAccessPolicy.LoadFromJson(
        File.ReadAllText(tokenPolicyPath),
        tokens.Length,
        tables,
        icebergCatalogs,
        remoteIcebergCatalogs,
        writableIcebergCatalogs)
    : ConnectAccessPolicy.CreateDefault(
        tokens.Length,
        tables,
        icebergCatalogs,
        remoteIcebergCatalogs,
        writableIcebergCatalogs);

using var remoteCache = icebergCacheDir is not null
    ? new IcebergRemoteCache(new IcebergRemoteCacheOptions(
        Enabled: true,
        DiskDirectory: icebergCacheDir,
        MaxDiskBytes: icebergCacheBytes))
    : IcebergRemoteCache.CreateFromEnvironment();
var engineOptions = new RePark.EngineOptions(
    BatchSize: batchSize,
    MaxMemoryBytes: maxMemoryBytes,
    SpillDirectory: spillDir)
{
    RemoteCache = remoteCache
};

var builder = WebApplication.CreateSlimBuilder();
builder.Logging.ClearProviders();
builder.WebHost.ConfigureKestrel(server =>
    server.Listen(listenAddress, port, endpoint =>
    {
        endpoint.Protocols = HttpProtocols.Http2;
        if (tlsCert is not null) endpoint.UseHttps(tlsCert);
    }));
builder.Services.AddGrpc(options =>
{
    options.MaxReceiveMessageSize = 4 << 20;
    options.MaxSendMessageSize = 8 << 20;
});
builder.Services.AddSingleton(new ConnectService(accessPolicy, engineOptions));
var app = builder.Build();
app.Use(async (context, next) =>
{
    var presented = SHA256.HashData(Encoding.UTF8.GetBytes(context.Request.Headers.Authorization.ToString()));
    int principal = -1;
    for (int i = 0; i < expected.Length; i++)
        if (CryptographicOperations.FixedTimeEquals(expected[i], presented)) principal = i;
    if (principal < 0)
    {
        context.Response.StatusCode = StatusCodes.Status401Unauthorized;
        return;
    }
    context.Items[ConnectService.Principal] = principal;
    await next();
});
app.MapGrpcService<ConnectService>();
await app.StartAsync();
Console.WriteLine($"REPARK_CONNECT_PORT={new Uri(app.Urls.Single()).Port}");
await app.WaitForShutdownAsync();
