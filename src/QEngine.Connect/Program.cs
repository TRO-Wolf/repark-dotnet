using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using QEngine.Connect;

var singleToken = Environment.GetEnvironmentVariable("QENGINE_CONNECT_TOKEN");
var tokenList = Environment.GetEnvironmentVariable("QENGINE_CONNECT_TOKENS");
if (singleToken is not null && tokenList is not null)
    throw new ArgumentException("Use QENGINE_CONNECT_TOKEN or QENGINE_CONNECT_TOKENS.");
var tokens = tokenList?.Split(',') ?? (singleToken is null ? [] : new[] { singleToken });
if (tokens.Length is < 1 or > 32 || tokens.Distinct(StringComparer.Ordinal).Count() != tokens.Length ||
    tokens.Any(token => token.Length < 32 || token.Any(c => c is < '!' or > '~')))
    throw new ArgumentException("Configure one to 32 distinct random printable ASCII tokens of at least 32 characters.");
var expected = tokens.Select(token => SHA256.HashData(Encoding.UTF8.GetBytes("Bearer " + token))).ToArray();
var tables = new Dictionary<string, string>(StringComparer.Ordinal);
var icebergCatalogs = new Dictionary<string, string>(StringComparer.Ordinal);
var remoteIcebergCatalogs = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
int port = 15002;
for (int i = 0; i < args.Length; i += 2)
{
    if (i + 1 >= args.Length) throw new ArgumentException("Missing option value.");
    switch (args[i])
    {
        case "--port":
            port = int.Parse(args[i + 1], System.Globalization.CultureInfo.InvariantCulture);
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
        default: throw new ArgumentException($"Unexpected option {args[i]}.");
    }
}

var builder = WebApplication.CreateSlimBuilder();
builder.Logging.ClearProviders();
builder.WebHost.ConfigureKestrel(server =>
    server.Listen(IPAddress.Loopback, port, endpoint => endpoint.Protocols = HttpProtocols.Http2));
builder.Services.AddGrpc(options =>
{
    options.MaxReceiveMessageSize = 4 << 20;
    options.MaxSendMessageSize = 8 << 20;
});
builder.Services.AddSingleton(new ConnectService(tables, icebergCatalogs, remoteIcebergCatalogs));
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
Console.WriteLine($"QENGINE_CONNECT_PORT={new Uri(app.Urls.Single()).Port}");
await app.WaitForShutdownAsync();
