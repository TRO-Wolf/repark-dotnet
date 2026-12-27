using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;

namespace RePark.Connect;

/// <summary>Per-token authorization slice of server-mounted Parquet tables and Iceberg catalogs.</summary>
internal sealed record PrincipalGrant(
    IReadOnlyDictionary<string, string> Tables,
    IReadOnlyDictionary<string, string> LocalIceberg,
    IReadOnlyDictionary<string, JsonElement> RemoteIceberg,
    IReadOnlySet<string> WritableIceberg);

/// <summary>Fail-closed principal RBAC policy for Spark Connect tokens.</summary>
internal sealed class ConnectAccessPolicy
{
    private readonly PrincipalGrant[] grants;

    private ConnectAccessPolicy(PrincipalGrant[] grants) => this.grants = grants;

    internal int PrincipalCount => grants.Length;

    internal PrincipalGrant ForPrincipal(int principal) =>
        principal >= 0 && principal < grants.Length
            ? grants[principal]
            : throw new UnauthorizedAccessException("Unknown Connect token principal.");

    internal static ConnectAccessPolicy CreateDefault(
        int principalCount,
        IReadOnlyDictionary<string, string> tables,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> writableIceberg)
    {
        var shared = new PrincipalGrant(tables, localIceberg, remoteIceberg, writableIceberg);
        var array = new PrincipalGrant[principalCount];
        Array.Fill(array, shared);
        return new ConnectAccessPolicy(array);
    }

    internal static ConnectAccessPolicy LoadFromJson(
        string json,
        int principalCount,
        IReadOnlyDictionary<string, string> tables,
        IReadOnlyDictionary<string, string> localIceberg,
        IReadOnlyDictionary<string, JsonElement> remoteIceberg,
        IReadOnlySet<string> serverWritable)
    {
        using var doc = JsonDocument.Parse(json);
        if (doc.RootElement.ValueKind != JsonValueKind.Object)
            throw new ArgumentException("Connect --token-policy must be a JSON object mapping token indices or '*' to grants.");

        PrincipalGrant? wildcard = null;
        var explicitGrants = new Dictionary<int, PrincipalGrant>();
        foreach (var prop in doc.RootElement.EnumerateObject())
        {
            var grant = ParseGrant(prop.Value, tables, localIceberg, remoteIceberg, serverWritable);
            if (prop.Name == "*")
            {
                wildcard = grant;
            }
            else if (int.TryParse(prop.Name, System.Globalization.NumberStyles.None,
                System.Globalization.CultureInfo.InvariantCulture, out int idx) && idx >= 0 && idx < principalCount)
            {
                if (!explicitGrants.TryAdd(idx, grant))
                    throw new ArgumentException($"Duplicate Connect --token-policy entry for principal '{prop.Name}'.");
            }
            else
            {
                throw new ArgumentException($"Invalid Connect --token-policy principal key '{prop.Name}'.");
            }
        }

        var denyAll = new PrincipalGrant(
            new Dictionary<string, string>(StringComparer.Ordinal),
            new Dictionary<string, string>(StringComparer.Ordinal),
            new Dictionary<string, JsonElement>(StringComparer.Ordinal),
            new HashSet<string>(StringComparer.Ordinal));
        var resolved = new PrincipalGrant[principalCount];
        for (int i = 0; i < principalCount; i++)
            resolved[i] = explicitGrants.TryGetValue(i, out var g) ? g : (wildcard ?? denyAll);
        return new ConnectAccessPolicy(resolved);
    }

    private static PrincipalGrant ParseGrant(
        JsonElement node,
        IReadOnlyDictionary<string, string> allTables,
        IReadOnlyDictionary<string, string> allLocal,
        IReadOnlyDictionary<string, JsonElement> allRemote,
        IReadOnlySet<string> serverWritable)
    {
        if (node.ValueKind != JsonValueKind.Object)
            throw new ArgumentException("Each Connect --token-policy grant must be a JSON object.");

        foreach (var prop in node.EnumerateObject())
            if (prop.Name is not ("tables" or "catalogs" or "writable"))
                throw new ArgumentException($"Unexpected property '{prop.Name}' in Connect --token-policy grant.");

        var allowedTables = new Dictionary<string, string>(StringComparer.Ordinal);
        if (node.TryGetProperty("tables", out var tablesEl))
        {
            if (tablesEl.ValueKind == JsonValueKind.String && tablesEl.GetString() == "*")
            {
                foreach (var kv in allTables) allowedTables[kv.Key] = kv.Value;
            }
            else if (tablesEl.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in tablesEl.EnumerateArray())
                {
                    if (item.ValueKind != JsonValueKind.String || item.GetString() is not { } name ||
                        !allTables.TryGetValue(name, out var path))
                        throw new ArgumentException($"Unknown table in Connect --token-policy: '{item}'.");
                    allowedTables[name] = path;
                }
            }
            else
            {
                throw new ArgumentException("Connect --token-policy 'tables' must be '*' or an array of table names.");
            }
        }

        var allowedLocal = new Dictionary<string, string>(StringComparer.Ordinal);
        var allowedRemote = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
        if (node.TryGetProperty("catalogs", out var catalogsEl))
        {
            if (catalogsEl.ValueKind == JsonValueKind.String && catalogsEl.GetString() == "*")
            {
                foreach (var kv in allLocal) allowedLocal[kv.Key] = kv.Value;
                foreach (var kv in allRemote) allowedRemote[kv.Key] = kv.Value;
            }
            else if (catalogsEl.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in catalogsEl.EnumerateArray())
                {
                    if (item.ValueKind != JsonValueKind.String || item.GetString() is not { } alias)
                        throw new ArgumentException($"Invalid catalog alias in Connect --token-policy: '{item}'.");
                    if (allLocal.TryGetValue(alias, out var root)) allowedLocal[alias] = root;
                    else if (allRemote.TryGetValue(alias, out var remote)) allowedRemote[alias] = remote;
                    else throw new ArgumentException($"Unknown catalog in Connect --token-policy: '{alias}'.");
                }
            }
            else
            {
                throw new ArgumentException("Connect --token-policy 'catalogs' must be '*' or an array of catalog aliases.");
            }
        }

        var allowedWritable = new HashSet<string>(StringComparer.Ordinal);
        if (node.TryGetProperty("writable", out var writableEl))
        {
            if (writableEl.ValueKind != JsonValueKind.Array)
                throw new ArgumentException("Connect --token-policy 'writable' must be an explicit array of catalog aliases.");
            foreach (var item in writableEl.EnumerateArray())
            {
                if (item.ValueKind != JsonValueKind.String || item.GetString() is not { } alias)
                    throw new ArgumentException($"Invalid writable catalog alias in Connect --token-policy: '{item}'.");
                if (!serverWritable.Contains(alias))
                    throw new ArgumentException($"Writable catalog '{alias}' in --token-policy is not enabled via --iceberg-writable.");
                if (!allowedLocal.ContainsKey(alias) && !allowedRemote.ContainsKey(alias))
                    throw new ArgumentException($"Writable catalog '{alias}' in --token-policy must also be listed in 'catalogs'.");
                allowedWritable.Add(alias);
            }
        }

        return new PrincipalGrant(allowedTables, allowedLocal, allowedRemote, allowedWritable);
    }

    internal static X509Certificate2? LoadTlsCertificate(
        IPAddress listenAddress,
        string? certPath,
        string? keyPath,
        string? passwordEnv)
    {
        if (certPath is null)
        {
            if (keyPath is not null || passwordEnv is not null)
                throw new ArgumentException("--tls-key and --tls-password-env require --tls-cert.");
            if (!IPAddress.IsLoopback(listenAddress))
                throw new ArgumentException("Non-loopback --listen requires --tls-cert (plaintext HTTP/2 is restricted to loopback).");
            return null;
        }
        if (!File.Exists(certPath))
            throw new ArgumentException($"TLS certificate file not found: '{certPath}'.");

        if (keyPath is not null)
        {
            if (!File.Exists(keyPath))
                throw new ArgumentException($"TLS key file not found: '{keyPath}'.");
            if (passwordEnv is not null)
                throw new ArgumentException("--tls-password-env cannot be combined with PEM --tls-key.");
            return X509Certificate2.CreateFromPemFile(certPath, keyPath);
        }

        string ext = Path.GetExtension(certPath);
        if (ext.Equals(".pem", StringComparison.OrdinalIgnoreCase) || ext.Equals(".crt", StringComparison.OrdinalIgnoreCase))
        {
            if (passwordEnv is not null)
                throw new ArgumentException("--tls-password-env cannot be combined with PEM --tls-cert.");
            return X509Certificate2.CreateFromPemFile(certPath);
        }

        string? password = null;
        if (passwordEnv is not null)
        {
            password = Environment.GetEnvironmentVariable(passwordEnv)
                ?? throw new ArgumentException($"TLS password environment variable '{passwordEnv}' is not set.");
        }
        return X509CertificateLoader.LoadPkcs12FromFile(certPath, password);
    }
}
