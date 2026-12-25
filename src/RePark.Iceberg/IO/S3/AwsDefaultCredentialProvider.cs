using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Xml;
using System.Xml.Linq;

namespace RePark.Iceberg;

public sealed record AwsDefaultCredentialOptions
{
    public Func<string, string?> GetEnvironmentVariable { get; init; } = Environment.GetEnvironmentVariable;
    public string? HomeDirectory { get; init; }
    public TimeProvider Clock { get; init; } = TimeProvider.System;
    public TimeSpan RefreshMargin { get; init; } = TimeSpan.FromMinutes(2);
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(10);
    public int MaxRetries { get; init; } = 3;
    public TimeSpan RetryDelay { get; init; } = TimeSpan.FromMilliseconds(100);
    public bool AllowImds { get; init; } = true;
    internal HttpClient? HttpClient { get; init; }
    internal Uri? StsEndpointOverride { get; init; }
    internal Uri? SsoPortalEndpointOverride { get; init; }
    internal Uri? SsoOidcEndpointOverride { get; init; }
    internal Uri? ImdsEndpointOverride { get; init; }
}

/// <summary>
/// Native AWS default credential chain: environment variables, web identity token,
/// ~/.aws shared profiles (static, IAM Identity Center SSO, AssumeRole, opt-in credential_process),
/// ECS container credentials, and EC2 IMDSv2 with automatic expiry-aware refresh.
/// </summary>
public sealed class AwsDefaultCredentialProvider : IIcebergS3CredentialProvider, IDisposable
{
    private const int MaxResponseBytes = 64 * 1024;
    private const int MaxRoleChainDepth = 3;

    private static readonly string[] CacheKeyEnvVars =
    [
        "AWS_PROFILE",
        "AWS_DEFAULT_PROFILE",
        "AWS_CONFIG_FILE",
        "AWS_SHARED_CREDENTIALS_FILE",
        "AWS_REGION",
        "AWS_DEFAULT_REGION",
        "AWS_WEB_IDENTITY_TOKEN_FILE",
        "AWS_ROLE_ARN",
        "AWS_ROLE_SESSION_NAME",
        "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
        "AWS_CONTAINER_CREDENTIALS_FULL_URI",
        "AWS_CONTAINER_AUTHORIZATION_TOKEN",
        "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
        "AWS_EC2_METADATA_DISABLED",
        "REPARK_AWS_ALLOW_CREDENTIAL_PROCESS",
        "QENGINE_AWS_ALLOW_CREDENTIAL_PROCESS"
    ];

    private sealed record CacheEntry(string Key, IcebergS3Credentials Credentials);

    private readonly AwsDefaultCredentialOptions options;
    private readonly HttpClient http;
    private readonly bool ownsHttp;
    private readonly SemaphoreSlim gate = new(1, 1);
    private readonly CancellationTokenSource lifetime = new();
    private CacheEntry? cached;
    private int disposed;
    private int activeCalls;

    public AwsDefaultCredentialProvider(AwsDefaultCredentialOptions? options = null)
    {
        this.options = options ?? new AwsDefaultCredentialOptions();
        if (this.options.HttpClient is not null)
        {
            http = this.options.HttpClient;
            ownsHttp = false;
        }
        else
        {
            http = IcebergHttpHelper.CreatePooledClient();
            ownsHttp = true;
        }
    }

    public ValueTask InvalidateAsync(CancellationToken cancellationToken = default)
    {
        Volatile.Write(ref cached, null);
        return ValueTask.CompletedTask;
    }

    public async ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default)
    {
        if (!TryEnterCall())
            throw new ObjectDisposedException(nameof(AwsDefaultCredentialProvider));
        try
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (TryResolveEnvironment(out var envCreds))
                return envCreds!;

            var now = options.Clock.GetUtcNow();
            string cacheKey = ComputeCacheKey();
            var current = Volatile.Read(ref cached);
            if (current is not null && string.Equals(current.Key, cacheKey, StringComparison.Ordinal) && IsFresh(current.Credentials, now))
                return current.Credentials;

            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lifetime.Token);
            await gate.WaitAsync(linked.Token).ConfigureAwait(false);
            try
            {
                now = options.Clock.GetUtcNow();
                cacheKey = ComputeCacheKey();
                current = Volatile.Read(ref cached);
                if (current is not null && string.Equals(current.Key, cacheKey, StringComparison.Ordinal) && IsFresh(current.Credentials, now))
                    return current.Credentials;

                var resolved = await ResolveChainAsync(linked.Token).ConfigureAwait(false);
                Volatile.Write(ref cached, new CacheEntry(cacheKey, resolved));
                return resolved;
            }
            finally
            {
                gate.Release();
            }
        }
        catch (OperationCanceledException) when (Volatile.Read(ref disposed) != 0 && !cancellationToken.IsCancellationRequested)
        {
            throw new ObjectDisposedException(nameof(AwsDefaultCredentialProvider));
        }
        finally
        {
            ExitCall();
        }
    }

    private bool TryEnterCall()
    {
        Interlocked.Increment(ref activeCalls);
        if (Volatile.Read(ref disposed) != 0)
        {
            ExitCall();
            return false;
        }
        return true;
    }

    private void ExitCall()
    {
        if (Interlocked.Decrement(ref activeCalls) == 0 && Volatile.Read(ref disposed) == 1)
            CleanupResources();
    }

    private string ComputeCacheKey()
    {
        var sb = new StringBuilder(256);
        sb.Append(AwsProfileConfig.ActiveProfile(options.GetEnvironmentVariable));
        foreach (string name in CacheKeyEnvVars)
        {
            sb.Append('\0');
            sb.Append(options.GetEnvironmentVariable(name) ?? "");
        }
        return Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(sb.ToString())));
    }

    private bool IsFresh(IcebergS3Credentials? creds, DateTimeOffset now) =>
        creds is not null && (creds.ExpiresAt is null || creds.ExpiresAt.Value - options.RefreshMargin > now);

    private bool TryResolveEnvironment(out IcebergS3Credentials? credentials)
    {
        string? access = options.GetEnvironmentVariable("AWS_ACCESS_KEY_ID");
        string? secret = options.GetEnvironmentVariable("AWS_SECRET_ACCESS_KEY");
        if (string.IsNullOrEmpty(access) && string.IsNullOrEmpty(secret))
        {
            credentials = null;
            return false;
        }
        if (string.IsNullOrEmpty(access) || string.IsNullOrEmpty(secret))
            throw new UnauthorizedAccessException("Both AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY must be set together.");
        DateTimeOffset? expires = null;
        if (options.GetEnvironmentVariable("AWS_CREDENTIAL_EXPIRATION") is { Length: > 0 } expText)
        {
            if (!DateTimeOffset.TryParse(expText, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var parsed))
                throw new UnauthorizedAccessException("Invalid process S3 credential expiration.");
            expires = parsed;
        }
        string? token = options.GetEnvironmentVariable("AWS_SESSION_TOKEN");
        credentials = new IcebergS3Credentials(access, secret, string.IsNullOrEmpty(token) ? null : token, expires);
        return true;
    }

    private async Task<IcebergS3Credentials> ResolveChainAsync(CancellationToken token)
    {
        // 1. Web Identity (EKS IRSA / OIDC)
        string? webTokenFile = options.GetEnvironmentVariable("AWS_WEB_IDENTITY_TOKEN_FILE");
        string? webRoleArn = options.GetEnvironmentVariable("AWS_ROLE_ARN");
        if (!string.IsNullOrWhiteSpace(webTokenFile) && !string.IsNullOrWhiteSpace(webRoleArn))
            return await AssumeRoleWithWebIdentityAsync(webRoleArn.Trim(), webTokenFile.Trim(),
                options.GetEnvironmentVariable("AWS_ROLE_SESSION_NAME"), token).ConfigureAwait(false);

        // 2. Shared ~/.aws/credentials & ~/.aws/config profile
        string profileName = AwsProfileConfig.ActiveProfile(options.GetEnvironmentVariable);
        var profile = AwsProfileConfig.LoadProfile(profileName, options.GetEnvironmentVariable, options.HomeDirectory);
        if (profile is not null)
        {
            var resolved = await ResolveProfileAsync(profileName, profile, depth: 0, new HashSet<string>(StringComparer.Ordinal), token).ConfigureAwait(false);
            if (resolved is not null)
                return resolved;
        }

        // 3. ECS / Container credentials
        var containerCreds = await TryResolveContainerCredentialsAsync(token).ConfigureAwait(false);
        if (containerCreds is not null)
            return containerCreds;

        // 4. EC2 IMDSv2
        if (options.AllowImds && !IsImdsDisabled())
        {
            var imdsCreds = await TryResolveImdsV2Async(token).ConfigureAwait(false);
            if (imdsCreds is not null)
                return imdsCreds;
        }

        throw new UnauthorizedAccessException(
            "AWS credentials could not be resolved from environment variables, ~/.aws profile/SSO, container endpoint, or instance metadata.");
    }

    private bool IsImdsDisabled() =>
        string.Equals(options.GetEnvironmentVariable("AWS_EC2_METADATA_DISABLED")?.Trim(), "true", StringComparison.OrdinalIgnoreCase);

    private async Task<IcebergS3Credentials?> ResolveProfileAsync(string profileName, AwsProfileData profile,
        int depth, HashSet<string> visited, CancellationToken token)
    {
        if (depth > MaxRoleChainDepth || !visited.Add(profileName))
            throw new UnauthorizedAccessException("AWS profile role chain exceeded depth limit or contains a cycle.");

        var vals = profile.Values;

        // Static / session keys directly in profile
        if (vals.TryGetValue("aws_access_key_id", out string? access) && !string.IsNullOrWhiteSpace(access) &&
            vals.TryGetValue("aws_secret_access_key", out string? secret) && !string.IsNullOrWhiteSpace(secret))
        {
            vals.TryGetValue("aws_session_token", out string? sessionToken);
            return new IcebergS3Credentials(access.Trim(), secret.Trim(),
                string.IsNullOrWhiteSpace(sessionToken) ? null : sessionToken.Trim());
        }

        // Role assumption (role_arn + source_profile or credential_source)
        if (vals.TryGetValue("role_arn", out string? roleArn) && !string.IsNullOrWhiteSpace(roleArn))
        {
            IcebergS3Credentials sourceCreds;
            if (vals.TryGetValue("source_profile", out string? sourceProfile) && !string.IsNullOrWhiteSpace(sourceProfile))
            {
                var src = AwsProfileConfig.LoadProfile(sourceProfile.Trim(), options.GetEnvironmentVariable, options.HomeDirectory)
                    ?? throw new UnauthorizedAccessException($"AWS source_profile '{sourceProfile.Trim()}' was not found.");
                sourceCreds = await ResolveProfileAsync(sourceProfile.Trim(), src, depth + 1, visited, token).ConfigureAwait(false)
                    ?? throw new UnauthorizedAccessException($"AWS source_profile '{sourceProfile.Trim()}' has no usable credentials.");
            }
            else if (vals.TryGetValue("credential_source", out string? credSource) && !string.IsNullOrWhiteSpace(credSource))
            {
                sourceCreds = credSource.Trim() switch
                {
                    "Environment" when TryResolveEnvironment(out var e) => e!,
                    "EcsContainer" => await TryResolveContainerCredentialsAsync(token).ConfigureAwait(false)
                        ?? throw new UnauthorizedAccessException("ECS container credentials are unavailable for credential_source."),
                    "Ec2InstanceMetadata" when options.AllowImds && !IsImdsDisabled() => await TryResolveImdsV2Async(token).ConfigureAwait(false)
                        ?? throw new UnauthorizedAccessException("EC2 IMDSv2 credentials are unavailable for credential_source."),
                    _ => throw new UnauthorizedAccessException($"Unsupported AWS credential_source '{credSource.Trim()}'.")
                };
            }
            else
            {
                throw new UnauthorizedAccessException("AWS role_arn profile requires source_profile or credential_source.");
            }

            vals.TryGetValue("external_id", out string? externalId);
            vals.TryGetValue("role_session_name", out string? sessionName);
            vals.TryGetValue("region", out string? profileRegion);
            string region = !string.IsNullOrWhiteSpace(profileRegion)
                ? profileRegion.Trim()
                : AwsProfileConfig.ResolveRegion(options.GetEnvironmentVariable, options.HomeDirectory) ?? "us-east-1";
            return await AssumeRoleAsync(sourceCreds, roleArn.Trim(), region, sessionName, externalId, token).ConfigureAwait(false);
        }

        // AWS IAM Identity Center (SSO)
        if (vals.TryGetValue("sso_account_id", out string? ssoAccount) && !string.IsNullOrWhiteSpace(ssoAccount) &&
            vals.TryGetValue("sso_role_name", out string? ssoRole) && !string.IsNullOrWhiteSpace(ssoRole))
        {
            string? ssoSessionName = vals.TryGetValue("sso_session", out string? sn) && !string.IsNullOrWhiteSpace(sn) ? sn.Trim() : null;
            string? startUrl = null;
            string? ssoRegion = null;
            if (profile.SsoSession is not null)
            {
                profile.SsoSession.TryGetValue("sso_start_url", out startUrl);
                profile.SsoSession.TryGetValue("sso_region", out ssoRegion);
            }
            if (string.IsNullOrWhiteSpace(startUrl)) vals.TryGetValue("sso_start_url", out startUrl);
            if (string.IsNullOrWhiteSpace(ssoRegion)) vals.TryGetValue("sso_region", out ssoRegion);
            if (string.IsNullOrWhiteSpace(ssoRegion) || (string.IsNullOrWhiteSpace(ssoSessionName) && string.IsNullOrWhiteSpace(startUrl)))
                throw new UnauthorizedAccessException("AWS SSO profile is missing sso_region or sso_session/sso_start_url.");

            return await ResolveSsoCredentialsAsync(ssoAccount.Trim(), ssoRole.Trim(), ssoRegion.Trim(), ssoSessionName, startUrl?.Trim(), token).ConfigureAwait(false);
        }

        // Opt-in credential_process
        if (vals.TryGetValue("credential_process", out string? processCmd) && !string.IsNullOrWhiteSpace(processCmd))
        {
            if (!string.Equals(ReParkEnv.Get("REPARK_AWS_ALLOW_CREDENTIAL_PROCESS", options.GetEnvironmentVariable), "1", StringComparison.Ordinal))
                throw new UnauthorizedAccessException("AWS credential_process requires REPARK_AWS_ALLOW_CREDENTIAL_PROCESS=1.");
            return await ResolveCredentialProcessAsync(processCmd.Trim(), token).ConfigureAwait(false);
        }

        return null;
    }

    private async Task<IcebergS3Credentials> ResolveSsoCredentialsAsync(string accountId, string roleName,
        string ssoRegion, string? ssoSessionName, string? startUrl, CancellationToken token)
    {
        ValidateAwsRegion(ssoRegion, "sso_region");
        string home = string.IsNullOrWhiteSpace(options.HomeDirectory)
            ? Environment.GetFolderPath(Environment.SpecialFolder.UserProfile)
            : options.HomeDirectory;
        string cacheDir = Path.Combine(home, ".aws", "sso", "cache");
        string? accessToken = await ResolveSsoAccessTokenAsync(cacheDir, ssoSessionName, ssoRegion, token).ConfigureAwait(false)
            ?? await ResolveSsoAccessTokenAsync(cacheDir, startUrl, ssoRegion, token).ConfigureAwait(false);
        if (string.IsNullOrWhiteSpace(accessToken))
            throw new UnauthorizedAccessException("AWS SSO cached access token is missing or expired. Run 'aws sso login'.");

        Uri baseUri = options.SsoPortalEndpointOverride ?? BuildAwsServiceEndpoint("portal.sso", ssoRegion);
        var uri = new Uri(baseUri, $"federation/credentials?account_id={Uri.EscapeDataString(accountId)}&role_name={Uri.EscapeDataString(roleName)}");

        byte[] body = await SendAndReadAsync(() =>
        {
            var request = new HttpRequestMessage(HttpMethod.Get, uri);
            request.Headers.Add("x-amz-sso_bearer_token", accessToken);
            return request;
        }, token).ConfigureAwait(false);
        try
        {
            using var doc = JsonDocument.Parse(body);
            if (!doc.RootElement.TryGetProperty("roleCredentials", out var rc) || rc.ValueKind != JsonValueKind.Object)
                throw new UnauthorizedAccessException("AWS SSO portal did not return roleCredentials.");
            string key = RequiredJsonString(rc, "accessKeyId");
            string secret = RequiredJsonString(rc, "secretAccessKey");
            string? sess = rc.TryGetProperty("sessionToken", out var st) && st.ValueKind == JsonValueKind.String ? st.GetString() : null;
            DateTimeOffset? expires = null;
            if (rc.TryGetProperty("expiration", out var exp) && exp.ValueKind != JsonValueKind.Null)
            {
                if (exp.ValueKind != JsonValueKind.Number || !exp.TryGetInt64(out long ms))
                    throw new UnauthorizedAccessException("AWS SSO portal returned an invalid expiration.");
                expires = DateTimeOffset.FromUnixTimeMilliseconds(ms);
            }
            return new IcebergS3Credentials(key, secret, string.IsNullOrEmpty(sess) ? null : sess, expires);
        }
        catch (JsonException)
        {
            throw new UnauthorizedAccessException("AWS credential endpoint returned a malformed payload.");
        }
    }

    private async Task<string?> ResolveSsoAccessTokenAsync(string cacheDir, string? cacheKey, string fallbackRegion, CancellationToken token)
    {
        if (string.IsNullOrWhiteSpace(cacheKey)) return null;
        string hash = Convert.ToHexStringLower(SHA1.HashData(Encoding.UTF8.GetBytes(cacheKey)));
        string file = Path.Combine(cacheDir, hash + ".json");
        if (!File.Exists(file)) return null;
        string? raw = TryReadBoundedFileText(file);
        if (raw is null) return null;
        try
        {
            using var doc = JsonDocument.Parse(raw);
            var root = doc.RootElement;
            string? tokenText = root.TryGetProperty("accessToken", out var tokEl) && tokEl.ValueKind == JsonValueKind.String
                ? tokEl.GetString() : null;
            bool expired = false;
            if (root.TryGetProperty("expiresAt", out var expEl) && expEl.ValueKind != JsonValueKind.Null)
            {
                if (expEl.ValueKind != JsonValueKind.String ||
                    !DateTimeOffset.TryParse(expEl.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var expiresAt))
                    return null;
                expired = expiresAt <= options.Clock.GetUtcNow();
            }
            if (!expired && !string.IsNullOrWhiteSpace(tokenText) && !tokenText.Any(char.IsControl))
                return tokenText;

            string? refreshToken = root.TryGetProperty("refreshToken", out var rt) && rt.ValueKind == JsonValueKind.String ? rt.GetString() : null;
            string? clientId = root.TryGetProperty("clientId", out var ci) && ci.ValueKind == JsonValueKind.String ? ci.GetString() : null;
            string? clientSecret = root.TryGetProperty("clientSecret", out var cs) && cs.ValueKind == JsonValueKind.String ? cs.GetString() : null;
            if (string.IsNullOrWhiteSpace(refreshToken) || string.IsNullOrWhiteSpace(clientId) || string.IsNullOrWhiteSpace(clientSecret))
                return null;
            string oidcRegion = root.TryGetProperty("region", out var regEl) && regEl.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(regEl.GetString())
                ? regEl.GetString()!.Trim() : fallbackRegion;
            ValidateAwsRegion(oidcRegion, "sso_region");
            return await RefreshSsoOidcTokenAsync(file, raw, oidcRegion, clientId, clientSecret, refreshToken, token).ConfigureAwait(false);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private async Task<string?> RefreshSsoOidcTokenAsync(string cacheFile, string originalJson, string oidcRegion,
        string clientId, string clientSecret, string refreshToken, CancellationToken token)
    {
        Uri oidcBase = options.SsoOidcEndpointOverride ?? BuildAwsServiceEndpoint("oidc", oidcRegion);
        var tokenUri = new Uri(oidcBase, "token");
        byte[] payload = JsonSerializer.SerializeToUtf8Bytes(new
        {
            grantType = "refresh_token",
            clientId,
            clientSecret,
            refreshToken
        });
        byte[] responseBytes;
        try
        {
            responseBytes = await SendAndReadAsync(() =>
            {
                var req = new HttpRequestMessage(HttpMethod.Post, tokenUri) { Content = new ByteArrayContent(payload) };
                req.Content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/json");
                return req;
            }, token).ConfigureAwait(false);
        }
        catch (UnauthorizedAccessException)
        {
            return null;
        }
        try
        {
            using var respDoc = JsonDocument.Parse(responseBytes);
            var respRoot = respDoc.RootElement;
            string? newAccess = respRoot.TryGetProperty("accessToken", out var at) && at.ValueKind == JsonValueKind.String ? at.GetString() : null;
            if (string.IsNullOrWhiteSpace(newAccess) || newAccess.Any(char.IsControl))
                return null;
            int expiresIn = respRoot.TryGetProperty("expiresIn", out var ei) && ei.ValueKind == JsonValueKind.Number && ei.TryGetInt32(out int secs) && secs > 0
                ? secs : 3600;
            string? newRefresh = respRoot.TryGetProperty("refreshToken", out var nr) && nr.ValueKind == JsonValueKind.String && !string.IsNullOrWhiteSpace(nr.GetString())
                ? nr.GetString() : refreshToken;
            var newExpiresAt = options.Clock.GetUtcNow().AddSeconds(expiresIn);
            TryPersistRefreshedSsoCache(cacheFile, originalJson, newAccess, newRefresh!, newExpiresAt);
            return newAccess;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static void TryPersistRefreshedSsoCache(string cacheFile, string originalJson, string accessToken,
        string refreshToken, DateTimeOffset expiresAt)
    {
        try
        {
            if (JsonNode.Parse(originalJson) is not JsonObject obj) return;
            obj["accessToken"] = accessToken;
            obj["refreshToken"] = refreshToken;
            obj["expiresAt"] = expiresAt.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
            string tmp = cacheFile + ".tmp." + Guid.NewGuid().ToString("N");
            File.WriteAllText(tmp, obj.ToJsonString(), Encoding.UTF8);
            File.Move(tmp, cacheFile, overwrite: true);
        }
        catch
        {
            // Best-effort cache writeback; read-only containers keep the refreshed token in memory.
        }
    }

    private async Task<IcebergS3Credentials> AssumeRoleAsync(IcebergS3Credentials sourceCreds, string roleArn,
        string region, string? sessionName, string? externalId, CancellationToken token)
    {
        ValidateAwsRegion(region, "region");
        Uri endpoint = options.StsEndpointOverride ?? BuildAwsServiceEndpoint("sts", region);
        var form = new List<KeyValuePair<string, string>>
        {
            new("Action", "AssumeRole"),
            new("Version", "2011-06-15"),
            new("RoleArn", roleArn),
            new("RoleSessionName", string.IsNullOrWhiteSpace(sessionName) ? "repark-session" : sessionName.Trim())
        };
        if (!string.IsNullOrWhiteSpace(externalId))
            form.Add(new("ExternalId", externalId.Trim()));

        string encoded = FormEncode(form);
        byte[] bodyBytes = Encoding.UTF8.GetBytes(encoded);
        string payloadHash = Convert.ToHexStringLower(SHA256.HashData(bodyBytes));
        byte[] responseBytes = await SendAndReadAsync(() =>
        {
            var request = new HttpRequestMessage(HttpMethod.Post, endpoint) { Content = new ByteArrayContent(bodyBytes) };
            request.Content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/x-www-form-urlencoded");
            IcebergS3Signer.Sign(request, region, sourceCreds, options.Clock.GetUtcNow(), service: "sts", payloadSha256: payloadHash);
            return request;
        }, token).ConfigureAwait(false);
        return ParseStsXmlCredentials(responseBytes);
    }

    private async Task<IcebergS3Credentials> AssumeRoleWithWebIdentityAsync(string roleArn, string tokenFile,
        string? sessionName, CancellationToken token)
    {
        string jwt = (await ReadBoundedFileTextAsync(tokenFile, "AWS web identity token file", token).ConfigureAwait(false)).Trim();
        if (string.IsNullOrEmpty(jwt))
            throw new UnauthorizedAccessException("AWS web identity token file is empty.");
        string region = AwsProfileConfig.ResolveRegion(options.GetEnvironmentVariable, options.HomeDirectory) ?? "us-east-1";
        ValidateAwsRegion(region, "region");
        Uri endpoint = options.StsEndpointOverride ?? BuildAwsServiceEndpoint("sts", region);
        var form = new List<KeyValuePair<string, string>>
        {
            new("Action", "AssumeRoleWithWebIdentity"),
            new("Version", "2011-06-15"),
            new("RoleArn", roleArn),
            new("RoleSessionName", string.IsNullOrWhiteSpace(sessionName) ? "repark-web-identity" : sessionName.Trim()),
            new("WebIdentityToken", jwt)
        };
        byte[] bodyBytes = Encoding.UTF8.GetBytes(FormEncode(form));
        byte[] responseBytes = await SendAndReadAsync(() =>
        {
            var request = new HttpRequestMessage(HttpMethod.Post, endpoint) { Content = new ByteArrayContent(bodyBytes) };
            request.Content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/x-www-form-urlencoded");
            return request;
        }, token).ConfigureAwait(false);
        return ParseStsXmlCredentials(responseBytes);
    }

    private async Task<IcebergS3Credentials?> TryResolveContainerCredentialsAsync(CancellationToken token)
    {
        string? rel = options.GetEnvironmentVariable("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI");
        string? full = options.GetEnvironmentVariable("AWS_CONTAINER_CREDENTIALS_FULL_URI");
        Uri? uri = null;
        if (!string.IsNullOrWhiteSpace(rel))
        {
            string trimmed = rel.Trim();
            if (!trimmed.StartsWith('/') || trimmed.StartsWith("//", StringComparison.Ordinal) ||
                trimmed.Contains("://", StringComparison.Ordinal) ||
                trimmed.Any(char.IsControl) || trimmed.Contains('\\'))
                throw new UnauthorizedAccessException("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI must be a relative path starting with '/'.");
            if (!Uri.TryCreate(new Uri("http://169.254.170.2/"), trimmed, out uri) ||
                uri.Scheme != Uri.UriSchemeHttp ||
                !string.Equals(uri.Host, "169.254.170.2", StringComparison.Ordinal) ||
                uri.Port != 80 ||
                uri.UserInfo.Length != 0)
                throw new UnauthorizedAccessException("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI must resolve to http://169.254.170.2/.");
        }
        else if (!string.IsNullOrWhiteSpace(full))
        {
            if (!Uri.TryCreate(full.Trim(), UriKind.Absolute, out uri) ||
                uri.UserInfo.Length != 0 ||
                (uri.Scheme != Uri.UriSchemeHttps &&
                 !(uri.Scheme == Uri.UriSchemeHttp && IsTrustedContainerHost(uri))))
                throw new UnauthorizedAccessException("AWS_CONTAINER_CREDENTIALS_FULL_URI must use HTTPS or HTTP on loopback/link-local container metadata host without userinfo.");
        }
        if (uri is null) return null;

        string? authTokenFile = options.GetEnvironmentVariable("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE");
        string? authToken;
        if (!string.IsNullOrWhiteSpace(authTokenFile))
        {
            authToken = (await ReadBoundedFileTextAsync(authTokenFile.Trim(), "AWS container authorization token file", token).ConfigureAwait(false)).Trim();
        }
        else
        {
            authToken = options.GetEnvironmentVariable("AWS_CONTAINER_AUTHORIZATION_TOKEN");
        }
        string? trimmedToken = null;
        if (!string.IsNullOrWhiteSpace(authToken))
        {
            trimmedToken = authToken.Trim();
            if (trimmedToken.Any(char.IsControl))
                throw new UnauthorizedAccessException("AWS container authorization token contains invalid control characters.");
        }

        byte[] body = await SendAndReadAsync(() =>
        {
            var request = new HttpRequestMessage(HttpMethod.Get, uri);
            if (trimmedToken is not null)
                request.Headers.TryAddWithoutValidation("Authorization", trimmedToken);
            return request;
        }, token).ConfigureAwait(false);
        return ParseJsonCredentials(body, tokenFieldName: "Token");
    }

    private async Task<IcebergS3Credentials?> TryResolveImdsV2Async(CancellationToken token)
    {
        if (!options.AllowImds || IsImdsDisabled())
            return null;
        Uri baseUri = options.ImdsEndpointOverride ?? new Uri("http://169.254.169.254/");
        var imdsTimeout = TimeSpan.FromSeconds(2);
        try
        {
            byte[] tokenBytes = await SendAndReadAsync(() =>
            {
                var tokenReq = new HttpRequestMessage(HttpMethod.Put, new Uri(baseUri, "latest/api/token"));
                tokenReq.Headers.Add("X-aws-ec2-metadata-token-ttl-seconds", "21600");
                return tokenReq;
            }, token, maxRetries: 1, perRequestTimeout: imdsTimeout).ConfigureAwait(false);
            string imdsToken = Encoding.UTF8.GetString(tokenBytes).Trim();
            if (string.IsNullOrEmpty(imdsToken) || imdsToken.Any(char.IsControl)) return null;

            byte[] roleBytes = await SendAndReadAsync(() =>
            {
                var roleReq = new HttpRequestMessage(HttpMethod.Get, new Uri(baseUri, "latest/meta-data/iam/security-credentials/"));
                roleReq.Headers.Add("X-aws-ec2-metadata-token", imdsToken);
                return roleReq;
            }, token, maxRetries: 1, perRequestTimeout: imdsTimeout).ConfigureAwait(false);
            string roleName = Encoding.UTF8.GetString(roleBytes).Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries).FirstOrDefault()?.Trim() ?? "";
            if (string.IsNullOrEmpty(roleName) || roleName is "." or ".." || roleName.IndexOfAny(['/', '\\']) >= 0 || roleName.Any(char.IsControl))
                return null;

            byte[] credsBytes = await SendAndReadAsync(() =>
            {
                var credsReq = new HttpRequestMessage(HttpMethod.Get, new Uri(baseUri, "latest/meta-data/iam/security-credentials/" + Uri.EscapeDataString(roleName)));
                credsReq.Headers.Add("X-aws-ec2-metadata-token", imdsToken);
                return credsReq;
            }, token, maxRetries: 1, perRequestTimeout: imdsTimeout).ConfigureAwait(false);
            return ParseJsonCredentials(credsBytes, tokenFieldName: "Token");
        }
        catch when (!token.IsCancellationRequested)
        {
            return null;
        }
    }

    private async Task<IcebergS3Credentials> ResolveCredentialProcessAsync(string commandLine, CancellationToken token)
    {
        var argv = SplitArguments(commandLine);
        if (argv.Count == 0)
            throw new UnauthorizedAccessException("Empty AWS credential_process command.");
        var psi = new ProcessStartInfo(argv[0])
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true
        };
        for (int i = 1; i < argv.Count; i++) psi.ArgumentList.Add(argv[i]);
        using var proc = Process.Start(psi) ?? throw new UnauthorizedAccessException("Failed to launch AWS credential_process.");
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(options.RequestTimeout);
        byte[] stdoutBytes;
        try
        {
            var stderrDrain = DrainStreamAsync(proc.StandardError.BaseStream, timeout.Token);
            var stdoutTask = ReadBoundedStreamAsync(proc.StandardOutput.BaseStream, MaxResponseBytes,
                "AWS credential_process output exceeds size limit.", timeout.Token);
            stdoutBytes = await stdoutTask.ConfigureAwait(false);
            await proc.WaitForExitAsync(timeout.Token).ConfigureAwait(false);
            await stderrDrain.ConfigureAwait(false);
        }
        catch
        {
            TryKillProcessTree(proc);
            throw;
        }
        if (proc.ExitCode != 0)
            throw new UnauthorizedAccessException("AWS credential_process exited with a non-zero status.");
        try
        {
            using var doc = JsonDocument.Parse(stdoutBytes);
            var root = doc.RootElement;
            if (!root.TryGetProperty("Version", out var ver) || ver.ValueKind != JsonValueKind.Number || ver.GetInt32() != 1)
                throw new UnauthorizedAccessException("AWS credential_process output must have Version=1.");
        }
        catch (JsonException)
        {
            throw new UnauthorizedAccessException("AWS credential_process returned a malformed payload.");
        }
        return ParseJsonCredentials(stdoutBytes, tokenFieldName: "SessionToken");
    }

    private static void TryKillProcessTree(Process proc)
    {
        try
        {
            if (!proc.HasExited)
                proc.Kill(entireProcessTree: true);
        }
        catch
        {
            // Best-effort cleanup of timed-out or oversized credential helper.
        }
    }

    private static async Task DrainStreamAsync(Stream stream, CancellationToken token)
    {
        byte[] scratch = new byte[4096];
        try
        {
            while (await stream.ReadAsync(scratch, token).ConfigureAwait(false) > 0) { }
        }
        catch when (token.IsCancellationRequested)
        {
            // Expected on timeout/cancellation.
        }
    }

    private static async Task<byte[]> ReadBoundedStreamAsync(Stream stream, int limit, string errorMessage, CancellationToken token)
    {
        using var ms = new MemoryStream();
        byte[] buf = new byte[4096];
        while (true)
        {
            int read = await stream.ReadAsync(buf, token).ConfigureAwait(false);
            if (read == 0) break;
            if (read > limit - ms.Length)
                throw new InvalidDataException(errorMessage);
            ms.Write(buf, 0, read);
        }
        return ms.ToArray();
    }

    private static async Task<string> ReadBoundedFileTextAsync(string path, string description, CancellationToken token)
    {
        if (!File.Exists(path))
            throw new UnauthorizedAccessException($"{description} is missing.");
        await using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 4096, useAsync: true);
        byte[] data = await ReadBoundedStreamAsync(fs, MaxResponseBytes, $"{description} exceeds size limit.", token).ConfigureAwait(false);
        return DecodeUtf8WithoutBom(data);
    }

    private static string? TryReadBoundedFileText(string path)
    {
        try
        {
            using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read);
            using var ms = new MemoryStream();
            byte[] buf = new byte[4096];
            while (true)
            {
                int read = fs.Read(buf, 0, buf.Length);
                if (read == 0) break;
                if (read > MaxResponseBytes - ms.Length) return null;
                ms.Write(buf, 0, read);
            }
            return DecodeUtf8WithoutBom(ms.ToArray());
        }
        catch (IOException)
        {
            return null;
        }
    }

    private static string DecodeUtf8WithoutBom(byte[] bytes)
    {
        int offset = bytes.Length >= 3 && bytes[0] == 0xEF && bytes[1] == 0xBB && bytes[2] == 0xBF ? 3 : 0;
        return Encoding.UTF8.GetString(bytes, offset, bytes.Length - offset);
    }

    private async Task<byte[]> SendAndReadAsync(Func<HttpRequestMessage> createRequest, CancellationToken token,
        int? maxRetries = null, TimeSpan? perRequestTimeout = null)
    {
        int retries = maxRetries ?? Math.Clamp(options.MaxRetries, 0, 10);
        TimeSpan timeoutDuration = perRequestTimeout ?? options.RequestTimeout;
        for (int attempt = 0; ; attempt++)
        {
            token.ThrowIfCancellationRequested();
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
            deadline.CancelAfter(timeoutDuration);
            var ct = deadline.Token;
            TimeSpan? retryDelay = null;
            try
            {
                using var request = createRequest();
                using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
                if ((int)response.StatusCode is >= 300 and < 400 ||
                    (response.RequestMessage?.RequestUri is { } finalUri && finalUri != request.RequestUri))
                    throw new UnauthorizedAccessException("AWS credential endpoint redirects are forbidden.");
                int code = (int)response.StatusCode;
                if (attempt < retries && code is 408 or 429 or 500 or 502 or 503 or 504)
                {
                    retryDelay = IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(5), response);
                    throw new HttpRequestException($"AWS credential endpoint transient HTTP {code}.", null, response.StatusCode);
                }
                if (!response.IsSuccessStatusCode)
                    throw new UnauthorizedAccessException($"AWS credential endpoint returned HTTP {code}.");
                if (response.Content.Headers.ContentLength is > MaxResponseBytes)
                    throw new InvalidDataException("AWS credential endpoint response exceeds size limit.");
                await using var stream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
                return await ReadBoundedStreamAsync(stream, MaxResponseBytes,
                    "AWS credential endpoint response exceeds size limit.", ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (attempt < retries && !token.IsCancellationRequested &&
                (ex is IOException && ex is not InvalidDataException ||
                 ex is HttpRequestException ||
                 ex is OperationCanceledException))
            {
                var delay = retryDelay ?? IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(5));
                await Task.Delay(delay, options.Clock, token).ConfigureAwait(false);
            }
        }
    }

    private static void ValidateAwsRegion(string region, string fieldName)
    {
        if (string.IsNullOrEmpty(region) || region.Length > 32 || !IsValidAwsRegion(region))
            throw new UnauthorizedAccessException($"Invalid AWS {fieldName}.");
    }

    private static bool IsValidAwsRegion(string region)
    {
        // Canonical AWS region format: e.g. us-east-1, us-gov-west-1, cn-north-1, eu-central-2.
        string[] parts = region.Split('-');
        if (parts.Length < 3) return false;
        if (parts[0].Length != 2 || !parts[0].All(c => c is >= 'a' and <= 'z')) return false;
        if (parts[^1].Length == 0 || !parts[^1].All(char.IsAsciiDigit)) return false;
        for (int i = 1; i < parts.Length - 1; i++)
        {
            if (parts[i].Length == 0 || !parts[i].All(c => c is >= 'a' and <= 'z' or >= '0' and <= '9'))
                return false;
        }
        return true;
    }

    private static Uri BuildAwsServiceEndpoint(string serviceHostPrefix, string region)
    {
        string domain = region.StartsWith("cn-", StringComparison.Ordinal) ? "amazonaws.com.cn" : "amazonaws.com";
        var uri = new Uri($"https://{serviceHostPrefix}.{region}.{domain}/");
        if (uri.Scheme != Uri.UriSchemeHttps || uri.UserInfo.Length != 0 || !uri.IsDefaultPort)
            throw new UnauthorizedAccessException("Invalid AWS service endpoint.");
        return uri;
    }

    private static IcebergS3Credentials ParseStsXmlCredentials(byte[] xmlBytes)
    {
        try
        {
            using var ms = new MemoryStream(xmlBytes, writable: false);
            using var reader = XmlReader.Create(ms, new XmlReaderSettings { DtdProcessing = DtdProcessing.Prohibit, XmlResolver = null });
            var doc = XDocument.Load(reader);
            var creds = doc.Descendants().FirstOrDefault(e => e.Name.LocalName == "Credentials")
                ?? throw new UnauthorizedAccessException("AWS STS response is missing Credentials.");
            string key = creds.Elements().FirstOrDefault(e => e.Name.LocalName == "AccessKeyId")?.Value
                ?? throw new UnauthorizedAccessException("AWS STS response is missing AccessKeyId.");
            string secret = creds.Elements().FirstOrDefault(e => e.Name.LocalName == "SecretAccessKey")?.Value
                ?? throw new UnauthorizedAccessException("AWS STS response is missing SecretAccessKey.");
            string? sess = creds.Elements().FirstOrDefault(e => e.Name.LocalName == "SessionToken")?.Value;
            string? expText = creds.Elements().FirstOrDefault(e => e.Name.LocalName == "Expiration")?.Value;
            DateTimeOffset? expires = null;
            if (!string.IsNullOrWhiteSpace(expText))
            {
                if (!DateTimeOffset.TryParse(expText, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var parsed))
                    throw new UnauthorizedAccessException("AWS STS response returned an invalid Expiration.");
                expires = parsed;
            }
            return new IcebergS3Credentials(key, secret, string.IsNullOrEmpty(sess) ? null : sess, expires);
        }
        catch (XmlException)
        {
            throw new UnauthorizedAccessException("AWS credential endpoint returned a malformed payload.");
        }
    }

    private static IcebergS3Credentials ParseJsonCredentials(byte[] jsonBytes, string tokenFieldName)
    {
        try
        {
            using var doc = JsonDocument.Parse(jsonBytes);
            var root = doc.RootElement;
            string key = RequiredJsonString(root, "AccessKeyId");
            string secret = RequiredJsonString(root, "SecretAccessKey");
            string? sess = root.TryGetProperty(tokenFieldName, out var tok) && tok.ValueKind == JsonValueKind.String ? tok.GetString() : null;
            DateTimeOffset? expires = null;
            if (root.TryGetProperty("Expiration", out var expEl) && expEl.ValueKind != JsonValueKind.Null)
            {
                if (expEl.ValueKind != JsonValueKind.String ||
                    !DateTimeOffset.TryParse(expEl.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var parsed))
                    throw new UnauthorizedAccessException("AWS credential payload returned an invalid Expiration.");
                expires = parsed;
            }
            return new IcebergS3Credentials(key, secret, string.IsNullOrEmpty(sess) ? null : sess, expires);
        }
        catch (JsonException)
        {
            throw new UnauthorizedAccessException("AWS credential endpoint returned a malformed payload.");
        }
    }

    private static string RequiredJsonString(JsonElement obj, string name)
    {
        if (!obj.TryGetProperty(name, out var el) || el.ValueKind != JsonValueKind.String || string.IsNullOrWhiteSpace(el.GetString()))
            throw new UnauthorizedAccessException($"AWS credential payload is missing '{name}'.");
        return el.GetString()!;
    }

    private static bool IsTrustedContainerHost(Uri uri) =>
        uri.IsLoopback ||
        string.Equals(uri.Host, "169.254.170.2", StringComparison.Ordinal) ||
        string.Equals(uri.Host, "169.254.170.23", StringComparison.Ordinal) ||
        string.Equals(uri.Host, "[fd00:ec2::23]", StringComparison.OrdinalIgnoreCase);

    private static string FormEncode(List<KeyValuePair<string, string>> fields) =>
        string.Join('&', fields.Select(kv => Uri.EscapeDataString(kv.Key) + "=" + Uri.EscapeDataString(kv.Value)));

    private static List<string> SplitArguments(string commandLine)
    {
        if (commandLine.Any(char.IsControl))
            throw new UnauthorizedAccessException("AWS credential_process command contains invalid control characters.");
        var args = new List<string>();
        var current = new StringBuilder();
        char quote = '\0';
        foreach (char c in commandLine)
        {
            if (quote != '\0')
            {
                if (c == quote) quote = '\0';
                else current.Append(c);
            }
            else if (c is '\'' or '"')
            {
                quote = c;
            }
            else if (char.IsWhiteSpace(c))
            {
                if (current.Length > 0) { args.Add(current.ToString()); current.Clear(); }
            }
            else
            {
                current.Append(c);
            }
        }
        if (quote != '\0')
            throw new UnauthorizedAccessException("AWS credential_process command has an unclosed quote.");
        if (current.Length > 0) args.Add(current.ToString());
        return args;
    }

    private void CleanupResources()
    {
        if (Interlocked.CompareExchange(ref disposed, 2, 1) != 1)
            return;
        gate.Dispose();
        lifetime.Dispose();
        if (ownsHttp) http.Dispose();
    }

    public void Dispose()
    {
        if (Interlocked.CompareExchange(ref disposed, 1, 0) != 0)
            return;
        try { lifetime.Cancel(); } catch { }
        if (Volatile.Read(ref activeCalls) == 0)
            CleanupResources();
    }
}
