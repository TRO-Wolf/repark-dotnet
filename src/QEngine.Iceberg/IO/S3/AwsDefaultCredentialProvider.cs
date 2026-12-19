using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Xml;
using System.Xml.Linq;

namespace QEngine.Iceberg;

public sealed record AwsDefaultCredentialOptions
{
    public Func<string, string?> GetEnvironmentVariable { get; init; } = Environment.GetEnvironmentVariable;
    public string? HomeDirectory { get; init; }
    public TimeProvider Clock { get; init; } = TimeProvider.System;
    public TimeSpan RefreshMargin { get; init; } = TimeSpan.FromMinutes(2);
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(10);
    public bool AllowImds { get; init; } = true;
    internal HttpClient? HttpClient { get; init; }
    internal Uri? StsEndpointOverride { get; init; }
    internal Uri? SsoPortalEndpointOverride { get; init; }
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

    private readonly AwsDefaultCredentialOptions options;
    private readonly HttpClient http;
    private readonly bool ownsHttp;
    private readonly SemaphoreSlim gate = new(1, 1);
    private IcebergS3Credentials? cached;
    private string? cachedProfile;
    private int disposed;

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
            http = new HttpClient(new SocketsHttpHandler
            {
                AllowAutoRedirect = false,
                UseCookies = false,
                AutomaticDecompression = DecompressionMethods.None
            });
            ownsHttp = true;
        }
    }

    public async ValueTask<IcebergS3Credentials> GetCredentialsAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref disposed) != 0, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (TryResolveEnvironment(out var envCreds))
            return envCreds!;

        var now = options.Clock.GetUtcNow();
        string activeProfile = AwsProfileConfig.ActiveProfile(options.GetEnvironmentVariable);
        var current = Volatile.Read(ref cached);
        if (string.Equals(Volatile.Read(ref cachedProfile), activeProfile, StringComparison.Ordinal) && IsFresh(current, now))
            return current!;

        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            now = options.Clock.GetUtcNow();
            activeProfile = AwsProfileConfig.ActiveProfile(options.GetEnvironmentVariable);
            current = Volatile.Read(ref cached);
            if (string.Equals(Volatile.Read(ref cachedProfile), activeProfile, StringComparison.Ordinal) && IsFresh(current, now))
                return current!;

            var resolved = await ResolveChainAsync(cancellationToken).ConfigureAwait(false);
            Volatile.Write(ref cachedProfile, activeProfile);
            Volatile.Write(ref cached, resolved);
            return resolved;
        }
        finally
        {
            gate.Release();
        }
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
        if (options.AllowImds && !string.Equals(options.GetEnvironmentVariable("AWS_EC2_METADATA_DISABLED"), "true", StringComparison.OrdinalIgnoreCase))
        {
            var imdsCreds = await TryResolveImdsV2Async(token).ConfigureAwait(false);
            if (imdsCreds is not null)
                return imdsCreds;
        }

        throw new UnauthorizedAccessException(
            "AWS credentials could not be resolved from environment variables, ~/.aws profile/SSO, container endpoint, or instance metadata.");
    }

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
                    "Ec2InstanceMetadata" when options.AllowImds => await TryResolveImdsV2Async(token).ConfigureAwait(false)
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
            if (!string.Equals(options.GetEnvironmentVariable("QENGINE_AWS_ALLOW_CREDENTIAL_PROCESS"), "1", StringComparison.Ordinal))
                throw new UnauthorizedAccessException("AWS credential_process requires QENGINE_AWS_ALLOW_CREDENTIAL_PROCESS=1.");
            return await ResolveCredentialProcessAsync(processCmd.Trim(), token).ConfigureAwait(false);
        }

        return null;
    }

    private async Task<IcebergS3Credentials> ResolveSsoCredentialsAsync(string accountId, string roleName,
        string ssoRegion, string? ssoSessionName, string? startUrl, CancellationToken token)
    {
        string home = string.IsNullOrWhiteSpace(options.HomeDirectory)
            ? Environment.GetFolderPath(Environment.SpecialFolder.UserProfile)
            : options.HomeDirectory;
        string cacheDir = Path.Combine(home, ".aws", "sso", "cache");
        string? accessToken = ReadSsoAccessToken(cacheDir, ssoSessionName) ?? ReadSsoAccessToken(cacheDir, startUrl);
        if (string.IsNullOrWhiteSpace(accessToken))
            throw new UnauthorizedAccessException("AWS SSO cached access token is missing or expired. Run 'aws sso login'.");

        string domain = ssoRegion.StartsWith("cn-", StringComparison.Ordinal) ? "amazonaws.com.cn" : "amazonaws.com";
        Uri baseUri = options.SsoPortalEndpointOverride ?? new Uri($"https://portal.sso.{ssoRegion}.{domain}/");
        var uri = new Uri(baseUri, $"federation/credentials?account_id={Uri.EscapeDataString(accountId)}&role_name={Uri.EscapeDataString(roleName)}");

        using var request = new HttpRequestMessage(HttpMethod.Get, uri);
        request.Headers.Add("x-amz-sso_bearer_token", accessToken);
        byte[] body = await SendAndReadAsync(request, token).ConfigureAwait(false);
        using var doc = JsonDocument.Parse(body);
        if (!doc.RootElement.TryGetProperty("roleCredentials", out var rc) || rc.ValueKind != JsonValueKind.Object)
            throw new UnauthorizedAccessException("AWS SSO portal did not return roleCredentials.");
        string key = RequiredJsonString(rc, "accessKeyId");
        string secret = RequiredJsonString(rc, "secretAccessKey");
        string? sess = rc.TryGetProperty("sessionToken", out var st) && st.ValueKind == JsonValueKind.String ? st.GetString() : null;
        DateTimeOffset? expires = rc.TryGetProperty("expiration", out var exp) && exp.ValueKind == JsonValueKind.Number && exp.TryGetInt64(out long ms)
            ? DateTimeOffset.FromUnixTimeMilliseconds(ms)
            : null;
        return new IcebergS3Credentials(key, secret, sess, expires);
    }

    private string? ReadSsoAccessToken(string cacheDir, string? cacheKey)
    {
        if (string.IsNullOrWhiteSpace(cacheKey)) return null;
        string hash = Convert.ToHexStringLower(SHA1.HashData(Encoding.UTF8.GetBytes(cacheKey)));
        string file = Path.Combine(cacheDir, hash + ".json");
        if (!File.Exists(file) || new FileInfo(file).Length > MaxResponseBytes) return null;
        using var doc = JsonDocument.Parse(File.ReadAllText(file, Encoding.UTF8));
        var root = doc.RootElement;
        if (!root.TryGetProperty("accessToken", out var tokEl) || tokEl.ValueKind != JsonValueKind.String)
            return null;
        string? tokenText = tokEl.GetString();
        if (string.IsNullOrWhiteSpace(tokenText)) return null;
        if (root.TryGetProperty("expiresAt", out var expEl) && expEl.ValueKind == JsonValueKind.String &&
            DateTimeOffset.TryParse(expEl.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var expiresAt) &&
            expiresAt <= options.Clock.GetUtcNow())
            return null;
        return tokenText;
    }

    private async Task<IcebergS3Credentials> AssumeRoleAsync(IcebergS3Credentials sourceCreds, string roleArn,
        string region, string? sessionName, string? externalId, CancellationToken token)
    {
        string domain = region.StartsWith("cn-", StringComparison.Ordinal) ? "amazonaws.com.cn" : "amazonaws.com";
        Uri endpoint = options.StsEndpointOverride ?? new Uri($"https://sts.{region}.{domain}/");
        var form = new List<KeyValuePair<string, string>>
        {
            new("Action", "AssumeRole"),
            new("Version", "2011-06-15"),
            new("RoleArn", roleArn),
            new("RoleSessionName", string.IsNullOrWhiteSpace(sessionName) ? "qengine-session" : sessionName.Trim())
        };
        if (!string.IsNullOrWhiteSpace(externalId))
            form.Add(new("ExternalId", externalId.Trim()));

        string encoded = FormEncode(form);
        byte[] bodyBytes = Encoding.UTF8.GetBytes(encoded);
        string payloadHash = Convert.ToHexStringLower(SHA256.HashData(bodyBytes));
        using var request = new HttpRequestMessage(HttpMethod.Post, endpoint)
        {
            Content = new ByteArrayContent(bodyBytes)
        };
        request.Content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/x-www-form-urlencoded");
        IcebergS3Signer.Sign(request, region, sourceCreds, options.Clock.GetUtcNow(), service: "sts", payloadSha256: payloadHash);
        byte[] responseBytes = await SendAndReadAsync(request, token).ConfigureAwait(false);
        return ParseStsXmlCredentials(responseBytes);
    }

    private async Task<IcebergS3Credentials> AssumeRoleWithWebIdentityAsync(string roleArn, string tokenFile,
        string? sessionName, CancellationToken token)
    {
        if (!File.Exists(tokenFile) || new FileInfo(tokenFile).Length > MaxResponseBytes)
            throw new UnauthorizedAccessException("AWS web identity token file is missing or exceeds size limit.");
        string jwt = (await File.ReadAllTextAsync(tokenFile, token).ConfigureAwait(false)).Trim();
        if (string.IsNullOrEmpty(jwt))
            throw new UnauthorizedAccessException("AWS web identity token file is empty.");
        string region = AwsProfileConfig.ResolveRegion(options.GetEnvironmentVariable, options.HomeDirectory) ?? "us-east-1";
        string domain = region.StartsWith("cn-", StringComparison.Ordinal) ? "amazonaws.com.cn" : "amazonaws.com";
        Uri endpoint = options.StsEndpointOverride ?? new Uri($"https://sts.{region}.{domain}/");
        var form = new List<KeyValuePair<string, string>>
        {
            new("Action", "AssumeRoleWithWebIdentity"),
            new("Version", "2011-06-15"),
            new("RoleArn", roleArn),
            new("RoleSessionName", string.IsNullOrWhiteSpace(sessionName) ? "qengine-web-identity" : sessionName.Trim()),
            new("WebIdentityToken", jwt)
        };
        byte[] bodyBytes = Encoding.UTF8.GetBytes(FormEncode(form));
        using var request = new HttpRequestMessage(HttpMethod.Post, endpoint)
        {
            Content = new ByteArrayContent(bodyBytes)
        };
        request.Content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/x-www-form-urlencoded");
        byte[] responseBytes = await SendAndReadAsync(request, token).ConfigureAwait(false);
        return ParseStsXmlCredentials(responseBytes);
    }

    private async Task<IcebergS3Credentials?> TryResolveContainerCredentialsAsync(CancellationToken token)
    {
        string? rel = options.GetEnvironmentVariable("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI");
        string? full = options.GetEnvironmentVariable("AWS_CONTAINER_CREDENTIALS_FULL_URI");
        Uri? uri = null;
        if (!string.IsNullOrWhiteSpace(rel))
        {
            uri = new Uri(new Uri("http://169.254.170.2/"), rel.Trim().TrimStart('/'));
        }
        else if (!string.IsNullOrWhiteSpace(full))
        {
            if (!Uri.TryCreate(full.Trim(), UriKind.Absolute, out uri) ||
                (uri.Scheme != Uri.UriSchemeHttps && !IsTrustedContainerHost(uri)))
                throw new UnauthorizedAccessException("AWS_CONTAINER_CREDENTIALS_FULL_URI must use HTTPS or loopback/link-local container metadata host.");
        }
        if (uri is null) return null;

        using var request = new HttpRequestMessage(HttpMethod.Get, uri);
        string? authTokenFile = options.GetEnvironmentVariable("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE");
        string? authToken = !string.IsNullOrWhiteSpace(authTokenFile) && File.Exists(authTokenFile)
            ? (await File.ReadAllTextAsync(authTokenFile, token).ConfigureAwait(false)).Trim()
            : options.GetEnvironmentVariable("AWS_CONTAINER_AUTHORIZATION_TOKEN");
        if (!string.IsNullOrWhiteSpace(authToken))
            request.Headers.TryAddWithoutValidation("Authorization", authToken.Trim());

        byte[] body = await SendAndReadAsync(request, token).ConfigureAwait(false);
        return ParseJsonCredentials(body, tokenFieldName: "Token");
    }

    private async Task<IcebergS3Credentials?> TryResolveImdsV2Async(CancellationToken token)
    {
        Uri baseUri = options.ImdsEndpointOverride ?? new Uri("http://169.254.169.254/");
        using var imdsTimeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        imdsTimeout.CancelAfter(TimeSpan.FromSeconds(1));
        var ct = imdsTimeout.Token;
        try
        {
            using var tokenReq = new HttpRequestMessage(HttpMethod.Put, new Uri(baseUri, "latest/api/token"));
            tokenReq.Headers.Add("X-aws-ec2-metadata-token-ttl-seconds", "21600");
            byte[] tokenBytes = await SendAndReadAsync(tokenReq, ct).ConfigureAwait(false);
            string imdsToken = Encoding.UTF8.GetString(tokenBytes).Trim();
            if (string.IsNullOrEmpty(imdsToken)) return null;

            using var roleReq = new HttpRequestMessage(HttpMethod.Get, new Uri(baseUri, "latest/meta-data/iam/security-credentials/"));
            roleReq.Headers.Add("X-aws-ec2-metadata-token", imdsToken);
            byte[] roleBytes = await SendAndReadAsync(roleReq, ct).ConfigureAwait(false);
            string roleName = Encoding.UTF8.GetString(roleBytes).Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries).FirstOrDefault()?.Trim() ?? "";
            if (string.IsNullOrEmpty(roleName)) return null;

            using var credsReq = new HttpRequestMessage(HttpMethod.Get, new Uri(baseUri, "latest/meta-data/iam/security-credentials/" + Uri.EscapeDataString(roleName)));
            credsReq.Headers.Add("X-aws-ec2-metadata-token", imdsToken);
            byte[] credsBytes = await SendAndReadAsync(credsReq, ct).ConfigureAwait(false);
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
        string stdout = await proc.StandardOutput.ReadToEndAsync(timeout.Token).ConfigureAwait(false);
        await proc.WaitForExitAsync(timeout.Token).ConfigureAwait(false);
        if (proc.ExitCode != 0 || stdout.Length > MaxResponseBytes)
            throw new UnauthorizedAccessException("AWS credential_process exited with an error or oversized output.");
        using var doc = JsonDocument.Parse(stdout);
        var root = doc.RootElement;
        if (!root.TryGetProperty("Version", out var ver) || ver.ValueKind != JsonValueKind.Number || ver.GetInt32() != 1)
            throw new UnauthorizedAccessException("AWS credential_process output must have Version=1.");
        return ParseJsonCredentials(Encoding.UTF8.GetBytes(stdout), tokenFieldName: "SessionToken");
    }

    private async Task<byte[]> SendAndReadAsync(HttpRequestMessage request, CancellationToken token)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token);
        deadline.CancelAfter(options.RequestTimeout);
        var ct = deadline.Token;
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        if ((int)response.StatusCode is >= 300 and < 400)
            throw new UnauthorizedAccessException("AWS credential endpoint redirects are forbidden.");
        if (!response.IsSuccessStatusCode)
            throw new UnauthorizedAccessException($"AWS credential endpoint returned HTTP {(int)response.StatusCode}.");
        if (response.Content.Headers.ContentLength is > MaxResponseBytes)
            throw new InvalidDataException("AWS credential endpoint response exceeds size limit.");
        await using var stream = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
        using var ms = new MemoryStream();
        byte[] buf = new byte[4096];
        while (true)
        {
            int read = await stream.ReadAsync(buf, ct).ConfigureAwait(false);
            if (read == 0) break;
            if (read > MaxResponseBytes - ms.Length)
                throw new InvalidDataException("AWS credential endpoint response exceeds size limit.");
            ms.Write(buf, 0, read);
        }
        return ms.ToArray();
    }

    private static IcebergS3Credentials ParseStsXmlCredentials(byte[] xmlBytes)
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
        if (!string.IsNullOrWhiteSpace(expText) &&
            DateTimeOffset.TryParse(expText, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var parsed))
            expires = parsed;
        return new IcebergS3Credentials(key, secret, string.IsNullOrEmpty(sess) ? null : sess, expires);
    }

    private static IcebergS3Credentials ParseJsonCredentials(byte[] jsonBytes, string tokenFieldName)
    {
        using var doc = JsonDocument.Parse(jsonBytes);
        var root = doc.RootElement;
        string key = RequiredJsonString(root, "AccessKeyId");
        string secret = RequiredJsonString(root, "SecretAccessKey");
        string? sess = root.TryGetProperty(tokenFieldName, out var tok) && tok.ValueKind == JsonValueKind.String ? tok.GetString() : null;
        DateTimeOffset? expires = null;
        if (root.TryGetProperty("Expiration", out var expEl) && expEl.ValueKind == JsonValueKind.String &&
            DateTimeOffset.TryParse(expEl.GetString(), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var parsed))
            expires = parsed;
        return new IcebergS3Credentials(key, secret, string.IsNullOrEmpty(sess) ? null : sess, expires);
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
        string.Equals(uri.Host, "[fd00:ec2::23]", StringComparison.OrdinalIgnoreCase);

    private static string FormEncode(List<KeyValuePair<string, string>> fields) =>
        string.Join('&', fields.Select(kv => Uri.EscapeDataString(kv.Key) + "=" + Uri.EscapeDataString(kv.Value)));

    private static List<string> SplitArguments(string commandLine)
    {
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
        if (current.Length > 0) args.Add(current.ToString());
        return args;
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposed, 1) != 0) return;
        gate.Dispose();
        if (ownsHttp) http.Dispose();
    }
}
