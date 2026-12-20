using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Xml;
using System.Xml.Linq;

namespace QEngine.Iceberg;

internal readonly record struct HttpErrorDiagnostics(string? ErrorCode, string? BucketRegion, bool IsExpiredToken)
{
    internal string FormatDetails()
    {
        if (ErrorCode is null && BucketRegion is null) return "";
        if (ErrorCode is not null && BucketRegion is not null)
            return $", Code={ErrorCode}, BucketRegion={BucketRegion}";
        return ErrorCode is not null ? $", Code={ErrorCode}" : $", BucketRegion={BucketRegion}";
    }
}

internal static class IcebergHttpHelper
{
    private static readonly SocketsHttpHandler SharedHandler = new()
    {
        AllowAutoRedirect = false,
        UseCookies = false,
        AutomaticDecompression = DecompressionMethods.None,
        PooledConnectionLifetime = TimeSpan.FromMinutes(5),
        PooledConnectionIdleTimeout = TimeSpan.FromMinutes(2),
        MaxConnectionsPerServer = 64
    };

    private static readonly Regex BucketPattern = new(
        "^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$",
        RegexOptions.CultureInvariant | RegexOptions.Compiled);

    private static readonly Regex SafeErrorCodePattern = new(
        "^[A-Za-z0-9_.-]{1,64}$",
        RegexOptions.CultureInvariant | RegexOptions.Compiled);

    private static readonly Regex SafeRegionPattern = new(
        "^[a-z]{2}(?:-[a-z0-9]+)+-[0-9]+$",
        RegexOptions.CultureInvariant | RegexOptions.Compiled);

    internal static HttpClient CreatePooledClient() =>
        new(SharedHandler, disposeHandler: false) { Timeout = Timeout.InfiniteTimeSpan };

    internal static TimeSpan ComputeRetryDelay(int attempt, TimeSpan baseDelay, TimeSpan maxDelay, HttpResponseMessage? response = null)
    {
        if (response?.Headers.RetryAfter is { } retryAfter)
        {
            TimeSpan? serverDelay = retryAfter.Delta ??
                (retryAfter.Date is { } d ? d - DateTimeOffset.UtcNow : null);
            if (serverDelay is { } s && s > TimeSpan.Zero)
                return s > maxDelay ? maxDelay : s;
        }
        if (baseDelay <= TimeSpan.Zero)
            return TimeSpan.Zero;
        double exp = baseDelay.TotalMilliseconds * Math.Pow(2, Math.Min(attempt, 16));
        double cap = Math.Min(maxDelay.TotalMilliseconds, exp);
        double jittered = cap <= 5.0 ? cap : Random.Shared.NextDouble() * cap;
        return TimeSpan.FromMilliseconds(jittered);
    }

    internal static string? TryReadBucketRegion(HttpResponseMessage response)
    {
        if (response.Headers.TryGetValues("x-amz-bucket-region", out var values))
        {
            string? candidate = values.FirstOrDefault()?.Trim();
            if (!string.IsNullOrEmpty(candidate) && SafeRegionPattern.IsMatch(candidate))
                return candidate;
        }
        return null;
    }

    internal static async ValueTask<HttpErrorDiagnostics> InspectErrorAsync(HttpResponseMessage response, CancellationToken token)
    {
        int status = (int)response.StatusCode;
        string? bucketRegion = TryReadBucketRegion(response);
        if (status < 400)
            return new(null, bucketRegion, false);

        string? errorCode = null;
        if (response.Headers.TryGetValues("x-amz-err-code", out var errVals))
        {
            string? candidate = errVals.FirstOrDefault()?.Trim();
            if (!string.IsNullOrEmpty(candidate) && SafeErrorCodePattern.IsMatch(candidate))
                errorCode = candidate;
        }

        string? body = null;
        if (response.Content is not null && response.Content.Headers.ContentLength is not (> 64 * 1024))
        {
            try
            {
                const int maxProbeBytes = 8 * 1024;
                await using var stream = await response.Content.ReadAsStreamAsync(token).ConfigureAwait(false);
                byte[] buf = new byte[maxProbeBytes];
                int total = 0;
                while (total < maxProbeBytes)
                {
                    int n = await stream.ReadAsync(buf.AsMemory(total, maxProbeBytes - total), token).ConfigureAwait(false);
                    if (n == 0) break;
                    total += n;
                }
                if (total > 0)
                    body = Encoding.UTF8.GetString(buf, 0, total);
            }
            catch { }
        }

        if (body is not null && errorCode is null)
            errorCode = TryExtractStructuredErrorCode(body);

        bool expired = status is 400 or 401 or 403 && (
            (errorCode is not null && IsExpiredTokenText(errorCode)) ||
            (body is not null && IsExpiredTokenText(body)));
        return new(errorCode, bucketRegion, expired);
    }

    internal static async ValueTask<bool> IsExpiredTokenResponseAsync(HttpResponseMessage response, CancellationToken token)
    {
        int code = (int)response.StatusCode;
        if (code is not (400 or 401 or 403))
            return false;
        return (await InspectErrorAsync(response, token).ConfigureAwait(false)).IsExpiredToken;
    }

    private static bool IsExpiredTokenText(string text) =>
        text.Contains("ExpiredToken", StringComparison.OrdinalIgnoreCase) ||
        text.Contains("TokenRefreshRequired", StringComparison.OrdinalIgnoreCase) ||
        text.Contains("RequestExpired", StringComparison.OrdinalIgnoreCase);

    private static string? TryExtractStructuredErrorCode(string body)
    {
        ReadOnlySpan<char> trimmed = body.AsSpan().TrimStart();
        if (trimmed.IsEmpty) return null;
        if (trimmed[0] == '<')
        {
            try
            {
                using var sr = new StringReader(body);
                using var xml = XmlReader.Create(sr, new XmlReaderSettings
                {
                    DtdProcessing = DtdProcessing.Prohibit,
                    XmlResolver = null,
                    MaxCharactersInDocument = 8 * 1024
                });
                var root = XElement.Load(xml);
                if (root.Name.LocalName == "Error")
                {
                    string? code = root.Elements().FirstOrDefault(e => e.Name.LocalName == "Code")?.Value?.Trim();
                    if (!string.IsNullOrEmpty(code) && SafeErrorCodePattern.IsMatch(code))
                        return code;
                }
            }
            catch { }
            return null;
        }
        if (trimmed[0] == '{')
        {
            try
            {
                using var doc = JsonDocument.Parse(body, new JsonDocumentOptions { MaxDepth = 8 });
                if (doc.RootElement.ValueKind != JsonValueKind.Object) return null;
                string? candidate = null;
                if (doc.RootElement.TryGetProperty("error", out var errObj) && errObj.ValueKind == JsonValueKind.Object &&
                    errObj.TryGetProperty("type", out var errType) && errType.ValueKind == JsonValueKind.String)
                    candidate = errType.GetString()?.Trim();
                else if (doc.RootElement.TryGetProperty("__type", out var awsType) && awsType.ValueKind == JsonValueKind.String)
                {
                    string raw = awsType.GetString()!.Trim();
                    int hash = raw.LastIndexOf('#');
                    candidate = hash >= 0 ? raw[(hash + 1)..] : raw;
                }
                else if (doc.RootElement.TryGetProperty("code", out var codeEl) && codeEl.ValueKind == JsonValueKind.String)
                    candidate = codeEl.GetString()?.Trim();
                else if (doc.RootElement.TryGetProperty("Code", out var capCodeEl) && capCodeEl.ValueKind == JsonValueKind.String)
                    candidate = capCodeEl.GetString()?.Trim();
                if (!string.IsNullOrEmpty(candidate) && SafeErrorCodePattern.IsMatch(candidate))
                    return candidate;
            }
            catch { }
        }
        return null;
    }

    internal static (string Bucket, string Key) ParseS3Location(string location, bool allowEmptyKey = false)
    {
        if (string.IsNullOrEmpty(location) || !location.StartsWith("s3://", StringComparison.Ordinal))
            throw new UnauthorizedAccessException("Invalid or ungranted S3 location.");
        if (location.Any(char.IsControl) || location.IndexOfAny(['\\', '?', '#']) >= 0)
            throw new UnauthorizedAccessException("Invalid or ungranted S3 location.");
        int pathStart = location.IndexOf('/', 5);
        string bucket = pathStart < 0 ? location[5..] : location[5..pathStart];
        if (bucket.Contains('@') || bucket.Contains(':') || !IsValidBucketName(bucket))
            throw new UnauthorizedAccessException("Invalid or ungranted S3 location.");
        string key = pathStart < 0 ? "" : location[(pathStart + 1)..];
        ValidateS3Key(key, allowEmptyKey);
        return (bucket, key);
    }

    internal static bool IsValidBucketName(string bucket) =>
        BucketPattern.IsMatch(bucket) && !bucket.Contains("..", StringComparison.Ordinal);

    internal static void ValidateS3Key(string key, bool allowEmpty)
    {
        if ((!allowEmpty && key.Length == 0) ||
            Encoding.UTF8.GetByteCount(key) > 1024 ||
            key.Contains('\\') ||
            key.Any(char.IsControl) ||
            key.Contains("%5c", StringComparison.OrdinalIgnoreCase))
            throw new UnauthorizedAccessException("Unsafe S3 object key.");
        foreach (string segment in key.Split('/'))
        {
            if (IsUnsafePathSegment(segment))
                throw new UnauthorizedAccessException("Unsafe S3 object key.");
        }
    }

    private static bool IsUnsafePathSegment(string segment)
    {
        if (segment is "." or "..") return true;
        if (!segment.Contains('%')) return false;
        string lower = segment.ToLowerInvariant();
        return lower is "%2e" or "%2e." or ".%2e" or "%2e%2e";
    }
}
