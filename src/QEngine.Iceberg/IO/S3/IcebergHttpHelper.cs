using System.Net;
using System.Text;
using System.Text.RegularExpressions;

namespace QEngine.Iceberg;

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

    internal static async ValueTask<bool> IsExpiredTokenResponseAsync(HttpResponseMessage response, CancellationToken token)
    {
        int code = (int)response.StatusCode;
        if (code is not (400 or 401 or 403))
            return false;
        if (response.Content is null)
            return false;
        try
        {
            const int maxProbeBytes = 8 * 1024;
            if (response.Content.Headers.ContentLength is > 64 * 1024)
                return false;
            await using var stream = await response.Content.ReadAsStreamAsync(token).ConfigureAwait(false);
            byte[] buf = new byte[maxProbeBytes];
            int total = 0;
            while (total < maxProbeBytes)
            {
                int n = await stream.ReadAsync(buf.AsMemory(total, maxProbeBytes - total), token).ConfigureAwait(false);
                if (n == 0) break;
                total += n;
            }
            if (total == 0) return false;
            string body = Encoding.UTF8.GetString(buf, 0, total);
            return body.Contains("ExpiredToken", StringComparison.OrdinalIgnoreCase) ||
                body.Contains("TokenRefreshRequired", StringComparison.OrdinalIgnoreCase) ||
                body.Contains("RequestExpired", StringComparison.OrdinalIgnoreCase);
        }
        catch
        {
            return false;
        }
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
