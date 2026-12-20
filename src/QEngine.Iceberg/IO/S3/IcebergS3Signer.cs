using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace QEngine.Iceberg;

internal static class IcebergS3Signer
{
    private const string EmptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    internal static void Sign(HttpRequestMessage request, string region, IcebergS3Credentials credentials, DateTimeOffset now,
        string service = "s3", string? payloadSha256 = null)
    {
        payloadSha256 ??= EmptyHash;
        if (string.IsNullOrEmpty(region) || region.Length > 64 ||
            region.Any(c => !(c is >= 'a' and <= 'z' or >= '0' and <= '9' or '-')))
            throw new ArgumentException("Invalid AWS signing region.");
        if (service is not ("s3" or "glue" or "s3tables" or "sts") || payloadSha256.Length != 64 || payloadSha256.Any(c => !(c is >= '0' and <= '9' or >= 'a' and <= 'f')))
            throw new ArgumentException("Invalid AWS signing service or payload SHA-256.");
        if (string.IsNullOrEmpty(credentials.AccessKeyId) || credentials.AccessKeyId.Any(c => !char.IsAsciiLetterOrDigit(c)) ||
            string.IsNullOrEmpty(credentials.SecretAccessKey) || credentials.SecretAccessKey.Any(char.IsControl) ||
            credentials.SessionToken is { } token && (token.Length == 0 || token.Any(char.IsWhiteSpace) || token.Any(char.IsControl)) ||
            credentials.ExpiresAt is { } expires && expires <= now)
            throw new UnauthorizedAccessException("AWS credential provider returned invalid or expired credentials.");
        if (request.Headers.Authorization is not null || request.Headers.Contains("x-amz-date") ||
            request.Headers.Contains("x-amz-content-sha256") || request.Headers.Contains("x-amz-security-token"))
            throw new ArgumentException("AWS signing requires an unsigned request.");
        var uri = request.RequestUri ?? throw new ArgumentException("A request URI is required.");
        string stamp = now.UtcDateTime.ToString("yyyyMMdd'T'HHmmss'Z'", CultureInfo.InvariantCulture);
        string date = stamp[..8];
        request.Headers.Host = uri.Authority;
        request.Headers.Add("x-amz-date", stamp);
        request.Headers.Add("x-amz-content-sha256", payloadSha256);
        if (credentials.SessionToken is not null) request.Headers.Add("x-amz-security-token", credentials.SessionToken);
        var headers = request.Headers.Concat(request.Content?.Headers.AsEnumerable() ?? [])
            .GroupBy(header => header.Key.ToLowerInvariant(), StringComparer.Ordinal)
            .OrderBy(group => group.Key, StringComparer.Ordinal)
            .Select(group => (
                Name: group.Key,
                Value: string.Join(',', group.SelectMany(h => h.Value)
                    .Select(v => string.Join(' ', v.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries))))))
            .ToArray();
        string signedHeaders = string.Join(';', headers.Select(header => header.Name));
        string canonicalHeaders = string.Concat(headers.Select(header => header.Name + ":" + header.Value + "\n"));
        var query = uri.Query.TrimStart('?').Split('&', StringSplitOptions.RemoveEmptyEntries).Select(part =>
        {
            string[] pair = part.Split('=', 2);
            return (Key: Uri.EscapeDataString(Uri.UnescapeDataString(pair[0])),
                Value: Uri.EscapeDataString(pair.Length == 2 ? Uri.UnescapeDataString(pair[1]) : ""));
        }).OrderBy(pair => pair.Key, StringComparer.Ordinal).ThenBy(pair => pair.Value, StringComparer.Ordinal);
        // SigV4 single-encodes paths for S3 and double-encodes segments for other AWS REST services.
        string canonicalPath = service == "s3" ? CanonicalS3Path(uri.AbsolutePath) : CanonicalRestPath(uri.AbsolutePath);
        string canonical = request.Method.Method + "\n" + canonicalPath + "\n" +
            string.Join('&', query.Select(pair => pair.Key + "=" + pair.Value)) + "\n" + canonicalHeaders + "\n" + signedHeaders + "\n" + payloadSha256;
        string scope = date + "/" + region + "/" + service + "/aws4_request";
        string toSign = "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));
        byte[] initial = Encoding.UTF8.GetBytes("AWS4" + credentials.SecretAccessKey);
        byte[] dateKey = Hash(initial, date), regionKey = Hash(dateKey, region), serviceKey = Hash(regionKey, service), signingKey = Hash(serviceKey, "aws4_request");
        try
        {
            string signature = Convert.ToHexStringLower(Hash(signingKey, toSign));
            request.Headers.Authorization = new System.Net.Http.Headers.AuthenticationHeaderValue("AWS4-HMAC-SHA256", "Credential=" + credentials.AccessKeyId + "/" + scope +
                ", SignedHeaders=" + signedHeaders + ", Signature=" + signature);
        }
        finally
        {
            foreach (var key in new[] { initial, dateKey, regionKey, serviceKey, signingKey }) CryptographicOperations.ZeroMemory(key);
        }
    }

    private static string CanonicalS3Path(string absolutePath)
    {
        if (string.IsNullOrEmpty(absolutePath) || absolutePath == "/") return "/";
        var sb = new StringBuilder(absolutePath.Length);
        for (int i = 0; i < absolutePath.Length;)
        {
            char c = absolutePath[i];
            if (c == '/' || char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.' or '~')
            {
                sb.Append(c);
                i++;
            }
            else if (c == '%' && i + 2 < absolutePath.Length &&
                char.IsAsciiHexDigit(absolutePath[i + 1]) && char.IsAsciiHexDigit(absolutePath[i + 2]))
            {
                sb.Append('%');
                sb.Append(char.ToUpperInvariant(absolutePath[i + 1]));
                sb.Append(char.ToUpperInvariant(absolutePath[i + 2]));
                i += 3;
            }
            else if (char.IsHighSurrogate(c) && i + 1 < absolutePath.Length && char.IsLowSurrogate(absolutePath[i + 1]))
            {
                sb.Append(Uri.EscapeDataString(absolutePath.Substring(i, 2)));
                i += 2;
            }
            else
            {
                sb.Append(Uri.EscapeDataString(c.ToString()));
                i++;
            }
        }
        return sb.ToString();
    }

    private static string CanonicalRestPath(string absolutePath)
    {
        if (string.IsNullOrEmpty(absolutePath) || absolutePath == "/") return "/";
        string[] segments = absolutePath.Split('/');
        for (int i = 0; i < segments.Length; i++)
            segments[i] = Uri.EscapeDataString(segments[i]);
        return string.Join('/', segments);
    }

    private static byte[] Hash(byte[] key, string text) => HMACSHA256.HashData(key, Encoding.UTF8.GetBytes(text));
}
