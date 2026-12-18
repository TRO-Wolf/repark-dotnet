using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Xml;
using System.Xml.Linq;

namespace QEngine.Iceberg;

public sealed partial class IcebergS3FileIO
{
    private const int MaxMultipartParts = 10_000;

    // Publication owns unique keys. Never replace an existing object or retry a failed PUT at a different key.
    internal async Task PutNewAsync(string location, string source, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        var info = new FileInfo(source);
        if (!info.Exists) throw new FileNotFoundException("S3 upload source file does not exist.", source);
        if (info.Length > options.MultipartThresholdBytes)
        {
            await PutMultipartNewAsync(location, source, info.Length, token).ConfigureAwait(false);
            return;
        }
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token, lifetime.Token);
        deadline.CancelAfter(options.RequestTimeout);
        var ct = deadline.Token;
        var target = Target(location);
        await using var file = new FileStream(source, FileMode.Open, FileAccess.Read, FileShare.Read, 65536,
            FileOptions.Asynchronous | FileOptions.SequentialScan);
        var hash = await SHA256.HashDataAsync(file, ct).ConfigureAwait(false);
        file.Position = 0;
        using var request = new HttpRequestMessage(HttpMethod.Put, target) { Content = new StreamContent(file) };
        request.Content.Headers.ContentLength = file.Length;
        request.Headers.IfNoneMatch.Add(EntityTagHeaderValue.Any);
        request.Headers.Add("x-amz-checksum-sha256", Convert.ToBase64String(hash));
        var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
        IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow(), payloadSha256: Convert.ToHexStringLower(hash));
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        ValidatePutResponse(response, target, hash);
    }

    public async ValueTask<IcebergS3ObjectIdentity> PutBytesAsync(string location, ReadOnlyMemory<byte> data,
        string contentType = "application/octet-stream", bool ifNoneMatch = true, string? ifMatchETag = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        if (ifNoneMatch && ifMatchETag is not null)
            throw new ArgumentException("Specify either If-None-Match or If-Match, not both.", nameof(ifMatchETag));
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lifetime.Token);
        deadline.CancelAfter(options.RequestTimeout);
        var ct = deadline.Token;
        var target = Target(location);
        byte[] payload = data.ToArray();
        byte[] hash = SHA256.HashData(payload);
        using var request = new HttpRequestMessage(HttpMethod.Put, target) { Content = new ByteArrayContent(payload) };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue(contentType);
        request.Content.Headers.ContentLength = payload.Length;
        if (ifNoneMatch) request.Headers.IfNoneMatch.Add(EntityTagHeaderValue.Any);
        if (ifMatchETag is not null) request.Headers.IfMatch.Add(EntityTagHeaderValue.Parse(ifMatchETag));
        request.Headers.Add("x-amz-checksum-sha256", Convert.ToBase64String(hash));
        var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
        IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow(), payloadSha256: Convert.ToHexStringLower(hash));
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        if (response.StatusCode == HttpStatusCode.PreconditionFailed)
            throw new IcebergConflictException("S3 conditional object publication failed.");
        ValidatePutResponse(response, target, hash);
        string etag = StrongETag(response);
        string? version = Header(response, "x-amz-version-id");
        if (version is not null) ValidateVersion(version);
        return new IcebergS3ObjectIdentity(location, payload.Length, etag, version);
    }

    internal async Task DeleteObjectAsync(string location, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(disposed, this);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token, lifetime.Token);
        deadline.CancelAfter(options.RequestTimeout);
        var ct = deadline.Token;
        var target = Target(location);
        using var request = new HttpRequestMessage(HttpMethod.Delete, target);
        var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
        IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow());
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        if (response.RequestMessage?.RequestUri != target || (int)response.StatusCode is >= 300 and < 400)
            throw new InvalidDataException("S3 redirects are forbidden.");
        if ((int)response.StatusCode is 401 or 403) throw new UnauthorizedAccessException("S3 denied this object delete.");
        if (response.StatusCode is not (HttpStatusCode.NoContent or HttpStatusCode.OK))
            throw new IOException("S3 did not acknowledge object deletion.");
    }

    private async Task PutMultipartNewAsync(string location, string source, long totalLength, CancellationToken token)
    {
        int partSize = options.MultipartPartBytes;
        long expectedParts = (totalLength + partSize - 1) / partSize;
        if (expectedParts > MaxMultipartParts)
            throw new InvalidDataException($"S3 multipart upload exceeds the {MaxMultipartParts} part limit.");
        var baseTarget = Target(location);
        string uploadId = await InitiateMultipartAsync(baseTarget, token).ConfigureAwait(false);
        try
        {
            var parts = new List<(int Number, string ETag)>((int)expectedParts);
            byte[] buffer = new byte[partSize];
            await using var file = new FileStream(source, FileMode.Open, FileAccess.Read, FileShare.Read, 65536,
                FileOptions.Asynchronous | FileOptions.SequentialScan);
            int partNumber = 0;
            while (true)
            {
                int filled = await ReadFullPartAsync(file, buffer, token).ConfigureAwait(false);
                if (filled == 0) break;
                partNumber++;
                string etag = await UploadPartAsync(baseTarget, uploadId, partNumber, buffer, filled, token).ConfigureAwait(false);
                parts.Add((partNumber, etag));
            }
            if (parts.Count == 0) throw new InvalidDataException("Cannot complete an empty S3 multipart upload.");
            await CompleteMultipartAsync(baseTarget, uploadId, parts, token).ConfigureAwait(false);
        }
        catch
        {
            await AbortMultipartBestEffortAsync(baseTarget, uploadId).ConfigureAwait(false);
            throw;
        }
    }

    private async Task<string> InitiateMultipartAsync(Uri baseTarget, CancellationToken token)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token, lifetime.Token);
        deadline.CancelAfter(options.RequestTimeout);
        var ct = deadline.Token;
        var uri = new Uri(baseTarget.AbsoluteUri + "?uploads=");
        using var request = new HttpRequestMessage(HttpMethod.Post, uri);
        var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
        IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow());
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        if (response.RequestMessage?.RequestUri != uri || (int)response.StatusCode is >= 300 and < 400)
            throw new InvalidDataException("S3 redirects are forbidden.");
        RequireStatus(response, HttpStatusCode.OK);
        var root = await ReadXmlAsync(response, ct).ConfigureAwait(false);
        string? uploadId = root.Elements().SingleOrDefault(e => e.Name.LocalName == "UploadId")?.Value;
        if (string.IsNullOrEmpty(uploadId) || uploadId.Length > 1024 || uploadId.Any(char.IsControl))
            throw new InvalidDataException("S3 multipart initiation returned an invalid UploadId.");
        return uploadId;
    }

    private async Task<string> UploadPartAsync(Uri baseTarget, string uploadId, int partNumber, byte[] buffer, int count, CancellationToken token)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token, lifetime.Token);
        deadline.CancelAfter(options.RequestTimeout);
        var ct = deadline.Token;
        var uri = new Uri($"{baseTarget.AbsoluteUri}?partNumber={partNumber.ToString(CultureInfo.InvariantCulture)}&uploadId={Uri.EscapeDataString(uploadId)}");
        byte[] hash = SHA256.HashData(buffer.AsSpan(0, count));
        using var request = new HttpRequestMessage(HttpMethod.Put, uri) { Content = new ByteArrayContent(buffer, 0, count) };
        request.Content.Headers.ContentLength = count;
        request.Headers.Add("x-amz-checksum-sha256", Convert.ToBase64String(hash));
        var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
        IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow(), payloadSha256: Convert.ToHexStringLower(hash));
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        ValidatePutResponse(response, uri, hash);
        return StrongETag(response);
    }

    private async Task CompleteMultipartAsync(Uri baseTarget, string uploadId, IReadOnlyList<(int Number, string ETag)> parts, CancellationToken token)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(token, lifetime.Token);
        deadline.CancelAfter(options.RequestTimeout);
        var ct = deadline.Token;
        var uri = new Uri($"{baseTarget.AbsoluteUri}?uploadId={Uri.EscapeDataString(uploadId)}");
        var xml = new XElement("CompleteMultipartUpload",
            parts.Select(p => new XElement("Part",
                new XElement("PartNumber", p.Number.ToString(CultureInfo.InvariantCulture)),
                new XElement("ETag", p.ETag))));
        byte[] body = Encoding.UTF8.GetBytes(xml.ToString(SaveOptions.DisableFormatting));
        byte[] hash = SHA256.HashData(body);
        using var request = new HttpRequestMessage(HttpMethod.Post, uri) { Content = new ByteArrayContent(body) };
        request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/xml");
        request.Content.Headers.ContentLength = body.Length;
        request.Headers.IfNoneMatch.Add(EntityTagHeaderValue.Any);
        request.Headers.Add("x-amz-checksum-sha256", Convert.ToBase64String(hash));
        var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
        IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow(), payloadSha256: Convert.ToHexStringLower(hash));
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        if (response.RequestMessage?.RequestUri != uri || (int)response.StatusCode is >= 300 and < 400)
            throw new InvalidDataException("S3 redirects are forbidden.");
        if (response.StatusCode == HttpStatusCode.PreconditionFailed)
            throw new IcebergConflictException("S3 conditional multipart publication failed.");
        if (response.StatusCode != HttpStatusCode.OK)
            throw new IOException("S3 did not acknowledge multipart completion.");
        // S3 can return an XML Error payload with HTTP 200 on CompleteMultipartUpload.
        var root = await ReadXmlAsync(response, ct).ConfigureAwait(false);
        if (root.Name.LocalName != "CompleteMultipartUploadResult" ||
            string.IsNullOrEmpty(root.Elements().SingleOrDefault(e => e.Name.LocalName == "ETag")?.Value))
            throw new IOException("S3 multipart completion returned an error or incomplete response.");
    }

    private async Task AbortMultipartBestEffortAsync(Uri baseTarget, string uploadId)
    {
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var uri = new Uri($"{baseTarget.AbsoluteUri}?uploadId={Uri.EscapeDataString(uploadId)}");
            using var request = new HttpRequestMessage(HttpMethod.Delete, uri);
            var current = await credentials.GetCredentialsAsync(timeout.Token).ConfigureAwait(false);
            IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow());
            using var _ = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token).ConfigureAwait(false);
        }
        catch { }
    }

    private static async Task<int> ReadFullPartAsync(Stream stream, byte[] buffer, CancellationToken token)
    {
        int total = 0;
        while (total < buffer.Length)
        {
            int read = await stream.ReadAsync(buffer.AsMemory(total, buffer.Length - total), token).ConfigureAwait(false);
            if (read == 0) break;
            total += read;
        }
        return total;
    }

    private static async Task<XElement> ReadXmlAsync(HttpResponseMessage response, CancellationToken token)
    {
        const int maxXmlBytes = 1 << 20;
        if (response.Content.Headers.ContentLength > maxXmlBytes || response.Content.Headers.ContentEncoding.Count != 0)
            throw new InvalidDataException("Unexpected S3 XML response length or encoding.");
        await response.Content.LoadIntoBufferAsync(maxXmlBytes, token).ConfigureAwait(false);
        await using var body = await response.Content.ReadAsStreamAsync(token).ConfigureAwait(false);
        using var xml = XmlReader.Create(body, new XmlReaderSettings
        {
            DtdProcessing = DtdProcessing.Prohibit, XmlResolver = null, MaxCharactersInDocument = maxXmlBytes
        });
        return XElement.Load(xml);
    }

    private static void ValidatePutResponse(HttpResponseMessage response, Uri expectedTarget, byte[] hash)
    {
        if (response.StatusCode != HttpStatusCode.OK || response.RequestMessage?.RequestUri != expectedTarget ||
            response.Headers.ETag is not { IsWeak: false })
            throw new IOException("S3 did not acknowledge conditional object creation.");
        if (response.Headers.TryGetValues("x-amz-checksum-sha256", out var returned) &&
            returned.Single() != Convert.ToBase64String(hash))
            throw new InvalidDataException("S3 returned an unexpected object checksum.");
    }
}
