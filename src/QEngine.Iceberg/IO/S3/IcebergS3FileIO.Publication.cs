using System.Buffers;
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
    internal async Task PutNewAsync(string location, string source, CancellationToken token, byte[]? precomputedSha256 = null)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        var info = new FileInfo(source);
        if (!info.Exists) throw new FileNotFoundException("S3 upload source file does not exist.", source);
        if (info.Length > options.MultipartThresholdBytes)
        {
            await PutMultipartNewAsync(location, source, info.Length, token).ConfigureAwait(false);
            return;
        }
        var target = Target(location);
        long fileLength = info.Length;
        byte[] hash;
        if (precomputedSha256 is { Length: 32 })
        {
            hash = precomputedSha256;
        }
        else
        {
            await using var hashStream = new FileStream(source, FileMode.Open, FileAccess.Read, FileShare.Read, 65536,
                FileOptions.Asynchronous | FileOptions.SequentialScan);
            hash = await SHA256.HashDataAsync(hashStream, token).ConfigureAwait(false);
        }
        string checksumBase64 = Convert.ToBase64String(hash);
        string payloadSha256Hex = Convert.ToHexStringLower(hash);
        await RunPublicationAsync(async (attempt, ct) =>
        {
            await using var file = new FileStream(source, FileMode.Open, FileAccess.Read, FileShare.Read, 65536,
                FileOptions.Asynchronous | FileOptions.SequentialScan);
            using var request = new HttpRequestMessage(HttpMethod.Put, target) { Content = new StreamContent(file) };
            request.Content.Headers.ContentLength = fileLength;
            request.Headers.IfNoneMatch.Add(EntityTagHeaderValue.Any);
            request.Headers.Add("x-amz-checksum-sha256", checksumBase64);
            ApplySseHeaders(request);
            var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
            IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow(), payloadSha256: payloadSha256Hex);
            using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
            if (response.RequestMessage?.RequestUri != target || (int)response.StatusCode is >= 300 and < 400)
                throw new InvalidDataException("S3 redirects are forbidden.");
            var (retryAction, diag) = await CheckExpiredOrTransientAsync(response, attempt, ct).ConfigureAwait(false);
            if (retryAction is not null)
                return retryAction.Value;
            if (attempt > 0 && response.StatusCode == HttpStatusCode.PreconditionFailed)
            {
                if (await HeadMatchesPublishedFileAsync(target, fileLength, checksumBase64, source, ct).ConfigureAwait(false))
                    return PublicationAttempt<bool>.Done(true);
            }
            ValidatePutResponse(response, target, hash, conditional: true, diag);
            return PublicationAttempt<bool>.Done(true);
        }, token).ConfigureAwait(false);
    }

    public async ValueTask<IcebergS3ObjectIdentity> PutBytesAsync(string location, ReadOnlyMemory<byte> data,
        string contentType = "application/octet-stream", bool ifNoneMatch = true, string? ifMatchETag = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        if (ifNoneMatch && ifMatchETag is not null)
            throw new ArgumentException("Specify either If-None-Match or If-Match, not both.", nameof(ifMatchETag));
        var target = Target(location);
        byte[] payload = data.ToArray();
        byte[] hash = SHA256.HashData(payload);
        string checksumBase64 = Convert.ToBase64String(hash);
        string payloadSha256Hex = Convert.ToHexStringLower(hash);
        return await RunPublicationAsync(async (attempt, ct) =>
        {
            using var request = new HttpRequestMessage(HttpMethod.Put, target) { Content = new ByteArrayContent(payload) };
            request.Content.Headers.ContentType = new MediaTypeHeaderValue(contentType);
            request.Content.Headers.ContentLength = payload.Length;
            if (ifNoneMatch) request.Headers.IfNoneMatch.Add(EntityTagHeaderValue.Any);
            if (ifMatchETag is not null) request.Headers.IfMatch.Add(EntityTagHeaderValue.Parse(ifMatchETag));
            request.Headers.Add("x-amz-checksum-sha256", checksumBase64);
            ApplySseHeaders(request);
            var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
            IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow(), payloadSha256: payloadSha256Hex);
            using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
            if (response.RequestMessage?.RequestUri != target || (int)response.StatusCode is >= 300 and < 400)
                throw new InvalidDataException("S3 redirects are forbidden.");
            var (retryAction, diag) = await CheckExpiredOrTransientAsync(response, attempt, ct).ConfigureAwait(false);
            if (retryAction is not null)
                return retryAction.Value.Cast<IcebergS3ObjectIdentity>();
            if (ifNoneMatch && attempt > 0 && response.StatusCode == HttpStatusCode.PreconditionFailed)
            {
                string expectedMd5Etag = "\"" + Convert.ToHexStringLower(MD5.HashData(payload)) + "\"";
                if (await HeadMatchesPublishedBytesAsync(location, target, payload.Length, checksumBase64, expectedMd5Etag, ct).ConfigureAwait(false) is { } verified)
                    return PublicationAttempt<IcebergS3ObjectIdentity>.Done(verified);
            }
            ValidatePutResponse(response, target, hash, conditional: ifNoneMatch || ifMatchETag is not null, diag);
            string etag = StrongETag(response);
            string? version = Header(response, "x-amz-version-id");
            if (version is not null) ValidateVersion(version);
            return PublicationAttempt<IcebergS3ObjectIdentity>.Done(new IcebergS3ObjectIdentity(location, payload.Length, etag, version));
        }, cancellationToken).ConfigureAwait(false);
    }

    internal async Task DeleteObjectAsync(string location, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        var target = Target(location);
        await RunPublicationAsync(async (attempt, ct) =>
        {
            using var request = new HttpRequestMessage(HttpMethod.Delete, target);
            var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
            IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow());
            using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
            if (response.RequestMessage?.RequestUri != target || (int)response.StatusCode is >= 300 and < 400)
                throw new InvalidDataException("S3 redirects are forbidden.");
            var (retryAction, diag) = await CheckExpiredOrTransientAsync(response, attempt, ct).ConfigureAwait(false);
            if (retryAction is not null)
                return retryAction.Value;
            if ((int)response.StatusCode is 401 or 403)
                throw new UnauthorizedAccessException(diag.ErrorCode is not null ? $"S3 denied this object delete (Code={diag.ErrorCode})." : "S3 denied this object delete.");
            if (response.StatusCode is not (HttpStatusCode.NoContent or HttpStatusCode.OK))
                throw new IOException($"S3 did not acknowledge object deletion (HTTP {(int)response.StatusCode}{diag.FormatDetails()}).");
            return PublicationAttempt<bool>.Done(true);
        }, token).ConfigureAwait(false);
    }

    internal async Task UploadPlannedAsync(IReadOnlyList<(string Destination, string SourcePath, byte[] Sha256)> items, CancellationToken token)
    {
        if (items.Count == 0) return;
        if (items.Count == 1 || options.MaxConcurrentRequests == 1)
        {
            foreach (var item in items)
                await PutNewAsync(item.Destination, item.SourcePath, token, item.Sha256).ConfigureAwait(false);
            return;
        }
        // Upload data files in parallel first, then tiny metadata artifacts sequentially in dependency order
        // (manifests -> manifest-list -> metadata.json) so failed manifests never leave dangling manifest-lists.
        var dataFiles = items.Where(i => !i.Destination.Contains("/metadata/", StringComparison.Ordinal)).ToArray();
        var metaFiles = items.Where(i => i.Destination.Contains("/metadata/", StringComparison.Ordinal))
            .OrderBy(i => MetadataUploadOrder(i.Destination))
            .ToArray();
        if (dataFiles.Length == 1)
        {
            await PutNewAsync(dataFiles[0].Destination, dataFiles[0].SourcePath, token, dataFiles[0].Sha256).ConfigureAwait(false);
        }
        else if (dataFiles.Length > 1)
        {
            var parallelOptions = new ParallelOptions
            {
                MaxDegreeOfParallelism = options.MaxConcurrentRequests,
                CancellationToken = token
            };
            await Parallel.ForEachAsync(dataFiles, parallelOptions, async (item, ct) =>
                await PutNewAsync(item.Destination, item.SourcePath, ct, item.Sha256).ConfigureAwait(false)).ConfigureAwait(false);
        }
        foreach (var item in metaFiles)
            await PutNewAsync(item.Destination, item.SourcePath, token, item.Sha256).ConfigureAwait(false);
    }

    private static int MetadataUploadOrder(string destination)
    {
        if (destination.EndsWith(".metadata.json", StringComparison.Ordinal)) return 2;
        int slash = destination.LastIndexOf('/');
        string name = slash >= 0 ? destination[(slash + 1)..] : destination;
        if (name.StartsWith("snap-", StringComparison.Ordinal)) return 1;
        return 0;
    }

    private async Task PutMultipartNewAsync(string location, string source, long totalLength, CancellationToken token)
    {
        long scaledPartSize = Math.Max(options.MultipartPartBytes, (totalLength + MaxMultipartParts - 1) / MaxMultipartParts);
        if (scaledPartSize > 512L * 1024 * 1024)
            throw new InvalidDataException($"S3 multipart upload exceeds the 5 TiB / {MaxMultipartParts} part limit.");
        int partSize = (int)scaledPartSize;
        int expectedParts = checked((int)((totalLength + partSize - 1) / partSize));
        if (expectedParts <= 0) throw new InvalidDataException("Cannot complete an empty S3 multipart upload.");
        if (expectedParts > MaxMultipartParts)
            throw new InvalidDataException($"S3 multipart upload exceeds the {MaxMultipartParts} part limit.");
        var baseTarget = Target(location);
        string uploadId = await InitiateMultipartAsync(baseTarget, token).ConfigureAwait(false);
        try
        {
            var parts = new (int Number, string ETag, string ChecksumSha256Base64)[expectedParts];
            using var handle = File.OpenHandle(source, FileMode.Open, FileAccess.Read, FileShare.Read,
                FileOptions.Asynchronous | FileOptions.RandomAccess);
            if (options.MaxConcurrentRequests <= 1 || expectedParts == 1)
            {
                byte[] buffer = ArrayPool<byte>.Shared.Rent(partSize);
                try
                {
                    for (int idx = 0; idx < expectedParts; idx++)
                    {
                        long offset = (long)idx * partSize;
                        int length = (int)Math.Min(partSize, totalLength - offset);
                        await ReadExactAtAsync(handle, offset, buffer.AsMemory(0, length), token).ConfigureAwait(false);
                        var (etag, checksum) = await UploadPartAsync(baseTarget, uploadId, idx + 1, buffer, length, token).ConfigureAwait(false);
                        parts[idx] = (idx + 1, etag, checksum);
                    }
                }
                finally { ArrayPool<byte>.Shared.Return(buffer); }
            }
            else
            {
                await Parallel.ForEachAsync(Enumerable.Range(0, expectedParts), new ParallelOptions
                {
                    MaxDegreeOfParallelism = options.MaxConcurrentRequests,
                    CancellationToken = token
                }, async (idx, ct) =>
                {
                    long offset = (long)idx * partSize;
                    int length = (int)Math.Min(partSize, totalLength - offset);
                    byte[] buffer = ArrayPool<byte>.Shared.Rent(length);
                    try
                    {
                        await ReadExactAtAsync(handle, offset, buffer.AsMemory(0, length), ct).ConfigureAwait(false);
                        var (etag, checksum) = await UploadPartAsync(baseTarget, uploadId, idx + 1, buffer, length, ct).ConfigureAwait(false);
                        parts[idx] = (idx + 1, etag, checksum);
                    }
                    finally { ArrayPool<byte>.Shared.Return(buffer); }
                }).ConfigureAwait(false);
            }
            await CompleteMultipartAsync(baseTarget, uploadId, parts, totalLength, token).ConfigureAwait(false);
        }
        catch
        {
            await AbortMultipartBestEffortAsync(baseTarget, uploadId).ConfigureAwait(false);
            throw;
        }
    }

    private static async ValueTask ReadExactAtAsync(Microsoft.Win32.SafeHandles.SafeFileHandle handle, long offset,
        Memory<byte> buffer, CancellationToken token)
    {
        int total = 0;
        while (total < buffer.Length)
        {
            int read = await RandomAccess.ReadAsync(handle, buffer[total..], offset + total, token).ConfigureAwait(false);
            if (read == 0) throw new EndOfStreamException("Unexpected end of S3 upload source file.");
            total += read;
        }
    }

    private Task<string> InitiateMultipartAsync(Uri baseTarget, CancellationToken token) =>
        RunPublicationAsync(async (attempt, ct) =>
        {
            var uri = new Uri(baseTarget.AbsoluteUri + "?uploads=");
            using var request = new HttpRequestMessage(HttpMethod.Post, uri);
            request.Headers.Add("x-amz-checksum-algorithm", "SHA256");
            ApplySseHeaders(request);
            var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
            IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow());
            using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
            if (response.RequestMessage?.RequestUri != uri || (int)response.StatusCode is >= 300 and < 400)
                throw new InvalidDataException("S3 redirects are forbidden.");
            var (retryAction, diag) = await CheckExpiredOrTransientAsync(response, attempt, ct).ConfigureAwait(false);
            if (retryAction is not null)
                return retryAction.Value.Cast<string>();
            RequireStatus(response, HttpStatusCode.OK, diag);
            var root = await ReadXmlAsync(response, ct).ConfigureAwait(false);
            string? uploadId = root.Elements().SingleOrDefault(e => e.Name.LocalName == "UploadId")?.Value;
            if (string.IsNullOrEmpty(uploadId) || uploadId.Length > 1024 || uploadId.Any(char.IsControl))
                throw new InvalidDataException("S3 multipart initiation returned an invalid UploadId.");
            return PublicationAttempt<string>.Done(uploadId);
        }, token);

    private Task<(string ETag, string ChecksumSha256Base64)> UploadPartAsync(Uri baseTarget, string uploadId, int partNumber, byte[] buffer, int count, CancellationToken token)
    {
        var uri = new Uri($"{baseTarget.AbsoluteUri}?partNumber={partNumber.ToString(CultureInfo.InvariantCulture)}&uploadId={Uri.EscapeDataString(uploadId)}");
        byte[] hash = SHA256.HashData(buffer.AsSpan(0, count));
        string checksum = Convert.ToBase64String(hash);
        string payloadSha256Hex = Convert.ToHexStringLower(hash);
        return RunPublicationAsync(async (attempt, ct) =>
        {
            using var request = new HttpRequestMessage(HttpMethod.Put, uri) { Content = new ByteArrayContent(buffer, 0, count) };
            request.Content.Headers.ContentLength = count;
            request.Headers.Add("x-amz-checksum-sha256", checksum);
            var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
            IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow(), payloadSha256: payloadSha256Hex);
            using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
            if (response.RequestMessage?.RequestUri != uri || (int)response.StatusCode is >= 300 and < 400)
                throw new InvalidDataException("S3 redirects are forbidden.");
            var (retryAction, diag) = await CheckExpiredOrTransientAsync(response, attempt, ct).ConfigureAwait(false);
            if (retryAction is not null)
                return retryAction.Value.Cast<(string, string)>();
            ValidatePutResponse(response, uri, hash, conditional: false, diag);
            return PublicationAttempt<(string, string)>.Done((StrongETag(response), checksum));
        }, token);
    }

    private Task CompleteMultipartAsync(Uri baseTarget, string uploadId, IReadOnlyList<(int Number, string ETag, string ChecksumSha256Base64)> parts, long totalLength, CancellationToken token)
    {
        var uri = new Uri($"{baseTarget.AbsoluteUri}?uploadId={Uri.EscapeDataString(uploadId)}");
        var xml = new XElement("CompleteMultipartUpload",
            parts.Select(p => new XElement("Part",
                new XElement("PartNumber", p.Number.ToString(CultureInfo.InvariantCulture)),
                new XElement("ETag", p.ETag),
                new XElement("ChecksumSHA256", p.ChecksumSha256Base64))));
        byte[] body = Encoding.UTF8.GetBytes(xml.ToString(SaveOptions.DisableFormatting));
        byte[] hash = SHA256.HashData(body);
        string payloadSha256Hex = Convert.ToHexStringLower(hash);
        string compositeChecksum = ComputeCompositeSha256(parts);
        return RunPublicationAsync(async (attempt, ct) =>
        {
            using var request = new HttpRequestMessage(HttpMethod.Post, uri) { Content = new ByteArrayContent(body) };
            request.Content.Headers.ContentType = new MediaTypeHeaderValue("application/xml");
            request.Content.Headers.ContentLength = body.Length;
            request.Headers.IfNoneMatch.Add(EntityTagHeaderValue.Any);
            var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
            IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow(), payloadSha256: payloadSha256Hex);
            using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
            if (response.RequestMessage?.RequestUri != uri || (int)response.StatusCode is >= 300 and < 400)
                throw new InvalidDataException("S3 redirects are forbidden.");
            var (retryAction, diag) = await CheckExpiredOrTransientAsync(response, attempt, ct).ConfigureAwait(false);
            if (retryAction is not null)
                return retryAction.Value;
            if ((int)response.StatusCode is 401 or 403)
                throw new UnauthorizedAccessException(diag.ErrorCode is not null ? $"S3 denied this multipart completion (Code={diag.ErrorCode})." : "S3 denied this multipart completion.");
            if (attempt > 0 && response.StatusCode is HttpStatusCode.NotFound or HttpStatusCode.PreconditionFailed)
            {
                if (await HeadMatchesCompositeAsync(baseTarget, totalLength, compositeChecksum, ct).ConfigureAwait(false))
                    return PublicationAttempt<bool>.Done(true);
            }
            if (response.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict)
                throw new IcebergConflictException("S3 conditional multipart publication failed.");
            if (response.StatusCode != HttpStatusCode.OK)
                throw new IOException($"S3 did not acknowledge multipart completion (HTTP {(int)response.StatusCode}{diag.FormatDetails()}).");
            // S3 can return an XML Error payload with HTTP 200 on CompleteMultipartUpload.
            var root = await ReadXmlAsync(response, ct).ConfigureAwait(false);
            if (root.Name.LocalName == "Error")
            {
                string? code = root.Elements().SingleOrDefault(e => e.Name.LocalName == "Code")?.Value;
                if (attempt < options.MaxRetries && code is "InternalError" or "SlowDown" or "ServiceUnavailable" or "RequestTimeout")
                    return PublicationAttempt<bool>.Transient(HttpStatusCode.ServiceUnavailable, null);
                throw new IOException($"S3 multipart completion returned an error ({code ?? "unknown"}).");
            }
            if (root.Name.LocalName != "CompleteMultipartUploadResult" ||
                string.IsNullOrEmpty(root.Elements().SingleOrDefault(e => e.Name.LocalName == "ETag")?.Value))
                throw new IOException("S3 multipart completion returned an error or incomplete response.");
            return PublicationAttempt<bool>.Done(true);
        }, token);
    }

    private void ApplySseHeaders(HttpRequestMessage request)
    {
        if (options.SseType is not { } sseType) return;
        request.Headers.Add("x-amz-server-side-encryption", sseType);
        if (options.SseKmsKeyId is { } kmsKeyId)
            request.Headers.Add("x-amz-server-side-encryption-aws-kms-key-id", kmsKeyId);
        if (sseType.StartsWith("aws:kms", StringComparison.Ordinal))
            request.Headers.Add("x-amz-server-side-encryption-bucket-key-enabled", options.SseBucketKeyEnabled ? "true" : "false");
    }

    private async ValueTask<(PublicationAttempt<bool>? Retry, HttpErrorDiagnostics Diag)> CheckExpiredOrTransientAsync(HttpResponseMessage response, int attempt, CancellationToken ct)
    {
        if (response.IsSuccessStatusCode)
            return (null, default);
        var diag = await IcebergHttpHelper.InspectErrorAsync(response, ct).ConfigureAwait(false);
        if (diag.IsExpiredToken)
            return (PublicationAttempt<bool>.Expired(), diag);
        if (attempt < options.MaxRetries && IsTransient(response.StatusCode))
            return (PublicationAttempt<bool>.Transient(response.StatusCode, response.Headers.RetryAfter), diag);
        return (null, diag);
    }

    private async Task<bool> HeadMatchesPublishedFileAsync(Uri target, long expectedLength, string expectedSha256Base64,
        string sourcePath, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(HttpMethod.Head, target);
        request.Headers.Add("x-amz-checksum-mode", "ENABLED");
        var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
        IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow());
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        if (response.StatusCode != HttpStatusCode.OK || response.Content.Headers.ContentLength != expectedLength)
            return false;
        if (Header(response, "x-amz-checksum-sha256") is { } checksum)
            return string.Equals(checksum, expectedSha256Base64, StringComparison.Ordinal);
        if (response.Headers.ETag is not { IsWeak: false } etag)
            return false;
        await using var file = new FileStream(sourcePath, FileMode.Open, FileAccess.Read, FileShare.Read, 65536,
            FileOptions.Asynchronous | FileOptions.SequentialScan);
        byte[] md5 = await MD5.HashDataAsync(file, ct).ConfigureAwait(false);
        return string.Equals(etag.Tag, "\"" + Convert.ToHexStringLower(md5) + "\"", StringComparison.Ordinal);
    }

    private async Task<IcebergS3ObjectIdentity?> HeadMatchesPublishedBytesAsync(string location, Uri target, long expectedLength,
        string expectedSha256Base64, string expectedMd5Etag, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(HttpMethod.Head, target);
        request.Headers.Add("x-amz-checksum-mode", "ENABLED");
        var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
        IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow());
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        if (response.StatusCode != HttpStatusCode.OK || response.Content.Headers.ContentLength != expectedLength)
            return null;
        bool matched = Header(response, "x-amz-checksum-sha256") is { } checksum
            ? string.Equals(checksum, expectedSha256Base64, StringComparison.Ordinal)
            : response.Headers.ETag is { IsWeak: false } tag && string.Equals(tag.Tag, expectedMd5Etag, StringComparison.Ordinal);
        if (!matched) return null;
        string etag = StrongETag(response);
        string? version = Header(response, "x-amz-version-id");
        if (version is not null) ValidateVersion(version);
        return new IcebergS3ObjectIdentity(location, expectedLength, etag, version);
    }

    private async Task<bool> HeadMatchesCompositeAsync(Uri target, long expectedLength, string expectedCompositeSha256, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(HttpMethod.Head, target);
        request.Headers.Add("x-amz-checksum-mode", "ENABLED");
        var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
        IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow());
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        if (response.StatusCode != HttpStatusCode.OK || response.Content.Headers.ContentLength != expectedLength)
            return false;
        return string.Equals(Header(response, "x-amz-checksum-sha256"), expectedCompositeSha256, StringComparison.Ordinal);
    }

    private static string ComputeCompositeSha256(IReadOnlyList<(int Number, string ETag, string ChecksumSha256Base64)> parts)
    {
        using var ms = new MemoryStream(parts.Count * 32);
        foreach (var part in parts)
        {
            byte[] raw = Convert.FromBase64String(part.ChecksumSha256Base64);
            ms.Write(raw, 0, raw.Length);
        }
        return Convert.ToBase64String(SHA256.HashData(ms.GetBuffer().AsSpan(0, (int)ms.Length))) + "-" + parts.Count.ToString(CultureInfo.InvariantCulture);
    }

    private enum PublicationOutcome { Completed, ExpiredToken, TransientError }

    private readonly record struct PublicationAttempt<T>(PublicationOutcome Outcome, T Value, HttpStatusCode? Status, RetryConditionHeaderValue? RetryAfter)
    {
        public static PublicationAttempt<T> Done(T value) => new(PublicationOutcome.Completed, value, null, null);
        public static PublicationAttempt<T> Expired() => new(PublicationOutcome.ExpiredToken, default!, null, null);
        public static PublicationAttempt<T> Transient(HttpStatusCode status, RetryConditionHeaderValue? retryAfter) =>
            new(PublicationOutcome.TransientError, default!, status, retryAfter);
        public PublicationAttempt<TOther> Cast<TOther>() => new(Outcome, default!, Status, RetryAfter);
    }

    private async Task<T> RunPublicationAsync<T>(Func<int, CancellationToken, Task<PublicationAttempt<T>>> action, CancellationToken token)
    {
        EnterOperation();
        try
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(token, lifetime.Token);
            await requests.WaitAsync(linked.Token).ConfigureAwait(false);
            try
            {
                bool authRefreshed = false;
                for (int attempt = 0; ; attempt++)
                {
                    linked.Token.ThrowIfCancellationRequested();
                    if (http.DefaultRequestHeaders.Any())
                        throw new InvalidOperationException("S3 HttpClient default headers must remain empty.");
                    using var deadline = CancellationTokenSource.CreateLinkedTokenSource(linked.Token);
                    deadline.CancelAfter(options.RequestTimeout);
                    TimeSpan? retryDelay = null;
                    try
                    {
                        var result = await action(attempt, deadline.Token).ConfigureAwait(false);
                        if (result.Outcome == PublicationOutcome.Completed)
                            return result.Value;
                        if (result.Outcome == PublicationOutcome.ExpiredToken)
                        {
                            if (!authRefreshed)
                            {
                                authRefreshed = true;
                                await credentials.InvalidateAsync(linked.Token).ConfigureAwait(false);
                                attempt--;
                                continue;
                            }
                            throw new UnauthorizedAccessException("S3 denied this object write.");
                        }
                        if (attempt < options.MaxRetries)
                        {
                            using var fakeResp = result.RetryAfter is null ? null : new HttpResponseMessage(result.Status!.Value)
                            {
                                Headers = { RetryAfter = result.RetryAfter }
                            };
                            retryDelay = IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(10), fakeResp);
                        }
                        throw new HttpRequestException($"S3 transient write failure (HTTP {(int)(result.Status ?? HttpStatusCode.ServiceUnavailable)}).",
                            null, result.Status);
                    }
                    catch (Exception error) when (attempt < options.MaxRetries && !linked.IsCancellationRequested &&
                        (error is IOException && error is not InvalidDataException ||
                         error is HttpRequestException httpError && (httpError.StatusCode is null || IsTransient(httpError.StatusCode.Value)) ||
                         error is OperationCanceledException))
                    {
                        var delay = retryDelay ?? IcebergHttpHelper.ComputeRetryDelay(attempt, options.RetryDelay, TimeSpan.FromSeconds(10));
                        await Task.Delay(delay, options.Clock, linked.Token).ConfigureAwait(false);
                    }
                }
            }
            finally { requests.Release(); }
        }
        finally { ExitOperation(); }
    }

    private async Task AbortMultipartBestEffortAsync(Uri baseTarget, string uploadId)
    {
        try
        {
            if (IsDisposed || http.DefaultRequestHeaders.Any()) return;
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var uri = new Uri($"{baseTarget.AbsoluteUri}?uploadId={Uri.EscapeDataString(uploadId)}");
            using var request = new HttpRequestMessage(HttpMethod.Delete, uri);
            var current = await credentials.GetCredentialsAsync(timeout.Token).ConfigureAwait(false);
            IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow());
            using var _ = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, timeout.Token).ConfigureAwait(false);
        }
        catch { }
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

    private static void ValidatePutResponse(HttpResponseMessage response, Uri expectedTarget, byte[] hash, bool conditional, HttpErrorDiagnostics diag = default)
    {
        if (response.RequestMessage?.RequestUri != expectedTarget || (int)response.StatusCode is >= 300 and < 400)
            throw new InvalidDataException("S3 redirects are forbidden.");
        if ((int)response.StatusCode is 401 or 403)
            throw new UnauthorizedAccessException(diag.ErrorCode is not null ? $"S3 denied this object write (Code={diag.ErrorCode})." : "S3 denied this object write.");
        if (conditional && response.StatusCode is HttpStatusCode.PreconditionFailed or HttpStatusCode.Conflict)
            throw new IcebergConflictException("S3 conditional object publication failed.");
        if (response.StatusCode != HttpStatusCode.OK || response.Headers.ETag is not { IsWeak: false })
            throw new IOException($"S3 did not acknowledge conditional object creation (HTTP {(int)response.StatusCode}{diag.FormatDetails()}).");
        if (response.Headers.TryGetValues("x-amz-checksum-sha256", out var returned))
        {
            string[] values = returned.ToArray();
            if (values.Length != 1 || values[0] != Convert.ToBase64String(hash))
                throw new InvalidDataException("S3 returned an unexpected object checksum.");
        }
    }
}
