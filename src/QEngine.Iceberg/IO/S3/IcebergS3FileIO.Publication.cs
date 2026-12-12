using System.Net;
using System.Security.Cryptography;

namespace QEngine.Iceberg;

public sealed partial class IcebergS3FileIO
{
    // Publication owns unique keys. Never replace an existing object or retry a failed PUT at a different key.
    internal async Task PutNewAsync(string location, string source, CancellationToken token)
    {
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
        request.Headers.IfNoneMatch.Add(System.Net.Http.Headers.EntityTagHeaderValue.Any);
        request.Headers.Add("x-amz-checksum-sha256", Convert.ToBase64String(hash));
        var current = await credentials.GetCredentialsAsync(ct).ConfigureAwait(false);
        IcebergS3Signer.Sign(request, region, current, options.Clock.GetUtcNow(), payloadSha256: Convert.ToHexStringLower(hash));
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, ct).ConfigureAwait(false);
        if (response.StatusCode != HttpStatusCode.OK || response.RequestMessage?.RequestUri != target ||
            response.Headers.ETag is not { IsWeak: false })
            throw new IOException("S3 did not acknowledge conditional object creation.");
        if (response.Headers.TryGetValues("x-amz-checksum-sha256", out var returned) &&
            returned.Single() != Convert.ToBase64String(hash))
            throw new InvalidDataException("S3 returned an unexpected object checksum.");
    }
}
