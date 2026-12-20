using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Xml;
using System.Xml.Linq;

namespace QEngine.Iceberg;

internal sealed record IcebergListedObject(string Location, long SizeBytes, long LastModifiedMs);

internal interface IIcebergObjectListingFileIO
{
    Task<IReadOnlyList<IcebergListedObject>> ListObjectsV2Async(string prefixLocation, int maxObjects, CancellationToken token);
}

public sealed partial class IcebergS3FileIO : IIcebergObjectListingFileIO
{
    internal sealed record VersionEntry(string VersionId, bool IsLatest, IcebergS3ObjectIdentity? Object);

    // Each request is restricted to a validated, journaled object key. Never interpret
    // a partial listing or an access error as evidence that the object is missing.
    internal async Task<IReadOnlyList<VersionEntry>> ListVersionsAsync(string location, CancellationToken token)
    {
        var (bucket, key) = ParseAndAuthorizeLocation(location);
        var uri = BuildBucketUri(bucket, $"?versions=&max-keys=65&prefix={Uri.EscapeDataString(key)}");
        return await ExecuteAsync(() => new(HttpMethod.Get, uri), async (response, diag, ct) =>
        {
            RequireStatus(response, HttpStatusCode.OK, diag);
            const int maxXmlBytes = 1 << 20;
            if (response.Content.Headers.ContentLength > maxXmlBytes || response.Content.Headers.ContentEncoding.Count != 0)
                throw new InvalidDataException("Unexpected S3 version listing length or encoding.");
            await response.Content.LoadIntoBufferAsync(maxXmlBytes, ct).ConfigureAwait(false);
            await using var body = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
            using var xml = XmlReader.Create(body, new XmlReaderSettings
            {
                DtdProcessing = DtdProcessing.Prohibit, XmlResolver = null, MaxCharactersInDocument = maxXmlBytes
            });
            var root = XElement.Load(xml);
            var ns = root.Name.Namespace;
            if (root.Name.LocalName != "ListVersionsResult" || Required(root, "Name") != bucket ||
                Required(root, "Prefix") != key || Required(root, "IsTruncated") != "false" ||
                root.Elements(ns + "CommonPrefixes").Any())
                throw new InvalidDataException("Incomplete or unexpected S3 version listing.");
            var versions = new List<VersionEntry>();
            var seen = new HashSet<string>(StringComparer.Ordinal);
            foreach (var entry in root.Elements().Where(e => e.Name.LocalName is "Version" or "DeleteMarker"))
            {
                if (entry.Name.Namespace != ns) throw new InvalidDataException("Invalid S3 version namespace.");
                string name = Required(entry, "Key");
                if (!name.StartsWith(key, StringComparison.Ordinal))
                    throw new InvalidDataException("Version outside requested prefix.");
                if (name != key) continue;
                string version = Required(entry, "VersionId");
                ValidateVersion(version);
                if (!seen.Add(version) || seen.Count > 64)
                    throw new InvalidDataException("Duplicate or excessive S3 object versions.");
                bool latest = Required(entry, "IsLatest") switch
                {
                    "true" => true,
                    "false" => false,
                    _ => throw new InvalidDataException("Invalid S3 latest version flag.")
                };
                IcebergS3ObjectIdentity? identity = null;
                if (entry.Name.LocalName == "Version")
                {
                    if (!long.TryParse(Required(entry, "Size"), NumberStyles.None, CultureInfo.InvariantCulture, out long length))
                        throw new InvalidDataException("Invalid S3 version size.");
                    identity = new(location, length, Required(entry, "ETag"), version);
                    ValidateIdentity(identity);
                }
                versions.Add(new(version, latest, identity));
            }
            if (versions.Count > 0 && versions.Count(v => v.IsLatest) != 1)
                throw new InvalidDataException("Ambiguous S3 current version.");
            return (IReadOnlyList<VersionEntry>)versions;

            string Required(XElement element, string name) =>
                element.Elements(ns + name).SingleOrDefault()?.Value ?? throw new InvalidDataException("Incomplete S3 version listing.");
        }, token).ConfigureAwait(false);
    }

    Task<IReadOnlyList<IcebergListedObject>> IIcebergObjectListingFileIO.ListObjectsV2Async(string prefixLocation, int maxObjects, CancellationToken token) =>
        ListObjectsV2Async(prefixLocation, maxObjects, token);

    internal async Task<IReadOnlyList<IcebergListedObject>> ListObjectsV2Async(string prefixLocation, int maxObjects, CancellationToken token)
    {
        ObjectDisposedException.ThrowIf(IsDisposed, this);
        if (maxObjects <= 0) throw new ArgumentOutOfRangeException(nameof(maxObjects));
        var (bucket, prefix) = ParseAndAuthorizeLocation(prefixLocation);
        if (IcebergRestCatalog.IsDedicatedS3TablesBucket(bucket))
            throw new NotSupportedException("AWS S3 Tables managed --table-s3 buckets do not support ListObjectsV2.");
        var results = new List<IcebergListedObject>();
        string? continuation = null;
        var seenTokens = new HashSet<string>(StringComparer.Ordinal);
        for (int page = 0; ; page++)
        {
            token.ThrowIfCancellationRequested();
            if (page >= 1000) throw new InvalidDataException("S3 object listing exceeded page limit.");
            string query = $"?list-type=2&max-keys=1000&prefix={Uri.EscapeDataString(prefix)}";
            if (!string.IsNullOrEmpty(continuation))
                query += $"&continuation-token={Uri.EscapeDataString(continuation)}";
            var uri = BuildBucketUri(bucket, query);
            var (pageItems, nextToken) = await ExecuteAsync(() => new(HttpMethod.Get, uri), async (response, diag, ct) =>
            {
                RequireStatus(response, HttpStatusCode.OK, diag);
                const int maxXmlBytes = 4 << 20;
                if (response.Content.Headers.ContentLength > maxXmlBytes || response.Content.Headers.ContentEncoding.Count != 0)
                    throw new InvalidDataException("Unexpected S3 ListObjectsV2 length or encoding.");
                await response.Content.LoadIntoBufferAsync(maxXmlBytes, ct).ConfigureAwait(false);
                await using var body = await response.Content.ReadAsStreamAsync(ct).ConfigureAwait(false);
                using var xml = XmlReader.Create(body, new XmlReaderSettings
                {
                    DtdProcessing = DtdProcessing.Prohibit, XmlResolver = null, MaxCharactersInDocument = maxXmlBytes
                });
                var root = XElement.Load(xml);
                var ns = root.Name.Namespace;
                if (root.Name.LocalName != "ListBucketResult")
                    throw new InvalidDataException("Unexpected S3 ListObjectsV2 XML root.");
                var items = new List<IcebergListedObject>();
                foreach (var entry in root.Elements(ns + "Contents"))
                {
                    string? key = entry.Element(ns + "Key")?.Value;
                    string? sizeText = entry.Element(ns + "Size")?.Value;
                    string? modText = entry.Element(ns + "LastModified")?.Value;
                    if (string.IsNullOrEmpty(key) || !key.StartsWith(prefix, StringComparison.Ordinal)) continue;
                    if (key.EndsWith('/')) continue;
                    if (!long.TryParse(sizeText, NumberStyles.None, CultureInfo.InvariantCulture, out long size))
                        throw new InvalidDataException("Invalid S3 object size in listing.");
                    long modMs = DateTimeOffset.TryParse(modText, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var dto)
                        ? dto.ToUnixTimeMilliseconds() : 0L;
                    items.Add(new($"s3://{bucket}/{key}", size, modMs));
                }
                bool truncated = string.Equals(root.Element(ns + "IsTruncated")?.Value, "true", StringComparison.OrdinalIgnoreCase);
                string? next = truncated ? root.Element(ns + "NextContinuationToken")?.Value : null;
                if (truncated && string.IsNullOrEmpty(next))
                    throw new InvalidDataException("Truncated S3 ListObjectsV2 response missing NextContinuationToken.");
                return (items, next);
            }, token).ConfigureAwait(false);
            foreach (var item in pageItems)
            {
                if (results.Count >= maxObjects)
                    throw new InvalidDataException("S3 object listing exceeded maximum scanned file limit.");
                results.Add(item);
            }
            if (nextToken is null) break;
            if (!seenTokens.Add(nextToken))
                throw new InvalidDataException("S3 ListObjectsV2 repeated a continuation token.");
            continuation = nextToken;
        }
        return results;
    }

    internal async Task<string> HashVersionAsync(IcebergS3ObjectIdentity identity, CancellationToken token)
    {
        if (identity.VersionId is null or "null") throw new InvalidDataException("An immutable S3 version is required.");
        using var digest = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        for (long offset = 0; offset < identity.Length;)
        {
            int count = (int)Math.Min(Math.Min(1 << 20, options.MaxRangeBytes), identity.Length - offset);
            byte[] bytes = await ReadRangeAsync(identity, offset, count, token).ConfigureAwait(false);
            digest.AppendData(bytes);
            offset += bytes.Length;
        }
        return Convert.ToHexStringLower(digest.GetHashAndReset());
    }
}
