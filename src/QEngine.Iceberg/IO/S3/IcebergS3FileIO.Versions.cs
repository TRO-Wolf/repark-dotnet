using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Xml;
using System.Xml.Linq;

namespace QEngine.Iceberg;

public sealed partial class IcebergS3FileIO
{
    internal sealed record VersionEntry(string VersionId, bool IsLatest, IcebergS3ObjectIdentity? Object);

    // Each request is restricted to a validated, journaled object key. Never interpret
    // a partial listing or an access error as evidence that the object is missing.
    internal async Task<IReadOnlyList<VersionEntry>> ListVersionsAsync(string location, CancellationToken token)
    {
        var target = Target(location);
        string[] path = target.AbsolutePath.Split('/', 3);
        string key = Uri.UnescapeDataString(path[2]);
        var uri = new Uri(endpoint, $"/{path[1]}?versions=&max-keys=65&prefix={Uri.EscapeDataString(key)}");
        return await ExecuteAsync(() => new(HttpMethod.Get, uri), async (response, ct) =>
        {
            RequireStatus(response, HttpStatusCode.OK);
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
            if (root.Name.LocalName != "ListVersionsResult" || Required(root, "Name") != path[1] ||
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
