using System.IO.Compression;
using System.Security.Cryptography;

namespace QEngine.Iceberg;

/// <summary>One immutable catalog revision identified by the digest of its exact metadata bytes.</summary>
public sealed class IcebergTable
{
    private const int MaxMetadataBytes = IcebergTableMetadata.MaxJsonBytes;
    public IIcebergFileIO Files { get; }
    public string MetadataLocation { get; }
    public string MetadataSha256 { get; }
    public int MetadataLength { get; }
    public IcebergTableMetadata Metadata { get; }

    private IcebergTable(IIcebergFileIO files, string location, string digest, int length, IcebergTableMetadata metadata)
    {
        Files = files;
        MetadataLocation = location;
        MetadataSha256 = digest;
        MetadataLength = length;
        Metadata = metadata;
    }

    internal static IcebergTable FromInline(IIcebergFileIO files, string location, ReadOnlySpan<byte> bytes, IcebergTableMetadata metadata) =>
        new(files, location, Convert.ToHexStringLower(SHA256.HashData(bytes)), bytes.Length, metadata);

    internal static IcebergTable FromCached(IIcebergFileIO files, string location, string digest, int length, IcebergTableMetadata metadata) =>
        new(files, location, digest, length, metadata);

    public static ValueTask<IcebergTable> LoadAsync(IIcebergFileIO files, string metadataLocation,
        string? expectedSha256 = null, CancellationToken cancellationToken = default) =>
        LoadBoundedAsync(files, metadataLocation, expectedSha256, MaxMetadataBytes, cancellationToken);

    internal static async ValueTask<IcebergTable> LoadBoundedAsync(IIcebergFileIO files, string metadataLocation,
        string? expectedSha256, long remainingBytes, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(files);
        cancellationToken.ThrowIfCancellationRequested();
        var cacheAware = files as IIcebergCacheAwareFileIO;
        var cache = cacheAware?.RemoteCache is { IsEnabled: true } enabledCache ? enabledCache : null;
        if (cache is not null && expectedSha256 is not null)
        {
            cacheAware!.AuthorizeLocation(metadataLocation);
            if (cache.TryGetMetadata(cacheAware.StorageScope, metadataLocation, expectedSha256, out var cached))
            {
                if (cached.RawLength > MaxMetadataBytes) throw new InvalidDataException("Iceberg metadata exceeds 16 MiB.");
                if (cached.RawLength > remainingBytes) throw new InvalidDataException("Iceberg metadata inventory byte limit exceeded.");
                return FromCached(files, metadataLocation, expectedSha256.ToLowerInvariant(), cached.RawLength, cached.Metadata);
            }
        }
        var rawBytes = await ReadRawMetadataAsync(files, metadataLocation, cancellationToken, remainingBytes).ConfigureAwait(false);
        var digest = Convert.ToHexStringLower(SHA256.HashData(rawBytes.Span));
        if (expectedSha256 is not null && !string.Equals(expectedSha256, digest, StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException("Iceberg metadata changed after the table was pinned.");
        if (cache is not null && cache.TryGetMetadata(cacheAware!.StorageScope, metadataLocation, digest, out var parsedCached))
            return FromCached(files, metadataLocation, digest, rawBytes.Length, parsedCached.Metadata);
        var jsonBytes = DecompressIfGzip(rawBytes, metadataLocation, remainingBytes);
        var metadata = IcebergTableMetadata.Parse(jsonBytes);
        if (files is IcebergLocalFileIO local) local.ValidateTable(metadata);
        if (cache is not null)
            cache.SetMetadata(cacheAware!.StorageScope, metadataLocation, digest, metadata, rawBytes.Length);
        return new(files, metadataLocation, digest, rawBytes.Length, metadata);
    }

    internal static async ValueTask<ReadOnlyMemory<byte>> ReadMetadataAsync(IIcebergFileIO files,
        string metadataLocation, CancellationToken cancellationToken, long remainingBytes = MaxMetadataBytes)
    {
        var rawBytes = await ReadRawMetadataAsync(files, metadataLocation, cancellationToken, remainingBytes).ConfigureAwait(false);
        return DecompressIfGzip(rawBytes, metadataLocation, remainingBytes);
    }

    private static async ValueTask<ReadOnlyMemory<byte>> ReadRawMetadataAsync(IIcebergFileIO files,
        string metadataLocation, CancellationToken cancellationToken, long remainingBytes)
    {
        ArgumentNullException.ThrowIfNull(files);
        cancellationToken.ThrowIfCancellationRequested();
        await using var input = await files.OpenReadAsync(metadataLocation, cancellationToken).ConfigureAwait(false);
        if (input.CanSeek && input.Length > MaxMetadataBytes) throw new InvalidDataException("Iceberg metadata exceeds 16 MiB.");
        if (input.CanSeek && input.Length > remainingBytes) throw new InvalidDataException("Iceberg metadata inventory byte limit exceeded.");
        using var data = new MemoryStream(input.CanSeek ? (int)input.Length : 0);
        var buffer = new byte[64 * 1024];
        while (true)
        {
            int size = await input.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (size == 0) break;
            if (data.Length + size > MaxMetadataBytes) throw new InvalidDataException("Iceberg metadata exceeds 16 MiB.");
            if (data.Length + size > remainingBytes) throw new InvalidDataException("Iceberg metadata inventory byte limit exceeded.");
            data.Write(buffer, 0, size);
        }
        return data.GetBuffer().AsMemory(0, (int)data.Length);
    }

    private static ReadOnlyMemory<byte> DecompressIfGzip(ReadOnlyMemory<byte> rawBytes, string metadataLocation, long remainingBytes)
    {
        bool isGzipMagic = rawBytes.Length >= 2 && rawBytes.Span[0] == 0x1F && rawBytes.Span[1] == 0x8B;
        bool isGzipName = metadataLocation.EndsWith(".gz.metadata.json", StringComparison.OrdinalIgnoreCase) ||
            metadataLocation.EndsWith(".metadata.json.gz", StringComparison.OrdinalIgnoreCase);
        if (!isGzipMagic && !isGzipName)
            return rawBytes;
        long limit = Math.Min(MaxMetadataBytes, remainingBytes);
        using var compressed = new MemoryStream(rawBytes.ToArray(), writable: false);
        using var gzip = new GZipStream(compressed, CompressionMode.Decompress);
        using var output = new MemoryStream();
        byte[] buffer = new byte[64 * 1024];
        while (true)
        {
            int read = gzip.Read(buffer, 0, buffer.Length);
            if (read == 0) break;
            if (output.Length + read > limit)
                throw new InvalidDataException(limit < MaxMetadataBytes
                    ? "Iceberg metadata inventory byte limit exceeded."
                    : "Iceberg metadata exceeds 16 MiB.");
            output.Write(buffer, 0, read);
        }
        return output.GetBuffer().AsMemory(0, (int)output.Length);
    }
}
