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

    public static ValueTask<IcebergTable> LoadAsync(IIcebergFileIO files, string metadataLocation,
        string? expectedSha256 = null, CancellationToken cancellationToken = default) =>
        LoadBoundedAsync(files, metadataLocation, expectedSha256, MaxMetadataBytes, cancellationToken);

    internal static async ValueTask<IcebergTable> LoadBoundedAsync(IIcebergFileIO files, string metadataLocation,
        string? expectedSha256, long remainingBytes, CancellationToken cancellationToken)
    {
        var bytes = await ReadMetadataAsync(files, metadataLocation, cancellationToken, remainingBytes).ConfigureAwait(false);
        var digest = Convert.ToHexStringLower(SHA256.HashData(bytes.Span));
        if (expectedSha256 is not null && !string.Equals(expectedSha256, digest, StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException("Iceberg metadata changed after the table was pinned.");
        var metadata = IcebergTableMetadata.Parse(bytes);
        if (files is IcebergLocalFileIO local) local.ValidateTable(metadata);
        return new(files, metadataLocation, digest, bytes.Length, metadata);
    }

    internal static async ValueTask<ReadOnlyMemory<byte>> ReadMetadataAsync(IIcebergFileIO files,
        string metadataLocation, CancellationToken cancellationToken, long remainingBytes = MaxMetadataBytes)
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
}
