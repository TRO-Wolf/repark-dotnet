using System.Security.Cryptography;

namespace QEngine.Iceberg;

/// <summary>One immutable catalog revision identified by the digest of its exact metadata bytes.</summary>
public sealed class IcebergTable
{
    private const int MaxMetadataBytes = IcebergTableMetadata.MaxJsonBytes;
    public IIcebergFileIO Files { get; }
    public string MetadataLocation { get; }
    public string MetadataSha256 { get; }
    public IcebergTableMetadata Metadata { get; }

    private IcebergTable(IIcebergFileIO files, string location, string digest, IcebergTableMetadata metadata)
    {
        Files = files;
        MetadataLocation = location;
        MetadataSha256 = digest;
        Metadata = metadata;
    }

    public static async ValueTask<IcebergTable> LoadAsync(IIcebergFileIO files, string metadataLocation,
        string? expectedSha256 = null, CancellationToken cancellationToken = default)
    {
        var bytes = await ReadMetadataAsync(files, metadataLocation, cancellationToken).ConfigureAwait(false);
        var digest = Convert.ToHexStringLower(SHA256.HashData(bytes.Span));
        if (expectedSha256 is not null && !string.Equals(expectedSha256, digest, StringComparison.OrdinalIgnoreCase))
            throw new InvalidDataException("Iceberg metadata changed after the table was pinned.");
        var metadata = IcebergTableMetadata.Parse(bytes);
        if (files is IcebergLocalFileIO local) local.ValidateTable(metadata);
        return new(files, metadataLocation, digest, metadata);
    }

    internal static async ValueTask<ReadOnlyMemory<byte>> ReadMetadataAsync(IIcebergFileIO files,
        string metadataLocation, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(files);
        cancellationToken.ThrowIfCancellationRequested();
        await using var input = await files.OpenReadAsync(metadataLocation, cancellationToken).ConfigureAwait(false);
        if (input.CanSeek && input.Length > MaxMetadataBytes) throw new InvalidDataException("Iceberg metadata exceeds 16 MiB.");
        using var data = new MemoryStream(input.CanSeek ? (int)input.Length : 0);
        var buffer = new byte[64 * 1024];
        while (true)
        {
            int size = await input.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (size == 0) break;
            if (data.Length + size > MaxMetadataBytes) throw new InvalidDataException("Iceberg metadata exceeds 16 MiB.");
            data.Write(buffer, 0, size);
        }
        return data.GetBuffer().AsMemory(0, (int)data.Length);
    }
}
