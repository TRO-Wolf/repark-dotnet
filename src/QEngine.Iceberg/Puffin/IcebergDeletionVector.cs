using System.Buffers.Binary;
using System.Globalization;

namespace QEngine.Iceberg;

public sealed record IcebergDeletionVectorInput(
    string ReferencedDataFile,
    Roaring64Bitmap Positions,
    IReadOnlyDictionary<int, object?>? Partition = null,
    IReadOnlyDictionary<int, string>? PartitionFieldNames = null,
    int? SpecId = null);

/// <summary>
/// Apache Iceberg v3 deletion-vector-v1 Puffin blob codec.
/// Layout: BE int32 payloadLength | magic (D1 D3 39 64) | portable Roaring64 | BE uint32 CRC-32.
/// </summary>
public static class IcebergDeletionVector
{
    public const string BlobType = "deletion-vector-v1";
    private static readonly byte[] Magic = [0xD1, 0xD3, 0x39, 0x64];
    private static readonly uint[] CrcTable = BuildCrc32Table();

    public static byte[] WriteBlob(Roaring64Bitmap positions)
    {
        ArgumentNullException.ThrowIfNull(positions);
        byte[] bitmap = positions.SerializePortable();
        int payloadLen = checked(Magic.Length + bitmap.Length);
        byte[] blob = new byte[checked(4 + payloadLen + 4)];
        BinaryPrimitives.WriteInt32BigEndian(blob.AsSpan(0, 4), payloadLen);
        Magic.CopyTo(blob.AsSpan(4, 4));
        bitmap.CopyTo(blob.AsSpan(8));
        uint crc = ComputeCrc32(blob.AsSpan(4, payloadLen));
        BinaryPrimitives.WriteUInt32BigEndian(blob.AsSpan(4 + payloadLen, 4), crc);
        return blob;
    }

    public static Roaring64Bitmap ReadBlob(ReadOnlySpan<byte> blob, long maxPositions = 100_000_000)
    {
        if (blob.Length < 12) throw new InvalidDataException("Truncated Iceberg deletion vector blob.");
        int payloadLen = BinaryPrimitives.ReadInt32BigEndian(blob[..4]);
        if (payloadLen < Magic.Length || 4 + payloadLen + 4 != blob.Length)
            throw new InvalidDataException("Iceberg deletion vector length header does not match blob size.");
        if (!blob.Slice(4, 4).SequenceEqual(Magic))
            throw new InvalidDataException("Invalid Iceberg deletion vector magic.");
        uint expectedCrc = BinaryPrimitives.ReadUInt32BigEndian(blob.Slice(4 + payloadLen, 4));
        uint actualCrc = ComputeCrc32(blob.Slice(4, payloadLen));
        if (actualCrc != expectedCrc)
            throw new InvalidDataException("Iceberg deletion vector CRC-32 checksum mismatch.");
        return Roaring64Bitmap.DeserializePortable(blob.Slice(8, payloadLen - Magic.Length), maxPositions);
    }

    public static async ValueTask<IReadOnlyList<IcebergDataFile>> WritePuffinAsync(Stream output, string puffinPath,
        IReadOnlyList<IcebergDeletionVectorInput> vectors, long snapshotId, long sequenceNumber,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentException.ThrowIfNullOrWhiteSpace(puffinPath);
        ArgumentNullException.ThrowIfNull(vectors);
        if (vectors.Count == 0) throw new ArgumentException("At least one deletion vector is required.", nameof(vectors));

        var seen = new HashSet<string>(StringComparer.Ordinal);
        var inputs = new List<PuffinBlobInput>(vectors.Count);
        foreach (var v in vectors)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(v.ReferencedDataFile);
            if (!seen.Add(v.ReferencedDataFile))
                throw new InvalidDataException("A Puffin file cannot carry duplicate deletion vectors for the same data file.");
            byte[] encoded = WriteBlob(v.Positions);
            var props = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["referenced-data-file"] = v.ReferencedDataFile,
                ["cardinality"] = v.Positions.Count.ToString(CultureInfo.InvariantCulture)
            };
            inputs.Add(new(BlobType, [], snapshotId, sequenceNumber, encoded, props));
        }

        var footer = await PuffinFile.WriteAsync(output, inputs, cancellationToken: cancellationToken).ConfigureAwait(false);
        long fileSize = footer.FileSizeInBytes;

        var files = new List<IcebergDataFile>(vectors.Count);
        for (int i = 0; i < vectors.Count; i++)
        {
            var meta = footer.Blobs[i];
            var v = vectors[i];
            files.Add(new IcebergDataFile
            {
                Content = IcebergFileContent.PositionDeletes,
                FilePath = puffinPath,
                FileFormat = "PUFFIN",
                Partition = v.Partition ?? new Dictionary<int, object?>().AsReadOnly(),
                PartitionFieldNames = v.PartitionFieldNames ?? new Dictionary<int, string>().AsReadOnly(),
                RecordCount = v.Positions.Count,
                FileSizeInBytes = fileSize,
                ReferencedDataFile = v.ReferencedDataFile,
                ContentOffset = meta.Offset,
                ContentSizeInBytes = meta.Length
            });
        }
        return files;
    }

    public static async ValueTask<Roaring64Bitmap> ReadSliceAsync(IIcebergFileIO files, string puffinPath,
        long contentOffset, long contentSizeInBytes, long maxPositions = 100_000_000,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(files);
        ArgumentException.ThrowIfNullOrWhiteSpace(puffinPath);
        if (contentOffset < 4 || contentSizeInBytes < 12 || contentSizeInBytes > 64 * 1024 * 1024)
            throw new InvalidDataException("Invalid Iceberg deletion vector offset or length.");

        byte[] blob;
        if (files is IcebergS3FileIO s3)
        {
            var identity = await s3.InspectAsync(puffinPath, cancellationToken).ConfigureAwait(false);
            blob = await s3.ReadRangeAsync(identity, contentOffset, (int)contentSizeInBytes, cancellationToken).ConfigureAwait(false);
        }
        else
        {
            await using var stream = await files.OpenReadAsync(puffinPath, cancellationToken).ConfigureAwait(false);
            blob = await PuffinFile.ReadSliceAsync(stream, contentOffset, contentSizeInBytes, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        return ReadBlob(blob, maxPositions);
    }

    private static uint ComputeCrc32(ReadOnlySpan<byte> data)
    {
        uint crc = 0xFFFFFFFFu;
        foreach (byte b in data)
            crc = CrcTable[(crc ^ b) & 0xFF] ^ (crc >> 8);
        return ~crc;
    }

    private static uint[] BuildCrc32Table()
    {
        var table = new uint[256];
        for (uint i = 0; i < 256; i++)
        {
            uint c = i;
            for (int bit = 0; bit < 8; bit++)
                c = (c & 1) != 0 ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            table[i] = c;
        }
        return table;
    }
}
