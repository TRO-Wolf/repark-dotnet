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
        var results = await ReadSlicesAsync(files, [(puffinPath, contentOffset, contentSizeInBytes)],
            maxPositions, cloneCached: true, cancellationToken).ConfigureAwait(false);
        return results[0];
    }

    internal static async ValueTask<Roaring64Bitmap[]> ReadSlicesAsync(IIcebergFileIO files,
        IReadOnlyList<(string PuffinPath, long ContentOffset, long ContentSizeInBytes)> slices,
        long maxPositions = 100_000_000, bool cloneCached = false, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(files);
        ArgumentNullException.ThrowIfNull(slices);
        if (slices.Count == 0) return [];
        for (int i = 0; i < slices.Count; i++)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(slices[i].PuffinPath);
            if (slices[i].ContentOffset < 4 || slices[i].ContentSizeInBytes < 12 || slices[i].ContentSizeInBytes > 64 * 1024 * 1024)
                throw new InvalidDataException("Invalid Iceberg deletion vector offset or length.");
        }

        var results = new Roaring64Bitmap?[slices.Count];
        var cacheAware = files as IIcebergCacheAwareFileIO;
        var cache = cacheAware?.RemoteCache is { IsEnabled: true } enabledCache ? enabledCache : null;
        Dictionary<string, List<(int Index, long Offset, long Size)>>? missingByFile = null;

        HashSet<string>? authorized = cache is not null ? new(StringComparer.Ordinal) : null;
        for (int i = 0; i < slices.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var (path, offset, size) = slices[i];
            if (cache is not null)
            {
                if (authorized!.Add(path))
                    cacheAware!.AuthorizeLocation(path);
                if (cache.TryGetDeletionVector(cacheAware!.StorageScope, path, offset, size, out var cached))
                {
                    results[i] = cloneCached ? cached.Clone() : cached;
                    continue;
                }
            }
            missingByFile ??= new(StringComparer.Ordinal);
            if (!missingByFile.TryGetValue(path, out var list))
                missingByFile.Add(path, list = []);
            list.Add((i, offset, size));
        }

        if (missingByFile is not null)
        {
            const long MaxCoalesceGap = 64 * 1024;
            const long MaxCoalescedSpan = 4 * 1024 * 1024;
            foreach (var (path, group) in missingByFile)
            {
                cancellationToken.ThrowIfCancellationRequested();
                group.Sort(static (a, b) => a.Offset.CompareTo(b.Offset));
                if (files is IIcebergRangeFileIO ranged)
                {
                    int startIdx = 0;
                    while (startIdx < group.Count)
                    {
                        long spanStart = group[startIdx].Offset;
                        long spanEnd = checked(spanStart + group[startIdx].Size);
                        int endIdx = startIdx + 1;
                        while (endIdx < group.Count)
                        {
                            long nextStart = group[endIdx].Offset;
                            long nextEnd = checked(nextStart + group[endIdx].Size);
                            long mergedEnd = Math.Max(spanEnd, nextEnd);
                            if (nextStart - spanEnd <= MaxCoalesceGap && mergedEnd - spanStart <= MaxCoalescedSpan)
                            {
                                spanEnd = mergedEnd;
                                endIdx++;
                            }
                            else break;
                        }
                        byte[] spanBytes = await ranged.ReadByteRangeAsync(path, spanStart, checked((int)(spanEnd - spanStart)), cancellationToken).ConfigureAwait(false);
                        for (int k = startIdx; k < endIdx; k++)
                        {
                            var item = group[k];
                            var blobSpan = spanBytes.AsSpan(checked((int)(item.Offset - spanStart)), checked((int)item.Size));
                            var bitmap = ReadBlob(blobSpan, maxPositions);
                            if (cache is not null)
                                cache.SetDeletionVector(cacheAware!.StorageScope, path, item.Offset, item.Size, bitmap);
                            results[item.Index] = cloneCached && cache is not null ? bitmap.Clone() : bitmap;
                        }
                        startIdx = endIdx;
                    }
                }
                else
                {
                    await using var stream = await files.OpenReadAsync(path, cancellationToken).ConfigureAwait(false);
                    foreach (var item in group)
                    {
                        byte[] blob = await PuffinFile.ReadSliceAsync(stream, item.Offset, item.Size, cancellationToken: cancellationToken).ConfigureAwait(false);
                        var bitmap = ReadBlob(blob, maxPositions);
                        if (cache is not null)
                            cache.SetDeletionVector(cacheAware!.StorageScope, path, item.Offset, item.Size, bitmap);
                        results[item.Index] = cloneCached && cache is not null ? bitmap.Clone() : bitmap;
                    }
                }
            }
        }

        var output = new Roaring64Bitmap[slices.Count];
        for (int i = 0; i < slices.Count; i++) output[i] = results[i]!;
        return output;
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
