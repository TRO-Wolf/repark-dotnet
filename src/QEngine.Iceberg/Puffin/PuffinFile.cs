using System.Buffers.Binary;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using static QEngine.Iceberg.MetadataJson;

namespace QEngine.Iceberg;

public sealed record PuffinBlobMetadata(
    string Type,
    IReadOnlyList<int> Fields,
    long SnapshotId,
    long SequenceNumber,
    long Offset,
    long Length,
    string? CompressionCodec = null,
    IReadOnlyDictionary<string, string>? Properties = null);

public sealed record PuffinBlobInput(
    string Type,
    IReadOnlyList<int> Fields,
    long SnapshotId,
    long SequenceNumber,
    ReadOnlyMemory<byte> Data,
    IReadOnlyDictionary<string, string>? Properties = null);

public sealed record PuffinFooter(
    IReadOnlyList<PuffinBlobMetadata> Blobs,
    IReadOnlyDictionary<string, string> Properties)
{
    public long FileSizeInBytes { get; init; }
}

public sealed record PuffinReadLimits(
    int MaxFooterBytes = 4 * 1024 * 1024,
    int MaxBlobCount = 100_000,
    int MaxBlobBytes = 64 * 1024 * 1024);

/// <summary>Bounded Apache Iceberg Puffin v1 container reader and writer.</summary>
public static class PuffinFile
{
    private static readonly byte[] Magic = "PFA1"u8.ToArray();
    private const int TrailerLength = 12; // 4-byte footer size + 4-byte flags + 4-byte trailing magic

    public static async ValueTask<PuffinFooter> WriteAsync(Stream output, IReadOnlyList<PuffinBlobInput> blobs,
        IReadOnlyDictionary<string, string>? fileProperties = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(blobs);
        cancellationToken.ThrowIfCancellationRequested();

        await output.WriteAsync(Magic, cancellationToken).ConfigureAwait(false);
        long offset = Magic.Length;
        var metadataList = new List<PuffinBlobMetadata>(blobs.Count);
        var blobsJson = new JsonArray();

        foreach (var blob in blobs)
        {
            ArgumentNullException.ThrowIfNull(blob);
            ArgumentException.ThrowIfNullOrWhiteSpace(blob.Type);
            cancellationToken.ThrowIfCancellationRequested();
            await output.WriteAsync(blob.Data, cancellationToken).ConfigureAwait(false);
            var props = blob.Properties is null ? new Dictionary<string, string>(StringComparer.Ordinal)
                : new Dictionary<string, string>(blob.Properties, StringComparer.Ordinal);
            var meta = new PuffinBlobMetadata(blob.Type, blob.Fields.ToArray(), blob.SnapshotId,
                blob.SequenceNumber, offset, blob.Data.Length, null, props);
            metadataList.Add(meta);

            var entry = new JsonObject
            {
                ["type"] = meta.Type,
                ["fields"] = new JsonArray(meta.Fields.Select(f => (JsonNode?)JsonValue.Create(f)).ToArray()),
                ["snapshot-id"] = meta.SnapshotId,
                ["sequence-number"] = meta.SequenceNumber,
                ["offset"] = meta.Offset,
                ["length"] = meta.Length
            };
            if (props.Count > 0)
            {
                var pObj = new JsonObject();
                foreach (var kv in props) pObj[kv.Key] = kv.Value;
                entry["properties"] = pObj;
            }
            blobsJson.Add(entry);
            offset = checked(offset + blob.Data.Length);
        }

        var footerJson = new JsonObject { ["blobs"] = blobsJson };
        var safeFileProps = fileProperties is null ? new Dictionary<string, string>(StringComparer.Ordinal)
            : new Dictionary<string, string>(fileProperties, StringComparer.Ordinal);
        if (safeFileProps.Count > 0)
        {
            var pObj = new JsonObject();
            foreach (var kv in safeFileProps) pObj[kv.Key] = kv.Value;
            footerJson["properties"] = pObj;
        }
        byte[] footerBytes = JsonSerializer.SerializeToUtf8Bytes(footerJson);
        await output.WriteAsync(Magic, cancellationToken).ConfigureAwait(false);
        await output.WriteAsync(footerBytes, cancellationToken).ConfigureAwait(false);

        byte[] trailer = new byte[TrailerLength];
        BinaryPrimitives.WriteInt32LittleEndian(trailer.AsSpan(0, 4), footerBytes.Length);
        BinaryPrimitives.WriteInt32LittleEndian(trailer.AsSpan(4, 4), 0); // uncompressed footer flags
        Magic.CopyTo(trailer.AsSpan(8, 4));
        await output.WriteAsync(trailer, cancellationToken).ConfigureAwait(false);
        long totalBytes = checked(offset + Magic.Length + footerBytes.Length + TrailerLength);

        return new PuffinFooter(metadataList, safeFileProps) { FileSizeInBytes = totalBytes };
    }

    public static async ValueTask<PuffinFooter> ReadFooterAsync(Stream input, PuffinReadLimits? limits = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        if (!input.CanSeek) throw new ArgumentException("Reading a Puffin footer requires a seekable stream.", nameof(input));
        limits ??= new();
        long fileLength = input.Length;
        if (fileLength < Magic.Length * 2 + TrailerLength)
            throw new InvalidDataException("Puffin file is truncated.");

        byte[] head = new byte[Magic.Length];
        input.Position = 0;
        await input.ReadExactlyAsync(head, cancellationToken).ConfigureAwait(false);
        if (!head.AsSpan().SequenceEqual(Magic))
            throw new InvalidDataException("Invalid Puffin leading magic.");

        byte[] trailer = new byte[TrailerLength];
        input.Position = fileLength - TrailerLength;
        await input.ReadExactlyAsync(trailer, cancellationToken).ConfigureAwait(false);
        if (!trailer.AsSpan(8, 4).SequenceEqual(Magic))
            throw new InvalidDataException("Invalid Puffin trailing magic.");

        int footerSize = BinaryPrimitives.ReadInt32LittleEndian(trailer.AsSpan(0, 4));
        int flags = BinaryPrimitives.ReadInt32LittleEndian(trailer.AsSpan(4, 4));
        if ((flags & ~0x1) != 0) throw new NotSupportedException($"Unsupported Puffin footer flags 0x{flags:X}.");
        bool footerLz4 = (flags & 0x1) != 0;
        if (footerSize <= 0 || footerSize > limits.MaxFooterBytes ||
            footerSize > fileLength - Magic.Length * 2 - TrailerLength)
            throw new InvalidDataException("Invalid or oversized Puffin footer.");

        long footerPayloadOffset = fileLength - TrailerLength - footerSize;
        long footerStartOffset = footerPayloadOffset - Magic.Length;
        byte[] footerMagic = new byte[Magic.Length];
        input.Position = footerStartOffset;
        await input.ReadExactlyAsync(footerMagic, cancellationToken).ConfigureAwait(false);
        if (!footerMagic.AsSpan().SequenceEqual(Magic))
            throw new InvalidDataException("Invalid Puffin footer leading magic.");

        byte[] footerBytes = new byte[footerSize];
        await input.ReadExactlyAsync(footerBytes, cancellationToken).ConfigureAwait(false);
        if (footerLz4)
            footerBytes = PuffinLz4.DecompressFrame(footerBytes, limits.MaxFooterBytes);

        JsonDocument doc;
        try { doc = JsonDocument.Parse(footerBytes, new JsonDocumentOptions { MaxDepth = 32 }); }
        catch (JsonException ex) { throw new InvalidDataException("Malformed Puffin footer JSON.", ex); }
        using (doc)
        {
            ValidateTree(doc.RootElement);
            var root = doc.RootElement;
            Object(root);
            var blobsEl = Required(root, "blobs");
            if (blobsEl.ValueKind != JsonValueKind.Array) throw new InvalidDataException("Puffin blobs must be an array.");
            var blobs = new List<PuffinBlobMetadata>();
            foreach (var item in blobsEl.EnumerateArray())
            {
                if (blobs.Count >= limits.MaxBlobCount) throw new InvalidDataException("Puffin blob count exceeds limit.");
                Object(item);
                string type = Text(item, "type");
                var fields = Array(item, "fields", static v =>
                {
                    long fieldId = Long(v);
                    if (fieldId is < 0 or > int.MaxValue)
                        throw Error("Puffin blob field ID exceeds the 32-bit integer range.");
                    return (int)fieldId;
                }, required: true);
                long snapshotId = Long(item, "snapshot-id");
                long seq = Long(item, "sequence-number", 0);
                long offset = Long(item, "offset", Magic.Length);
                long length = Long(item, "length", 0);
                if (offset > footerStartOffset || length > footerStartOffset - offset)
                    throw new InvalidDataException("Puffin blob bounds extend outside payload region.");
                string? codec = Optional(item, "compression-codec") is { } c ? String(c) : null;
                if (codec is not null &&
                    !codec.Equals("none", StringComparison.OrdinalIgnoreCase) &&
                    !codec.Equals("lz4", StringComparison.OrdinalIgnoreCase))
                    throw new NotSupportedException($"Unsupported Puffin blob compression codec '{codec}'.");
                var props = StringMap(Optional(item, "properties"));
                blobs.Add(new(type, fields, snapshotId, seq, offset, length, codec, props));
            }
            var fileProps = StringMap(Optional(root, "properties"));
            return new PuffinFooter(blobs, fileProps) { FileSizeInBytes = fileLength };
        }
    }

    public static async ValueTask<byte[]> ReadBlobAsync(Stream input, PuffinBlobMetadata blob,
        PuffinReadLimits? limits = null, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(blob);
        limits ??= new();
        bool isLz4 = blob.CompressionCodec is not null && blob.CompressionCodec.Equals("lz4", StringComparison.OrdinalIgnoreCase);
        if (blob.CompressionCodec is not null && !isLz4 &&
            !blob.CompressionCodec.Equals("none", StringComparison.OrdinalIgnoreCase))
            throw new NotSupportedException($"Unsupported Puffin blob compression codec '{blob.CompressionCodec}'.");
        byte[] raw = await ReadSliceAsync(input, blob.Offset, blob.Length, limits.MaxBlobBytes, cancellationToken).ConfigureAwait(false);
        return isLz4 ? PuffinLz4.DecompressFrame(raw, limits.MaxBlobBytes) : raw;
    }

    public static async ValueTask<byte[]> ReadSliceAsync(Stream input, long offset, long length,
        int maxBytes = 64 * 1024 * 1024, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        if (offset < Magic.Length || length < 0 || length > maxBytes)
            throw new InvalidDataException("Invalid or oversized Puffin blob slice.");
        if (!input.CanSeek) throw new ArgumentException("Reading a Puffin slice requires a seekable stream.", nameof(input));
        if (offset > input.Length || length > input.Length - offset)
            throw new InvalidDataException("Puffin blob slice exceeds stream length.");
        byte[] data = new byte[(int)length];
        input.Position = offset;
        await input.ReadExactlyAsync(data, cancellationToken).ConfigureAwait(false);
        return data;
    }
}
