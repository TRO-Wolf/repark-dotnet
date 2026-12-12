using System.IO.Compression;
using System.Runtime.CompilerServices;
using System.Text;

namespace QEngine.Iceberg;

internal sealed class AvroObjectContainer(Stream input, IcebergManifestReadOptions options,
    Action<IReadOnlyDictionary<string, byte[]>, AvroSchema>? validateHeader = null)
{
    private static readonly UTF8Encoding Utf8 = new(false, true);
    private readonly byte[] singleByte = new byte[1];
    private long bytesRead;
    public IReadOnlyDictionary<string, byte[]> Metadata { get; private set; } = new Dictionary<string, byte[]>();

    public async IAsyncEnumerable<AvroRecord> ReadAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        byte[] magic = await ReadBytesAsync(4, cancellationToken).ConfigureAwait(false);
        if (!magic.AsSpan().SequenceEqual("Obj\u0001"u8)) throw new InvalidDataException("Invalid Avro object container magic.");
        var metadata = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        long itemCount = 0;
        for (long count = (await ReadLongAsync(false, cancellationToken).ConfigureAwait(false))!.Value; count != 0;
            count = (await ReadLongAsync(false, cancellationToken).ConfigureAwait(false))!.Value)
        {
            long blockEnd = -1;
            if (count < 0)
            {
                if (count == long.MinValue) throw new InvalidDataException("Invalid Avro metadata map count.");
                count = -count;
                long size = (await ReadLongAsync(false, cancellationToken).ConfigureAwait(false))!.Value;
                if (size < 0 || size > options.MaxHeaderBytes - bytesRead) throw new InvalidDataException("Avro metadata map exceeds its limit.");
                blockEnd = bytesRead + size;
            }
            if (count > options.MaxCollectionItems - itemCount) throw new InvalidDataException("Avro metadata map exceeds its item limit.");
            itemCount += count;
            for (long i = 0; i < count; ++i)
            {
                string key = DecodeString(await ReadHeaderValueAsync(cancellationToken).ConfigureAwait(false));
                byte[] value = await ReadHeaderValueAsync(cancellationToken).ConfigureAwait(false);
                if (!metadata.TryAdd(key, value)) throw new InvalidDataException("Duplicate Avro container metadata key.");
            }
            if (blockEnd >= 0 && bytesRead != blockEnd) throw new InvalidDataException("Avro metadata map block size mismatch.");
        }
        if (bytesRead > options.MaxHeaderBytes - 16) throw new InvalidDataException("Avro container header exceeds its limit.");
        byte[] sync = await ReadBytesAsync(16, cancellationToken).ConfigureAwait(false);
        Metadata = metadata.AsReadOnly();
        if (!metadata.TryGetValue("avro.schema", out var schemaJson)) throw new InvalidDataException("Avro container has no writer schema.");
        var schema = AvroSchema.Parse(schemaJson, options.MaxSchemaDepth);
        if (schema.Kind != "record") throw new InvalidDataException("Iceberg Avro container must contain records.");
        string codec = metadata.TryGetValue("avro.codec", out var codecBytes) ? DecodeString(codecBytes) : "null";
        if (codec is not ("null" or "deflate")) throw new NotSupportedException($"Unsupported Avro container codec '{codec}'.");
        validateHeader?.Invoke(Metadata, schema);

        long records = 0;
        while (await ReadLongAsync(true, cancellationToken).ConfigureAwait(false) is { } count)
        {
            if (count <= 0 || count > options.MaxBlockRecords || count > options.MaxRecords - records)
                throw new InvalidDataException("Avro block record count exceeds its limit or is invalid.");
            records += count;
            long size = (await ReadLongAsync(false, cancellationToken).ConfigureAwait(false))!.Value;
            if (size < 0 || size > options.MaxBlockBytes) throw new InvalidDataException("Avro encoded block exceeds its limit.");
            byte[] encoded = await ReadBytesAsync((int)size, cancellationToken).ConfigureAwait(false);
            byte[] actualSync = await ReadBytesAsync(16, cancellationToken).ConfigureAwait(false);
            if (!actualSync.AsSpan().SequenceEqual(sync)) throw new InvalidDataException("Avro block sync marker mismatch.");
            byte[] decoded = codec == "null" ? encoded : await InflateAsync(encoded, cancellationToken).ConfigureAwait(false);
            if (decoded.Length > options.MaxDecompressedBlockBytes) throw new InvalidDataException("Avro decoded block exceeds its limit.");
            var decoder = new AvroBinaryDecoder(decoded, options, cancellationToken);
            for (long i = 0; i < count; ++i)
            {
                var record = (AvroRecord)decoder.Read(schema)!;
                // Validate the final boundary before exposing the last record of a block.
                if (i == count - 1 && decoder.Remaining != 0) throw new InvalidDataException("Avro block contains trailing record data.");
                yield return record;
            }
        }
    }

    private async ValueTask<byte[]> InflateAsync(byte[] encoded, CancellationToken cancellationToken)
    {
        using var source = new MemoryStream(encoded, false);
        using var inflater = new DeflateStream(source, CompressionMode.Decompress);
        using var target = new MemoryStream();
        byte[] buffer = new byte[Math.Min(8192, options.MaxDecompressedBlockBytes)];
        while (true)
        {
            int read = await inflater.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (read == 0) break;
            if (read > options.MaxDecompressedBlockBytes - target.Length)
                throw new InvalidDataException("Avro decoded block exceeds its limit.");
            await target.WriteAsync(buffer.AsMemory(0, read), cancellationToken).ConfigureAwait(false);
        }
        return target.ToArray();
    }

    private async ValueTask<byte[]> ReadHeaderValueAsync(CancellationToken cancellationToken)
    {
        long size = (await ReadLongAsync(false, cancellationToken).ConfigureAwait(false))!.Value;
        if (size < 0 || size > options.MaxValueBytes || size > options.MaxHeaderBytes - bytesRead)
            throw new InvalidDataException("Avro container header value exceeds its limit.");
        return await ReadBytesAsync((int)size, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<long?> ReadLongAsync(bool allowEof, CancellationToken cancellationToken)
    {
        ulong value = 0;
        for (int shift = 0; shift < 70; shift += 7)
        {
            int read = await input.ReadAsync(singleByte, cancellationToken).ConfigureAwait(false);
            if (read == 0)
            {
                if (shift == 0 && allowEof) return null;
                throw new InvalidDataException("Truncated Avro container integer.");
            }
            CountBytes(1);
            byte next = singleByte[0];
            if (shift == 63 && (next & 0xfe) != 0) throw new InvalidDataException("Avro container integer overflow.");
            value |= (ulong)(next & 0x7f) << shift;
            if ((next & 0x80) == 0) return (long)(value >> 1) ^ -((long)value & 1);
        }
        throw new InvalidDataException("Invalid Avro container integer.");
    }

    private async ValueTask<byte[]> ReadBytesAsync(int size, CancellationToken cancellationToken)
    {
        if (size > options.MaxContainerBytes - bytesRead) throw new InvalidDataException("Avro container exceeds its byte limit.");
        byte[] buffer = new byte[size];
        int offset = 0;
        while (offset < buffer.Length)
        {
            int count = await input.ReadAsync(buffer.AsMemory(offset), cancellationToken).ConfigureAwait(false);
            if (count == 0) throw new InvalidDataException("Truncated Avro container.");
            offset += count;
            CountBytes(count);
        }
        return buffer;
    }

    private void CountBytes(int count)
    {
        bytesRead += count;
        if (bytesRead > options.MaxContainerBytes) throw new InvalidDataException("Avro container exceeds its byte limit.");
    }

    internal static string DecodeString(byte[] bytes)
    {
        try { return Utf8.GetString(bytes); }
        catch (DecoderFallbackException error) { throw new InvalidDataException("Invalid Avro metadata UTF-8 string.", error); }
    }
}
