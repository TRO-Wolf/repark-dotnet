using System.IO.Compression;
using System.Security.Cryptography;
using System.Text.Json.Nodes;

namespace QEngine.Iceberg;

internal static class AvroObjectContainerWriter
{
    public static async Task<long> WriteAsync(Stream output, JsonObject schemaJson,
        IReadOnlyDictionary<string, string> metadata, IAsyncEnumerable<AvroRecord> records,
        IcebergManifestWriteOptions options, CancellationToken cancellationToken)
    {
        if (!output.CanWrite) throw new ArgumentException("Avro output stream must be writable.", nameof(output));
        var limits = options.Limits;
        byte[] schemaBytes = System.Text.Encoding.UTF8.GetBytes(schemaJson.ToJsonString());
        var schema = AvroSchema.Parse(schemaBytes, limits.MaxSchemaDepth);
        byte[] sync = RandomNumberGenerator.GetBytes(16);
        using var header = new BoundedAvroBuffer(limits.MaxHeaderBytes);
        var headerEncoder = new AvroBinaryEncoder(header, limits, cancellationToken);
        header.Write("Obj\u0001"u8);
        headerEncoder.Long(metadata.Count + 2);
        headerEncoder.String("avro.schema"); headerEncoder.Blob(schemaBytes);
        headerEncoder.String("avro.codec"); headerEncoder.String(options.Codec);
        foreach (var item in metadata)
        {
            if (item.Key is "avro.schema" or "avro.codec") throw new ArgumentException("Reserved Avro metadata key.", nameof(metadata));
            headerEncoder.String(item.Key); headerEncoder.String(item.Value);
        }
        headerEncoder.Long(0);
        header.Write(sync);
        long written = 0;
        await WriteBytesAsync(header.GetBuffer().AsMemory(0, (int)header.Length)).ConfigureAwait(false);
        using var block = new BoundedAvroBuffer(limits.MaxDecompressedBlockBytes);
        long totalRecords = 0;
        int blockRecords = 0;
        await foreach (var record in records.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            if (++totalRecords > limits.MaxRecords) throw new InvalidDataException("Avro container exceeds its record limit.");
            using var encodedRecord = new BoundedAvroBuffer(limits.MaxDecompressedBlockBytes);
            new AvroBinaryEncoder(encodedRecord, limits, cancellationToken).Write(schema, record);
            if (blockRecords > 0 && (block.Length + encodedRecord.Length > options.TargetBlockBytes || blockRecords >= limits.MaxBlockRecords))
                await FlushBlockAsync().ConfigureAwait(false);
            block.Write(encodedRecord.GetBuffer().AsSpan(0, (int)encodedRecord.Length));
            blockRecords++;
        }
        if (blockRecords > 0) await FlushBlockAsync().ConfigureAwait(false);
        await output.FlushAsync(cancellationToken).ConfigureAwait(false);
        return written;

        async ValueTask FlushBlockAsync()
        {
            byte[] payload;
            if (options.Codec == "deflate")
            {
                using var compressed = new BoundedAvroBuffer(limits.MaxBlockBytes);
                using (var deflater = new DeflateStream(compressed, CompressionLevel.Optimal, leaveOpen: true))
                    deflater.Write(block.GetBuffer().AsSpan(0, (int)block.Length));
                payload = compressed.ToArray();
            }
            else
            {
                if (block.Length > limits.MaxBlockBytes) throw new InvalidDataException("Avro encoded block exceeds its limit.");
                payload = block.ToArray();
            }
            using var prefix = new MemoryStream();
            var encoder = new AvroBinaryEncoder(prefix, limits, cancellationToken);
            encoder.Long(blockRecords); encoder.Long(payload.Length);
            await WriteBytesAsync(prefix.GetBuffer().AsMemory(0, (int)prefix.Length)).ConfigureAwait(false);
            await WriteBytesAsync(payload).ConfigureAwait(false);
            await WriteBytesAsync(sync).ConfigureAwait(false);
            block.SetLength(0); block.Position = 0; blockRecords = 0;
        }

        async ValueTask WriteBytesAsync(ReadOnlyMemory<byte> bytes)
        {
            if (bytes.Length > limits.MaxContainerBytes - written) throw new InvalidDataException("Avro container exceeds its byte limit.");
            await output.WriteAsync(bytes, cancellationToken).ConfigureAwait(false);
            written += bytes.Length;
        }
    }
}
