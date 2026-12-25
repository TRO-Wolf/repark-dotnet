namespace QEngine.Iceberg;

/// <summary>
/// Seekable, read-only stream over a pinned immutable S3 object backed by aligned blocks in
/// <see cref="IcebergRemoteCache"/> (RAM LRU + optional persistent disk cache).
/// Multiple parallel Parquet readers may open independent stream instances sharing the same cache.
/// </summary>
internal sealed class IcebergCachedS3Stream(
    IcebergS3FileIO storage,
    IcebergS3ObjectIdentity identity,
    IcebergRemoteCache cache,
    string storageScope,
    int blockSizeBytes,
    IcebergS3BlockReads inflightBlocks,
    CancellationToken cancellationToken) : Stream
{
    private long position;
    private readonly int configuredBlockSize = blockSizeBytes;
    private int readBlockSize = blockSizeBytes;
    private long lastBlockOffset;
    private byte[]? lastBlockData;

    // Select one aligned layout before opening any native reader, including
    // footer readers. Manifest sizes are hints only. They never determine
    // which bytes to read, object identity or the bounds of a read.
    internal static Func<Stream> ForProjection(Func<Stream> open, IcebergDataFile file, IReadOnlySet<int> needed)
    {
        if (file.ColumnSizes is not { } sizes || needed.Count == 0 || needed.Count >= sizes.Count)
            return open;
        long projected = 0;
        foreach (int id in needed)
        {
            if (!sizes.TryGetValue(id, out long bytes) || bytes <= 0 || bytes > file.FileSizeInBytes - projected)
                return open;
            projected += bytes;
        }
        return () =>
        {
            var stream = open();
            if (stream is IcebergCachedS3Stream cached) cached.SelectBlockSize(projected);
            return stream;
        };
    }

    private void SelectBlockSize(long projected)
    {
        const int smallBlock = 64 << 10;
        if (readBlockSize >= 8 * smallBlock && Length >= 4L * readBlockSize &&
            projected <= readBlockSize / 8)
            readBlockSize = smallBlock;
    }

    public override bool CanRead => true;
    public override bool CanSeek => true;
    public override bool CanWrite => false;
    public override long Length => identity.Length;
    public override long Position
    {
        get => position;
        set => position = value >= 0 ? value : throw new ArgumentOutOfRangeException(nameof(value));
    }

    public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

    public override int Read(Span<byte> buffer)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (buffer.IsEmpty || position >= identity.Length) return 0;

        int totalCopied = 0;
        while (!buffer.IsEmpty && position < identity.Length)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (lastBlockData is null || position < lastBlockOffset || position - lastBlockOffset >= lastBlockData.Length)
            {
                byte[] loaded = LoadBlock(position, out long start);
                lastBlockOffset = start;
                lastBlockData = loaded;
            }
            int inBlockOffset = (int)(position - lastBlockOffset);
            int available = lastBlockData.Length - inBlockOffset;
            int toCopy = Math.Min(buffer.Length, available);
            lastBlockData.AsSpan(inBlockOffset, toCopy).CopyTo(buffer);
            buffer = buffer[toCopy..];
            position += toCopy;
            totalCopied += toCopy;
        }
        return totalCopied;
    }

    private string BlockKey(int size, long index) =>
        $"s3blk:{storageScope}|{identity.Location}|{identity.Length}|{identity.ETag}|{identity.VersionId ?? ""}|{size}|{index}";

    private byte[]? CachedBlock(string key, int expectedLen)
    {
        if (!cache.TryGetBytes(key, out var cached)) return null;
        if (cached.Length == expectedLen) return cached;
        cache.EvictCorruptBytes(key);
        return null;
    }

    private byte[] LoadBlock(long offset, out long start)
    {
        long index = offset / readBlockSize;
        long blockOffset = index * readBlockSize;
        int expectedLen = (int)Math.Min(readBlockSize, identity.Length - blockOffset);
        string blockKey = BlockKey(readBlockSize, index);
        string? parentKey = null;
        long parentOffset = 0;
        int parentLength = 0;
        if (readBlockSize != configuredBlockSize)
        {
            long parent = offset / configuredBlockSize;
            parentOffset = parent * configuredBlockSize;
            parentLength = (int)Math.Min(configuredBlockSize, identity.Length - parentOffset);
            parentKey = BlockKey(configuredBlockSize, parent);
        }
        var loaded = inflightBlocks.Read(blockKey, blockOffset, parentKey, FindCached,
            token => FetchBlockAsync(blockKey, blockOffset, expectedLen, token), cancellationToken);
        start = loaded.Offset;
        return loaded.Bytes;

        IcebergS3BlockReads.Block? FindCached()
        {
            if (CachedBlock(blockKey, expectedLen) is { } cached) return new(blockOffset, cached);
            // Borrow the entire wide block without copying or admitting it under another layout.
            if (parentKey is not null && CachedBlock(parentKey, parentLength) is { } full)
                return new(parentOffset, full);
            return null;
        }
    }

    private async Task<byte[]> FetchBlockAsync(string blockKey, long blockOffset, int expectedLen, CancellationToken token)
    {
        byte[] data = await storage.ReadUncachedRangeAsync(identity, blockOffset, expectedLen, token).ConfigureAwait(false);
        token.ThrowIfCancellationRequested();
        cache.SetBytes(blockKey, data, persistToDisk: true);
        return data;
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        Position = checked(offset + (origin switch
        {
            SeekOrigin.Begin => 0,
            SeekOrigin.Current => position,
            SeekOrigin.End => identity.Length,
            _ => throw new ArgumentOutOfRangeException(nameof(origin))
        }));
        return Position;
    }

    public override void Flush() { }
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
}
