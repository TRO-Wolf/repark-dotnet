using System.Collections.Concurrent;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.IO.S3;

public sealed partial class IcebergS3FileIOTests
{
    private const int LargeBlock = 512 << 10;
    private const int SmallBlock = 64 << 10;

    private static IcebergDataFile ProjectionFile(long length, IReadOnlyDictionary<int, long>? sizes) => new()
    {
        FileFormat = "PARQUET", Content = IcebergFileContent.Data, FilePath = Location,
        FileSizeInBytes = length, RecordCount = 100, ColumnSizes = sizes,
        Partition = new Dictionary<int, object?>()
    };

    [Theory]
    [InlineData(SmallBlock, 4 * LargeBlock, SmallBlock)]
    [InlineData(SmallBlock + 1, 4 * LargeBlock, LargeBlock)]
    [InlineData(0, 4 * LargeBlock, LargeBlock)]
    [InlineData(-1, 4 * LargeBlock, LargeBlock)]
    [InlineData(long.MaxValue, 4 * LargeBlock, LargeBlock)]
    [InlineData(1, 4 * LargeBlock - 1, LargeBlock)]
    public void SparseProjectionOnlyShrinksLargeBlocksWithReliableSizes(long selected, int length, int expected)
    {
        var data = new byte[length];
        var stub = new Stub((request, _) => ObjectResponse(request, data, "v1"));
        using var http = new HttpClient(stub);
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: LargeBlock));
        using var storage = Files(http, options: Options() with { RemoteCache = cache });
        var identity = new IcebergS3ObjectIdentity(Location, length, Tag, "v1");
        var file = ProjectionFile(length, new Dictionary<int, long> { [1] = selected, [2] = length / 2 });
        Stream Open() => new IcebergCachedS3Stream(storage, identity, cache, storage.StorageScope,
            LargeBlock, new(), default);

        using var read = IcebergCachedS3Stream.ForProjection(Open, file, new HashSet<int> { 1 })();
        Assert.Equal(0, read.ReadByte());
        Assert.Equal(expected, cache.GetStats().BytesFromS3);
        Assert.Equal(LargeBlock, cache.Options.BlockSizeBytes);
        Assert.Equal(Tag, Assert.Single(stub.Requests).IfMatch);
    }

    [Fact]
    public void MissingStatsAndFullSelectionsKeepTheConfiguredLayout()
    {
        Func<Stream> open = () => throw new InvalidOperationException("Selecting a layout must not perform I/O.");
        var file = ProjectionFile(long.MaxValue, new Dictionary<int, long> { [1] = 8, [2] = 12, [3] = 19 });
        Assert.Same(open, IcebergCachedS3Stream.ForProjection(open, file, new HashSet<int>()));
        Assert.Same(open, IcebergCachedS3Stream.ForProjection(open, file, new HashSet<int> { 1, 2, 3 }));
        Assert.Same(open, IcebergCachedS3Stream.ForProjection(open, file, new HashSet<int> { 1, 4 }));
        Assert.Same(open, IcebergCachedS3Stream.ForProjection(open, file with { ColumnSizes = null }, new HashSet<int> { 1 }));
        var invalid = file with { ColumnSizes = new Dictionary<int, long> { [1] = long.MaxValue, [2] = 1, [3] = 1 } };
        Assert.Same(open, IcebergCachedS3Stream.ForProjection(open, invalid, new HashSet<int> { 1, 2 }));
    }

    [Fact]
    public void SparseReadBorrowsWarmWideBlocksWithoutExtraAdmissionsOrCrossingVersions()
    {
        // The non-power-of-two block size also exercises different alignment
        // at the wide boundary and a final block shorter than a sparse block.
        const int configured = LargeBlock + 19;
        byte[] data = new byte[4 * configured + 21];
        new Random(842).NextBytes(data);
        var file = ProjectionFile(data.Length, new Dictionary<int, long> { [1] = 1024, [2] = LargeBlock });
        string version = "v1";
        var stub = new Stub((request, _) => ObjectResponse(request, data, version));
        using var http = new HttpClient(stub);
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: configured));
        using var storage = Files(http, options: Options() with { RemoteCache = cache });
        Stream Open() => new IcebergCachedS3Stream(storage, new(Location, data.Length, Tag, version),
            cache, storage.StorageScope, configured, new(), default);
        var sparse = IcebergCachedS3Stream.ForProjection(Open, file, new HashSet<int> { 1 });
        using var wide = Open();
        var bytes = new byte[64];
        wide.Seek(-bytes.Length, SeekOrigin.End);
        wide.ReadExactly(bytes);
        Assert.Equal(2, stub.Requests.Count);
        var before = cache.GetStats();
        using var narrow = sparse();
        narrow.Seek(-bytes.Length, SeekOrigin.End);
        narrow.ReadExactly(bytes);
        Assert.Equal(data[^bytes.Length..], bytes);
        Assert.Equal(2, stub.Requests.Count);
        Assert.Equal(before.RamBytes, cache.GetStats().RamBytes);
        Assert.Equal(before.RamEntries, cache.GetStats().RamEntries);
        version = "v2";
        data[^1] ^= 0xff;
        using var changed = sparse();
        changed.Seek(-1, SeekOrigin.End);
        Assert.Equal(data[^1], changed.ReadByte());
        Assert.Equal(3, stub.Requests.Count);
    }

    [Fact]
    public void SparseReadersReuseWideDiskBlocksOnlyWithinThePinnedPrincipal()
    {
        byte[] data = new byte[4 * LargeBlock];
        data[LargeBlock + 7] = 91;
        var file = ProjectionFile(data.Length, new Dictionary<int, long> { [1] = 1024, [2] = LargeBlock });
        var stub = new Stub((request, _) => ObjectResponse(request, data, "v1"));
        using var http = new HttpClient(stub);
        var options = new IcebergRemoteCacheOptions(Enabled: true, BlockSizeBytes: LargeBlock,
            DiskDirectory: Path.Combine(scratch, "blocks"), MaxMemoryBytes: 2 * LargeBlock,
            MaxDiskBytes: 2 * LargeBlock);

        IcebergCacheStats Read(string principal, bool sparse)
        {
            using var cache = new IcebergRemoteCache(options);
            using var storage = Files(http, options: Options() with { RemoteCache = cache, PrincipalScopeHash = principal });
            Stream Open() => new IcebergCachedS3Stream(storage, new(Location, data.Length, Tag, "v1"),
                cache, storage.StorageScope, LargeBlock, new(), default);
            using var stream = sparse
                ? IcebergCachedS3Stream.ForProjection(Open, file, new HashSet<int> { 1 })()
                : Open();
            stream.Position = LargeBlock + 7;
            Assert.Equal(91, stream.ReadByte());
            return cache.GetStats();
        }

        var wide = Read("a", false);
        var hit = Read("a", true);
        Assert.Equal(1, hit.DiskHits);
        Assert.Equal(0, hit.BytesFromS3);
        Assert.Equal(wide.DiskBytes, hit.DiskBytes);
        Assert.Equal(wide.DiskEntries, hit.DiskEntries);
        var miss = Read("b", true);
        Assert.Equal(0, miss.DiskHits);
        Assert.Equal(SmallBlock, miss.BytesFromS3);
        Assert.Equal(2, stub.Requests.Count);
    }

    [Fact]
    public void BadSparseResponseCannotPoisonCacheOrMoveTheSeekPosition()
    {
        byte[] data = new byte[4 * LargeBlock];
        data[SmallBlock] = 73;
        var file = ProjectionFile(data.Length, new Dictionary<int, long> { [1] = 1024, [2] = LargeBlock });
        var stub = new Stub((request, index) => ObjectResponse(request, data, index == 1 ? "wrong" : "v1"));
        using var http = new HttpClient(stub);
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: LargeBlock));
        using var storage = Files(http, options: Options() with { RemoteCache = cache });
        var inflight = new ConcurrentDictionary<string, Lazy<Task<byte[]>>>();
        var open = IcebergCachedS3Stream.ForProjection(
            () => new IcebergCachedS3Stream(storage, new(Location, data.Length, Tag, "v1"),
                cache, storage.StorageScope, LargeBlock, inflight, default),
            file, new HashSet<int> { 1 });
        using var first = open();
        Assert.Equal(0, first.ReadByte());
        first.Position = SmallBlock;
        Assert.Throws<InvalidDataException>(() => first.ReadByte());
        Assert.Equal(SmallBlock, first.Position);
        Assert.Empty(inflight);
        Assert.Equal(73, first.ReadByte());
        using var retry = open();
        retry.Position = SmallBlock;
        Assert.Equal(73, retry.ReadByte());
        Assert.Equal(3, stub.Requests.Count);
    }

    [Fact]
    public void SparseProjectionHonorsRangeLimitsAndTailAcrossReadersAndCancellation()
    {
        byte[] data = new byte[4 * LargeBlock + 17];
        new Random(1234).NextBytes(data);
        var sizes = new Dictionary<int, long> { [1] = 128, [2] = 256, [3] = LargeBlock };
        var file = ProjectionFile(data.Length, sizes);
        var stub = new Stub((request, _) => ObjectResponse(request, data, "v1"));
        using var http = new HttpClient(stub);
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: LargeBlock));
        using var storage = Files(http, options: Options() with { RemoteCache = cache, MaxRangeBytes = SmallBlock / 2 });
        var identity = new IcebergS3ObjectIdentity(Location, data.Length, Tag, "v1");
        var inflight = new ConcurrentDictionary<string, Lazy<Task<byte[]>>>();
        using var stop = new CancellationTokenSource();
        var open = IcebergCachedS3Stream.ForProjection(
            () => new IcebergCachedS3Stream(storage, identity, cache, storage.StorageScope, LargeBlock, inflight, stop.Token),
            file, new HashSet<int> { 1, 2 });
        using var first = open();
        using var second = open();
        var bytes = new byte[64];
        first.Position = SmallBlock - 11;
        first.ReadExactly(bytes);
        Assert.Equal(data[(SmallBlock - 11)..(SmallBlock + 53)], bytes);
        Assert.Equal(4, stub.Requests.Count);
        second.Seek(-20, SeekOrigin.End);
        Assert.Equal(20, second.Read(bytes));
        Assert.Equal(data[^20..], bytes[..20]);
        Assert.Equal(-1, second.ReadByte());
        Assert.Equal(7, stub.Requests.Count);
        first.Seek(-20, SeekOrigin.End);
        Assert.Equal(20, first.Read(bytes));
        Assert.Equal(7, stub.Requests.Count);
        Assert.Equal(3 * SmallBlock + 17, cache.GetStats().BytesFromS3);
        Assert.Empty(inflight);
        stop.Cancel();
        second.Seek(0, SeekOrigin.Begin);
        Assert.Throws<OperationCanceledException>(() => second.ReadByte());
        Assert.Equal(7, stub.Requests.Count);
    }
}
