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
