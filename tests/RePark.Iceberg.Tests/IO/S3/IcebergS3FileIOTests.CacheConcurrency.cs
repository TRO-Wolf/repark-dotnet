using System.Collections.Concurrent;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.IO.S3;

public sealed partial class IcebergS3FileIOTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CancellationDuringCacheLookupDoesNotStartATransfer(bool hit)
    {
        using var stop = new CancellationTokenSource();
        var reads = new IcebergS3BlockReads();
        int requests = 0;
        Assert.ThrowsAny<OperationCanceledException>(() => reads.Read("block", 0, null, () =>
        {
            stop.Cancel();
            return hit ? new IcebergS3BlockReads.Block(0, [7]) : null;
        }, _ =>
        {
            requests++;
            return Task.FromResult<byte[]>([7]);
        }, stop.Token));
        Assert.Equal(0, requests);
        Assert.Equal(0, reads.Count);
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, false, true)]
    [InlineData(true, true, false)]
    [InlineData(true, true, true)]
    [InlineData(false, true, false)]
    [InlineData(false, true, true)]
    public async Task ConcurrentCachedReadersCancelIndependentlyAndKeepTheirSharedFlight(
        bool sparseLeader, bool sparseWaiter, bool cancelLeader)
    {
        byte[] data = BlockData();
        using var handler = new BlockGateHandler(data);
        using var http = new HttpClient(handler);
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: LargeBlock));
        using var storage = Files(http, options: Options() with { RemoteCache = cache, MaxRangeBytes = SmallBlock });
        using var leaderStop = new CancellationTokenSource();
        using var waiterStop = new CancellationTokenSource();
        var reads = new IcebergS3BlockReads();
        using var leader = OpenBlockStream(storage, cache, reads, data.Length, leaderStop.Token, sparseLeader);
        using var waiter = OpenBlockStream(storage, cache, reads, data.Length, waiterStop.Token, sparseWaiter);
        using var late = OpenBlockStream(storage, cache, reads, data.Length, default, sparseWaiter);
        const int offset = LargeBlock + 7;
        leader.Position = waiter.Position = late.Position = offset;
        List<Task> pending = [];
        try
        {
            var first = ReadBlockBytes(leader); pending.Add(first);
            await handler.Started.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var second = ReadBlockBytes(waiter); pending.Add(second);
            await WaitForBlockReaders(reads, 2);
            Assert.Single(handler.Requests);

            (cancelLeader ? leaderStop : waiterStop).Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await (cancelLeader ? first : second).WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.False((cancelLeader ? second : first).IsCompleted);
            Assert.Equal(offset, (cancelLeader ? leader : waiter).Position);
            Assert.Equal(1, reads.Count);
            Assert.Equal(1, reads.ReaderCount);
            Assert.Equal(1, handler.Active);

            // A cancelled waiter must not remove a flight that still has a reader.
            var third = ReadBlockBytes(late); pending.Add(third);
            await WaitForBlockReaders(reads, 2);
            Assert.Single(handler.Requests);
            handler.Release.TrySetResult();
            byte[] expected = data[offset..(offset + 32)];
            Assert.Equal(expected, await (cancelLeader ? second : first).WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(expected, await third.WaitAsync(TimeSpan.FromSeconds(10)));
            int bytes = sparseLeader ? SmallBlock : LargeBlock;
            Assert.Equal(bytes / SmallBlock, handler.Requests.Count);
            Assert.Equal(bytes, cache.GetStats().BytesFromS3);
            Assert.All(handler.Requests, request => Assert.Equal(SmallBlock, request.Length));
            Assert.Equal(0, reads.Count);
            Assert.Equal(0, handler.Active);
            Assert.Equal(0, storage.ReservedScratchBytes);
        }
        finally
        {
            leaderStop.Cancel(); waiterStop.Cancel();
            await DrainBlockReads(handler, pending);
        }
    }

    [Fact]
    public async Task CancellingEveryCachedReaderDrainsActiveAndQueuedRequestsBeforeRetry()
    {
        byte[] data = BlockData();
        using var handler = new BlockGateHandler(data);
        using var http = new HttpClient(handler);
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: LargeBlock));
        using var storage = Files(http, options: Options() with { RemoteCache = cache, MaxConcurrentRequests = 1 });
        using var firstStop = new CancellationTokenSource();
        using var secondStop = new CancellationTokenSource();
        var reads = new IcebergS3BlockReads();
        using var first = OpenBlockStream(storage, cache, reads, data.Length, firstStop.Token);
        using var second = OpenBlockStream(storage, cache, reads, data.Length, secondStop.Token);
        second.Position = LargeBlock;
        List<Task> pending = [];
        try
        {
            var active = ReadBlockBytes(first); pending.Add(active);
            await handler.Started.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var queued = ReadBlockBytes(second); pending.Add(queued);
            await WaitForBlockReaders(reads, 2);
            Assert.Equal(2, reads.Count);
            // Remove the queued request before releasing the active request's permit.
            secondStop.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await queued.WaitAsync(TimeSpan.FromSeconds(10)));
            firstStop.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await active.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Single(handler.Requests);
            Assert.Equal(0, reads.Count);
            Assert.Equal(0, handler.Active);
            Assert.Equal(0, cache.GetStats().RamBytes);
            Assert.Equal(0, storage.ReservedScratchBytes);
            Assert.False(Directory.Exists(scratch));

            handler.Release.TrySetResult();
            using var retry = OpenBlockStream(storage, cache, reads, data.Length, default);
            Assert.Equal(data[..32], await ReadBlockBytes(retry).WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(2, handler.Requests.Count);
            Assert.Equal(1, handler.Peak);
            Assert.Equal(0, reads.Count);
        }
        finally
        {
            firstStop.Cancel(); secondStop.Cancel();
            await DrainBlockReads(handler, pending);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SparseFirstAndWideReadersKeepIndependentFlightsWithinTheirBudgets(bool cancelSparse)
    {
        byte[] data = BlockData();
        using var handler = new BlockGateHandler(data);
        using var http = new HttpClient(handler);
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: LargeBlock, MaxMemoryBytes: 4 * LargeBlock));
        using var storage = Files(http, options: Options() with { RemoteCache = cache, MaxConcurrentRequests = 2 });
        using var sparseStop = new CancellationTokenSource();
        var reads = new IcebergS3BlockReads();
        using var sparse = OpenBlockStream(storage, cache, reads, data.Length, sparseStop.Token, true);
        using var wide = OpenBlockStream(storage, cache, reads, data.Length, default);
        List<Task> pending = [];
        try
        {
            var narrowRead = ReadBlockBytes(sparse); pending.Add(narrowRead);
            await handler.Started.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var wideRead = ReadBlockBytes(wide); pending.Add(wideRead);
            await WaitForBlockReaders(reads, 2);
            await WaitForBlockCondition(() => handler.Requests.Count == 2);
            Assert.Equal(2, reads.Count);
            if (cancelSparse)
            {
                sparseStop.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await narrowRead.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(1, reads.Count);
                Assert.False(wideRead.IsCompleted);
                Assert.Equal(1, handler.Active);
            }
            handler.Release.TrySetResult();
            Assert.Equal(data[..32], await wideRead.WaitAsync(TimeSpan.FromSeconds(10)));
            if (!cancelSparse) Assert.Equal(data[..32], await narrowRead.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(LargeBlock + (cancelSparse ? 0 : SmallBlock), cache.GetStats().BytesFromS3);
            Assert.True(cache.GetStats().RamBytes <= cache.Options.MaxMemoryBytes);
            Assert.Equal(2, handler.Peak);
            Assert.Equal(0, reads.Count);
            Assert.Equal(0, storage.ReservedScratchBytes);
            using var warm = OpenBlockStream(storage, cache, reads, data.Length, default, true);
            Assert.Equal(data[0], warm.ReadByte());
            Assert.Equal(2, handler.Requests.Count);
        }
        finally
        {
            sparseStop.Cancel();
            await DrainBlockReads(handler, pending);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SharedCachedFailureReachesEveryReaderWithoutPoisoningRetry(bool sparseWaiter)
    {
        byte[] data = BlockData();
        using var handler = new BlockGateHandler(data)
        {
            Respond = (request, index) => ObjectResponse(request, data, index == 0 ? "wrong-version" : "v1")
        };
        using var http = new HttpClient(handler);
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: LargeBlock));
        using var storage = Files(http, options: Options() with { RemoteCache = cache });
        var reads = new IcebergS3BlockReads();
        using var first = OpenBlockStream(storage, cache, reads, data.Length, default);
        using var second = OpenBlockStream(storage, cache, reads, data.Length, default, sparseWaiter);
        List<Task> pending = [];
        try
        {
            var leader = ReadBlockBytes(first); pending.Add(leader);
            await handler.Started.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var waiter = ReadBlockBytes(second); pending.Add(waiter);
            await WaitForBlockReaders(reads, 2);
            handler.Release.TrySetResult();
            await Assert.ThrowsAsync<InvalidDataException>(async () => await leader.WaitAsync(TimeSpan.FromSeconds(10)));
            await Assert.ThrowsAsync<InvalidDataException>(async () => await waiter.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(0, first.Position);
            Assert.Equal(0, second.Position);
            Assert.Single(handler.Requests);
            Assert.Equal(0, reads.Count);
            Assert.Equal(0, cache.GetStats().RamBytes);
            Assert.Equal(0, cache.GetStats().BytesFromS3);

            Assert.Equal(data[..32], await ReadBlockBytes(first).WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(data[..32], await ReadBlockBytes(second).WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(2, handler.Requests.Count);
            Assert.Equal(LargeBlock, cache.GetStats().BytesFromS3);
            Assert.Equal(0, reads.Count);
        }
        finally { await DrainBlockReads(handler, pending); }
    }

    [Theory]
    [InlineData(false, 2)]
    [InlineData(true, 3)]
    public async Task ACacheMissDuringCompletionStillJoinsTheExactOrWideFlight(bool sparseWaiter, int lookups)
    {
        byte[] data = BlockData();
        var disk = new BlockMissBackend();
        using var handler = new BlockGateHandler(data);
        using var http = new HttpClient(handler);
        // Neither layout can be admitted. The flight itself must serve the late miss.
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: LargeBlock, MaxMemoryBytes: 4096));
        cache.AttachDiskBackend(disk);
        using var storage = Files(http, options: Options() with { RemoteCache = cache });
        var reads = new IcebergS3BlockReads();
        using var first = OpenBlockStream(storage, cache, reads, data.Length, default);
        using var second = OpenBlockStream(storage, cache, reads, data.Length, default, sparseWaiter);
        List<Task> pending = [];
        try
        {
            var leader = ReadBlockBytes(first); pending.Add(leader);
            await handler.Started.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var waiter = ReadBlockBytes(second); pending.Add(waiter);
            await disk.MissBlocked.Task.WaitAsync(TimeSpan.FromSeconds(10));
            handler.Release.TrySetResult();
            await disk.Written.Task.WaitAsync(TimeSpan.FromSeconds(10));
            disk.AllowMiss.Set();
            Assert.Equal(data[..32], await leader.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(data[..32], await waiter.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Single(handler.Requests);
            Assert.Equal(lookups, disk.Reads);
            Assert.Equal(lookups, cache.GetStats().Misses);
            Assert.Equal(0, cache.GetStats().RamBytes);
            Assert.Equal(0, reads.Count);
        }
        finally
        {
            disk.AllowMiss.Set();
            await DrainBlockReads(handler, pending);
        }
    }

    [Fact]
    public async Task ConcurrentWideAndSparseFlightsKeepPrincipalAndVersionPinsSeparate()
    {
        byte[] data = BlockData(), changed = BlockData();
        changed[0] ^= 0xff;
        using var handler = new BlockGateHandler(data)
        {
            Respond = (request, _) => request.RequestUri!.Query.Contains("versionId=v2", StringComparison.Ordinal)
                ? ObjectResponse(request, changed, "v2") : ObjectResponse(request, data, "v1")
        };
        using var http = new HttpClient(handler);
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: LargeBlock, MaxMemoryBytes: 4 * LargeBlock));
        using var principalA = Files(http, options: Options() with { RemoteCache = cache, PrincipalScopeHash = "principal-a" });
        using var principalB = Files(http, options: Options() with { RemoteCache = cache, PrincipalScopeHash = "principal-b" });
        var reads = new IcebergS3BlockReads();
        using var wide = OpenBlockStream(principalA, cache, reads, data.Length, default);
        using var sparse = OpenBlockStream(principalB, cache, reads, data.Length, default, true);
        using var version = OpenBlockStream(principalA, cache, reads, data.Length, default, true, "v2");
        List<Task> pending = [];
        try
        {
            var a = ReadBlockBytes(wide); pending.Add(a);
            var b = ReadBlockBytes(sparse); pending.Add(b);
            var v2 = ReadBlockBytes(version); pending.Add(v2);
            await WaitForBlockReaders(reads, 3);
            await WaitForBlockCondition(() => handler.Requests.Count == 3);
            Assert.Equal(3, reads.Count);
            handler.Release.TrySetResult();
            Assert.Equal(data[..32], await a.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(data[..32], await b.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(changed[..32], await v2.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(0, reads.Count);
            Assert.Equal(LargeBlock + 2 * SmallBlock, cache.GetStats().BytesFromS3);
            Assert.True(cache.GetStats().RamBytes <= cache.Options.MaxMemoryBytes);
            Assert.All(handler.Requests, request => Assert.Equal(Tag, request.IfMatch));

            using var warmA = OpenBlockStream(principalA, cache, reads, data.Length, default, true);
            using var warmB = OpenBlockStream(principalB, cache, reads, data.Length, default, true);
            using var warmV2 = OpenBlockStream(principalA, cache, reads, data.Length, default, true, "v2");
            Assert.Equal(data[0], warmA.ReadByte());
            Assert.Equal(data[0], warmB.ReadByte());
            Assert.Equal(changed[0], warmV2.ReadByte());
            Assert.Equal(3, handler.Requests.Count);
        }
        finally { await DrainBlockReads(handler, pending); }
    }

    private static byte[] BlockData()
    {
        byte[] data = new byte[4 * LargeBlock + 17];
        new Random(629).NextBytes(data);
        return data;
    }

    private static Stream OpenBlockStream(IcebergS3FileIO storage, IcebergRemoteCache cache,
        IcebergS3BlockReads reads, long length, CancellationToken token, bool sparse = false, string version = "v1")
    {
        Stream Open() => new IcebergCachedS3Stream(storage, new(Location, length, Tag, version),
            cache, storage.StorageScope, LargeBlock, reads, token);
        return sparse ? IcebergCachedS3Stream.ForProjection(Open,
            ProjectionFile(length, new Dictionary<int, long> { [1] = 1024, [2] = LargeBlock }), new HashSet<int> { 1 })() : Open();
    }

    private static Task<byte[]> ReadBlockBytes(Stream stream) => Task.Factory.StartNew(() =>
    {
        byte[] data = new byte[32];
        stream.ReadExactly(data);
        return data;
    }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private static Task WaitForBlockReaders(IcebergS3BlockReads reads, int count) =>
        WaitForBlockCondition(() => reads.ReaderCount == count);

    private static async Task WaitForBlockCondition(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition()) await Task.Delay(1, deadline.Token);
    }

    private static async Task DrainBlockReads(BlockGateHandler handler, List<Task> pending)
    {
        handler.Release.TrySetResult();
        try { await Task.WhenAll(pending).WaitAsync(TimeSpan.FromSeconds(10)); }
        catch (Exception) { }
    }

    private sealed class BlockGateHandler(byte[] data) : HttpMessageHandler
    {
        private int active, peak, requests;
        internal readonly TaskCompletionSource Started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal readonly ConcurrentQueue<(long Offset, long Length, string IfMatch)> Requests = new();
        internal Func<HttpRequestMessage, int, HttpResponseMessage>? Respond { get; init; }
        internal int Active => Volatile.Read(ref active);
        internal int Peak => Volatile.Read(ref peak);

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            int index = Interlocked.Increment(ref requests) - 1;
            var range = request.Headers.Range!.Ranges.Single();
            Requests.Enqueue((range.From!.Value, range.To!.Value - range.From.Value + 1, request.Headers.IfMatch.Single().ToString()));
            int current = Interlocked.Increment(ref active), observed;
            do { observed = Volatile.Read(ref peak); }
            while (current > observed && Interlocked.CompareExchange(ref peak, current, observed) != observed);
            Started.TrySetResult();
            try
            {
                await Release.Task.WaitAsync(token);
                return Respond?.Invoke(request, index) ?? ObjectResponse(request, data, "v1");
            }
            finally { Interlocked.Decrement(ref active); }
        }
    }

    private sealed class BlockMissBackend : IIcebergDiskCacheBackend
    {
        private int reads;
        internal int Reads => Volatile.Read(ref reads);
        internal readonly TaskCompletionSource MissBlocked = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal readonly TaskCompletionSource Written = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal readonly ManualResetEventSlim AllowMiss = new();

        public bool TryRead(string key, out byte[] data)
        {
            if (Interlocked.Increment(ref reads) == 2)
            {
                MissBlocked.TrySetResult();
                if (!AllowMiss.Wait(TimeSpan.FromSeconds(10))) throw new TimeoutException("The coordinated cache miss was not released.");
            }
            data = null!;
            return false;
        }
        public void Write(string key, ReadOnlySpan<byte> data) => Written.TrySetResult();
        public void Remove(string key) { }
        public void Clear() { }
        public (int Entries, long Bytes, long MaxBytes) GetDiskStats() => (0, 0, 4096);
        public void Dispose() => AllowMiss.Dispose();
    }
}
