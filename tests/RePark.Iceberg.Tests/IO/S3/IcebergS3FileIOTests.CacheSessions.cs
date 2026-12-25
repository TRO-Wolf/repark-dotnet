using System.Collections.Concurrent;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.IO.S3;

public sealed partial class IcebergS3FileIOTests
{
    private const string SecondLocation = "s3://fixture-bucket/allowed/b.parquet";
    private const string ThirdLocation = "s3://fixture-bucket/allowed/c.parquet";

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReadSessionSharesMultiFileFlightsUnderRequestLimitsAndEviction(bool wideFirst)
    {
        byte[] firstData = SessionData(123), secondData = SessionData(456);
        using var handler = new SessionGateHandler(new Dictionary<(string, string), byte[]>
        {
            [(Location, "v1")] = firstData, [(SecondLocation, "v1")] = secondData
        });
        using var http = new HttpClient(handler);
        // Admission includes an entry overhead and limits each entry to half the budget.
        long budget = 2L * (LargeBlock + 64);
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: LargeBlock, MaxMemoryBytes: budget));
        var misses = new SessionMissBackend();
        cache.AttachDiskBackend(misses);
        using var storage = SessionFiles(http, Options() with
        {
            RemoteCache = cache, MaxRangeBytes = SmallBlock, MaxConcurrentRequests = 1
        });
        using var session = Assert.IsAssignableFrom<IIcebergStreamReadSession>(IcebergReadSession.Create(storage));
        // Opening factories is single-consumer work. Only the independent streams read in parallel.
        var firstOpen = SessionStreamFactory(session, Location, firstData.Length);
        var secondOpen = SessionStreamFactory(session, SecondLocation, secondData.Length);
        var firstSparse = SessionSparseFactory(firstOpen, Location, firstData.Length);
        var secondSparse = SessionSparseFactory(secondOpen, SecondLocation, secondData.Length);
        using var firstLeader = (wideFirst ? firstOpen : firstSparse)();
        using var firstWaiter = (wideFirst ? firstSparse : firstOpen)();
        using var secondLeader = (wideFirst ? secondOpen : secondSparse)();
        using var secondWaiter = (wideFirst ? secondSparse : secondOpen)();
        List<Task> pending = [];
        try
        {
            var a = TrackSessionRead(firstLeader, pending);
            await WaitForBlockCondition(() => handler.Gets.Count == 1);
            var b = TrackSessionRead(firstWaiter, pending);
            await WaitForBlockCondition(() => misses.Reads == 3);
            var c = TrackSessionRead(secondLeader, pending);
            await WaitForBlockCondition(() => misses.Reads == (wideFirst ? 4 : 5));
            var d = TrackSessionRead(secondWaiter, pending);
            // Each narrow stream misses its own layout and the wide parent. These lookups
            // occur under the flight gate, so completion cannot overtake a joining reader.
            await WaitForBlockCondition(() => misses.Reads == 6);
            Assert.Single(handler.Gets);
            Assert.All(pending, task => Assert.False(task.IsCompleted));

            handler.Release.TrySetResult();
            Assert.Equal(firstData[..32], await a.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(firstData[..32], await b.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(secondData[..32], await c.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(secondData[..32], await d.WaitAsync(TimeSpan.FromSeconds(10)));
            int coldRequests = wideFirst ? 16 : 18;
            long coldBytes = 2L * (LargeBlock + (wideFirst ? 0 : SmallBlock));
            Assert.Equal(coldRequests, handler.Gets.Count);
            Assert.Equal(coldBytes, cache.GetStats().BytesFromS3);

            // Two different wide blocks fill the budget and evict the first file's block,
            // regardless of which cold transfer finished last. The observer never stores bytes.
            using var pressure = secondOpen();
            foreach (int offset in new[] { LargeBlock, 2 * LargeBlock })
            {
                pressure.Position = offset;
                Assert.Equal(secondData[offset..(offset + 32)],
                    await TrackSessionRead(pressure, pending).WaitAsync(TimeSpan.FromSeconds(10)));
            }
            using var revisit = firstOpen();
            Assert.Equal(firstData[..32], await TrackSessionRead(revisit, pending).WaitAsync(TimeSpan.FromSeconds(10)));
            int expectedRequests = coldRequests + 24;
            Assert.Equal(expectedRequests, handler.Gets.Count);
            using var warm = firstSparse();
            Assert.Equal(firstData[..32], await TrackSessionRead(warm, pending).WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(expectedRequests, handler.Gets.Count);
            Assert.Equal(2, handler.Heads.Count);
            Assert.Equal(1, handler.Peak);
            Assert.Equal(0, handler.Active);
            Assert.All(handler.Gets, request =>
            {
                Assert.Equal("v1", request.Version);
                Assert.Equal(Tag, request.IfMatch);
                Assert.Equal(SmallBlock, request.Length);
            });
            var stats = cache.GetStats();
            Assert.Equal(coldBytes + 3L * LargeBlock, stats.BytesFromS3);
            Assert.Equal(budget, stats.RamBytes);
            Assert.Equal(2, stats.RamEntries);
            Assert.True(stats.Evictions > 0);
            Assert.Equal(new IcebergReadTransfer(firstData.Length + secondData.Length,
                stats.BytesFromS3, expectedRequests), ((IIcebergReadTransferStatistics)session).Transfer);
            Assert.Equal(0, storage.ReservedScratchBytes);
            Assert.False(Directory.Exists(scratch));
        }
        finally { await DrainSessionReads(handler, pending); }
    }

    [Fact]
    public async Task ReadSessionsRecoverHistoricalMultiFilePinsAfterEvictionAndKeepPrincipalsSeparate()
    {
        byte[] oldFirst = SessionData(10), oldSecond = SessionData(20);
        byte[] newFirst = SessionData(30), newSecond = SessionData(40);
        using var handler = new SessionGateHandler(new Dictionary<(string, string), byte[]>
        {
            [(Location, "v1")] = oldFirst, [(SecondLocation, "v1")] = oldSecond,
            [(Location, "v2")] = newFirst, [(SecondLocation, "v2")] = newSecond
        });
        using var http = new HttpClient(handler);
        long budget = 2L * (LargeBlock + 64);
        // New sessions inspect the current head; existing sessions retain their captured identities.
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: LargeBlock,
            MaxMemoryBytes: budget, ValidationMode: IcebergCacheValidationMode.ETag));
        using var principalA = SessionFiles(http, Options() with
        {
            RemoteCache = cache, PrincipalScopeHash = "principal-a", MaxRangeBytes = SmallBlock, MaxConcurrentRequests = 1
        });
        using var principalB = SessionFiles(http, Options() with
        {
            RemoteCache = cache, PrincipalScopeHash = "principal-b", MaxRangeBytes = SmallBlock, MaxConcurrentRequests = 1
        });
        using var historical = Assert.IsAssignableFrom<IIcebergStreamReadSession>(IcebergReadSession.Create(principalA));
        var oldFirstOpen = SessionStreamFactory(historical, Location, oldFirst.Length);
        var oldSecondOpen = SessionStreamFactory(historical, SecondLocation, oldSecond.Length);
        using var first = oldFirstOpen();
        using var second = oldSecondOpen();
        List<Task> pending = [];
        try
        {
            var a = TrackSessionRead(first, pending);
            await WaitForBlockCondition(() => handler.Gets.Count == 1);
            var b = TrackSessionRead(second, pending);
            handler.Release.TrySetResult();
            Assert.Equal(oldFirst[..32], await a.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(oldSecond[..32], await b.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(16, handler.Gets.Count);

            handler.SetHead(Location, "v2");
            handler.SetHead(SecondLocation, "v2");
            using var current = Assert.IsAssignableFrom<IIcebergStreamReadSession>(IcebergReadSession.Create(principalA));
            using var otherPrincipal = Assert.IsAssignableFrom<IIcebergStreamReadSession>(IcebergReadSession.Create(principalB));
            var currentFirst = SessionStreamFactory(current, Location, newFirst.Length);
            var currentSecond = SessionStreamFactory(current, SecondLocation, newSecond.Length);
            var otherFirst = SessionStreamFactory(otherPrincipal, Location, newFirst.Length);
            var otherSecond = SessionStreamFactory(otherPrincipal, SecondLocation, newSecond.Length);
            foreach (var (open, location, data) in new[]
            {
                (currentFirst, Location, newFirst), (currentSecond, SecondLocation, newSecond),
                (otherFirst, Location, newFirst), (otherSecond, SecondLocation, newSecond)
            })
            {
                using var sparse = SessionSparseFactory(open, location, data.Length)();
                Assert.Equal(data[..32], await TrackSessionRead(sparse, pending).WaitAsync(TimeSpan.FromSeconds(10)));
            }
            // Identical ETags and lengths cannot let a new version borrow an old wide block,
            // or let the second principal borrow the first principal's narrow blocks.
            Assert.Equal(20, handler.Gets.Count);
            Assert.Equal(4, handler.Gets.Count(request => request.Version == "v2"));
            Assert.Equal(6, handler.Heads.Count);

            using var pressure = currentSecond();
            foreach (int offset in new[] { LargeBlock, 2 * LargeBlock })
            {
                pressure.Position = offset;
                Assert.Equal(newSecond[offset..(offset + 32)],
                    await TrackSessionRead(pressure, pending).WaitAsync(TimeSpan.FromSeconds(10)));
            }
            int beforeRecovery = handler.Gets.Count;
            Assert.Equal(36, beforeRecovery);
            foreach (var (open, data) in new[] { (oldFirstOpen, oldFirst), (oldSecondOpen, oldSecond) })
            {
                using var recovered = open();
                Assert.Equal(data[..32], await TrackSessionRead(recovered, pending).WaitAsync(TimeSpan.FromSeconds(10)));
            }
            Assert.Equal(52, handler.Gets.Count);
            Assert.All(handler.Gets.Skip(beforeRecovery), request => Assert.Equal("v1", request.Version));
            Assert.Equal(6, handler.Heads.Count);
            Assert.All(handler.Gets, request =>
            {
                Assert.Equal(Tag, request.IfMatch);
                Assert.Equal(SmallBlock, request.Length);
            });
            var stats = cache.GetStats();
            Assert.Equal(6L * LargeBlock + 4L * SmallBlock, stats.BytesFromS3);
            Assert.Equal(budget, stats.RamBytes);
            Assert.True(stats.Evictions > 0);
            Assert.Equal(1, handler.Peak);
            Assert.Equal(0, handler.Active);
            Assert.Equal(0, principalA.ReservedScratchBytes);
            Assert.Equal(0, principalB.ReservedScratchBytes);
            Assert.False(Directory.Exists(scratch));
        }
        finally { await DrainSessionReads(handler, pending); }
    }

    [Fact]
    public async Task ReadSessionCancellationDrainsAQueuedFileAndPreservesAnotherFilesSharedFlight()
    {
        byte[] firstData = SessionData(71), secondData = SessionData(72), thirdData = SessionData(73);
        using var handler = new SessionGateHandler(new Dictionary<(string, string), byte[]>
        {
            [(Location, "v1")] = firstData, [(SecondLocation, "v1")] = secondData, [(ThirdLocation, "v1")] = thirdData
        });
        using var http = new HttpClient(handler);
        using var cache = new IcebergRemoteCache(new(Enabled: true, BlockSizeBytes: SmallBlock, MaxMemoryBytes: 8L * SmallBlock));
        var misses = new SessionMissBackend();
        cache.AttachDiskBackend(misses);
        using var storage = SessionFiles(http, Options() with { RemoteCache = cache, MaxConcurrentRequests = 1 });
        using var session = Assert.IsAssignableFrom<IIcebergStreamReadSession>(IcebergReadSession.Create(storage));
        using var leaderStop = new CancellationTokenSource();
        using var queuedStop = new CancellationTokenSource();
        var leaderOpen = SessionStreamFactory(session, Location, firstData.Length, leaderStop.Token);
        var waiterOpen = SessionStreamFactory(session, Location, firstData.Length);
        var queuedOpen = SessionStreamFactory(session, SecondLocation, secondData.Length, queuedStop.Token);
        var survivorOpen = SessionStreamFactory(session, ThirdLocation, thirdData.Length);
        using var leader = leaderOpen();
        using var waiter = waiterOpen();
        using var queued = queuedOpen();
        using var survivor = survivorOpen();
        List<Task> pending = [];
        try
        {
            var active = TrackSessionRead(leader, pending);
            await WaitForBlockCondition(() => handler.Gets.Count == 1);
            var shared = TrackSessionRead(waiter, pending);
            await WaitForBlockCondition(() => misses.Reads == 2);
            leaderStop.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await active.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.False(shared.IsCompleted);
            Assert.Equal(0, leader.Position);

            var cancelled = TrackSessionRead(queued, pending);
            var healthy = TrackSessionRead(survivor, pending);
            await WaitForBlockCondition(() => misses.Reads == 4);
            queuedStop.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await cancelled.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(0, queued.Position);
            Assert.False(shared.IsCompleted);
            Assert.False(healthy.IsCompleted);
            Assert.Single(handler.Gets);
            Assert.Equal(1, handler.Active);
            Assert.Equal(0, cache.GetStats().BytesFromS3);

            handler.Release.TrySetResult();
            Assert.Equal(firstData[..32], await shared.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(thirdData[..32], await healthy.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(2, handler.Gets.Count);
            Assert.DoesNotContain(handler.Gets, request => request.Location == SecondLocation);
            Assert.Equal(2L * SmallBlock, cache.GetStats().BytesFromS3);

            var retryOpen = SessionStreamFactory(session, SecondLocation, secondData.Length);
            using var retry = retryOpen();
            Assert.Equal(secondData[..32], await TrackSessionRead(retry, pending).WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(3, handler.Gets.Count);
            Assert.Equal(3, handler.Heads.Count);
            Assert.Equal(3L * SmallBlock, cache.GetStats().BytesFromS3);
            Assert.Equal(1, handler.Peak);
            Assert.Equal(0, handler.Active);
            Assert.True(cache.GetStats().RamBytes <= cache.Options.MaxMemoryBytes);
            Assert.Equal(0, storage.ReservedScratchBytes);
            Assert.False(Directory.Exists(scratch));
        }
        finally
        {
            leaderStop.Cancel(); queuedStop.Cancel();
            await DrainSessionReads(handler, pending);
        }
    }

    private IcebergS3FileIO SessionFiles(HttpClient http, IcebergS3ReadOptions options) =>
        new(http, new Uri("http://127.0.0.1:1/"), "us-east-1",
            [new("fixture-bucket", "allowed/")], new Provider(), options);

    private static byte[] SessionData(int seed)
    {
        byte[] data = new byte[4 * LargeBlock + 17];
        new Random(seed).NextBytes(data);
        return data;
    }

    private static Func<Stream> SessionStreamFactory(IIcebergStreamReadSession session, string location,
        long length, CancellationToken token = default)
    {
        Assert.True(session.TryOpenCachedStream(location, length, out var open, token));
        return open;
    }

    private static Func<Stream> SessionSparseFactory(Func<Stream> open, string location, long length) =>
        IcebergCachedS3Stream.ForProjection(open,
            ProjectionFile(length, new Dictionary<int, long> { [1] = 1024, [2] = LargeBlock }) with { FilePath = location },
            new HashSet<int> { 1 });

    private static Task<byte[]> TrackSessionRead(Stream stream, List<Task> pending)
    {
        var read = ReadBlockBytes(stream);
        pending.Add(read);
        return read;
    }

    private static async Task DrainSessionReads(SessionGateHandler handler, List<Task> pending)
    {
        handler.Release.TrySetResult();
        try { await Task.WhenAll(pending).WaitAsync(TimeSpan.FromSeconds(10)); }
        catch (Exception) { }
    }

    private sealed class SessionGateHandler(IReadOnlyDictionary<(string Location, string Version), byte[]> objects) : HttpMessageHandler
    {
        private readonly ConcurrentDictionary<string, string> heads = new(
            objects.Keys.Select(key => key.Location).Distinct(StringComparer.Ordinal)
                .Select(location => new KeyValuePair<string, string>(location, "v1")), StringComparer.Ordinal);
        private int active, peak;
        internal readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal readonly ConcurrentQueue<(string Location, string Version)> Heads = new();
        internal readonly ConcurrentQueue<(string Location, string Version, long Offset, long Length, string IfMatch)> Gets = new();
        internal int Active => Volatile.Read(ref active);
        internal int Peak => Volatile.Read(ref peak);
        internal void SetHead(string location, string version) => heads[location] = version;

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            Assert.True(request.RequestUri!.IsLoopback);
            string location = "s3://" + request.RequestUri.AbsolutePath.TrimStart('/');
            if (request.Method == HttpMethod.Head)
            {
                string head = heads[location];
                Heads.Enqueue((location, head));
                return ObjectResponse(request, objects[(location, head)], head);
            }
            Assert.Equal(HttpMethod.Get, request.Method);
            Assert.StartsWith("?versionId=", request.RequestUri.Query, StringComparison.Ordinal);
            string version = Uri.UnescapeDataString(request.RequestUri.Query["?versionId=".Length..]);
            var range = request.Headers.Range!.Ranges.Single();
            Gets.Enqueue((location, version, range.From!.Value, range.To!.Value - range.From.Value + 1,
                request.Headers.IfMatch.Single().ToString()));
            int current = Interlocked.Increment(ref active), observed;
            do { observed = Volatile.Read(ref peak); }
            while (current > observed && Interlocked.CompareExchange(ref peak, current, observed) != observed);
            try
            {
                await Release.Task.WaitAsync(token);
                return ObjectResponse(request, objects[(location, version)], version);
            }
            finally { Interlocked.Decrement(ref active); }
        }
    }

    private sealed class SessionMissBackend : IIcebergDiskCacheBackend
    {
        private int reads;
        internal int Reads => Volatile.Read(ref reads);
        public bool TryRead(string key, out byte[] data)
        {
            Interlocked.Increment(ref reads);
            data = null!;
            return false;
        }
        public void Write(string key, ReadOnlySpan<byte> data) { }
        public void Remove(string key) { }
        public void Clear() { }
        public (int Entries, long Bytes, long MaxBytes) GetDiskStats() => (0, 0, 4096);
        public void Dispose() { }
    }
}
