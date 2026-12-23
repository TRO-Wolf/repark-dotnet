using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.IO.S3;

public sealed partial class IcebergS3FileIOTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PersistentDiskSharesMultiFileProfilesAfterRamEvictionAndFullCacheReopen(bool wideFirst)
    {
        byte[] firstData = SessionData(151), secondData = SessionData(152);
        using var handler = new SessionGateHandler(new Dictionary<(string, string), byte[]>
        {
            [(Location, "v1")] = firstData, [(SecondLocation, "v1")] = secondData
        });
        using var http = new HttpClient(handler);
        var options = PersistentSessionCacheOptions();
        int coldRequests = wideFirst ? 16 : 18;
        long coldBytes = 2L * (LargeBlock + (wideFirst ? 0 : SmallBlock));
        IcebergCacheStats persisted;
        List<Task> pending = [];
        try
        {
            using (var cache = new IcebergRemoteCache(options))
            using (var storage = SessionFiles(http, PersistentSessionReadOptions(cache)))
            using (var session = Assert.IsAssignableFrom<IIcebergStreamReadSession>(IcebergReadSession.Create(storage)))
            {
                var firstOpen = SessionStreamFactory(session, Location, firstData.Length);
                var secondOpen = SessionStreamFactory(session, SecondLocation, secondData.Length);
                var firstSparse = SessionSparseFactory(firstOpen, Location, firstData.Length);
                var secondSparse = SessionSparseFactory(secondOpen, SecondLocation, secondData.Length);
                using var firstLeader = (wideFirst ? firstOpen : firstSparse)();
                using var firstWaiter = (wideFirst ? firstSparse : firstOpen)();
                using var secondLeader = (wideFirst ? secondOpen : secondSparse)();
                using var secondWaiter = (wideFirst ? secondSparse : secondOpen)();

                var a = TrackSessionRead(firstLeader, pending);
                await WaitForBlockCondition(() => handler.Gets.Count == 1);
                var b = TrackSessionRead(firstWaiter, pending);
                await WaitForBlockCondition(() => cache.GetStats().Misses == 3);
                var c = TrackSessionRead(secondLeader, pending);
                await WaitForBlockCondition(() => cache.GetStats().Misses == (wideFirst ? 4 : 5));
                var d = TrackSessionRead(secondWaiter, pending);
                // These are misses from the real SQLite/blob backend. All four readers
                // reach their exact/parent lookups before the first response can finish.
                await WaitForBlockCondition(() => cache.GetStats().Misses == 6);
                Assert.Single(handler.Gets);
                Assert.All(pending, task => Assert.False(task.IsCompleted));
                handler.Release.TrySetResult();

                Assert.Equal(firstData[..32], await a.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(firstData[..32], await b.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(secondData[..32], await c.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(secondData[..32], await d.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(coldRequests, handler.Gets.Count);
                Assert.Equal(coldBytes, cache.GetStats().BytesFromS3);

                using var pressure = secondOpen();
                foreach (int offset in new[] { LargeBlock, 2 * LargeBlock })
                {
                    pressure.Position = offset;
                    Assert.Equal(secondData[offset..(offset + 32)],
                        await TrackSessionRead(pressure, pending).WaitAsync(TimeSpan.FromSeconds(10)));
                }
                var beforeRevisit = cache.GetStats();
                Assert.True(beforeRevisit.Evictions > 0);
                Assert.Equal(coldRequests + 16, handler.Gets.Count);
                // A newly opened stream cannot retain the old stream's private block.
                // A disk hit proves that pressure removed the first wide block from RAM.
                using var revisit = firstOpen();
                Assert.Equal(firstData[..32], await TrackSessionRead(revisit, pending).WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(beforeRevisit.DiskHits + 1, cache.GetStats().DiskHits);
                using var warm = firstSparse();
                Assert.Equal(firstData[..32], await TrackSessionRead(warm, pending).WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(coldRequests + 16, handler.Gets.Count);
                persisted = cache.GetStats();
                Assert.Equal(coldBytes + 2L * LargeBlock, persisted.DiskBytes);
                Assert.Equal(wideFirst ? 4 : 6, persisted.DiskEntries);
                Assert.Equal(persisted.DiskBytes, persisted.BytesFromS3);
                Assert.True(persisted.RamBytes <= options.MaxMemoryBytes);
                Assert.True(persisted.DiskBytes <= options.MaxDiskBytes);
                Assert.Equal(new IcebergReadTransfer(firstData.Length + secondData.Length,
                    persisted.BytesFromS3, coldRequests + 16), ((IIcebergReadTransferStatistics)session).Transfer);
                Assert.Equal(0, storage.ReservedScratchBytes);
            }

            // Close the entire cache, including its SQLite connection, rather than merely
            // constructing another stream over a still-populated RAM cache.
            using var reopened = new IcebergRemoteCache(options);
            Assert.Equal(0, reopened.GetStats().RamEntries);
            Assert.Equal(0, reopened.GetStats().RamBytes);
            Assert.Equal(persisted.DiskEntries, reopened.GetStats().DiskEntries);
            using var reopenedStorage = SessionFiles(http, PersistentSessionReadOptions(reopened));
            using var reopenedSession = Assert.IsAssignableFrom<IIcebergStreamReadSession>(IcebergReadSession.Create(reopenedStorage));
            var reopenedFirst = SessionStreamFactory(reopenedSession, Location, firstData.Length);
            var reopenedSecond = SessionStreamFactory(reopenedSession, SecondLocation, secondData.Length);
            using var firstWide = reopenedFirst();
            using var firstNarrow = SessionSparseFactory(reopenedFirst, Location, firstData.Length)();
            using var secondWide = reopenedSecond();
            using var secondNarrow = SessionSparseFactory(reopenedSecond, SecondLocation, secondData.Length)();
            using var start = new Barrier(4);
            var reads = new[]
            {
                TrackPersistentSessionRead(firstWide, start, pending),
                TrackPersistentSessionRead(firstNarrow, start, pending),
                TrackPersistentSessionRead(secondWide, start, pending),
                TrackPersistentSessionRead(secondNarrow, start, pending)
            };
            byte[][] actual = await Task.WhenAll(reads).WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(firstData[..32], actual[0]);
            Assert.Equal(firstData[..32], actual[1]);
            Assert.Equal(secondData[..32], actual[2]);
            Assert.Equal(secondData[..32], actual[3]);
            var reopenedStats = reopened.GetStats();
            Assert.InRange(reopenedStats.DiskHits, 2, 4);
            Assert.Equal(0, reopenedStats.BytesFromS3);
            Assert.Equal(persisted.DiskBytes, reopenedStats.DiskBytes);
            Assert.Equal(persisted.DiskEntries, reopenedStats.DiskEntries);
            Assert.True(reopenedStats.RamBytes <= options.MaxMemoryBytes);
            Assert.Equal(new IcebergReadTransfer(firstData.Length + secondData.Length, 0, 0),
                ((IIcebergReadTransferStatistics)reopenedSession).Transfer);
            Assert.Equal(coldRequests + 16, handler.Gets.Count);
            Assert.Equal(4, handler.Heads.Count);
            Assert.Equal(1, handler.Peak);
            Assert.Equal(0, handler.Active);
            Assert.All(handler.Gets, request =>
            {
                Assert.Equal("v1", request.Version);
                Assert.Equal(Tag, request.IfMatch);
                Assert.Equal(SmallBlock, request.Length);
            });
            Assert.Equal(0, reopenedStorage.ReservedScratchBytes);
            AssertPersistentSessionScratchEmpty(options);
        }
        finally { await DrainSessionReads(handler, pending); }
    }

    [Fact]
    public async Task PersistentDiskRecoversOnlyCorruptPinnedFileAndSeparatesVersionsAndPrincipalsAfterReopen()
    {
        byte[] oldFirst = SessionData(161), oldSecond = SessionData(162);
        byte[] newFirst = SessionData(163), newSecond = SessionData(164);
        using var handler = new SessionGateHandler(new Dictionary<(string, string), byte[]>
        {
            [(Location, "v1")] = oldFirst, [(SecondLocation, "v1")] = oldSecond,
            [(Location, "v2")] = newFirst, [(SecondLocation, "v2")] = newSecond
        });
        using var http = new HttpClient(handler);
        var options = PersistentSessionCacheOptions();
        handler.Release.TrySetResult();
        string firstBlob;
        List<Task> pending = [];
        try
        {
            using (var cache = new IcebergRemoteCache(options))
            using (var storage = SessionFiles(http, PersistentSessionReadOptions(cache)))
            using (var session = Assert.IsAssignableFrom<IIcebergStreamReadSession>(IcebergReadSession.Create(storage)))
            {
                var firstOpen = SessionStreamFactory(session, Location, oldFirst.Length);
                var secondOpen = SessionStreamFactory(session, SecondLocation, oldSecond.Length);
                using var first = firstOpen();
                Assert.Equal(oldFirst[..32], await TrackSessionRead(first, pending).WaitAsync(TimeSpan.FromSeconds(10)));
                firstBlob = Assert.Single(Directory.EnumerateFiles(options.DiskDirectory!, "*.bin", SearchOption.AllDirectories));
                using var second = secondOpen();
                Assert.Equal(oldSecond[..32], await TrackSessionRead(second, pending).WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(2, cache.GetStats().DiskEntries);
                Assert.Equal(2L * LargeBlock, cache.GetStats().DiskBytes);
                Assert.Equal(16, handler.Gets.Count);
            }

            // Keep the size intact so recovery must validate content, not only length.
            byte[] corrupt = File.ReadAllBytes(firstBlob);
            corrupt[0] ^= 0xff;
            File.WriteAllBytes(firstBlob, corrupt);

            using var reopened = new IcebergRemoteCache(options);
            Assert.Equal(0, reopened.GetStats().RamBytes);
            Assert.Equal(2, reopened.GetStats().DiskEntries);
            using var principalA = SessionFiles(http, PersistentSessionReadOptions(reopened));
            using var principalB = SessionFiles(http, PersistentSessionReadOptions(reopened, "principal-b"));
            using var historical = Assert.IsAssignableFrom<IIcebergStreamReadSession>(IcebergReadSession.Create(principalA));
            var oldFirstOpen = SessionStreamFactory(historical, Location, oldFirst.Length);
            var oldSecondOpen = SessionStreamFactory(historical, SecondLocation, oldSecond.Length);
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
            // Heads have equal lengths and ETags. v2 cannot borrow persisted v1 wide
            // blocks, and principal B cannot borrow principal A's newly persisted v2.
            Assert.Equal(20, handler.Gets.Count);
            Assert.Equal(0, reopened.GetStats().DiskHits);
            Assert.Equal(4L * SmallBlock, reopened.GetStats().BytesFromS3);

            using var pressure = currentSecond();
            foreach (int offset in new[] { LargeBlock, 2 * LargeBlock })
            {
                pressure.Position = offset;
                Assert.Equal(newSecond[offset..(offset + 32)],
                    await TrackSessionRead(pressure, pending).WaitAsync(TimeSpan.FromSeconds(10)));
            }
            Assert.True(reopened.GetStats().Evictions > 0);
            int beforeRecovery = handler.Gets.Count;
            Assert.Equal(36, beforeRecovery);
            foreach (var (open, data) in new[] { (oldFirstOpen, oldFirst), (oldSecondOpen, oldSecond) })
            {
                using var recovered = open();
                Assert.Equal(data[..32], await TrackSessionRead(recovered, pending).WaitAsync(TimeSpan.FromSeconds(10)));
            }
            var recoveredStats = reopened.GetStats();
            Assert.Equal(44, handler.Gets.Count);
            Assert.All(handler.Gets.Skip(beforeRecovery), request =>
            {
                Assert.Equal(Location, request.Location);
                Assert.Equal("v1", request.Version);
            });
            Assert.Equal(8, handler.Heads.Count);
            Assert.Equal(1, recoveredStats.DiskHits);
            Assert.Equal(LargeBlock, recoveredStats.BytesFromDisk);
            Assert.Equal(3L * LargeBlock + 4L * SmallBlock, recoveredStats.BytesFromS3);
            Assert.Equal(8, recoveredStats.DiskEntries);
            Assert.Equal(4L * LargeBlock + 4L * SmallBlock, recoveredStats.DiskBytes);
            Assert.Equal(oldFirst[..LargeBlock], File.ReadAllBytes(firstBlob));
            Assert.True(recoveredStats.RamBytes <= options.MaxMemoryBytes);
            Assert.True(recoveredStats.DiskBytes <= options.MaxDiskBytes);
            Assert.All(handler.Gets, request =>
            {
                Assert.Equal(Tag, request.IfMatch);
                Assert.Equal(SmallBlock, request.Length);
            });
            Assert.Equal(1, handler.Peak);
            Assert.Equal(0, handler.Active);
            Assert.Equal(0, principalA.ReservedScratchBytes);
            Assert.Equal(0, principalB.ReservedScratchBytes);
            AssertPersistentSessionScratchEmpty(options);
        }
        finally { await DrainSessionReads(handler, pending); }
    }

    private IcebergRemoteCacheOptions PersistentSessionCacheOptions() => new(
        Enabled: true, BlockSizeBytes: LargeBlock, MaxMemoryBytes: 2L * (LargeBlock + 64),
        DiskDirectory: Path.Combine(scratch, "blocks"), MaxDiskBytes: 16L * LargeBlock,
        ValidationMode: IcebergCacheValidationMode.ETag);

    private IcebergS3ReadOptions PersistentSessionReadOptions(IcebergRemoteCache cache, string principal = "principal-a") =>
        new(Path.Combine(scratch, "staging"))
        {
            RemoteCache = cache, PrincipalScopeHash = principal, MaxRangeBytes = SmallBlock,
            MaxConcurrentRequests = 1, MaxRetries = 0
        };

    private void AssertPersistentSessionScratchEmpty(IcebergRemoteCacheOptions options)
    {
        Assert.False(Directory.Exists(Path.Combine(scratch, "staging")));
        Assert.Empty(Directory.EnumerateFiles(options.DiskDirectory!, "*.tmp", SearchOption.AllDirectories));
    }

    private static Task<byte[]> TrackPersistentSessionRead(Stream stream, Barrier start, List<Task> pending)
    {
        var read = Task.Factory.StartNew(() =>
        {
            Assert.True(start.SignalAndWait(TimeSpan.FromSeconds(10)));
            byte[] bytes = new byte[32];
            stream.ReadExactly(bytes);
            return bytes;
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        pending.Add(read);
        return read;
    }
}
