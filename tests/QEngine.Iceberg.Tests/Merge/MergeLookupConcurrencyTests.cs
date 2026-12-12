using Xunit;

namespace QEngine.Iceberg.Tests.Merge;

public sealed partial class MergeLookupTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ConcurrentLookupFencePublicationAndCleanupObserveOneConsistentState(bool noop)
    {
        for (int iteration = 0; iteration < 4; iteration++)
        {
            // Data(false) models one inserted row into an empty target. Give every race a fresh
            // target so a prior writer win cannot invalidate the next attempt's synthetic counts.
            string[] identifier = ["db", "race_" + iteration];
            var first = await Create(identifier);
            var request = Request(first) with { Identifier = identifier };
            catalog.ReserveMergeOperation(identifier, request.OperationId, first.TableUuid);
            using var staged = new ManualResetEventSlim();
            using var race = new ManualResetEventSlim();
            var writer = Task.Run(async () =>
            {
                try
                {
                    return await Merge(request, (_, directory, _) =>
                    {
                        var data = Data(directory, noop);
                        staged.Set();
                        if (!race.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
                        return data;
                    });
                }
                catch (IcebergCommitUnknownException) { return null; }
            });
            var replacement = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
            Task<IcebergMergeFenceResult>? fencer = null;
            Task<IcebergMergeLookupResult[]>? lookup = null;
            try
            {
                Assert.True(staged.Wait(TimeSpan.FromSeconds(10)));
                Assert.Equal("reserved", Observe(request.OperationId, first.TableUuid, identifier, replacement).Status);
                fencer = Task.Run(() =>
                {
                    if (!race.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
                    return replacement.FenceMergeUnacknowledged(identifier, request.OperationId, first.TableUuid);
                });
                lookup = Task.Run(() =>
                {
                    if (!race.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
                    // Other participants intentionally mutate catalog/staging during these reads;
                    // byte hashes are asserted around the stable observations before and after.
                    return Enumerable.Range(0, 8).Select(_ => replacement.LookupMergeOperation(identifier,
                        request.OperationId, first.TableUuid)).ToArray();
                });
            }
            finally
            {
                race.Set();
                await Task.WhenAll(new Task?[] { writer, fencer, lookup }.OfType<Task>());
            }
            var fence = await fencer!;
            var observations = await lookup!;
            var written = await writer;
            Assert.Equal(fence.Status == "already-committed", written is not null);
            foreach (var observation in observations)
            {
                Assert.Equal(request.OperationId, observation.OperationId);
                Assert.Equal(first.TableUuid, observation.TableUuid);
                Assert.Contains(observation.Status, new[] { "reserved", "fenced", "committed" });
                Assert.Equal(observation.Status == "committed", observation.Receipt is not null);
                if (observation.Receipt is not null)
                    Assert.Equal(written! with { Replayed = true }, observation.Receipt);
                if (written is null) Assert.NotEqual("committed", observation.Status);
                else Assert.NotEqual("fenced", observation.Status);
            }
            var final = Observe(request.OperationId, first.TableUuid, identifier, replacement);
            Assert.Equal(written is null ? "fenced" : "committed", final.Status);
            if (written is not null) Assert.Equal(written with { Replayed = true }, final.Receipt);
            Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task OrderedFenceAndPublicationBothProduceTheirExpectedLookupState(bool noop, bool fenceFirst)
    {
        for (int iteration = 0; iteration < 4; iteration++)
        {
            string[] identifier = ["db", "ordered_" + iteration];
            var first = await Create(identifier);
            var request = Request(first) with { Identifier = identifier };
            catalog.ReserveMergeOperation(identifier, request.OperationId, first.TableUuid);
            using var staged = new ManualResetEventSlim();
            using var release = new ManualResetEventSlim();
            var writer = Task.Run(async () =>
            {
                try
                {
                    return await Merge(request, (_, directory, _) =>
                    {
                        var data = Data(directory, noop);
                        staged.Set();
                        if (!release.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
                        return data;
                    });
                }
                catch (IcebergCommitUnknownException) { return null; }
            });
            var replacement = IcebergLocalCatalog.OpenForRecovery(root, ["db"]);
            try
            {
                Assert.True(staged.Wait(TimeSpan.FromSeconds(10)));
                Assert.Equal("reserved", Observe(request.OperationId, first.TableUuid, identifier, replacement).Status);
                if (fenceFirst)
                {
                    Assert.Equal("fenced", replacement.FenceMergeUnacknowledged(identifier,
                        request.OperationId, first.TableUuid).Status);
                    Assert.Equal("fenced", Observe(request.OperationId, first.TableUuid, identifier, replacement).Status);
                }
            }
            finally { release.Set(); await writer; }
            var written = await writer;
            Assert.Equal(!fenceFirst, written is not null);
            var final = Observe(request.OperationId, first.TableUuid, identifier, replacement);
            Assert.Equal(fenceFirst ? "fenced" : "committed", final.Status);
            Assert.Equal(fenceFirst ? "already-fenced" : "already-committed",
                replacement.FenceMergeUnacknowledged(identifier, request.OperationId, first.TableUuid).Status);
            if (written is not null) Assert.Equal(written with { Replayed = true }, final.Receipt);
            Assert.False(Directory.Exists(Path.Combine(root, IcebergMergeStaging.DirectoryName)));
        }
    }
}
