using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed partial class WriteStagingTests
{
    [Theory]
    [InlineData(IcebergWriteMode.Create, true)]
    [InlineData(IcebergWriteMode.Create, false)]
    [InlineData(IcebergWriteMode.CreateEmpty, true)]
    [InlineData(IcebergWriteMode.CreateEmpty, false)]
    public async Task CompetingCreatorsKeepTheirOwnProvisionalRoot(IcebergWriteMode mode, bool duplicate)
    {
        var observer = new IcebergLocalCatalog(root);
        Assert.Equal(new IcebergCreationInventory(false, 0), observer.InspectCreation(Name));
        var request = new IcebergWriteRequest(Name, mode, Guid.NewGuid(), Schema);
        var other = duplicate ? request : request with { OperationId = Guid.NewGuid() };
        IcebergWriteReceipt? winner = null;
        string? loserRoot = null, winnerRoot = null;
        IcebergStagedData Output(string path) => mode == IcebergWriteMode.Create ? Stage(path) : new([], Digest);

        var first = catalog.WriteAsync(request, (_, directory, token) =>
        {
            loserRoot = Directory.GetParent(directory)!.Parent!.FullName;
            Assert.Equal(new IcebergCreationInventory(false, 1), observer.InspectCreation(Name));
            Assert.Equal(new IcebergCreationInventory(false, 0), observer.InspectCreation(["db", "other"]));
            Assert.Equal(new IcebergCreationInventory(false, 0), observer.InspectCreation(["other", Name[1]]));
            Assert.Equal(new IcebergCreationInventory(false, 0), new IcebergLocalCatalog(root, "other").InspectCreation(Name));
            Assert.Empty(observer.ListTables("db"));
            string uuid;
            using (var db = Open())
            using (var sql = db.CreateCommand())
            {
                sql.CommandText = "SELECT attempt_id,operation_id,table_uuid FROM qengine_iceberg_create_staging";
                using var rows = sql.ExecuteReader();
                Assert.True(rows.Read());
                string suffix = Guid.Parse(rows.GetString(0)).ToString("N");
                Assert.Equal(Name[1] + "-" + suffix, Path.GetFileName(loserRoot));
                Assert.Equal(suffix, Path.GetFileName(directory));
                Assert.Equal(request.OperationId.ToString("D"), rows.GetString(1));
                uuid = rows.GetString(2);
                Assert.False(rows.Read());
            }
            var staged = Output(directory);
            bool hasData = mode == IcebergWriteMode.Create;
            var active = new IcebergCreationStagingInventory(request.OperationId, false, 1, 0, hasData ? 0 : 1,
                hasData ? 1 : 0, hasData ? 1 : 0, hasData ? 4 : 0);
            Assert.Equal(active, observer.InspectCreationStaging(Name, request.OperationId));
            winner = IcebergLocalCatalog.OpenForRecovery(root, ["db"]).WriteAsync(other, (_, path, _) =>
            {
                winnerRoot = Directory.GetParent(path)!.Parent!.FullName;
                Assert.NotEqual(loserRoot, winnerRoot);
                Assert.Equal(new IcebergCreationInventory(false, 2), observer.InspectCreation(Name));
                Assert.Equal(duplicate
                    ? active with { RegisteredAttempts = 2, EmptyDirectories = active.EmptyDirectories + 1 }
                    : active, observer.InspectCreationStaging(Name, request.OperationId));
                return Output(path);
            }, token).GetAwaiter().GetResult();
            Assert.NotEqual(uuid, winner.TableUuid);
            Assert.False(winner.Replayed);
            Assert.Equal(active with { TableExists = true }, observer.InspectCreationStaging(Name, request.OperationId));
            Assert.Equal(new IcebergCreationInventory(true, 1), observer.InspectCreation(Name));
            Assert.Equal(new IcebergCatalogActivity(0, 0, 0, 0, 0), observer.InspectMetadataAsync(Name).GetAwaiter().GetResult().Activity);
            return staged;
        });
        if (duplicate)
        {
            var replay = await first;
            Assert.Equal(winner! with { Replayed = true }, replay);
        }
        else
        {
            await Assert.ThrowsAsync<IcebergConflictException>(() => first);
            Assert.Null(catalog.Reconcile(Name, request.OperationId));
        }
        Assert.IsType<IcebergWriteReceipt>(winner);
        Assert.Equal(winner!.TableUuid, (await observer.LoadTableAsync(Name)).Metadata.TableUuid);
        Assert.False(Directory.Exists(loserRoot));
        Assert.True(Directory.Exists(winnerRoot));
        Assert.Equal(0, observer.InspectCreationStaging(Name, request.OperationId).RegisteredAttempts);
        Assert.Equal(new IcebergCreationInventory(true, 0), observer.InspectCreation(Name));
    }

    [Fact]
    public async Task SkippedCreateRetirementRollsBackPointerAndReceiptWithoutHidingFailedAttempt()
    {
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Create, Guid.NewGuid(), Schema);
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(request, (_, directory, _) =>
        {
            Execute("CREATE TRIGGER refuse BEFORE DELETE ON qengine_iceberg_create_staging BEGIN SELECT RAISE(IGNORE); END");
            return Stage(directory);
        }));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
        var observer = new IcebergLocalCatalog(root);
        Assert.Equal(new IcebergCreationInventory(false, 1), observer.InspectCreation(Name));
        Assert.Empty(Directory.GetDirectories(Path.Combine(catalog.Files.Warehouse, Name[0])));
        Execute("DROP TRIGGER refuse");
        var result = await catalog.WriteAsync(request, (_, directory, _) =>
        {
            Assert.Equal(new IcebergCreationInventory(false, 2), observer.InspectCreation(Name));
            return Stage(directory);
        });
        Assert.False(result.Replayed);
        Assert.Equal(new IcebergCreationInventory(true, 1), observer.InspectCreation(Name));
        Execute("CREATE TRIGGER refuse BEFORE INSERT ON qengine_iceberg_create_staging BEGIN SELECT RAISE(IGNORE); END");
        var replay = await catalog.WriteAsync(request, (_, _, _, _) => throw new InvalidOperationException(),
            default, (_, _, _) => Digest);
        Assert.Equal(result with { Replayed = true }, replay);
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.WriteAsync(
            request with { Identifier = ["db", "another"], OperationId = Guid.NewGuid() },
            (_, _, _) => throw new InvalidOperationException("Unregistered creation reached staging.")));
        Assert.Equal(new IcebergCreationInventory(true, 1), observer.InspectCreation(Name));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CancelledCreationPreservesUnexpectedFilesAndOnlyRetiresAfterCleanup(bool foreignFile)
    {
        var request = new IcebergWriteRequest(Name, IcebergWriteMode.Create, Guid.NewGuid(), Schema);
        string? extra = null;
        using var stop = new CancellationTokenSource();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => catalog.WriteAsync(request, (_, directory, _) =>
        {
            extra = Path.Combine(Directory.GetParent(directory)!.Parent!.FullName, "metadata", "unexpected");
            if (foreignFile) File.WriteAllText(extra, "keep");
            stop.Cancel();
            return Stage(directory);
        }, stop.Token));
        Assert.Equal(new IcebergCreationInventory(false, foreignFile ? 1 : 0), catalog.InspectCreation(Name));
        if (foreignFile) Assert.Equal("keep", File.ReadAllText(extra!));
        Assert.Throws<OperationCanceledException>(() => catalog.InspectCreation(Name, stop.Token));
        Assert.Throws<ArgumentException>(() => catalog.InspectCreation(["db"]));
        Assert.Null(catalog.Reconcile(Name, request.OperationId));
    }
}
