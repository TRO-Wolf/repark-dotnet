using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed partial class WriteStagingTests
{
    [Fact]
    public async Task WriteInventorySeesAnActiveAttemptWithoutGrantOrMutation()
    {
        var head = await Seed(Name);
        var table = await catalog.LoadTableAsync(Name);
        var observer = new IcebergLocalCatalog(root);
        var id = Guid.NewGuid();
        var uuid = Guid.Parse(head.TableUuid);
        var empty = new IcebergWriteStagingInventory(uuid, id, table.MetadataSha256, 0, 0, 0, 0, 0, 0, 0);
        Assert.Equal(empty, await observer.InspectWriteStagingAsync(Name, id, uuid));
        using (var db = Open())
        using (var sql = db.CreateCommand())
        {
            sql.CommandText = "SELECT 1 FROM sqlite_master WHERE name='qengine_iceberg_write_staging'";
            Assert.Null(sql.ExecuteScalar());
        }
        using var started = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var writer = Task.Run(() => catalog.WriteAsync(new(Name, IcebergWriteMode.Append, id, Schema), (_, dir, _) =>
        {
            var data = Stage(dir);
            started.Set();
            if (!release.Wait(TimeSpan.FromSeconds(15))) throw new TimeoutException();
            return data;
        }));
        try
        {
            Assert.True(started.Wait(TimeSpan.FromSeconds(10)));
            var before = FilesOnDisk();
            Assert.Equal(empty with { RegisteredAttempts = 1, AttemptsWithFiles = 1, ObservedFiles = 1, ObservedBytes = 4 },
                await observer.InspectWriteStagingAsync(Name, id, uuid));
            Assert.Equal(0, (await observer.InspectWriteStagingAsync(Name, Guid.NewGuid(), uuid)).RegisteredAttempts);
            Assert.Equal(before, FilesOnDisk());
        }
        finally { release.Set(); }
        var committed = await writer;
        Assert.NotEqual(head.SnapshotId, committed.SnapshotId);
        var after = await observer.InspectWriteStagingAsync(Name, id, uuid);
        Assert.NotEqual(table.MetadataSha256, after.MetadataSha256);
        Assert.Equal(empty with { MetadataSha256 = after.MetadataSha256 }, after);
    }

    [Fact]
    public async Task WriteInventorySeparatesOutputShapesAndSkipsDifferentRevisions()
    {
        var (table, id, uuid) = await InventoryFixture();
        string path = catalog.Files.Resolve(table.Metadata.Location);
        Guid Add(string kind, string? digest = null)
        {
            var attempt = Guid.NewGuid();
            InsertRegistration(uuid, id, attempt, kind, digest ?? table.MetadataSha256);
            return attempt;
        }
        Add("epoch"); // No output yet, or the output is already gone.
        Directory.CreateDirectory(Path.Combine(path, "data", Add("merge").ToString("N")));
        var dir = Directory.CreateDirectory(Path.Combine(path, "data", $"compact-{Add("compaction"):N}"));
        File.WriteAllText(Path.Combine(dir.FullName, "one.parquet"), "one");
        File.WriteAllText(Path.Combine(dir.FullName, "two.parquet"), "two");
        File.WriteAllText(Path.Combine(path, "metadata", $"{Add("schema"):N}.metadata.json"), "metadata");
        Add("partition");
        var old = Add("data", new string('0', 64));
        // A different revision must not cause any path lookup against the current layout.
        Directory.CreateSymbolicLink(Path.Combine(path, "data", old.ToString("N")), dir.FullName);
        InsertRegistration(Guid.NewGuid(), id, Guid.NewGuid(), "data", table.MetadataSha256);
        InsertRegistration(uuid, Guid.NewGuid(), Guid.NewGuid(), "data", table.MetadataSha256);
        Assert.Equal(new IcebergWriteStagingInventory(uuid, id, table.MetadataSha256, 6, 1, 2, 1, 2, 3, 14),
            await new IcebergLocalCatalog(root).InspectWriteStagingAsync(Name, id, uuid));
    }

    [Fact]
    public async Task WriteInventoryRejectsAnInvalidIdentityAndCancellation()
    {
        var (_, id, uuid) = await InventoryFixture();
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.InspectWriteStagingAsync(Name, id, Guid.NewGuid()));
        await Assert.ThrowsAsync<ArgumentException>(() => catalog.InspectWriteStagingAsync(Name, Guid.Empty, uuid));
        await Assert.ThrowsAsync<ArgumentException>(() => catalog.InspectWriteStagingAsync(Name, id, Guid.Empty));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            catalog.InspectWriteStagingAsync(Name, id, uuid, new CancellationToken(true)));
        await Assert.ThrowsAsync<NotSupportedException>(() => new IcebergLocalCatalog(root, "qengine", "s3://fixture/")
            .InspectWriteStagingAsync(Name, id, uuid));
    }

    [Theory]
    [InlineData("link")]
    [InlineData("nested")]
    [InlineData("file")]
    [InlineData("kind")]
    [InlineData("digest")]
    [InlineData("attempt")]
    public async Task WriteInventoryRejectsUnprovenTargets(string fault)
    {
        var (table, id, uuid) = await InventoryFixture();
        var attempt = fault == "attempt" ? Guid.Empty : Guid.NewGuid();
        InsertRegistration(uuid, id, attempt, fault == "kind" ? "unknown" : "data",
            fault == "digest" ? "bad" : table.MetadataSha256);
        string path = Path.Combine(catalog.Files.Resolve(table.Metadata.Location), "data", attempt.ToString("N"));
        if (fault == "file") File.WriteAllText(path, "unexpected");
        if (fault is "nested" or "link")
        {
            Directory.CreateDirectory(path);
            if (fault == "link")
            {
                File.CreateSymbolicLink(Path.Combine(path, "part.parquet"), Path.Combine(root, "catalog.db"));
                await Assert.ThrowsAsync<UnauthorizedAccessException>(() => catalog.InspectWriteStagingAsync(Name, id, uuid));
                return;
            }
            Directory.CreateDirectory(Path.Combine(path, "nested"));
        }
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.InspectWriteStagingAsync(Name, id, uuid));
    }

    [Theory]
    [InlineData("operation_id=CAST(operation_id AS BLOB)")]
    [InlineData("operation_id=replace(operation_id, '-', '')")]
    [InlineData("table_uuid=CAST(table_uuid AS BLOB)")]
    [InlineData("table_uuid=replace(table_uuid, '-', '')")]
    [InlineData("kind=CAST(kind AS BLOB)")]
    [InlineData("attempt_id=CAST(attempt_id AS BLOB)")]
    [InlineData("base_sha256=CAST(base_sha256 AS BLOB)")]
    [InlineData("base_sha256='A' || substr(base_sha256, 2)")]
    public async Task WriteStagingRequiresExactStoredIdentity(string mutation)
    {
        var (table, id, uuid) = await InventoryFixture();
        var attempt = Guid.NewGuid();
        InsertRegistration(uuid, id, attempt, "data", table.MetadataSha256);
        var directory = Path.Combine(catalog.Files.Resolve(table.Metadata.Location), "data", attempt.ToString("N"));
        Directory.CreateDirectory(directory);
        File.WriteAllText(Path.Combine(directory, "pending"), "data");
        var observer = new IcebergLocalCatalog(root);
        Assert.Equal(4, (await observer.InspectWriteStagingAsync(Name, id, uuid)).ObservedBytes);
        Execute($"UPDATE qengine_iceberg_write_staging SET {mutation}");
        var before = FilesOnDisk();
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => observer.InspectWriteStagingAsync(Name, id, uuid));
        Assert.Contains("Invalid Iceberg write staging registration", error.Message);
        Assert.Equal(0, (await observer.InspectWriteStagingAsync(Name, Guid.NewGuid(), uuid)).RegisteredAttempts);
        Assert.Equal(before, FilesOnDisk());
    }

    [Theory]
    [InlineData("table_uuid=CAST(table_uuid AS BLOB)")]
    [InlineData("table_uuid=replace(table_uuid, '-', '')")]
    [InlineData("kind=CAST(kind AS BLOB)")]
    public async Task ActivityCannotHideOrCoercePendingWriteOwners(string mutation)
    {
        var (table, id, uuid) = await InventoryFixture();
        InsertRegistration(uuid, id, Guid.NewGuid(), "data", table.MetadataSha256);
        InsertRegistration(Guid.NewGuid(), id, Guid.NewGuid(), "data", table.MetadataSha256);
        Assert.Equal(1, (await catalog.InspectMetadataAsync(Name)).Activity!.DataStagingAttempts);
        Execute($"UPDATE qengine_iceberg_write_staging SET {mutation} WHERE table_uuid='{uuid:D}'");
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.InspectMetadataAsync(Name));
    }

    [Fact]
    public async Task WriteInventoryRefusesOversizedRegistrationsBeforeVisitingTargets()
    {
        var (table, id, uuid) = await InventoryFixture();
        Execute($"""
            WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10001)
            INSERT INTO qengine_iceberg_write_staging
                (catalog_name,namespace,table_name,table_uuid,kind,operation_id,attempt_id,base_sha256)
            SELECT 'qengine','db','events','{uuid:D}','data','{id:D}',
                   printf('00000000-0000-0000-0000-%012x',i),'{table.MetadataSha256}' FROM n
            """);
        var error = await Assert.ThrowsAsync<InvalidDataException>(() =>
            new IcebergLocalCatalog(root).InspectWriteStagingAsync(Name, id, uuid));
        Assert.Contains("Too many attempts", error.Message);
    }

    private async Task<(IcebergTable Table, Guid Operation, Guid Uuid)> InventoryFixture()
    {
        var head = await Seed(Name);
        await catalog.WriteAsync(new(Name, IcebergWriteMode.Append, Guid.NewGuid(), Schema),
            (_, _, _) => new([], Digest));
        return (await catalog.LoadTableAsync(Name), Guid.NewGuid(), Guid.Parse(head.TableUuid));
    }

    private void InsertRegistration(Guid uuid, Guid id, Guid attempt, string kind, string digest) =>
        Execute($"""
            INSERT INTO qengine_iceberg_write_staging
            (catalog_name,namespace,table_name,table_uuid,kind,operation_id,attempt_id,base_sha256)
            VALUES ('qengine','db','events','{uuid:D}','{kind}','{id:D}','{attempt:D}','{digest}')
            """);
}
