using System.Collections;
using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed class ReaderRegistrationTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}""";
    private static readonly string[] Name = ["db", "orders"];
    private readonly string root = Directory.CreateTempSubdirectory("qengine-readers-").FullName;
    private readonly IcebergLocalCatalog catalog;

    public ReaderRegistrationTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Fact]
    public async Task LostReplyAndConcurrentReplayKeepOnePinUntilLastReaderReleases()
    {
        var first = await Write(IcebergWriteMode.Create);
        var second = first with { ReaderId = Guid.NewGuid() };
        var observer = new IcebergLocalCatalog(root);
        Assert.Null((await IcebergMetadataInspection.InspectAsync(await observer.LoadTableAsync(Name))).Activity);
        Assert.Equal(new IcebergCatalogActivity(0, 0, 0, 0, 0), (await observer.InspectMetadataAsync(Name)).Activity);
        await Task.WhenAll(Enumerable.Range(0, 3).Select(_ => Task.Run(() => Reopen().RegisterReaderAsync(Name, first))));
        await catalog.RegisterReaderAsync(Name, second);
        var current = await Write(IcebergWriteMode.Append);
        await Reopen().RegisterReaderAsync(Name, first);
        var third = first with { ReaderId = Guid.NewGuid(), MetadataSha256 = current.MetadataSha256 };
        await catalog.RegisterReaderAsync(Name, third);
        var result = await observer.InspectMetadataAsync(Name, [first.SnapshotId], current.MetadataSha256);
        Assert.Equal(new IcebergCatalogActivity(3, 1, 2, 0, 0), result.Activity);
        Assert.Equal(1, result.Pinned.ManifestLists);
        Assert.Equal(0, result.HistoryOnly.ManifestLists);
        Reopen().ReleaseReader(Name, first);
        Reopen().ReleaseReader(Name, first);
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.RegisterReaderAsync(Name, first));
        catalog.ReleaseReader(Name, second);
        Assert.Equal(1, (await observer.InspectMetadataAsync(Name)).Pinned.ManifestLists);
        catalog.ReleaseReader(Name, third);
        var final = await observer.InspectMetadataAsync(Name);
        Assert.Equal(0, final.Activity!.RegisteredReaders);
        Assert.Equal(1, final.HistoryOnly.ManifestLists);
        Assert.Equal(0, final.Pinned.ManifestLists);
    }

    [Fact]
    public async Task ReaderIdentityRequiresTheExactGrantTableRevisionAndSnapshot()
    {
        var reader = await Write(IcebergWriteMode.Create);
        var denied = new IcebergLocalCatalog(root);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => denied.RegisterReaderAsync(Name, reader));
        Assert.Throws<UnauthorizedAccessException>(() => denied.ReleaseReader(Name, reader));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => catalog.RegisterReaderAsync(Name, reader, new(true)));
        await Assert.ThrowsAsync<KeyNotFoundException>(() => catalog.RegisterReaderAsync(Name, reader with { SnapshotId = long.MaxValue }));
        await Assert.ThrowsAsync<InvalidDataException>(() => catalog.RegisterReaderAsync(Name, reader with { MetadataSha256 = new('0', 64) }));
        await Assert.ThrowsAsync<ArgumentException>(() => catalog.RegisterReaderAsync(Name, reader with { ReaderId = Guid.Empty }));
        Assert.Throws<KeyNotFoundException>(() => catalog.ReleaseReader(Name, reader));
        await catalog.RegisterReaderAsync(Name, reader with { MetadataSha256 = reader.MetadataSha256.ToUpperInvariant() });
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.RegisterReaderAsync(["db", "other"], reader));
        Assert.Throws<IcebergConflictException>(() => catalog.ReleaseReader(["db", "other"], reader));
        Assert.Throws<IcebergConflictException>(() => catalog.ReleaseReader(Name, reader with { SnapshotId = long.MaxValue }));
        Assert.Throws<IcebergConflictException>(() => catalog.ReleaseReader(Name, reader with { MetadataSha256 = new('0', 64) }));
        Assert.Equal(1, (await denied.InspectMetadataAsync(Name)).Activity!.RegisteredReaders);
        catalog.ReleaseReader(Name, reader);
    }

    [Fact]
    public async Task ARegistrationCannotBeSilentlyReassignedToAnotherRevisionWithTheSameSnapshot()
    {
        var first = await Write(IcebergWriteMode.Create);
        await catalog.RegisterReaderAsync(Name, first);
        var table = await catalog.LoadTableAsync(Name);
        await Write(IcebergWriteMode.Append);
        await File.AppendAllTextAsync(catalog.Files.Resolve(table.MetadataLocation), " ");
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => catalog.InspectMetadataAsync(Name));
        Assert.Contains("Registered Iceberg revision", error.Message);
        catalog.ReleaseReader(Name, first);
        Assert.Equal(1, (await catalog.InspectMetadataAsync(Name)).HistoryOnly.ManifestLists);
    }

    [Fact]
    public async Task ReleasingDuringInspectionInvalidatesTheResultWithoutChangingThePointer()
    {
        var first = await Write(IcebergWriteMode.Create);
        await catalog.RegisterReaderAsync(Name, first);
        var pins = new ConcurrentPins(first.SnapshotId, () => Reopen().ReleaseReader(Name, first));
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => catalog.InspectMetadataAsync(Name, pins));
        Assert.Contains("catalog changed", error.Message);
        var after = await catalog.InspectMetadataAsync(Name, expectedMetadataSha256: first.MetadataSha256);
        Assert.Equal(0, after.Activity!.RegisteredReaders);
    }

    [Fact]
    public async Task CapacityCountsRegistrationsAndDoesNotBlockReplayOrRelease()
    {
        var first = await Write(IcebergWriteMode.Create);
        await catalog.RegisterReaderAsync(Name, first);
        using (var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False"))
        {
            db.Open();
            using var sql = db.CreateCommand();
            sql.CommandText = """
                WITH RECURSIVE ids(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM ids WHERE i<999)
                INSERT INTO qengine_iceberg_readers
                    (catalog_name,reader_id,namespace,table_name,table_uuid,metadata_sha256,snapshot_id,released)
                SELECT catalog_name,printf('00000000-0000-0000-0000-%012d',i),namespace,table_name,
                    table_uuid,metadata_sha256,snapshot_id,0 FROM qengine_iceberg_readers CROSS JOIN ids
                """;
            Assert.Equal(999, sql.ExecuteNonQuery());
        }
        var next = first with { ReaderId = Guid.NewGuid() };
        await Assert.ThrowsAsync<InvalidOperationException>(() => catalog.RegisterReaderAsync(Name, next));
        await Reopen().RegisterReaderAsync(Name, first);
        catalog.ReleaseReader(Name, first);
        await catalog.RegisterReaderAsync(Name, next);
        var report = await catalog.InspectMetadataAsync(Name);
        Assert.Equal(new IcebergCatalogActivity(1000, 1, 1, 0, 0), report.Activity);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CatalogCommitDuringInspectionInvalidatesEvenARestoredPointer(bool restore)
    {
        var first = await Write(IcebergWriteMode.Create);
        string oldLocation = (await catalog.LoadTableAsync(Name)).MetadataLocation;
        await Write(IcebergWriteMode.Append);
        string current = (await catalog.LoadTableAsync(Name)).MetadataLocation;
        var pins = new ConcurrentPins(first.SnapshotId, () =>
        {
            SetLocation(oldLocation);
            if (restore) SetLocation(current);
        });
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => catalog.InspectMetadataAsync(Name, pins));
        Assert.Contains("catalog changed", error.Message);
        Assert.Equal(restore ? 2 : 1, (await catalog.InspectMetadataAsync(Name)).SnapshotCount);
    }

    // Trigger a second connection exactly when the inspector consumes its explicit pins.
    private sealed class ConcurrentPins(long id, Action publish) : IReadOnlyCollection<long>
    {
        public int Count => 1;
        public IEnumerator<long> GetEnumerator()
        {
            publish();
            yield return id;
        }
        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }

    private void SetLocation(string location)
    {
        using var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open();
        using var sql = db.CreateCommand();
        sql.CommandText = "UPDATE iceberg_tables SET metadata_location=$location";
        sql.Parameters.AddWithValue("$location", location);
        Assert.Equal(1, sql.ExecuteNonQuery());
    }

    private IcebergLocalCatalog Reopen() => IcebergLocalCatalog.OpenForRecovery(root, ["db"]);

    private async Task<IcebergReaderRegistration> Write(IcebergWriteMode mode)
    {
        await catalog.WriteAsync(new(Name, mode, Guid.NewGuid(), Schema), (_, directory, _) =>
        {
            string path = Path.Combine(directory, "part.parquet");
            File.WriteAllText(path, "data");
            return new([new IcebergDataFile
            {
                FilePath = new Uri(path).AbsoluteUri, FileFormat = "PARQUET", RecordCount = 1,
                FileSizeInBytes = 4, Partition = new Dictionary<int, object?>(), Content = IcebergFileContent.Data
            }], new('0', 64));
        });
        var table = await catalog.LoadTableAsync(Name);
        return new(Guid.NewGuid(), table.Metadata.CurrentSnapshotId!.Value, table.MetadataSha256);
    }

    public void Dispose() => Directory.Delete(root, recursive: true);
}
