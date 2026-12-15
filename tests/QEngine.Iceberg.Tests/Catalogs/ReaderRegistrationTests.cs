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

    [Theory]
    [InlineData("snapshot_id=snapshot_id || 'bad'")]
    [InlineData("metadata_sha256=CAST(metadata_sha256 AS BLOB)")]
    public async Task InspectionRequiresExactReaderPinTypes(string mutation)
    {
        var first = await Write(IcebergWriteMode.Create);
        await catalog.RegisterReaderAsync(Name, first);
        await Write(IcebergWriteMode.Append);
        var before = await catalog.InspectMetadataAsync(Name);
        Assert.Equal(1, before.Pinned.ManifestLists);
        Execute($"UPDATE qengine_iceberg_readers SET {mutation}");
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => Reopen().InspectMetadataAsync(Name));
        Assert.Contains("Invalid Iceberg reader registration", error.Message);
        Execute($"UPDATE qengine_iceberg_readers SET snapshot_id={first.SnapshotId}, metadata_sha256='{first.MetadataSha256}'");
        var restored = await Reopen().InspectMetadataAsync(Name);
        Assert.Equal(before.Activity, restored.Activity);
        Assert.Equal(before.Pinned, restored.Pinned);
        catalog.ReleaseReader(Name, first);
    }

    [Theory]
    [InlineData("CAST(table_uuid AS BLOB)")]
    [InlineData("replace(table_uuid, '-', '')")]
    [InlineData("'bad'")]
    public async Task InvalidReaderOwnerCannotHideARegisteredPinOrAcknowledgeRelease(string owner)
    {
        var first = await Write(IcebergWriteMode.Create);
        await catalog.RegisterReaderAsync(Name, first);
        await Write(IcebergWriteMode.Append);
        var table = await catalog.LoadTableAsync(Name);
        var before = await catalog.InspectMetadataAsync(Name);
        Assert.Equal(1, before.Pinned.ManifestLists);
        Execute($"UPDATE qengine_iceberg_readers SET table_uuid={owner}");

        await Assert.ThrowsAsync<InvalidDataException>(() => Reopen().InspectMetadataAsync(Name));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Reopen().RegisterReaderAsync(Name, first));
        Assert.Throws<IcebergConflictException>(() => Reopen().ReleaseReader(Name, first));

        Execute($"UPDATE qengine_iceberg_readers SET table_uuid='{Guid.Parse(table.Metadata.TableUuid):D}'");
        await Reopen().RegisterReaderAsync(Name, first);
        var restored = await Reopen().InspectMetadataAsync(Name);
        Assert.Equal(before.Activity, restored.Activity);
        Assert.Equal(before.Pinned, restored.Pinned);
        Reopen().ReleaseReader(Name, first);
        Assert.Equal(1, (await catalog.InspectMetadataAsync(Name)).HistoryOnly.ManifestLists);
    }

    [Theory]
    [InlineData("CAST(reader_id AS BLOB)", false)]
    [InlineData("upper(reader_id)", false)]
    [InlineData("replace(reader_id, '-', '')", false)]
    [InlineData("CAST(reader_id AS BLOB)", true)]
    [InlineData("upper(reader_id)", true)]
    [InlineData("replace(reader_id, '-', '')", true)]
    public async Task AlternateReaderIdCannotCreateAnotherPinOrReviveARetiredOne(string replacement, bool released)
    {
        var first = (await Write(IcebergWriteMode.Create)) with
        {
            ReaderId = Guid.Parse("72aa2e56-b132-43a3-9d0d-4b20b6aa45b3")
        };
        await catalog.RegisterReaderAsync(Name, first);
        if (released) catalog.ReleaseReader(Name, first);
        // Simulate a prior catalog without the lookup index and an imported spelling.
        Execute($"""
            DROP INDEX IF EXISTS qengine_iceberg_reader_lookup;
            UPDATE qengine_iceberg_readers SET reader_id={replacement};
            """);
        await Assert.ThrowsAsync<IcebergConflictException>(() => Reopen().RegisterReaderAsync(Name, first));
        Assert.Throws<IcebergConflictException>(() => Reopen().ReleaseReader(Name, first));
        if (!released)
            await Assert.ThrowsAsync<InvalidDataException>(() => Reopen().InspectMetadataAsync(Name));
        Execute($"UPDATE qengine_iceberg_readers SET reader_id='{first.ReaderId:D}'");
        Assert.Equal(released ? 0 : 1, (await Reopen().InspectMetadataAsync(Name)).Activity!.RegisteredReaders);
        if (!released) await Reopen().RegisterReaderAsync(Name, first);
        Reopen().ReleaseReader(Name, first);
        await Assert.ThrowsAsync<IcebergConflictException>(() => Reopen().RegisterReaderAsync(Name, first));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AmbiguousReaderIdRefusesBothReplayAndRelease(bool duplicateFirst)
    {
        var first = await Write(IcebergWriteMode.Create);
        await catalog.RegisterReaderAsync(Name, first);
        if (duplicateFirst) Execute("UPDATE qengine_iceberg_readers SET reader_id=CAST(reader_id AS BLOB), released=1");
        Execute($"""
            INSERT INTO qengine_iceberg_readers
                (catalog_name,reader_id,namespace,table_name,table_uuid,metadata_sha256,snapshot_id,released)
            SELECT catalog_name,{(duplicateFirst ? "CAST(reader_id AS TEXT)" : "CAST(reader_id AS BLOB)")},
                namespace,table_name,table_uuid,metadata_sha256,snapshot_id,1-released FROM qengine_iceberg_readers;
            """);
        await Assert.ThrowsAsync<IcebergConflictException>(() => Reopen().RegisterReaderAsync(Name, first));
        Assert.Throws<IcebergConflictException>(() => Reopen().ReleaseReader(Name, first));
        var unrelated = first with { ReaderId = Guid.NewGuid() };
        await Reopen().RegisterReaderAsync(Name, unrelated);
        Reopen().ReleaseReader(Name, unrelated);
        Assert.Equal(1, (await Reopen().InspectMetadataAsync(Name)).Activity!.RegisteredReaders);
    }

    [Fact]
    public async Task ReleaseRequiresAnExactRetirementFlagOnAnImportedTable()
    {
        var reader = await Write(IcebergWriteMode.Create);
        await catalog.RegisterReaderAsync(Name, reader);
        // Simulate an imported row without the reader table's CHECK constraint.
        Execute("""
            ALTER TABLE qengine_iceberg_readers RENAME TO fixture_readers;
            CREATE TABLE qengine_iceberg_readers AS SELECT * FROM fixture_readers;
            UPDATE qengine_iceberg_readers SET released=2;
            """);
        Assert.Throws<IcebergConflictException>(() => Reopen().ReleaseReader(Name, reader));
    }

    [Fact]
    public async Task ReaderInventorySeparatesRecreatedTablesAndIgnoresRetiredAndUnrelatedRegistrations()
    {
        var first = await Write(IcebergWriteMode.Create);
        await catalog.RegisterReaderAsync(Name, first);
        Execute($"""
            UPDATE qengine_iceberg_readers SET table_uuid='{Guid.NewGuid():D}';
            INSERT INTO qengine_iceberg_readers
                (catalog_name,reader_id,namespace,table_name,table_uuid,metadata_sha256,snapshot_id,released)
            SELECT catalog_name,'{Guid.NewGuid():D}',namespace,'another','bad',metadata_sha256,snapshot_id,0
                FROM qengine_iceberg_readers;
            """);
        var current = first with { ReaderId = Guid.NewGuid() };
        await catalog.RegisterReaderAsync(Name, current);
        Assert.Equal(1, (await catalog.InspectMetadataAsync(Name)).Activity!.RegisteredReaders);
        await Assert.ThrowsAsync<IcebergConflictException>(() => Reopen().RegisterReaderAsync(Name, first));
        Reopen().ReleaseReader(Name, current);
        Execute("UPDATE qengine_iceberg_readers SET table_uuid='bad' WHERE released=1");
        Assert.Equal(0, (await catalog.InspectMetadataAsync(Name)).Activity!.RegisteredReaders);
        Assert.Throws<IcebergConflictException>(() => Reopen().ReleaseReader(Name, current));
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

    [Theory]
    [InlineData("BEFORE INSERT", "SELECT RAISE(IGNORE)")]
    [InlineData("AFTER INSERT", "DELETE FROM qengine_iceberg_readers WHERE reader_id=NEW.reader_id")]
    [InlineData("AFTER INSERT", "UPDATE qengine_iceberg_readers SET released=1 WHERE reader_id=NEW.reader_id")]
    [InlineData("AFTER INSERT", "UPDATE qengine_iceberg_readers SET table_uuid='other' WHERE reader_id=NEW.reader_id")]
    [InlineData("AFTER INSERT", "UPDATE qengine_iceberg_readers SET snapshot_id=-1 WHERE reader_id=NEW.reader_id")]
    public async Task RegistrationRequiresTheExactActiveRowBeforeAcknowledgement(string timing, string effect)
    {
        var first = await Write(IcebergWriteMode.Create);
        await catalog.RegisterReaderAsync(Name, first);
        var second = first with { ReaderId = Guid.NewGuid() };
        Execute($"CREATE TRIGGER fault {timing} ON qengine_iceberg_readers BEGIN {effect}; END;");

        await Assert.ThrowsAsync<IcebergConflictException>(() => Reopen().RegisterReaderAsync(Name, second));
        Assert.Throws<KeyNotFoundException>(() => Reopen().ReleaseReader(Name, second));
        Assert.Equal(1, (await Reopen().InspectMetadataAsync(Name)).Activity!.RegisteredReaders);

        Execute("DROP TRIGGER fault");
        await Reopen().RegisterReaderAsync(Name, second);
        await Reopen().RegisterReaderAsync(Name, second);
        Assert.Equal(2, (await Reopen().InspectMetadataAsync(Name)).Activity!.RegisteredReaders);
    }

    [Theory]
    [InlineData("BEFORE UPDATE", "SELECT RAISE(IGNORE)")]
    [InlineData("AFTER UPDATE", "DELETE FROM qengine_iceberg_readers WHERE reader_id=NEW.reader_id")]
    [InlineData("AFTER UPDATE", "UPDATE qengine_iceberg_readers SET released=0 WHERE reader_id=NEW.reader_id")]
    [InlineData("AFTER UPDATE", "UPDATE qengine_iceberg_readers SET table_uuid='other' WHERE reader_id=NEW.reader_id")]
    public async Task ReleaseRequiresTheExactRetiredRowOrKeepsHistoryPinned(string timing, string effect)
    {
        var reader = await Write(IcebergWriteMode.Create);
        await catalog.RegisterReaderAsync(Name, reader);
        await Write(IcebergWriteMode.Append);
        Execute($"CREATE TRIGGER fault {timing} ON qengine_iceberg_readers WHEN NEW.released=1 BEGIN {effect}; END;");

        Assert.Throws<IcebergConflictException>(() => Reopen().ReleaseReader(Name, reader));
        await Reopen().RegisterReaderAsync(Name, reader);
        Assert.Equal(1, (await Reopen().InspectMetadataAsync(Name)).Pinned.ManifestLists);

        Execute("DROP TRIGGER fault");
        Reopen().ReleaseReader(Name, reader);
        Reopen().ReleaseReader(Name, reader);
        await Assert.ThrowsAsync<IcebergConflictException>(() => Reopen().RegisterReaderAsync(Name, reader));
        Assert.Equal(1, (await Reopen().InspectMetadataAsync(Name)).HistoryOnly.ManifestLists);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ChangingOneReaderCannotRetireAnUnrelatedHistoricalPin(bool release)
    {
        var historical = await Write(IcebergWriteMode.Create);
        await catalog.RegisterReaderAsync(Name, historical);
        var current = await Write(IcebergWriteMode.Append);
        if (release) await catalog.RegisterReaderAsync(Name, current);
        Execute($"""
            CREATE TRIGGER fault AFTER {(release ? "UPDATE" : "INSERT")} ON qengine_iceberg_readers
            BEGIN DELETE FROM qengine_iceberg_readers WHERE reader_id<>NEW.reader_id; END;
            """);

        if (release)
            Assert.Throws<IcebergConflictException>(() => Reopen().ReleaseReader(Name, current));
        else
            await Assert.ThrowsAsync<IcebergConflictException>(() => Reopen().RegisterReaderAsync(Name, current));
        var report = await Reopen().InspectMetadataAsync(Name);
        Assert.Equal(release ? 2 : 1, report.Activity!.RegisteredReaders);
        Assert.Equal(1, report.Pinned.ManifestLists);
        Assert.Equal(0, report.HistoryOnly.ManifestLists);

        Execute("DROP TRIGGER fault");
        await Reopen().RegisterReaderAsync(Name, current);
        Reopen().ReleaseReader(Name, current);
        Assert.Equal(1, (await Reopen().InspectMetadataAsync(Name)).Pinned.ManifestLists);
        Reopen().ReleaseReader(Name, historical);
        Assert.Equal(1, (await Reopen().InspectMetadataAsync(Name)).HistoryOnly.ManifestLists);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FailedReaderCommitLeavesThePriorStateAvailableForRetry(bool release)
    {
        var reader = await Write(IcebergWriteMode.Create);
        // Fail at COMMIT even when the reader operation changes exactly one row.
        Execute("""
            CREATE TABLE fixture_status(id INTEGER PRIMARY KEY);
            CREATE TABLE qengine_iceberg_readers (
                catalog_name TEXT NOT NULL, reader_id TEXT NOT NULL, namespace TEXT NOT NULL, table_name TEXT NOT NULL,
                table_uuid TEXT NOT NULL, metadata_sha256 TEXT NOT NULL, snapshot_id INTEGER NOT NULL,
                released INTEGER NOT NULL REFERENCES fixture_status(id) DEFERRABLE INITIALLY DEFERRED,
                PRIMARY KEY(catalog_name,reader_id));
            """);
        if (release)
        {
            Execute("INSERT INTO fixture_status VALUES (0)");
            await catalog.RegisterReaderAsync(Name, reader);
        }

        var error = release
            ? Assert.Throws<SqliteException>(() => Reopen().ReleaseReader(Name, reader))
            : await Assert.ThrowsAsync<SqliteException>(() => Reopen().RegisterReaderAsync(Name, reader));
        Assert.Equal(787, error.SqliteExtendedErrorCode);
        Assert.Equal(release ? 1 : 0, (await Reopen().InspectMetadataAsync(Name)).Activity!.RegisteredReaders);

        Execute("INSERT OR IGNORE INTO fixture_status VALUES (0), (1)");
        await Reopen().RegisterReaderAsync(Name, reader);
        Reopen().ReleaseReader(Name, reader);
        await Assert.ThrowsAsync<IcebergConflictException>(() => Reopen().RegisterReaderAsync(Name, reader));
    }

    private void Execute(string statement)
    {
        using var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open();
        using var sql = db.CreateCommand();
        sql.CommandText = statement;
        sql.ExecuteNonQuery();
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
