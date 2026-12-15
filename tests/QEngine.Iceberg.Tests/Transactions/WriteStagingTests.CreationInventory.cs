using Xunit;

namespace QEngine.Iceberg.Tests.Transactions;

public sealed partial class WriteStagingTests
{
    [Fact]
    public void CreationStagingObservesAnAbsentTableWithoutCreatingALedger()
    {
        var operation = Guid.NewGuid();
        var observer = new IcebergLocalCatalog(root);
        Assert.Equal(new IcebergCreationStagingInventory(operation, false, 0, 0, 0, 0, 0, 0),
            observer.InspectCreationStaging(Name, operation));
        using var db = Open();
        using var sql = db.CreateCommand();
        sql.CommandText = "SELECT 1 FROM sqlite_master WHERE name='qengine_iceberg_create_staging'";
        Assert.Null(sql.ExecuteScalar());
        Assert.Throws<ArgumentException>(() => observer.InspectCreationStaging(Name, Guid.Empty));
        Assert.Throws<ArgumentException>(() => observer.InspectCreationStaging(["db", "x/y"], operation));
        Assert.Throws<ArgumentException>(() => observer.InspectCreationStaging(["..", "events"], operation));
        Assert.Throws<ArgumentException>(() => observer.InspectCreationStaging(["events"], operation));
        Assert.Throws<OperationCanceledException>(() =>
            observer.InspectCreationStaging(Name, operation, new CancellationToken(true)));
        Assert.Throws<NotSupportedException>(() => new IcebergLocalCatalog(root, logicalPrefix: "s3://fixture/")
            .InspectCreationStaging(Name, operation));
    }

    [Fact]
    public async Task CreationStagingCountsOnlyPrivateDataForTheRequestedOperation()
    {
        await Seed(["db", "other"]);
        var operation = Guid.NewGuid();
        var empty = RegisterCreator(operation);
        var output = RegisterCreator(operation);
        RegisterCreator(operation);
        Directory.CreateDirectory(empty);
        Directory.CreateDirectory(output);
        File.WriteAllText(Path.Combine(output, "part.parquet"), "data");
        File.WriteAllText(Path.Combine(output, "unfinished"), "");
        File.WriteAllText(Path.Combine(Directory.GetParent(output)!.FullName, "outside"), "ignore");
        Directory.CreateDirectory(Path.Combine(RegisterCreator(Guid.NewGuid()), "unexpected"));

        var before = FilesOnDisk();
        var observer = new IcebergLocalCatalog(root);
        var expected = new IcebergCreationStagingInventory(operation, false, 3, 1, 1, 1, 2, 4);
        Assert.Equal(expected, observer.InspectCreationStaging(Name, operation));
        Assert.Equal(0, observer.InspectCreationStaging(["db", "other"], operation).RegisteredAttempts);
        Assert.Equal(0, observer.InspectCreationStaging(["other", Name[1]], operation).RegisteredAttempts);
        Assert.Equal(0, new IcebergLocalCatalog(root, "other").InspectCreationStaging(Name, operation).RegisteredAttempts);
        Assert.Equal(before, FilesOnDisk());
        await Seed(Name);
        Assert.Equal(expected with { TableExists = true }, observer.InspectCreationStaging(Name, operation));
    }

    [Theory]
    [InlineData("attempt")]
    [InlineData("uuid")]
    [InlineData("file")]
    [InlineData("nested")]
    [InlineData("link")]
    [InlineData("root-link")]
    [InlineData("published")]
    public async Task CreationStagingRejectsUnprovenTargets(string fault)
    {
        await Seed(Name);
        var operation = Guid.NewGuid();
        var directory = RegisterCreator(operation);
        switch (fault)
        {
            case "attempt":
                Execute("UPDATE qengine_iceberg_create_staging SET attempt_id='../outside'");
                break;
            case "uuid":
                Execute($"UPDATE qengine_iceberg_create_staging SET table_uuid='{Guid.Empty:D}'");
                break;
            case "file":
                Directory.CreateDirectory(Directory.GetParent(directory)!.FullName);
                File.WriteAllText(directory, "unexpected");
                break;
            case "nested":
                Directory.CreateDirectory(Path.Combine(directory, "nested"));
                break;
            case "link":
            case "root-link":
                if (fault == "link")
                {
                    Directory.CreateDirectory(directory);
                    File.CreateSymbolicLink(Path.Combine(directory, "part.parquet"), Path.Combine(root, "catalog.db"));
                }
                else
                {
                    string unrelated = Directory.CreateDirectory(Path.Combine(root, "unrelated")).FullName;
                    Directory.CreateSymbolicLink(Directory.GetParent(directory)!.Parent!.FullName, unrelated);
                }
                Assert.Throws<UnauthorizedAccessException>(() => catalog.InspectCreationStaging(Name, operation));
                return;
            case "published":
                string location = catalog.Files.Resolve((await catalog.LoadTableAsync(Name)).Metadata.Location);
                var winner = Guid.ParseExact(Path.GetFileName(location)[(Name[1].Length + 1)..], "N");
                Execute($"UPDATE qengine_iceberg_create_staging SET attempt_id='{winner:D}'");
                break;
        }
        Assert.Throws<InvalidDataException>(() => catalog.InspectCreationStaging(Name, operation));
    }

    [Theory]
    [InlineData("operation_id=CAST(operation_id AS BLOB)")]
    [InlineData("operation_id=replace(operation_id, '-', '')")]
    [InlineData("attempt_id=CAST(attempt_id AS BLOB)")]
    [InlineData("table_uuid=CAST(table_uuid AS BLOB)")]
    public async Task CreationStagingRequiresExactStoredIdentity(string mutation)
    {
        await Seed(["db", "other"]);
        var operation = Guid.NewGuid();
        var output = Directory.CreateDirectory(RegisterCreator(operation));
        File.WriteAllText(Path.Combine(output.FullName, "pending"), "data");
        var observer = new IcebergLocalCatalog(root);
        Assert.Equal(4, observer.InspectCreationStaging(Name, operation).ObservedBytes);
        Execute($"UPDATE qengine_iceberg_create_staging SET {mutation}");
        var before = FilesOnDisk();
        var error = Assert.Throws<InvalidDataException>(() => observer.InspectCreationStaging(Name, operation));
        Assert.Contains("Invalid Iceberg creation staging registration", error.Message);
        Assert.Equal(new IcebergCreationInventory(false, 1), observer.InspectCreation(Name));
        Assert.Equal(0, observer.InspectCreationStaging(Name, Guid.NewGuid()).RegisteredAttempts);
        Assert.Equal(before, FilesOnDisk());
    }

    [Fact]
    public async Task CreationStagingRefusesExcessiveRegistrationsBeforeOpeningAnyTargets()
    {
        await Seed(Name);
        var operation = Guid.NewGuid();
        Execute($"""
            WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10001)
            INSERT INTO qengine_iceberg_create_staging
            SELECT 'qengine','db','events','{Guid.NewGuid():D}','{operation:D}',
                   printf('00000000-0000-0000-0000-%012x',i) FROM n
            """);
        var error = Assert.Throws<InvalidDataException>(() => catalog.InspectCreationStaging(Name, operation));
        Assert.Contains("Too many attempts", error.Message);
    }

    private string RegisterCreator(Guid operation)
    {
        var attempt = Guid.NewGuid();
        Execute($"""
            INSERT INTO qengine_iceberg_create_staging(catalog_name,namespace,table_name,table_uuid,operation_id,attempt_id)
            VALUES('qengine','db','events','{Guid.NewGuid():D}','{operation:D}','{attempt:D}')
            """);
        return Path.Combine(catalog.Files.Warehouse, "db", $"events-{attempt:N}", "data", $"{attempt:N}");
    }
}
