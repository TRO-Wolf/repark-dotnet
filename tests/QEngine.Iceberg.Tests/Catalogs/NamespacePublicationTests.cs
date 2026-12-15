using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests.Catalogs;

public sealed class NamespacePublicationTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-namespace-proof-").FullName;

    [Theory]
    [InlineData("BEFORE", "SELECT RAISE(IGNORE)")]
    [InlineData("AFTER", "DELETE FROM iceberg_namespace_properties WHERE namespace=NEW.namespace")]
    [InlineData("AFTER", "UPDATE iceberg_namespace_properties SET property_value='false' WHERE namespace=NEW.namespace")]
    [InlineData("AFTER", "UPDATE iceberg_namespace_properties SET namespace='other' WHERE namespace=NEW.namespace")]
    [InlineData("AFTER", "DELETE FROM iceberg_namespace_properties WHERE namespace='stable'")]
    public void CreationMustPublishOnlyTheGrantedNamespace(string timing, string fault)
    {
        var catalog = IcebergLocalCatalog.OpenWritable(root, ["stable", "lab.events"]);
        catalog.CreateNamespace("stable");
        using var db = new SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")};Pooling=False");
        db.Open();
        using var sql = db.CreateCommand();
        sql.CommandText = $"CREATE TRIGGER fault {timing} INSERT ON iceberg_namespace_properties BEGIN {fault}; END";
        sql.ExecuteNonQuery();

        Assert.Throws<IcebergConflictException>(() => catalog.CreateNamespace("lab.events", ifNotExists: true));
        sql.CommandText = "SELECT namespace,property_key,property_value FROM iceberg_namespace_properties";
        using (var rows = sql.ExecuteReader())
        {
            Assert.True(rows.Read());
            Assert.Equal("stable", rows.GetString(0));
            Assert.Equal("exists", rows.GetString(1));
            Assert.Equal("true", rows.GetString(2));
            Assert.False(rows.Read());
        }
        sql.CommandText = "DROP TRIGGER fault";
        sql.ExecuteNonQuery();
        var reopened = IcebergLocalCatalog.OpenForRecovery(root, ["lab.events"]);
        reopened.CreateNamespace("lab.events");
        reopened.CreateNamespace("lab.events", ifNotExists: true);
        Assert.Throws<IcebergConflictException>(() => reopened.CreateNamespace("lab.events"));
        Assert.Throws<UnauthorizedAccessException>(() => reopened.CreateNamespace("stable", ifNotExists: true));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RecoveryCannotRecreateAMissingCatalog(bool createNamespace)
    {
        Directory.CreateDirectory(Path.Combine(root, "warehouse"));
        var catalog = IcebergLocalCatalog.OpenForRecovery(root, ["lab"]);
        void Submit()
        {
            if (createNamespace) catalog.CreateNamespace("lab");
            else catalog.Publish(new("lab", "items", Guid.NewGuid(), "fixture", null, "metadata.json",
                Guid.NewGuid().ToString("D"), null, 0), default);
        }

        var error = Assert.Throws<SqliteException>(Submit);
        Assert.False(File.Exists(Path.Combine(root, "catalog.db")));
        Assert.Equal(14, error.SqliteErrorCode); // SQLITE_CANTOPEN
    }

    public void Dispose() => Directory.Delete(root, true);
}
