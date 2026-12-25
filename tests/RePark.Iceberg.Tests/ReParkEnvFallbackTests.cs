using RePark.Iceberg;
using Xunit;

namespace RePark.Iceberg.Tests;

[Collection("Remote S3 settings")]
public sealed class ReParkEnvFallbackTests
{
    private const string PrimaryKey = "REPARK_TEST_FALLBACK_KEY";
    private const string LegacyKey = "QENGINE_TEST_FALLBACK_KEY";

    [Fact]
    public void PrefersReParkVarWhenBothAreSet()
    {
        string? priorPrimary = Environment.GetEnvironmentVariable(PrimaryKey);
        string? priorLegacy = Environment.GetEnvironmentVariable(LegacyKey);
        try
        {
            Environment.SetEnvironmentVariable(PrimaryKey, "repark-value");
            Environment.SetEnvironmentVariable(LegacyKey, "legacy-value");

            Assert.Equal("repark-value", ReParkEnv.Get(PrimaryKey));
        }
        finally
        {
            Environment.SetEnvironmentVariable(PrimaryKey, priorPrimary);
            Environment.SetEnvironmentVariable(LegacyKey, priorLegacy);
        }
    }

    [Fact]
    public void FallsBackToLegacyVarWhenReParkVarIsUnset()
    {
        string? priorPrimary = Environment.GetEnvironmentVariable(PrimaryKey);
        string? priorLegacy = Environment.GetEnvironmentVariable(LegacyKey);
        try
        {
            Environment.SetEnvironmentVariable(PrimaryKey, null);
            Environment.SetEnvironmentVariable(LegacyKey, "legacy-value");

            Assert.Equal("legacy-value", ReParkEnv.Get(PrimaryKey));
        }
        finally
        {
            Environment.SetEnvironmentVariable(PrimaryKey, priorPrimary);
            Environment.SetEnvironmentVariable(LegacyKey, priorLegacy);
        }
    }

    [Fact]
    public void ReturnsNullWhenNeitherVarIsSet()
    {
        string? priorPrimary = Environment.GetEnvironmentVariable(PrimaryKey);
        string? priorLegacy = Environment.GetEnvironmentVariable(LegacyKey);
        try
        {
            Environment.SetEnvironmentVariable(PrimaryKey, null);
            Environment.SetEnvironmentVariable(LegacyKey, null);

            Assert.Null(ReParkEnv.Get(PrimaryKey));
        }
        finally
        {
            Environment.SetEnvironmentVariable(PrimaryKey, priorPrimary);
            Environment.SetEnvironmentVariable(LegacyKey, priorLegacy);
        }
    }

    [Fact]
    public void ReturnsNullWhenLegacyVarIsEmptyString()
    {
        Assert.Null(ReParkEnv.Get(PrimaryKey, key => key == LegacyKey ? "" : null));
        Assert.Equal("fallback", ReParkEnv.Get(PrimaryKey, key => key == PrimaryKey ? "" : key == LegacyKey ? "fallback" : null));
    }

    [Fact]
    public void LocalCatalogFailsClosedOnLegacyQEngineTablesWhilePreservingPureJdbcCatalogs()
    {
        string temp = Directory.CreateTempSubdirectory("legacy-catalog-guard-").FullName;
        try
        {
            string legacyRoot = Path.Combine(temp, "legacy");
            Directory.CreateDirectory(Path.Combine(legacyRoot, "warehouse"));
            using (var db = new Microsoft.Data.Sqlite.SqliteConnection($"Data Source={Path.Combine(legacyRoot, "catalog.db")}"))
            {
                db.Open();
                using var cmd = db.CreateCommand();
                cmd.CommandText = """
                    CREATE TABLE iceberg_tables(catalog_name TEXT, table_namespace TEXT, table_name TEXT, metadata_location TEXT, previous_metadata_location TEXT);
                    CREATE TABLE qengine_iceberg_receipts(catalog_name TEXT, operation_id TEXT);
                    """;
                cmd.ExecuteNonQuery();
            }

            var legacyCatalog = new IcebergLocalCatalog(legacyRoot);
            var ex = Assert.Throws<InvalidDataException>(() => legacyCatalog.ListNamespaces());
            Assert.Contains("qengine_iceberg_", ex.Message, StringComparison.Ordinal);

            string jdbcRoot = Path.Combine(temp, "jdbc");
            Directory.CreateDirectory(Path.Combine(jdbcRoot, "warehouse"));
            using (var db = new Microsoft.Data.Sqlite.SqliteConnection($"Data Source={Path.Combine(jdbcRoot, "catalog.db")}"))
            {
                db.Open();
                using var cmd = db.CreateCommand();
                cmd.CommandText = """
                    CREATE TABLE iceberg_namespace_properties(catalog_name TEXT, namespace TEXT, property_key TEXT, property_value TEXT);
                    CREATE TABLE iceberg_tables(catalog_name TEXT, table_namespace TEXT, table_name TEXT, metadata_location TEXT, previous_metadata_location TEXT);
                    INSERT INTO iceberg_namespace_properties VALUES('repark', 'analytics', 'location', 'file:///tmp/wh');
                    """;
                cmd.ExecuteNonQuery();
            }

            var jdbcCatalog = new IcebergLocalCatalog(jdbcRoot);
            Assert.Equal([new[] { "analytics" }], jdbcCatalog.ListNamespaces());
        }
        finally
        {
            Directory.Delete(temp, recursive: true);
        }
    }
}
