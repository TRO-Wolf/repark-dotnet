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
    public void LocalCatalogFailsClosedOnLegacyQEngineObjectsAndAllowsNonMatchingGlobNames()
    {
        string temp = Directory.CreateTempSubdirectory("legacy-catalog-guard-").FullName;
        try
        {
            static void InitDb(string root, string sql)
            {
                Directory.CreateDirectory(Path.Combine(root, "warehouse"));
                using var db = new Microsoft.Data.Sqlite.SqliteConnection($"Data Source={Path.Combine(root, "catalog.db")}");
                db.Open();
                using var cmd = db.CreateCommand();
                cmd.CommandText = sql;
                cmd.ExecuteNonQuery();
            }

            // 1. Real pre-rename legacy table qengine_iceberg_commits fails closed.
            string legacyTableRoot = Path.Combine(temp, "legacy-table");
            InitDb(legacyTableRoot, """
                CREATE TABLE iceberg_tables(catalog_name TEXT, table_namespace TEXT, table_name TEXT, metadata_location TEXT, previous_metadata_location TEXT);
                CREATE TABLE qengine_iceberg_commits(catalog_name TEXT, operation_id TEXT);
                """);
            var exTable = Assert.Throws<InvalidDataException>(() => new IcebergLocalCatalog(legacyTableRoot).ListNamespaces());
            Assert.Contains("qengine_iceberg_", exTable.Message, StringComparison.Ordinal);

            // 2. Legacy trigger alone fails closed.
            string legacyTriggerRoot = Path.Combine(temp, "legacy-trigger");
            InitDb(legacyTriggerRoot, """
                CREATE TABLE iceberg_tables(catalog_name TEXT, table_namespace TEXT, table_name TEXT, metadata_location TEXT, previous_metadata_location TEXT);
                CREATE TABLE repark_iceberg_commits(catalog_name TEXT, operation_id TEXT);
                CREATE TRIGGER qengine_iceberg_merge_fence_guard BEFORE INSERT ON repark_iceberg_commits BEGIN SELECT 1; END;
                """);
            var exTrigger = Assert.Throws<InvalidDataException>(() => new IcebergLocalCatalog(legacyTriggerRoot).ListNamespaces());
            Assert.Contains("qengine_iceberg_", exTrigger.Message, StringComparison.Ordinal);

            // 3. Legacy index alone fails closed.
            string legacyIndexRoot = Path.Combine(temp, "legacy-index");
            InitDb(legacyIndexRoot, """
                CREATE TABLE iceberg_tables(catalog_name TEXT, table_namespace TEXT, table_name TEXT, metadata_location TEXT, previous_metadata_location TEXT);
                CREATE TABLE repark_iceberg_readers(catalog_name TEXT, reader_id TEXT);
                CREATE INDEX qengine_iceberg_active_readers ON repark_iceberg_readers(catalog_name, reader_id);
                """);
            var exIndex = Assert.Throws<InvalidDataException>(() => new IcebergLocalCatalog(legacyIndexRoot).ListNamespaces());
            Assert.Contains("qengine_iceberg_", exIndex.Message, StringComparison.Ordinal);

            // 4. Legacy view alone fails closed.
            string legacyViewRoot = Path.Combine(temp, "legacy-view");
            InitDb(legacyViewRoot, """
                CREATE TABLE iceberg_tables(catalog_name TEXT, table_namespace TEXT, table_name TEXT, metadata_location TEXT, previous_metadata_location TEXT);
                CREATE VIEW qengine_iceberg_legacy_view AS SELECT 1 AS v;
                """);
            var exView = Assert.Throws<InvalidDataException>(() => new IcebergLocalCatalog(legacyViewRoot).ListNamespaces());
            Assert.Contains("qengine_iceberg_", exView.Message, StringComparison.Ordinal);

            // 5. Non-matching name with LIKE-wildcard characters (qengineXicebergYfoo) passes under GLOB,
            //    and pure JDBC catalogs continue to work cleanly.
            string jdbcRoot = Path.Combine(temp, "jdbc");
            InitDb(jdbcRoot, """
                CREATE TABLE iceberg_namespace_properties(catalog_name TEXT, namespace TEXT, property_key TEXT, property_value TEXT);
                CREATE TABLE iceberg_tables(catalog_name TEXT, table_namespace TEXT, table_name TEXT, metadata_location TEXT, previous_metadata_location TEXT);
                CREATE TABLE qengineXicebergYfoo(id INTEGER);
                INSERT INTO iceberg_namespace_properties VALUES('repark', 'analytics', 'location', 'file:///tmp/wh');
                """);
            var jdbcCatalog = new IcebergLocalCatalog(jdbcRoot);
            Assert.Equal([new[] { "analytics" }], jdbcCatalog.ListNamespaces());
        }
        finally
        {
            Directory.Delete(temp, recursive: true);
        }
    }
}
