using Microsoft.Data.Sqlite;
using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed class LocalPublicationTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory();
    private readonly IcebergLocalCatalog catalog;
    private readonly IcebergPublishRequest create = new("db", "orders", Guid.NewGuid(), "create", null, "v1",
        Guid.NewGuid().ToString("D"), 1, 3);

    public LocalPublicationTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root.FullName, ["db"]);
        catalog.CreateNamespace("db");
    }

    public void Dispose() => root.Delete(true);

    [Fact]
    public void JournalAndCatalogPointerChangeAtomically()
    {
        Assert.False(catalog.Publish(create, default).Replayed);
        var update = create with { OperationId = Guid.NewGuid(), Fingerprint = "append", BaseLocation = "v1", Location = "v2", SnapshotId = 2 };
        Assert.False(catalog.Publish(update, default).Replayed);
        Assert.True(catalog.Publish(create, default).Replayed);
        var reopened = IcebergLocalCatalog.OpenWritable(root.FullName, ["db"]);
        var receipt = reopened.Reconcile(["db", "orders"], create.OperationId);
        Assert.Equal(1L, receipt!.SnapshotId);
        Assert.Equal(3, receipt.Rows);
        Assert.Throws<IcebergConflictException>(() => reopened.Publish(create with { Fingerprint = "changed" }, default));
        Assert.Throws<IcebergConflictException>(() => reopened.Reconcile(["db", "elsewhere"], create.OperationId));
        Assert.Throws<IcebergConflictException>(() => reopened.Publish(update with { OperationId = Guid.NewGuid() }, default));
        Assert.Equal("v2", Head());
    }

    [Theory]
    [InlineData("snapshot_id=snapshot_id || 'bad'")]
    [InlineData("snapshot_id=-1")]
    [InlineData("row_count=3.5")]
    [InlineData("row_count=-1")]
    [InlineData("unchanged='no'")]
    [InlineData("unchanged=0.5")]
    [InlineData("unchanged=2")]
    [InlineData("input_files=-1")]
    [InlineData("output_files=2147483648")]
    [InlineData("inserted='bad'")]
    [InlineData("updated=1.25")]
    [InlineData("deleted=x'30'")]
    [InlineData("unchanged_rows=-1")]
    public void InvalidReceiptNumbersCannotProvePublication(string mutation)
    {
        catalog.Publish(create, default);
        using var db = Connection();
        using var sql = db.CreateCommand();
        sql.CommandText = $"UPDATE qengine_iceberg_commits SET {mutation}";
        Assert.Equal(1, sql.ExecuteNonQuery());

        var reopened = IcebergLocalCatalog.OpenWritable(root.FullName, ["db"]);
        var error = Assert.Throws<IcebergCommitUnknownException>(() =>
            reopened.Reconcile(["db", "orders"], create.OperationId));
        Assert.Equal(create.OperationId, error.OperationId);
        Assert.IsType<InvalidDataException>(error.InnerException);
        Assert.Throws<IcebergCommitUnknownException>(() => reopened.Publish(create, default));
        Assert.Throws<IcebergConflictException>(() => reopened.Publish(create with { Fingerprint = "other" }, default));
        Assert.Equal("v1", Head());
    }

    [Fact]
    public void ReceiptNumbersRetainExactIntegerBoundsAndNullableSnapshots()
    {
        var request = create with { SnapshotId = null, Rows = 0 };
        var receipt = catalog.Publish(request, default);
        Assert.Equal(receipt with { Replayed = true }, catalog.Reconcile(["db", "orders"], request.OperationId));
        var next = create with
        {
            OperationId = Guid.NewGuid(), BaseLocation = "v1", Location = "v2", SnapshotId = long.MaxValue,
            Rows = long.MaxValue, InputFiles = int.MaxValue, OutputFiles = int.MaxValue, Inserted = long.MaxValue
        };
        var update = catalog.Publish(next, default);
        Assert.Equal(update with { Replayed = true }, catalog.Publish(next, default));
    }

    [Fact]
    public void FailedReceiptWriteRollsBackHead()
    {
        catalog.Publish(create, default);
        using var db = Connection();
        using var trigger = db.CreateCommand();
        trigger.CommandText = """
            CREATE TRIGGER fail_receipt BEFORE INSERT ON qengine_iceberg_commits BEGIN SELECT RAISE(ABORT,'injected failure'); END
            """;
        trigger.ExecuteNonQuery();
        var update = create with { OperationId = Guid.NewGuid(), BaseLocation = "v1", Location = "v2" };
        Assert.Throws<SqliteException>(() => catalog.Publish(update, default));
        Assert.Equal("v1", Head());
        Assert.Null(catalog.Reconcile(["db", "orders"], update.OperationId));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ConcurrentCreatorsPublishOnce(bool identical)
    {
        var attempts = Enumerable.Range(0, 4).Select(_ => Task.Run(() =>
        {
            var request = identical ? create : create with { OperationId = Guid.NewGuid() };
            try { return catalog.Publish(request, default).Replayed ? "replay" : "commit"; }
            catch (IcebergConflictException) { return "conflict"; }
        })).ToArray();
        var results = await Task.WhenAll(attempts);
        Assert.Single(results, r => r == "commit");
        Assert.Equal(3, results.Count(r => r == (identical ? "replay" : "conflict")));
    }

    [Fact]
    public void GrantsAndCancellationPrecedeSubmission()
    {
        Assert.Throws<UnauthorizedAccessException>(() => new IcebergLocalCatalog(root.FullName).CreateNamespace("db"));
        Assert.Throws<UnauthorizedAccessException>(() => catalog.WritableName(["other", "orders"]));
        Assert.Throws<ArgumentException>(() => catalog.WritableName(["db", "../orders"]));
        Assert.ThrowsAny<OperationCanceledException>(() => catalog.Publish(create, new(true)));
        Assert.Null(catalog.Reconcile(["db", "orders"], create.OperationId));
    }

    private SqliteConnection Connection()
    {
        var db = new SqliteConnection(new SqliteConnectionStringBuilder
            { DataSource = Path.Combine(root.FullName, "catalog.db"), Pooling = false }.ToString());
        db.Open();
        return db;
    }

    private string? Head()
    {
        using var db = Connection();
        using var sql = db.CreateCommand();
        sql.CommandText = "SELECT metadata_location FROM iceberg_tables WHERE table_name='orders'";
        return (string?)sql.ExecuteScalar();
    }
}
