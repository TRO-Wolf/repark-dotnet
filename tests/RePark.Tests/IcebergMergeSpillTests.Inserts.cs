using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using System.Text.Json;
using Xunit;

namespace QEngine.Tests;

public sealed partial class IcebergMergeSpillTests
{
    [Theory]
    [InlineData(1, 1027)]
    [InlineData(256, 7)]
    public void InsertWindowsCountEveryInsertAndReconcileBeforeTheNextBatch(int window, int queries)
    {
        var options = Options();
        var metrics = Execute(options, () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(options, Schema, [0, 1], window);
            for (int start = 0; start < 1025; start += 1024)
            {
                spill.BeginInsertWindow();
                try
                {
                    for (int i = start; i < Math.Min(start + 1024, 1025); i++) spill.Add(new(Values(i, "key")));
                }
                finally { spill.EndInsertWindow(); }
                // Simulate the next producer/operator taking every byte not occupied by SQLite.
                using var producer = QueryResources.Current.SpillAccount("next producer batch");
                Assert.InRange(spill.DiskBytes, 4096, options.MaxSpillBytes - 4096);
                producer.Reserve(producer.AvailableBytes);
                Assert.Equal(options.MaxSpillBytes, producer.HeldBytes + spill.DiskBytes);
            }
            Assert.Equal(1025, spill.Inserts);
            Assert.Equal(Enumerable.Range(0, 1025), spill.Unmatched(default).Select(row => (int)row.Values[0]!));
            Assert.Equal(queries, spill.PageCountQueries);
        });
        AssertReleased(metrics);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(256)]
    public void WindowBoundaryDuplicatesAndAddMatchInterleavingKeepTheirSemantics(int window)
    {
        var metrics = Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1], window);
            spill.BeginInsertWindow();
            try
            {
                for (int i = 0; i < 256; i++) spill.Add(new(Values(i, "key")));
                spill.Add(new(Values(0, "key")));
                Assert.Throws<InvalidOperationException>(() => spill.Match([0, "key"], true));
                Assert.NotNull(spill.Match([1, "key"], true));
                Assert.True(spill.DiskBytes < Options().MaxSpillBytes);
                spill.Add(new(Values(256, "key")));
                Assert.NotNull(spill.Match([256, "key"], true));
                Assert.True(spill.Match([0, "key"], false)!.Duplicate);
                spill.Add(new(Values(null, "key")));
            }
            finally { spill.EndInsertWindow(); }
            Assert.Equal(Enumerable.Range(2, 254).Select(i => (object?)i).Append(null),
                spill.Unmatched(default).Select(row => row.Values[0]));
            Assert.Equal(259, spill.Inserts);
        });
        AssertReleased(metrics);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(256)]
    public void WindowedSqliteFullClosesTheDatabaseWithoutQueryingFailedTransaction(int window)
    {
        var options = Options(64 << 10);
        var metrics = Execute(options, () =>
        {
            using var other = QueryResources.Current.SpillAccount("concurrent source operator");
            other.Reserve(40 << 10);
            using var spill = new IcebergRowMutation.MergeSpill(options, Schema, [0, 1], window);
            long queries = spill.PageCountQueries;
            spill.BeginInsertWindow();
            try
            {
                var row = Values(0, "key");
                row[8] = new byte[32 << 10];
                Assert.Throws<StateLimitException>(() => spill.Add(new(row)));
                Assert.Equal(queries, spill.PageCountQueries);
                Assert.Equal(0, spill.DiskBytes);
                Assert.Equal(0, spill.Bytes);
                Assert.Throws<ObjectDisposedException>(() => spill.Add(new(Values(1, "key"))));
            }
            finally { spill.EndInsertWindow(); }
        });
        Assert.True(metrics.PeakSpillBytes <= options.MaxSpillBytes);
        AssertReleased(metrics);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(256)]
    public void OversizedValuesAndPageSplitsKeepANonPageAlignedCapEffective(int window)
    {
        var options = Options((128 << 10) + 123);
        var metrics = Execute(options, () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(options, Schema, [0, 1], window);
            var row = Values(1, "large");
            row[8] = new byte[64 << 10];
            spill.BeginInsertWindow();
            try { spill.Add(new(row)); }
            finally { spill.EndInsertWindow(); }
            Assert.Equal(0, spill.DiskBytes % 4096);
            Assert.True(spill.DiskBytes < options.MaxSpillBytes);
            AssertValues(row, spill.Match([1, "large"], true)!.Values);
            spill.BeginInsertWindow();
            try
            {
                row[0] = 2;
                Assert.Throws<StateLimitException>(() => spill.Add(new(row)));
                Assert.Equal(0, spill.DiskBytes);
            }
            finally { spill.EndInsertWindow(); }
        });
        Assert.True(metrics.PeakSpillBytes <= options.MaxSpillBytes);
        AssertReleased(metrics);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(256)]
    public void CancellationAndEncodingFailuresReleaseAnUnfinishedInsertWindow(int window)
    {
        var options = Options();
        var metrics = Execute(options, () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(options, Schema, [0, 1], window);
            using var stop = new CancellationTokenSource();
            spill.BeginInsertWindow();
            try
            {
                Assert.ThrowsAny<OperationCanceledException>(() =>
                {
                    for (int i = 0; i < 257; i++)
                    {
                        stop.Token.ThrowIfCancellationRequested();
                        spill.Add(new(Values(i, "key")));
                        if (i == 17) stop.Cancel();
                    }
                });
            }
            finally { spill.EndInsertWindow(); }
            Assert.Equal(18, spill.Inserts);
            Assert.True(spill.DiskBytes < options.MaxSpillBytes);
            using var memory = QueryResources.Current.MemoryAccount("encoding pressure");
            memory.Reserve(memory.AvailableBytes - 1024);
            spill.BeginInsertWindow();
            try
            {
                var row = Values(19, "key");
                row[8] = new byte[32 << 10];
                Assert.Throws<StateLimitException>(() => spill.Add(new(row)));
            }
            finally { spill.EndInsertWindow(); }
            Assert.Equal(18, spill.Inserts);
            Assert.True(spill.DiskBytes < options.MaxSpillBytes);
            memory.Release(memory.HeldBytes);
            Assert.Equal(Enumerable.Range(0, 18), spill.Unmatched(default).Select(row => (int)row.Values[0]!));
        });
        AssertReleased(metrics);
    }

    [Fact]
    public async Task SourceProducerCanUseTheUnusedSpillBudgetBeforeAdvancingItsNextBatch()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, true), new Field("value", Int64Type.Default, true)], null);
        var catalog = IcebergLocalCatalog.OpenWritable(Path.Combine(root, "catalog"), ["db"]);
        catalog.CreateNamespace("db");
        string[] name = ["db", "target"];
        Relation Rows(int start, int count) => new(schema, _ => [Batch(start, count)]);
        RecordBatch Batch(int start, int count) => BatchViews.Build(schema, count,
            _ => ArrowValues.Build(Int64Type.Default, Enumerable.Range(start, count).Select(i => (object?)(long)i)));
        var first = await catalog.WriteAsync(new(name, IcebergWriteMode.Create, Guid.NewGuid(), IcebergDataWriter.SchemaJson(schema)),
            (target, spec, directory, token) =>
            {
                var output = IcebergDataWriter.WriteWithDigest(Rows(0, 1), target, spec, directory, token);
                return new(output.Files, output.InputSha256);
            });
        string scratch = Directory.CreateDirectory(Path.Combine(root, "spill")).FullName;
        var options = new EngineOptions(MaxStateRows: 64, MaxSpillBytes: 8 << 20, SpillDirectory: scratch);
        int advances = 0;
        IEnumerable<RecordBatch> Source(CancellationToken token)
        {
            for (int start = 0; start < 1025; start += 1024)
            {
                token.ThrowIfCancellationRequested();
                yield return Batch(start, Math.Min(1024, 1025 - start));
                // This runs inside producer MoveNext, after the index consumed its last batch.
                using var producer = QueryResources.Current.SpillAccount("producer next batch");
                Assert.True(producer.AvailableBytes > options.MaxSpillBytes / 2);
                producer.Reserve(producer.AvailableBytes);
                advances++;
            }
        }
        var clause = JsonSerializer.SerializeToElement(SqlPlanner.ParseMergeClause(
            "t.id=s.id WHEN NOT MATCHED THEN INSERT *", "t", "s"));
        var result = await IcebergRowMutation.SqlMergeAsync(catalog,
            new(name, IcebergWriteMode.Overwrite, Guid.NewGuid(), "sqlMerge", first.TableUuid, first.SnapshotId, true, ExpectedSchemaId: 0, ExpectedSpecId: 0),
            new(schema, Source), clause, options, 16 << 20);
        Assert.Equal(1024, result.Inserted);
        Assert.Equal(2, advances);
        Assert.Empty(Directory.GetFileSystemEntries(scratch));
    }

    [Fact]
    public void FailedInsertWindowReconciliationDisposesEveryAccount()
    {
        var metrics = Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1], 256);
            spill.BeginInsertWindow();
            spill.Add(new(Values(1, "key")));
            var field = typeof(IcebergRowMutation.MergeSpill).GetField("db",
                System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            Assert.IsType<Microsoft.Data.Sqlite.SqliteConnection>(field.GetValue(spill)).Close();
            Assert.Throws<InvalidOperationException>(() => spill.EndInsertWindow());
            Assert.Equal(0, spill.DiskBytes);
            Assert.Equal(0, spill.Bytes);
        });
        AssertReleased(metrics);
    }
}
