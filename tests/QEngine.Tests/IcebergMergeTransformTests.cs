using System.Security.Cryptography;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergMergeTransformTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-merge-transforms-").FullName;
    private readonly IcebergLocalCatalog catalog;
    private static readonly string[] Name = ["db", "target"];
    private static readonly Schema Schema = new([new Field("id", Int64Type.Default, true),
        new Field("value", Int64Type.Default, true), new Field("event", Date32Type.Default, true)], null);
    private const string Clause = "t.id=s.id WHEN MATCHED AND s.value<>0 THEN " +
        "UPDATE SET id=t.id+s.value, value=t.value+s.value, event=s.event " +
        "WHEN NOT MATCHED AND s.value<>0 THEN INSERT *";

    public IcebergMergeTransformTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Theory]
    [InlineData("bucket", false)]
    [InlineData("bucket", true)]
    [InlineData("temporal", false)]
    public async Task HistoricalTransformsPruneOnlyProvenDisjointFilesAndRouteMovedRows(string kind, bool ranges)
    {
        bool bucket = kind == "bucket";
        long safe = Enumerable.Range(1000, 1000).First(id => new[] { 8, 16 }.All(count =>
            new long[] { 11, 81, 25 }.All(key => IcebergTransforms.Bucket("long", (long)id, count) !=
                IcebergTransforms.Bucket("long", key, count))));
        await Write([[11L, 100L, -1], [99L, 200L, 0]], create: true);
        await Evolve(new IcebergPartitionChange("add", bucket ? "id_bucket8" : "event_day", bucket ? "id" : "event", bucket ? "bucket[8]" : "day"));
        await Write([[11L, 300L, Day(2024, 2, 29)], [safe, 500L, Day(2030, 1, 1)], [null, 600L, null]]);
        await Evolve(new("remove", bucket ? "id_bucket8" : "event_day"),
            new("add", bucket ? "id_bucket16" : "event_month", bucket ? "id" : "event", bucket ? "bucket[16]" : "month"));
        await Write([[11L, 700L, Day(2024, 3, 1)], [safe, 800L, Day(2031, 1, 1)], [null, 900L, null]]);
        var initial = await catalog.LoadTableAsync(Name);
        var pinned = QueryEngine.BindIceberg(initial);
        var pin = IcebergScanPin.Create(initial);
        var before = await Tasks(initial);
        var originalRows = Rows(pinned);
        Assert.Equal(new[] { 0, 1, 2 }, before.Select(task => task.SpecId).Distinct().Order());
        Assert.All(before, task => Assert.Null(task.Data.DataFile.LowerBounds));
        var source = new List<object?[]> { new object?[] { 11L, 14L, Day(1969, 12, 1) },
            new object?[] { null, 9L, null }, new object?[] { 81L, 5L, Day(2024, 2, 29) } };
        if (ranges) source.AddRange(Enumerable.Range(12, 64).Select(id => new object?[] { (long)id, 0L, null }));

        // Missing key statistics never turn an unpartitioned file into a non-candidate.
        await AssertRequiredFile(initial, Assert.Single(before, task => task.SpecId == 0), source.ToArray());
        if (ranges || !bucket)
        {
            // Bucket ranges are not monotone; a date payload partition says nothing about the id key.
            var unknown = Assert.Single(before, task => task.SpecId == 1 && Rows(QueryEngine.BindIcebergFiles(initial,
                new HashSet<string> { task.Data.DataFile.FilePath })).Any(row => row.Id == safe));
            await AssertRequiredFile(initial, unknown, source.ToArray());
        }
        var retained = before.Where(task => bucket && task.SpecId != 0 &&
            (task.Data.DataFile.Partition.Values.Single() is null || !ranges &&
                Convert.ToInt32(task.Data.DataFile.Partition.Values.Single()) == IcebergTransforms.Bucket("long", safe, task.SpecId == 1 ? 8 : 16))).ToArray();
        Assert.Equal(bucket ? ranges ? 2 : 4 : 0, retained.Length);
        var identities = retained.ToDictionary(task => task.Data.DataFile.FilePath, Identity);
        var saved = retained.ToDictionary(task => task.Data.DataFile.FilePath,
            task => File.ReadAllBytes(catalog.Files.Resolve(task.Data.DataFile.FilePath)));
        IcebergWriteReceipt receipt;
        try
        {
            foreach (var (path, bytes) in saved) File.WriteAllBytes(catalog.Files.Resolve(path), new byte[bytes.Length]);
            receipt = await Merge(initial, source.ToArray());
        }
        finally
        {
            foreach (var (path, bytes) in saved) File.WriteAllBytes(catalog.Files.Resolve(path), bytes);
        }
        Assert.Equal((3L, 2L, 0L), (receipt.Updated, receipt.Inserted, receipt.Deleted));
        var after = await catalog.LoadTableAsync(Name);
        var tasks = await Tasks(after);
        Assert.Equal(retained.Select(task => task.Data.DataFile.FilePath).Order(),
            before.Select(task => task.Data.DataFile.FilePath).Intersect(tasks.Select(task => task.Data.DataFile.FilePath)).Order());
        Assert.All(tasks.Where(task => !identities.ContainsKey(task.Data.DataFile.FilePath)), task => Assert.Equal(2, task.SpecId));
        var expected = Sort(originalRows.Where(row => row.Id != 11).Concat([
            (25L, 114L, Day(1969, 12, 1)), (25L, 314L, Day(1969, 12, 1)), (25L, 714L, Day(1969, 12, 1)),
            (null, 9L, null), (81L, 5L, Day(2024, 2, 29))]));
        Assert.Equal(expected, Rows(QueryEngine.BindIceberg(after)));
        Assert.Equal(originalRows, Rows(pinned));
        Assert.Equal(originalRows, Rows(QueryEngine.BindIceberg(await pin.ReopenAsync(catalog.Files))));
        await AssertPhysicalRows(after);
        var intermediate = QueryEngine.BindIceberg(after);
        var moved = await Merge(after, [[25L, -37L, 0], [null, 8L, null]]);
        Assert.Equal((3L, 1L), (moved.Updated, moved.Inserted));
        var final = await catalog.LoadTableAsync(Name);
        Assert.Equal(expected, Rows(intermediate));
        Assert.Equal(Sort(expected.Where(row => row.Id != 25).Concat([
            (-12L, 77L, 0), (-12L, 277L, 0), (-12L, 677L, 0), (null, 8L, null)])), Rows(QueryEngine.BindIceberg(final)));
        await AssertPhysicalRows(final);
        var finalTasks = await Tasks(final);
        foreach (var (path, identity) in identities)
            Assert.Equal(identity, Identity(Assert.Single(finalTasks, task => task.Data.DataFile.FilePath == path)));
    }

    private async Task AssertRequiredFile(IcebergTable head, IcebergScanTask task, object?[][] source)
    {
        string path = catalog.Files.Resolve(task.Data.DataFile.FilePath);
        var bytes = File.ReadAllBytes(path);
        try
        {
            File.WriteAllBytes(path, new byte[bytes.Length]);
            await Assert.ThrowsAnyAsync<Exception>(() => Merge(head, source));
        }
        finally { File.WriteAllBytes(path, bytes); }
        Assert.Equal(head.MetadataLocation, (await catalog.LoadTableAsync(Name)).MetadataLocation);
    }

    private async Task<IcebergWriteReceipt> Merge(IcebergTable head, object?[][] rows) =>
        await IcebergRowMutation.SqlMergeAsync(catalog, new(Name, IcebergWriteMode.Overwrite, Guid.NewGuid(), "merge",
            head.Metadata.TableUuid, head.Metadata.CurrentSnapshotId, true, ExpectedSchemaId: head.Metadata.CurrentSchemaId,
            ExpectedSpecId: head.Metadata.DefaultSpecId), Input(rows),
            JsonSerializer.SerializeToElement(SqlPlanner.ParseMergeClause(Clause, "t", "s")), new(BatchSize: 2), 16L << 20);

    private Task<IcebergWriteReceipt> Write(object?[][] rows, bool create = false) =>
        catalog.WriteAsync(new(Name, create ? IcebergWriteMode.Create : IcebergWriteMode.Append,
            Guid.NewGuid(), IcebergDataWriter.SchemaJson(Schema)), (schema, spec, directory, token) =>
        {
            var output = IcebergDataWriter.WriteWithDigest(Input(rows), schema, spec, directory, token);
            return new(output.Files.Select(file => file with { LowerBounds = null, UpperBounds = null, ValueCounts = null,
                NullValueCounts = null, NaNValueCounts = null, ColumnSizes = null }).ToArray(), output.InputSha256);
        });

    private async Task Evolve(params IcebergPartitionChange[] changes)
    {
        var head = await catalog.LoadTableAsync(Name);
        await catalog.EvolvePartitionAsync(new(Name, Guid.NewGuid(), head.Metadata.TableUuid, head.Metadata.CurrentSnapshotId,
            head.Metadata.CurrentSchemaId, head.Metadata.DefaultSpecId, changes));
    }

    private async Task AssertPhysicalRows(IcebergTable table)
    {
        foreach (var task in await Tasks(table))
        {
            var file = task.Data.DataFile;
            var rows = Rows(QueryEngine.BindIcebergFiles(table, new HashSet<string> { file.FilePath }));
            Assert.Equal(file.RecordCount, rows.LongLength);
            Assert.Empty(task.Deletes);
            foreach (var field in table.Metadata.PartitionSpecs.Single(spec => spec.SpecId == task.SpecId).Fields)
                foreach (var row in rows)
                    Assert.Equal(IcebergTransforms.Apply(field.Transform, field.SourceId == 1 ? "long" : "date",
                        field.SourceId == 1 ? row.Id : row.Event is { } day ? (object)day : null), file.Partition[field.FieldId]);
        }
    }

    private string Identity(IcebergScanTask task) => JsonSerializer.Serialize(new
    {
        task.SpecId, task.Data.SnapshotId, task.Data.SequenceNumber, task.Data.FileSequenceNumber, task.Data.DataFile,
        Sha256 = Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(catalog.Files.Resolve(task.Data.DataFile.FilePath))))
    });

    private static async Task<IcebergScanTask[]> Tasks(IcebergTable table)
    {
        var tasks = new List<IcebergScanTask>();
        await foreach (var task in new IcebergScanPlanner().PlanAsync(table)) tasks.Add(task);
        return tasks.ToArray();
    }

    private static (long? Id, long? Value, int? Event)[] Rows(Relation input)
    {
        var rows = new List<(long?, long?, int?)>();
        foreach (var batch in input.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    rows.Add((((Int64Array)batch.Column(0)).GetValue(row), ((Int64Array)batch.Column(1)).GetValue(row),
                        ((Date32Array)batch.Column(2)).GetValue(row)));
        return Sort(rows);
    }

    private static (long? Id, long? Value, int? Event)[] Sort(IEnumerable<(long? Id, long? Value, int? Event)> rows) =>
        rows.OrderBy(row => row.Id).ThenBy(row => row.Value).ThenBy(row => row.Event).ToArray();
    private static int Day(int year, int month, int day) => new DateOnly(year, month, day).DayNumber - new DateOnly(1970, 1, 1).DayNumber;
    private static Relation Input(object?[][] rows) => new(Schema, token => rows.Chunk(3).Select(chunk =>
    {
        token.ThrowIfCancellationRequested();
        return BatchViews.Build(Schema, chunk.Length, column => ArrowValues.Build(Schema.GetFieldByIndex(column).DataType,
            chunk.Select(row => row[column])));
    }));
    public void Dispose() => Directory.Delete(root, recursive: true);
}
