using System.Security.Cryptography;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergMergeSpecEvolutionTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-merge-specs-").FullName;
    private readonly IcebergLocalCatalog catalog;
    private static readonly string[] Name = ["db", "target"];
    private static readonly Schema Schema = new([new Field("id", Int64Type.Default, true),
        new Field("value", Int64Type.Default, true)], null);
    private const string Clause = "t.id=s.id WHEN MATCHED AND s.value<>0 THEN " +
        "UPDATE SET id=t.id+s.value, value=t.value+s.value " +
        "WHEN NOT MATCHED AND s.value<>0 THEN INSERT *";

    public IcebergMergeSpecEvolutionTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WriterSpecPruningKeepsUnknownsAndMovesRowsUsingCurrentSpec(bool sourceRanges)
    {
        // No optional metrics: the old unpartitioned file is unknown, while the
        // identity and truncate files must be projected with their own writer spec.
        await Write([[11L, 100L], [99L, 200L]], create: true);
        await Evolve(new IcebergPartitionChange("add", "id_partition", "id", "identity"));
        await Write([[11L, 300L], [1001L, 500L], [null, 600L]]);
        await Evolve(new("remove", "id_partition"), new("add", "id_tens", "id", "truncate[10]"));
        await Write([[11L, 700L], [12L, 701L], [2001L, 800L], [null, 900L]]);
        var initial = await catalog.LoadTableAsync(Name);
        var pinned = QueryEngine.BindIceberg(initial);
        var pin = IcebergScanPin.Create(initial);
        var before = await Tasks(initial);
        Assert.Equal(new[] { 0, 1, 2 }, before.Select(task => task.SpecId).Distinct().Order());
        Assert.All(before, task => Assert.True(task.Data.DataFile.LowerBounds is null or { Count: 0 }));
        var expectedBefore = Rows(pinned);
        var retained = before.Where(task => task.SpecId != 0 && task.Data.DataFile.Partition.Values.Any(value =>
            value is null || Convert.ToInt64(value) >= 1000)).ToArray();
        Assert.Equal(4, retained.Length);
        var identities = retained.ToDictionary(task => task.Data.DataFile.FilePath, Identity);
        var bytes = retained.ToDictionary(task => task.Data.DataFile.FilePath,
            task => File.ReadAllBytes(catalog.Files.Resolve(task.Data.DataFile.FilePath)));
        var source = new List<object?[]> { new object?[] { 11L, 14L }, new object?[] { null, 9L }, new object?[] { 81L, 5L } };
        if (sourceRanges) source.AddRange(Enumerable.Range(12, 64).Select(id => new object?[] { (long)id, 0L }));
        IcebergWriteReceipt merged;
        try
        {
            // Opening any skipped footer or row group now fails, despite unchanged file lengths.
            foreach (var (path, contents) in bytes) File.WriteAllBytes(catalog.Files.Resolve(path), new byte[contents.Length]);
            merged = await Merge(initial, source.ToArray());
        }
        finally
        {
            foreach (var (path, contents) in bytes) File.WriteAllBytes(catalog.Files.Resolve(path), contents);
        }
        Assert.Equal((3L, 2L, 0L), (merged.Updated, merged.Inserted, merged.Deleted));
        var after = await catalog.LoadTableAsync(Name);
        var tasks = await Tasks(after);
        Assert.Equal(retained.Select(task => task.Data.DataFile.FilePath).Order(),
            before.Select(task => task.Data.DataFile.FilePath).Intersect(tasks.Select(task => task.Data.DataFile.FilePath)).Order());
        foreach (var task in tasks.Where(task => identities.ContainsKey(task.Data.DataFile.FilePath)))
            Assert.Equal(identities[task.Data.DataFile.FilePath], Identity(task));
        Assert.All(tasks.Where(task => !identities.ContainsKey(task.Data.DataFile.FilePath)), task => Assert.Equal(2, task.SpecId));
        var expected = expectedBefore.Where(row => row.Id != 11).Concat([(25L, 114L), (25L, 314L), (25L, 714L),
            (null, 9L), (81L, 5L)]).ToArray();
        Assert.Equal(Sort(expected), Rows(QueryEngine.BindIceberg(after)));
        Assert.Equal(expectedBefore, Rows(pinned));
        Assert.Equal(expectedBefore, Rows(QueryEngine.BindIceberg(await pin.ReopenAsync(catalog.Files))));
        await AssertPhysicalRows(after);

        // Move all three matching rows again, across a negative truncate boundary.
        var intermediate = QueryEngine.BindIceberg(after);
        var moved = await Merge(after, [[25L, -37L], [null, 8L]]);
        Assert.Equal((3L, 1L), (moved.Updated, moved.Inserted));
        var final = await catalog.LoadTableAsync(Name);
        Assert.Equal(Sort(expected), Rows(intermediate));
        Assert.Equal(Sort(expected.Where(row => row.Item1 != 25).Concat([(-12L, 77L), (-12L, 277L), (-12L, 677L), (null, 8L)])),
            Rows(QueryEngine.BindIceberg(final)));
        await AssertPhysicalRows(final);
        var finalTasks = await Tasks(final);
        foreach (var (path, identity) in identities)
            Assert.Equal(identity, Identity(Assert.Single(finalTasks, task => task.Data.DataFile.FilePath == path)));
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
            var spec = table.Metadata.PartitionSpecs.Single(spec => spec.SpecId == task.SpecId);
            foreach (var row in rows)
                foreach (var field in spec.Fields)
                    Assert.Equal(IcebergTransforms.Apply(field.Transform, "long", row.Id), file.Partition[field.FieldId]);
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

    private static (long? Id, long? Value)[] Rows(Relation input)
    {
        var rows = new List<(long?, long?)>();
        foreach (var batch in input.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    rows.Add((((Int64Array)batch.Column(0)).GetValue(row), ((Int64Array)batch.Column(1)).GetValue(row)));
        return Sort(rows);
    }

    private static (long? Id, long? Value)[] Sort(IEnumerable<(long? Id, long? Value)> rows) =>
        rows.OrderBy(row => row.Id).ThenBy(row => row.Value).ToArray();

    private static Relation Input(object?[][] rows) => new(Schema, token => rows.Chunk(3).Select(chunk =>
    {
        token.ThrowIfCancellationRequested();
        return BatchViews.Build(Schema, chunk.Length, column => ArrowValues.Build(Int64Type.Default, chunk.Select(row => row[column])));
    }));

    public void Dispose() => Directory.Delete(root, recursive: true);
}
