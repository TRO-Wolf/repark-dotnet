using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergDynamicPartitionOverwriteTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-native-dynamic-").FullName;
    private static readonly Schema Arrow = new([new Field("id", Int64Type.Default, false),
        new Field("event", Date32Type.Default, true), new Field("label", StringType.Default, true),
        new Field("amount", new Decimal128Type(12, 2), true)], null);

    [Fact]
    public async Task NativeDynamicOverwriteReplacesCompositeTransformedAndNullPartitionsAndRetainsPins()
    {
        var catalog = IcebergLocalCatalog.OpenWritable(Path.Combine(root, "catalog"), ["db"]);
        catalog.CreateNamespace("db");
        string[] name = ["db", "events"];
        var changes = new IcebergPartitionChange[] { new("add", "event_day", "event", "day"),
            new("add", "id_bucket", "id", "bucket[4]"), new("add", "label_prefix", "label", "truncate[1]"),
            new("add", "amount_trunc", "amount", "truncate[10]") };
        async Task<IcebergWriteReceipt> Write(IcebergWriteMode mode, object?[][] rows, Guid? id = null) =>
            await catalog.WriteAsync(new(name, mode, id ?? Guid.NewGuid(), IcebergDataWriter.SchemaJson(Arrow),
                InitialPartition: mode == IcebergWriteMode.Create ? changes : null), (schema, spec, directory, token) =>
            {
                var result = IcebergDataWriter.WriteWithDigest(Input(rows), schema, spec, directory, token);
                return new(result.Files, result.InputSha256);
            });
        await Write(IcebergWriteMode.Create, [[34L, 19782, "😀old", (Int128)(-1234)], [35L, 19783, "march", (Int128)1000],
            [36L, null, null, null], [34L, 19782, "abc", (Int128)(-1234)]]);
        await Write(IcebergWriteMode.Append, [[34L, 19782, "😀older", (Int128)(-1232)]]);
        var pinned = await catalog.LoadTableAsync(name);
        var operation = Guid.NewGuid();
        var replacement = new object?[][] { [34L, 19782, "😀new", (Int128)(-1231)], [36L, null, null, null] };
        var receipt = await Write(IcebergWriteMode.OverwritePartitions, replacement, operation);
        Assert.Equal(2, receipt.Rows);
        var current = await catalog.LoadTableAsync(name);
        Assert.Equal(new[] { "abc", "march", "😀new", "<null>" }.Order(), Labels(current));
        Assert.Equal(new[] { "abc", "march", "😀old", "😀older", "<null>" }.Order(), Labels(pinned));
        Assert.Equal(3, current.Metadata.Snapshots.Count);
        Assert.Equal("4", current.Metadata.SelectSnapshot()!.Summary["total-records"]);
        Assert.Equal("3", current.Metadata.SelectSnapshot()!.Summary["deleted-records"]);
        Assert.True((await Write(IcebergWriteMode.OverwritePartitions, replacement, operation)).Replayed);
        Assert.True((await Write(IcebergWriteMode.OverwritePartitions, [])).Unchanged);
        Assert.Equal(current.MetadataLocation, (await catalog.LoadTableAsync(name)).MetadataLocation);
        var pinnedPaths = new List<string>();
        await foreach (var task in new IcebergScanPlanner().PlanAsync(pinned)) pinnedPaths.Add(task.Data.DataFile.FilePath);
        var currentPaths = new List<string>();
        await foreach (var task in new IcebergScanPlanner().PlanAsync(current)) currentPaths.Add(task.Data.DataFile.FilePath);
        Assert.Equal(2, pinnedPaths.Intersect(currentPaths).Count());
        Assert.All(pinnedPaths, path => Assert.True(File.Exists(new Uri(path).LocalPath)));
    }

    private static IEnumerable<string> Labels(IcebergTable table)
    {
        var labels = new List<string>();
        foreach (var batch in QueryEngine.BindIceberg(table).Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++) labels.Add(((StringArray)batch.Column(2)).GetString(row) ?? "<null>");
        return labels.Order();
    }
    private static Relation Input(object?[][] rows)
    {
        return new(Arrow, Read);
        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            if (rows.Length > 0)
                yield return new RecordBatch(Arrow, Enumerable.Range(0, Arrow.FieldsList.Count).Select(column =>
                    ArrowValues.Build(Arrow.GetFieldByIndex(column).DataType, rows.Select(row => row[column]))), rows.Length);
        }
    }
    public void Dispose() => Directory.Delete(root, recursive: true);
}
