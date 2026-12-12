using System.Security.Cryptography;
using System.Text.Json;
using Apache.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergPublicationTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory();
    private static readonly string Fixture = Path.Combine(AppContext.BaseDirectory, "fixtures/iceberg/v2-deletes");
    private static readonly string[] Table = ["sales", "orders"];
    private readonly IcebergLocalCatalog catalog;
    private readonly string schema;

    public IcebergPublicationTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root.FullName, ["sales"]);
        catalog.CreateNamespace("sales");
        using var json = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(Fixture, "expected.json")));
        schema = json.RootElement.GetProperty("schema").GetRawText();
    }

    public void Dispose() => root.Delete(true);

    private Task<IcebergWriteReceipt> Commit(string data, IcebergWriteMode mode, Guid id, long? expected = null) =>
        catalog.WriteAsync(new(Table, mode, id, schema, ExpectedSnapshotId: expected), (_, directory, token) =>
        {
            token.ThrowIfCancellationRequested();
            var source = Path.Combine(Fixture, "data", data + ".parquet");
            string path = Path.Combine(directory, "part.parquet");
            File.Copy(source, path);
            return new([new IcebergDataFile
            {
                FilePath = new Uri(path).AbsoluteUri, FileFormat = "PARQUET", RecordCount = data == "c" ? 2 : 4,
                FileSizeInBytes = new FileInfo(path).Length, Partition = new Dictionary<int, object?>(), Content = IcebergFileContent.Data
            }], Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(path))));
        });

    [Fact]
    public async Task NativePublicationPreservesHistoricalReadsAndUniqueEffects()
    {
        var createId = Guid.NewGuid();
        var created = await Commit("a", IcebergWriteMode.Create, createId);
        var pin = await catalog.LoadTableAsync(Table);
        Assert.Equal([1, 2, 3, 4], Rows(pin));
        var appendId = Guid.NewGuid();
        var appended = await Commit("b", IcebergWriteMode.Append, appendId, created.SnapshotId);
        var second = await catalog.LoadTableAsync(Table);
        Assert.Equal([1, 2, 3, 4, 5, 6, 7, 7], Rows(second));
        var replaced = await Commit("c", IcebergWriteMode.Overwrite, Guid.NewGuid(), appended.SnapshotId);
        Assert.Equal(created.TableUuid, replaced.TableUuid);
        Assert.True((await Commit("b", IcebergWriteMode.Append, appendId, created.SnapshotId)).Replayed);
        Assert.True((await Commit("a", IcebergWriteMode.Create, createId)).Replayed);
        await Assert.ThrowsAsync<IcebergConflictException>(() => Commit("c", IcebergWriteMode.Append, appendId, created.SnapshotId));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Commit("b", IcebergWriteMode.Append, Guid.NewGuid(), created.SnapshotId));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Commit("a", IcebergWriteMode.Create, Guid.NewGuid()));
        var fresh = await new IcebergLocalCatalog(root.FullName).LoadTableAsync(Table);
        Assert.Equal(3, fresh.Metadata.Snapshots.Count);
        Assert.Equal(2, fresh.Metadata.MetadataLog.Count);
        Assert.Equal([3, 8], Rows(fresh));
        Assert.Equal([1, 2, 3, 4], Rows(pin));
        Assert.Equal([1, 2, 3, 4, 5, 6, 7, 7], Rows(fresh, appended.SnapshotId));
        Assert.Equal(3, Directory.GetFiles(catalog.Files.Warehouse, "*.parquet", SearchOption.AllDirectories).Length);
    }

    [Fact]
    public async Task BrokenStageNeverCreatesVisibleTable()
    {
        await Assert.ThrowsAsync<IOException>(() => catalog.WriteAsync(new(Table, IcebergWriteMode.Create, Guid.NewGuid(), schema),
            (_, dir, _) =>
            {
                File.WriteAllText(Path.Combine(dir, "part.parquet"), "partial");
                throw new IOException("injected staging failure");
            }));
        await Assert.ThrowsAsync<KeyNotFoundException>(() => catalog.LoadTableAsync(Table).AsTask());
        Assert.Empty(Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories));
    }

    private static int[] Rows(IcebergTable table, long? snapshot = null)
    {
        var result = new List<int>();
        var scan = QueryEngine.BindIceberg(table, snapshotId: snapshot);
        foreach (var batch in scan.Read(default))
        {
            using (batch) result.AddRange(((Int32Array)batch.Column(0)).Values.ToArray());
        }
        return result.Order().ToArray();
    }
}
