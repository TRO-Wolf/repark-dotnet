using System.Security.Cryptography;
using System.Text.Json;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Compaction;

public sealed class CompactionPlanningTests
{
    private const string Prefix = "iceberg-fixture://v2-deletes/";
    private static string Fixture(string name) => Path.Combine(AppContext.BaseDirectory, "fixtures", "iceberg", "v2-deletes", name);

    [Fact]
    public async Task IndependentJavaFilesAreSelectedWithoutOpeningData()
    {
        var files = new IcebergLocalFileIO(Fixture(""), Prefix);
        var table = await IcebergTable.LoadAsync(files, Prefix + "contracts/append-only/v4.metadata.json");
        var plan = await IcebergCompactionPlan.CreateAsync(table, new() { SmallFileBytes = 10_000 });
        Assert.False(plan.IsNoOp);
        Assert.Equal(3, plan.SelectedFiles.Count);
        Assert.Equal(10, plan.Rows);
        Assert.Equal(plan.SelectedFiles.Sum(entry => entry.DataFile.FileSizeInBytes), plan.InputBytes);
        Assert.Equal(new[] { "a.parquet", "b.parquet", "c.parquet" }, plan.SelectedFiles.Select(entry => Path.GetFileName(entry.DataFile.FilePath)).Order());
    }

    [Fact]
    public async Task LiveDeleteFilesAreSelectedForDeleteAwareCompaction()
    {
        var files = new IcebergLocalFileIO(Fixture(""), Prefix);
        var table = await IcebergTable.LoadAsync(files, Prefix + "metadata/v3.metadata.json");
        var plan = await IcebergCompactionPlan.CreateAsync(table, new() { SmallFileBytes = 1 });
        Assert.True(plan.HasDeletes);
        Assert.False(plan.IsNoOp);
        Assert.NotEmpty(plan.SelectedFiles);
        Assert.NotEmpty(plan.ObsoleteDeleteFilePaths);
    }

    [Fact]
    public async Task SingleEligibleFileRemainsNoOpWithoutARewriteInputBudget()
    {
        var files = new IcebergLocalFileIO(Fixture(""), Prefix);
        var table = await IcebergTable.LoadAsync(files, Prefix + "contracts/append-only/v4.metadata.json");
        var plan = await IcebergCompactionPlan.CreateAsync(table, new()
        {
            SmallFileBytes = new FileInfo(Fixture("data/a.parquet")).Length, MaxRows = 1, MaxInputBytes = 1
        });
        Assert.True(plan.IsNoOp);
        Assert.Single(plan.SelectedFiles);
        Assert.Equal(4, plan.Rows);
    }

    [Theory]
    [InlineData("rows")]
    [InlineData("bytes")]
    [InlineData("files")]
    [InlineData("planning")]
    public async Task SelectionRejectsLimitsBeforeRewriting(string limit)
    {
        var files = new IcebergLocalFileIO(Fixture(""), Prefix);
        var table = await IcebergTable.LoadAsync(files, Prefix + "contracts/append-only/v4.metadata.json");
        var options = limit switch
        {
            "rows" => new IcebergCompactionOptions { MaxRows = 9 },
            "bytes" => new IcebergCompactionOptions { MaxInputBytes = 1 },
            "files" => new IcebergCompactionOptions { MaxInputFiles = 2 },
            _ => new IcebergCompactionOptions { MaxPlanningBytes = 1 }
        };
        await Assert.ThrowsAsync<InvalidDataException>(() => IcebergCompactionPlan.CreateAsync(table, options));
    }

    [Fact]
    public async Task NoOpReceiptIsDurableReplayedAndDistinctFromAnotherIntent()
    {
        using var root = new TemporaryDirectory();
        var catalog = IcebergLocalCatalog.OpenWritable(root.Path, ["sales"]);
        catalog.CreateNamespace("sales");
        string[] identifier = ["sales", "orders"];
        using var expected = JsonDocument.Parse(await File.ReadAllBytesAsync(Fixture("expected.json")));
        string schema = expected.RootElement.GetProperty("schema").GetRawText();
        await catalog.WriteAsync(new(identifier, IcebergWriteMode.Create, Guid.NewGuid(), schema), (_, directory, token) =>
        {
            token.ThrowIfCancellationRequested();
            string path = System.IO.Path.Combine(directory, "a.parquet"); File.Copy(Fixture("data/a.parquet"), path);
            return new([new IcebergDataFile { FilePath = new Uri(path).AbsoluteUri, Content = IcebergFileContent.Data,
                FileFormat = "PARQUET", RecordCount = 4, FileSizeInBytes = new FileInfo(path).Length, Partition = new Dictionary<int, object?>() }],
                Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(path))));
        });
        var table = await catalog.LoadTableAsync(identifier);
        var request = new IcebergCompactionRequest(identifier, Guid.NewGuid(), table.Metadata.TableUuid,
            table.Metadata.CurrentSnapshotId, table.Metadata.CurrentSchemaId);
        var receipt = await catalog.CompactAsync(request, (_, _, _) => throw new InvalidOperationException("No-op must not invoke the rewriter."));
        Assert.True(receipt.Unchanged); Assert.False(receipt.Replayed);
        Assert.Equal("compaction", receipt.Kind); Assert.Equal(0, receipt.InputFiles); Assert.Equal(0, receipt.OutputFiles); Assert.Equal(0, receipt.Rows);
        Assert.Equal(table.MetadataLocation, (await catalog.LoadTableAsync(identifier)).MetadataLocation);
        var replay = await catalog.CompactAsync(request, (_, _, _) => throw new InvalidOperationException("Replay must not rewrite data."));
        Assert.True(replay.Replayed); Assert.True(replay.Unchanged);
        Assert.Equal(replay, catalog.ReconcileCompaction(identifier, request.OperationId));
        await Assert.ThrowsAsync<IcebergConflictException>(() => catalog.CompactAsync(request with
        {
            Options = new IcebergCompactionOptions { SmallFileBytes = 1 }
        }, (_, _, _) => throw new InvalidOperationException()));
        Assert.Equal("compaction", catalog.Reconcile(identifier, request.OperationId)!.Kind);
    }

    [Fact]
    public async Task CancellationPreventsSelection()
    {
        var files = new IcebergLocalFileIO(Fixture(""), Prefix);
        var table = await IcebergTable.LoadAsync(files, Prefix + "contracts/append-only/v4.metadata.json");
        using var source = new CancellationTokenSource(); source.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => IcebergCompactionPlan.CreateAsync(table, cancellationToken: source.Token));
    }

    private sealed class TemporaryDirectory : IDisposable
    {
        private readonly DirectoryInfo directory = Directory.CreateTempSubdirectory("iceberg-compaction-library-");
        public string Path => directory.FullName;
        public void Dispose() => directory.Delete(true);
    }
}
