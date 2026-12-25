using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace QEngine.Iceberg.Tests.Merge;

public sealed class LocalMergeContractTests : IDisposable
{
    private const string Schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":false,"type":"long"}]}""";
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-merge-contract-").FullName;
    private readonly IcebergLocalCatalog _catalog;
    private readonly string[] _name = ["db", "orders"];

    public LocalMergeContractTests()
    {
        _catalog = IcebergLocalCatalog.OpenWritable(_root, ["db"]);
        _catalog.CreateNamespace("db");
    }

    [Fact]
    public async Task PersistsEmptyTargetNoopAndSeparatesOperationKinds()
    {
        var created = await Create();
        var request = Request(created);
        var before = (await _catalog.LoadTableAsync(_name)).MetadataLocation;
        var result = await _catalog.MergeAsync(request, new string('0', 64), (_, _, _) => new([], new(0, 0, 0, 0)));
        Assert.True(result.Unchanged);
        Assert.Equal("merge", result.Kind);
        Assert.Equal(0, result.Rows);
        Assert.Equal(before, (await _catalog.LoadTableAsync(_name)).MetadataLocation);
        var replay = await _catalog.MergeAsync(request, new string('0', 64), (_, _, _) => throw new Exception("must not restage"));
        Assert.Equal(result with { Replayed = true }, replay);
        await Assert.ThrowsAsync<IcebergConflictException>(() => _catalog.MergeAsync(request, new string('1', 64), (_, _, _) => throw new Exception()));
        await Assert.ThrowsAsync<IcebergConflictException>(() => _catalog.MergeAsync(request with { OperationId = created.OperationId }, new string('0', 64), (_, _, _) => throw new Exception()));
    }

    [Fact]
    public async Task ValidatesCountsAndScopeFingerprintWithoutChangingTarget()
    {
        var created = await Create();
        var request = Request(created);
        await Assert.ThrowsAsync<InvalidDataException>(() => _catalog.MergeAsync(request, new string('0', 64), (_, _, _) => new([], new(0, 0, 1, 0))));
        Assert.Null(_catalog.Reconcile(_name, request.OperationId));
        using var scope = JsonDocument.Parse("""{"op":"lt","left":{"col":"id"},"right":{"lit":5}}""");
        using var reordered = JsonDocument.Parse("""{"right":{"lit":5},"left":{"col":"id"},"op":"lt"}""");
        var first = await _catalog.MergeAsync(request with { DeleteMissingIn = scope.RootElement }, new string('0', 64), (_, _, _) => new([], new(0, 0, 0, 0)));
        var replay = await _catalog.MergeAsync(request with { DeleteMissingIn = reordered.RootElement }, new string('0', 64), (_, _, _) => throw new Exception("must not restage"));
        Assert.Equal(first with { Replayed = true }, replay);
    }

    [Fact]
    public async Task RejectsUnsupportedPartitionsBeforeCallingStage()
    {
        var created = await Create();
        var table = await _catalog.LoadTableAsync(_name);
        var root = JsonNode.Parse(table.Metadata.RawJson.GetRawText())!.AsObject();
        root["partition-specs"]![0]!["fields"] = JsonNode.Parse("""[{"source-id":1,"field-id":1000,"name":"id_bucket","transform":"bucket[8]"}]""");
        root["last-partition-id"] = 1000;
        var path = Path.Combine(Path.GetDirectoryName(new Uri(table.MetadataLocation).LocalPath)!, "partitioned.metadata.json");
        File.WriteAllText(path, root.ToJsonString());
        _catalog.Publish(new("db", "orders", Guid.NewGuid(), "partition-change", table.MetadataLocation, new Uri(path).AbsoluteUri,
            table.Metadata.TableUuid, table.Metadata.CurrentSnapshotId, 0), default);
        await Assert.ThrowsAsync<NotSupportedException>(() => _catalog.MergeAsync(Request(created), new string('0', 64), (_, _, _) => throw new Exception("must not stage")));
    }

    [Fact]
    public void ValidatesGrantsKeysAndLimitsBeforeInputConsumption()
    {
        var request = new IcebergMergeRequest(_name, Guid.NewGuid(), null, 1, ["id"]);
        _catalog.ValidateMergeRequest(request);
        Assert.Throws<UnauthorizedAccessException>(() => _catalog.ValidateMergeRequest(request with { Identifier = ["elsewhere", "orders"] }));
        Assert.Throws<ArgumentException>(() => _catalog.ValidateMergeRequest(request with { Keys = [] }));
        Assert.Throws<ArgumentException>(() => _catalog.ValidateMergeRequest(request with { Keys = ["id", "id"] }));
        Assert.Throws<ArgumentException>(() => _catalog.ValidateMergeRequest(request with { StampColumns = ["id"] }));
        Assert.Throws<ArgumentException>(() => _catalog.ValidateMergeRequest(request with { ExpectedSnapshotId = 0 }));
        Assert.Throws<ArgumentOutOfRangeException>(() => _catalog.ValidateMergeRequest(request with { Options = new() { MaxMemoryBytes = 0 } }));
    }

    private Task<IcebergWriteReceipt> Create() => _catalog.WriteAsync(new(_name, IcebergWriteMode.Create, Guid.NewGuid(), Schema),
        (_, _, _) => new([], new string('0', 64)));
    private IcebergMergeRequest Request(IcebergWriteReceipt created) => new(_name, Guid.NewGuid(), created.TableUuid, created.SnapshotId!.Value, ["id"]);
    public void Dispose() => Directory.Delete(_root, recursive: true);
}
