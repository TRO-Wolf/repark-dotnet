using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergBinaryMergeTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-binary-merge-").FullName;
    private readonly IcebergLocalCatalog _catalog;
    private readonly string[] _name = ["test", "payloads"];
    private static readonly Schema Schema = new([new Field("id", Int64Type.Default, true),
        new Field("payload", BinaryType.Default, true), new Field("stamp", Int64Type.Default, true)], null);

    public IcebergBinaryMergeTests()
    {
        _catalog = IcebergLocalCatalog.OpenWritable(_root, ["test"]);
        _catalog.CreateNamespace("test");
    }

    [Fact]
    public async Task ScopedBinaryMergePreservesStampsNullEmptyAndOpaqueBytesAcrossReplay()
    {
        var opaque = Enumerable.Range(0, 256).Select(value => (byte)value).ToArray();
        object?[][] original = [[1L, null, 1L], [2L, System.Array.Empty<byte>(), 1L], [3L, opaque, 1L],
            [4L, new byte[] { 0, 255, 128 }, 1L], [5L, new byte[] { 1 }, 1L],
            [6L, null, 1L], [8L, System.Array.Empty<byte>(), 1L], [99L, null, 1L]];
        var created = await Create(Schema, original);
        using var scope = JsonDocument.Parse("""{"op":"lt","left":{"col":"id"},"right":{"lit":10}}""");
        var request = Request(created) with { DeleteMissingIn = scope.RootElement.Clone() };
        object?[][] incoming = [[7L, new byte[] { 255, 0, 128, 192 }, 2L], [6L, System.Array.Empty<byte>(), 2L],
            [5L, null, 2L], [4L, new byte[] { 0, 254, 128 }, 2L], [3L, opaque.ToArray(), 2L],
            [2L, System.Array.Empty<byte>(), 2L], [1L, null, 2L]];
        var result = await IcebergMerge.MergeAsync(_catalog, Input(Schema, incoming, 1), request);
        Assert.Equal((1, 3, 1, 4), (result.Inserted, result.Updated, result.Deleted, result.Unchanged));
        object?[][] expected = [[1L, null, 1L], [2L, System.Array.Empty<byte>(), 1L], [3L, opaque, 1L],
            [4L, new byte[] { 0, 254, 128 }, 2L], [5L, null, 2L], [6L, System.Array.Empty<byte>(), 2L],
            [7L, new byte[] { 255, 0, 128, 192 }, 2L], [99L, null, 1L]];
        AssertRows(expected, await Rows());
        AssertRows(original, await Rows(created.SnapshotId));
        var replay = await IcebergMerge.MergeAsync(_catalog, Input(Schema, incoming.Reverse().ToArray(), 3), request);
        Assert.Equal(result with { Write = result.Write with { Replayed = true } }, replay);
        var changed = incoming.Select(row => row.ToArray()).ToArray();
        changed[0][1] = new byte[] { 255, 0, 129, 192 };
        await Assert.ThrowsAsync<IcebergConflictException>(() => IcebergMerge.MergeAsync(_catalog, Input(Schema, changed, 2), request));
        var noopRequest = request with { OperationId = Guid.NewGuid(), ExpectedSnapshotId = result.Write.SnapshotId!.Value };
        var restamped = incoming.Select(row => new object?[] { row[0], row[1], 999L }).ToArray();
        var noop = await IcebergMerge.MergeAsync(_catalog, Input(Schema, restamped, 2), noopRequest);
        Assert.True(noop.Write.Unchanged);
        Assert.Equal((0, 0, 0, 8), (noop.Inserted, noop.Updated, noop.Deleted, noop.Unchanged));
        AssertRows(expected, await Rows());
        Assert.Equal(2, (await _catalog.LoadTableAsync(_name)).Metadata.Snapshots.Count);
        var emptied = await IcebergMerge.MergeAsync(_catalog, Input(Schema, [], 2), noopRequest with { OperationId = Guid.NewGuid() });
        Assert.Equal(7, emptied.Deleted);
        AssertRows([[99L, null, 1L]], await Rows());
    }

    [Fact]
    public async Task BinaryStampColumnsRetainOriginalBytesForUnchangedPayloads()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, true), new Field("payload", BinaryType.Default, true),
            new Field("stamp", BinaryType.Default, true)], null);
        var created = await Create(schema, [[1L, new byte[] { 255 }, new byte[] { 0 }], [2L, null, null]]);
        var result = await IcebergMerge.MergeAsync(_catalog, Input(schema,
            [[1L, new byte[] { 255 }, new byte[] { 1 }], [2L, System.Array.Empty<byte>(), new byte[] { 128 }]], 1), Request(created));
        Assert.Equal((0, 1, 0, 1), (result.Inserted, result.Updated, result.Deleted, result.Unchanged));
        AssertRows([[1L, new byte[] { 255 }, new byte[] { 0 }], [2L, System.Array.Empty<byte>(), new byte[] { 128 }]], await Rows());
    }

    [Fact]
    public async Task BinaryPayloadSpillAndResourceFailuresPreserveAtomicity()
    {
        var original = Enumerable.Range(0, 400).Select(row => new object?[] { (long)row,
            row % 13 == 0 ? null : row % 11 == 0 ? System.Array.Empty<byte>() :
                Enumerable.Range(0, 256).Select(value => (byte)(value + row)).ToArray(), 1L }).ToArray();
        var created = await Create(Schema, original);
        var incoming = original.Reverse().Select(row => new object?[] { row[0],
            (long)row[0]! % 5 == 0 ? new byte[] { 0, 255, 128 } : row[1], 2L }).ToArray();
        var request = Request(created) with { Options = new() { BatchRows = 17, MaxMemoryBytes = 128 << 10, MaxSpillBytes = 32 << 20 } };
        var failed = request with { OperationId = Guid.NewGuid(), Options = request.Options! with { MaxMemoryBytes = 1 } };
        var error = await Assert.ThrowsAsync<StateLimitException>(() => IcebergMerge.MergeAsync(_catalog, Input(Schema, incoming, 7), failed));
        Assert.Contains("maxMemoryBytes", error.Message);
        Assert.Null(_catalog.Reconcile(_name, failed.OperationId));
        failed = request with { OperationId = Guid.NewGuid(), Options = request.Options! with { MaxSpillBytes = 1 } };
        error = await Assert.ThrowsAsync<StateLimitException>(() => IcebergMerge.MergeAsync(_catalog, Input(Schema, incoming, 7), failed));
        Assert.Contains("maxSpillBytes", error.Message);
        Assert.Null(_catalog.Reconcile(_name, failed.OperationId));
        foreach (var options in new[] { request.Options! with { MaxStageBytes = 1 }, request.Options! with { MaxDecodedBytes = 1 }, request.Options! with { MaxRows = 1 } })
        {
            failed = request with { OperationId = Guid.NewGuid(), Options = options };
            await Assert.ThrowsAsync<InvalidDataException>(() => IcebergMerge.MergeAsync(_catalog, Input(Schema, incoming, 7), failed));
            Assert.Null(_catalog.Reconcile(_name, failed.OperationId));
        }
        Assert.Single((await _catalog.LoadTableAsync(_name)).Metadata.Snapshots);
        AssertRows(original, await Rows());
        var result = await IcebergMerge.MergeAsync(_catalog, Input(Schema, incoming, 7), request);
        Assert.Equal((0, 80, 0, 320), (result.Inserted, result.Updated, result.Deleted, result.Unchanged));
        var expected = original.Select(row => (long)row[0]! % 5 == 0
            ? new object?[] { row[0], new byte[] { 0, 255, 128 }, 2L } : row).ToArray();
        AssertRows(expected, await Rows());
        var replay = await IcebergMerge.MergeAsync(_catalog, Input(Schema, incoming.Reverse().ToArray(), 19), request);
        Assert.True(replay.Write.Replayed);
        Assert.Equal(result.Write.SnapshotId, replay.Write.SnapshotId);
    }

    [Fact]
    public async Task CompositeBinaryKeysUseUnsignedOrderPreserveStampsAndReplayAcrossBatches()
    {
        var schema = KeySchema;
        object?[][] original = [
            [1L, System.Array.Empty<byte>(), 0, null, new byte[] { 1 }],
            [2L, new byte[] { 0 }, 1, new byte[] { 0 }, new byte[] { 2 }],
            [3L, new byte[] { 0 }, 2, new byte[] { 128 }, null],
            [4L, new byte[] { 0, 0 }, 0, System.Array.Empty<byte>(), new byte[] { 4 }],
            [5L, new byte[] { 127 }, 0, new byte[] { 255 }, new byte[] { 5 }],
            [6L, new byte[] { 128 }, 0, null, new byte[] { 6 }],
            [7L, new byte[] { 255 }, 0, new byte[] { 0, 255 }, new byte[] { 7 }],
            [8L, new byte[] { 255, 0 }, 0, System.Array.Empty<byte>(), new byte[] { 8 }],
            [99L, new byte[] { 0 }, 99, null, new byte[] { 99 }]];
        var created = await Create(schema, original.Reverse().ToArray());
        using var scope = JsonDocument.Parse("""{"op":"lt","left":{"col":"region"},"right":{"lit":10}}""");
        var request = Request(created) with { Keys = ["key", "region"], DeleteMissingIn = scope.RootElement.Clone() };
        var incoming = original.Where(row => (long)row[0]! is not (4 or 99))
            .Select(row => new object?[] { row[0], ((byte[])row[1]!).ToArray(), row[2],
                (long)row[0]! is 2 or 7 ? new byte[] { 254, 0, 128 } : row[3], new byte[] { 200 } })
            .Append([9L, new byte[] { 255, 255 }, 0, new byte[] { 192, 128 }, new byte[] { 9 }]).Reverse().ToArray();
        var result = await IcebergMerge.MergeAsync(_catalog, Input(schema, incoming, 1), request);
        Assert.Equal((1, 2, 1, 6), (result.Inserted, result.Updated, result.Deleted, result.Unchanged));
        var expected = original.Where(row => (long)row[0]! != 4).Select(row => (long)row[0]! is 2 or 7
            ? incoming.Single(source => Equals(source[0], row[0])) : row)
            .Append(incoming.Single(row => (long)row[0]! == 9)).OrderBy(row => (long)row[0]!).ToArray();
        AssertRows(expected, await Rows());
        AssertRows(original.OrderBy(row => (long)row[0]!).ToArray(), await Rows(created.SnapshotId));
        var replay = await IcebergMerge.MergeAsync(_catalog, Input(schema, incoming.Reverse().ToArray(), 4), request);
        Assert.Equal(result with { Write = result.Write with { Replayed = true } }, replay);
        var changedKey = incoming.Select(row => row.ToArray()).ToArray();
        changedKey[0][1] = new byte[] { 255, 254 };
        await Assert.ThrowsAsync<IcebergConflictException>(() => IcebergMerge.MergeAsync(_catalog, Input(schema, changedKey, 2), request));
        var next = request with { OperationId = Guid.NewGuid(), ExpectedSnapshotId = result.Write.SnapshotId!.Value };
        var noop = await IcebergMerge.MergeAsync(_catalog, Input(schema,
            incoming.Select(row => new object?[] { row[0], row[1], row[2], row[3], null }).ToArray(), 3), next);
        Assert.True(noop.Write.Unchanged);
        AssertRows(expected, await Rows());
        var emptied = await IcebergMerge.MergeAsync(_catalog, Input(schema, [], 1), next with { OperationId = Guid.NewGuid() });
        Assert.Equal((0, 0, 8, 1), (emptied.Inserted, emptied.Updated, emptied.Deleted, emptied.Unchanged));
        AssertRows([original[^1]], await Rows());
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task DuplicateAndNullBinaryKeysAreRejectedInSourceAndTargetWithoutPublication(bool targetInvalid, bool nullKey)
    {
        byte[]? invalid = nullKey ? null : new byte[] { 255, 0, 128 };
        object?[][] bad = [[1L, invalid, 0, null, null], [2L, invalid?.ToArray(), 0, null, null]];
        object?[][] valid = [[3L, new byte[] { 255 }, 1, null, null]];
        var created = await Create(KeySchema, targetInvalid ? bad : valid);
        var request = Request(created) with { Keys = ["key", "region"] };
        var before = Directory.EnumerateFiles(_root, "*", SearchOption.AllDirectories).ToHashSet();
        var error = await Assert.ThrowsAsync<ArgumentException>(() => IcebergMerge.MergeAsync(_catalog,
            Input(KeySchema, targetInvalid ? valid : bad, 1), request));
        Assert.Contains(nullKey ? "non-null" : "Duplicate", error.Message);
        Assert.Null(_catalog.Reconcile(_name, request.OperationId));
        Assert.Single((await _catalog.LoadTableAsync(_name)).Metadata.Snapshots);
        Assert.True(before.SetEquals(Directory.EnumerateFiles(_root, "*", SearchOption.AllDirectories)));
    }

    [Fact]
    public async Task BinaryKeysSpillAndQuotaFailuresRemainAtomicAndReplayable()
    {
        var original = Enumerable.Range(0, 400).Select(row => new object?[] { (long)row,
            new byte[] { (byte)(row >> 8), (byte)row, 0, 255, 128 }, row % 3,
            new byte[] { (byte)row }, new byte[] { 1 } }).ToArray();
        var created = await Create(KeySchema, original);
        var incoming = original.Reverse().Select(row => new object?[] { row[0], row[1], row[2],
            (long)row[0]! % 5 == 0 ? new byte[] { 254 } : row[3], new byte[] { 2 } }).ToArray();
        var request = Request(created) with { Keys = ["key"],
            Options = new() { BatchRows = 7, MaxMemoryBytes = 128 << 10, MaxSpillBytes = 32 << 20 } };
        foreach (var limits in new[] { request.Options! with { MaxMemoryBytes = 1 }, request.Options! with { MaxSpillBytes = 1 } })
        {
            var failed = request with { OperationId = Guid.NewGuid(), Options = limits };
            await Assert.ThrowsAsync<StateLimitException>(() => IcebergMerge.MergeAsync(_catalog, Input(KeySchema, incoming, 3), failed));
            Assert.Null(_catalog.Reconcile(_name, failed.OperationId));
            Assert.Single((await _catalog.LoadTableAsync(_name)).Metadata.Snapshots);
            AssertRows(original, await Rows());
        }
        var duplicateRequest = request with { OperationId = Guid.NewGuid() };
        var duplicate = incoming.Append(incoming.Single(row => (long)row[0]! == 6).ToArray()).ToArray();
        var duplicateError = await Assert.ThrowsAsync<ArgumentException>(() => IcebergMerge.MergeAsync(_catalog,
            Input(KeySchema, duplicate, 3), duplicateRequest));
        Assert.Contains("Duplicate", duplicateError.Message);
        Assert.Null(_catalog.Reconcile(_name, duplicateRequest.OperationId));
        Assert.Single((await _catalog.LoadTableAsync(_name)).Metadata.Snapshots);
        AssertRows(original, await Rows());
        var result = await IcebergMerge.MergeAsync(_catalog, Input(KeySchema, incoming, 3), request);
        Assert.Equal((0, 80, 0, 320), (result.Inserted, result.Updated, result.Deleted, result.Unchanged));
        var replay = await IcebergMerge.MergeAsync(_catalog, Input(KeySchema, incoming.Reverse().ToArray(), 19), request);
        Assert.Equal(result with { Write = result.Write with { Replayed = true } }, replay);
        AssertRows(original.Select(row => (long)row[0]! % 5 == 0
            ? incoming.Single(source => Equals(source[0], row[0])) : row).ToArray(), await Rows());
    }

    private static readonly Schema KeySchema = new([new Field("id", Int64Type.Default, true),
        new Field("key", BinaryType.Default, true), new Field("region", Int32Type.Default, true),
        new Field("payload", BinaryType.Default, true), new Field("stamp", BinaryType.Default, true)], null);

    private Task<IcebergWriteReceipt> Create(Schema schema, object?[][] rows) => _catalog.WriteAsync(
        new(_name, IcebergWriteMode.Create, Guid.NewGuid(), IcebergDataWriter.SchemaJson(schema)),
        (target, directory, token) =>
        {
            var staged = IcebergDataWriter.WriteWithDigest(Input(schema, rows, 11), target, directory, token);
            return new(staged.Files, staged.InputSha256);
        });

    private IcebergMergeRequest Request(IcebergWriteReceipt receipt) =>
        new(_name, Guid.NewGuid(), receipt.TableUuid, receipt.SnapshotId!.Value, ["id"], ["stamp"], Options: new() { BatchRows = 2 });

    private static Relation Input(Schema schema, object?[][] rows, int batchRows) =>
        new(schema, token => ReadRows(schema, rows, batchRows, token));
    private static IEnumerable<RecordBatch> ReadRows(Schema schema, object?[][] rows, int batchRows, CancellationToken token)
    {
        for (var offset = 0; offset < rows.Length; offset += batchRows)
        {
            token.ThrowIfCancellationRequested();
            var count = Math.Min(batchRows, rows.Length - offset);
            yield return new RecordBatch(schema, Enumerable.Range(0, schema.FieldsList.Count).Select(column =>
                ArrowValues.Build(schema.GetFieldByIndex(column).DataType, rows.Skip(offset).Take(count).Select(row => row[column]))), count);
        }
    }

    private async Task<object?[][]> Rows(long? snapshot = null)
    {
        var table = await _catalog.LoadTableAsync(_name);
        var rows = new List<object?[]>();
        foreach (var batch in QueryEngine.BindIceberg(table, snapshotId: snapshot).Read(default))
            using (batch)
                for (var row = 0; row < batch.Length; row++)
                    rows.Add(Enumerable.Range(0, batch.ColumnCount).Select(column => ArrowValues.Get(batch.Column(column), row)).ToArray());
        return rows.OrderBy(row => (long)row[0]!).ToArray();
    }

    private static void AssertRows(object?[][] expected, object?[][] actual)
    {
        Assert.Equal(expected.Length, actual.Length);
        for (var row = 0; row < expected.Length; row++)
            for (var column = 0; column < expected[row].Length; column++)
                if (expected[row][column] is byte[] bytes) Assert.Equal(bytes, Assert.IsType<byte[]>(actual[row][column]));
                else Assert.Equal(expected[row][column], actual[row][column]);
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);
}
