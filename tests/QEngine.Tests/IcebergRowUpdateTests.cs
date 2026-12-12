using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergRowUpdateTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-row-update-").FullName;
    private readonly IcebergLocalCatalog catalog;
    private readonly string[] name = ["db", "rows"];
    private static readonly Schema Schema = new([new Field("id", Int64Type.Default, true),
        new Field("other", Int64Type.Default, true), new Field("value", StringType.Default, true)], null);
    private static readonly EngineOptions Options = new(BatchSize: 17);
    private const long StageLimit = 16L << 20;

    public IcebergRowUpdateTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Fact]
    public async Task SwapsUseOriginalRowsAndRetainFalseUnknownAndPinnedSnapshots()
    {
        await Create([[1L, 10L, "a"], [2L, 20L, "b"], [null, 30L, "unknown"], [1L, 40L, "duplicate"]]);
        var pinned = await catalog.LoadTableAsync(name);
        var predicate = Json("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""");
        var assignments = Json("""[{"name":"id","expr":{"col":"other"}},{"name":"other","expr":{"col":"id"}},{"name":"value","expr":{"op":"upper","arg":{"col":"value"}}}]""");
        var request = Request();
        var receipt = await Update(predicate, assignments, request);
        Assert.Equal(2, receipt.Rows);
        Assert.False(receipt.Unchanged);
        var rows = Rows(await catalog.LoadTableAsync(name));
        Assert.Contains(rows, row => Equals(row[0], 10L) && Equals(row[1], 1L) && Equals(row[2], "A"));
        Assert.Contains(rows, row => Equals(row[0], 40L) && Equals(row[1], 1L) && Equals(row[2], "DUPLICATE"));
        Assert.Contains(rows, row => Equals(row[0], 2L) && Equals(row[1], 20L) && Equals(row[2], "b"));
        Assert.Contains(rows, row => row[0] is null && Equals(row[2], "unknown"));
        Assert.Contains(Rows(pinned), row => Equals(row[0], 1L) && Equals(row[1], 10L) && Equals(row[2], "a"));
        Assert.True((await Update(predicate, assignments, request)).Replayed);
    }

    [Fact]
    public async Task ArithmeticLiteralsNullsStringExpressionsAndPartitionMoves()
    {
        await Create([[1L, 10L, "old"], [2L, 20L, "keep"]], partitioned: true);
        var receipt = await Update(Json("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}"""),
            Json("""[{"name":"id","expr":{"op":"add","left":{"col":"id"},"right":{"lit":100}}},{"name":"other","expr":{"lit":null}},{"name":"value","expr":{"op":"concat","args":[{"lit":"new-"},{"op":"upper","arg":{"col":"value"}}]}}]"""));
        Assert.Equal(1, receipt.Rows);
        var table = await catalog.LoadTableAsync(name);
        Assert.Contains(Rows(table), row => Equals(row[0], 101L) && row[1] is null && Equals(row[2], "new-OLD"));
        Assert.Contains(Rows(table), row => Equals(row[0], 2L) && Equals(row[2], "keep"));
        var partitions = new List<long>();
        await foreach (var task in new IcebergScanPlanner().PlanAsync(table))
        {
            Assert.Equal(table.Metadata.DefaultSpecId, task.SpecId);
            partitions.Add(Assert.IsType<long>(Assert.Single(task.Data.DataFile.Partition).Value));
        }
        Assert.Contains(101L, partitions);
        Assert.DoesNotContain(1L, partitions);
    }

    [Fact]
    public async Task RhsIsNeverEvaluatedForFalseOrUnknownRows()
    {
        await Create([[1L, 0L, "selected"], [2L, long.MaxValue, "false"], [null, long.MaxValue, "unknown"]]);
        var receipt = await Update(Json("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}"""),
            Json("""[{"name":"other","expr":{"op":"add","left":{"col":"other"},"right":{"lit":1}}}]"""));
        Assert.Equal(1, receipt.Rows);
        var rows = Rows(await catalog.LoadTableAsync(name));
        Assert.Contains(rows, row => Equals(row[0], 1L) && Equals(row[1], 1L));
        Assert.Equal(2, rows.Count(row => Equals(row[1], long.MaxValue)));
    }

    [Fact]
    public async Task UntouchedNestedPayloadsAndNullableParentsSurviveUpdates()
    {
        var payload = new StructType([new Field("label", StringType.Default, true),
            new Field("tags", new ListType(new Field("element", StringType.Default, true)), true)]);
        var schema = new Schema([Schema.GetFieldByIndex(0), new Field("payload", payload, true)], null);
        await Create([[1L, new object?[] { "nested", new object?[] { "雪", null, "😀" } }], [2L, null],
            [3L, new object?[] { null, System.Array.Empty<object?>() }]], schema);
        var receipt = await Update(Json("""{"lit":true}"""),
            Json("""[{"name":"id","expr":{"op":"add","left":{"col":"id"},"right":{"lit":10}}}]"""), Request(schema));
        Assert.Equal(3, receipt.Rows);
        var rows = Rows(await catalog.LoadTableAsync(name));
        Assert.Null(Assert.Single(rows, row => Equals(row[0], 12L))[1]);
        var nested = Assert.IsType<object?[]>(Assert.Single(rows, row => Equals(row[0], 11L))[1]);
        Assert.Equal("nested", nested[0]);
        Assert.Equal(new object?[] { "雪", null, "😀" }, Assert.IsType<object?[]>(nested[1]));
        Assert.Empty(Assert.IsType<object?[]>(Assert.IsType<object?[]>(Assert.Single(rows, row => Equals(row[0], 13L))[1])[1]));
    }

    [Theory]
    [InlineData("[]")]
    [InlineData("[{\"name\":\"missing\",\"expr\":{\"lit\":1}}]")]
    [InlineData("[{\"name\":\"id\",\"expr\":{\"lit\":1}},{\"name\":\"id\",\"expr\":{\"lit\":2}}]")]
    [InlineData("[{\"name\":\"id\",\"expr\":{\"lit\":\"wrong\"}}]")]
    [InlineData("[{\"name\":\"id\",\"expr\":{\"lit\":1.5}}]")]
    [InlineData("[{\"name\":\"id\",\"expr\":{\"col\":\"missing\"}}]")]
    [InlineData("[{\"name\":\"id\",\"expr\":{\"col\":\"__qengine_update_match\"}}]")]
    [InlineData("[{\"name\":\"id\",\"expr\":{\"op\":\"cast\",\"arg\":{\"lit\":1.5},\"type\":\"long\"}}]")]
    [InlineData("[{\"name\":\"id\",\"expr\":{\"op\":\"tryCast\",\"arg\":{\"lit\":1.5},\"type\":\"long\"}}]")]
    public async Task InvalidAssignmentsRejectEvenOnEmptyTargetsWithoutChanges(string assignments)
    {
        await Create([]);
        var before = Files();
        var request = Request();
        await Assert.ThrowsAsync<ArgumentException>(() => Update(Json("""{"lit":false}"""), Json(assignments), request));
        Assert.Equal(before, Files());
        Assert.Null(catalog.Reconcile(name, request.OperationId));
    }

    [Theory]
    [InlineData("{\"op\":\"currentTimestamp\"}")]
    [InlineData("{\"op\":\"random\"}")]
    [InlineData("{\"col\":\"id\",\"qualifier\":\"other\"}")]
    [InlineData("{\"lit\":1,\"scalarSubquery\":{}}")]
    public async Task UnsafeAssignmentsRejectBeforeStaging(string expression)
    {
        await Create([[1L, 1L, "a"]]);
        var before = Files();
        await Assert.ThrowsAsync<NotSupportedException>(() => Update(Json("""{"lit":true}"""),
            Json("[{\"name\":\"id\",\"expr\":" + expression + "}]")));
        Assert.Equal(before, Files());
    }

    [Fact]
    public async Task RequiredNullAndOverflowFailuresAreAtomic()
    {
        var required = new Schema([new Field("id", Int64Type.Default, false), Schema.GetFieldByIndex(1), Schema.GetFieldByIndex(2)], null);
        await Create([[long.MaxValue, null, "old"]], required);
        var before = Files();
        var nullRequest = Request(required);
        await Assert.ThrowsAsync<ArgumentException>(() => Update(Json("""{"lit":false}"""),
            Json("""[{"name":"id","expr":{"lit":null}}]"""), nullRequest));
        await Assert.ThrowsAsync<ArgumentException>(() => Update(Json("""{"lit":true}"""),
            Json("""[{"name":"id","expr":{"col":"other"}}]"""), Request(required)));
        await Assert.ThrowsAsync<OverflowException>(() => Update(Json("""{"lit":true}"""),
            Json("""[{"name":"id","expr":{"op":"add","left":{"col":"id"},"right":{"lit":1}}}]"""), Request(required)));
        Assert.Equal(before, Files());
        Assert.Null(catalog.Reconcile(name, nullRequest.OperationId));
        Assert.Equal(long.MaxValue, Assert.Single(Rows(await catalog.LoadTableAsync(name)))[0]);
    }

    [Fact]
    public async Task StreamsMoreRowsThanStateLimitAndNoMatchDoesNotPublish()
    {
        await Create(Enumerable.Range(0, 1000).Select(row => new object?[] { (long)row, (long)row, "a" }).ToArray());
        var receipt = await Update(Json("""{"lit":true}"""),
            Json("""[{"name":"id","expr":{"op":"add","left":{"col":"id"},"right":{"lit":1}}}]"""),
            options: Options with { MaxStateRows = 2 });
        Assert.Equal(1000, receipt.Rows);
        var rows = Rows(await catalog.LoadTableAsync(name));
        Assert.Equal(1000, rows.Length);
        Assert.All(rows, row => Assert.Equal((long)row[1]! + 1, row[0]));
        var before = (await catalog.LoadTableAsync(name)).MetadataLocation;
        var noop = await Update(Json("""{"lit":false}"""), Json("""[{"name":"value","expr":{"lit":"unused"}}]"""));
        Assert.True(noop.Unchanged);
        Assert.Equal(0, noop.Rows);
        Assert.Equal(before, (await catalog.LoadTableAsync(name)).MetadataLocation);
    }

    [Fact]
    public async Task ReplaysAfterLaterWritesAndAssignmentChangesConflict()
    {
        await Create([[1L, 10L, "old"]]);
        var predicate = Json("""{"lit":true}""");
        var assignments = Json("""[{"name":"other","expr":{"op":"add","left":{"col":"other"},"right":{"lit":1}}}]""");
        var request = Request();
        var original = await Update(predicate, assignments, request);
        await Write(IcebergWriteMode.Append, [[2L, 20L, "later"]], Schema);
        var before = (await catalog.LoadTableAsync(name)).MetadataLocation;
        var replay = await Update(predicate, assignments, request);
        Assert.True(replay.Replayed);
        Assert.Equal(original.SnapshotId, replay.SnapshotId);
        Assert.Equal(before, (await catalog.LoadTableAsync(name)).MetadataLocation);
        await Assert.ThrowsAsync<IcebergConflictException>(() => Update(predicate,
            Json("""[{"name":"other","expr":{"lit":99}}]"""), request));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Update(Json("""{"lit":false}"""), assignments, request));
        Assert.Contains(Rows(await catalog.LoadTableAsync(name)), row => Equals(row[0], 1L) && Equals(row[1], 11L));
    }

    [Fact]
    public async Task StagingValueMemoryAndCancellationBudgetsFailWithoutLeakingFiles()
    {
        await Create(Enumerable.Range(0, 80).Select(row => new object?[] { (long)row, (long)row, "a" }).ToArray());
        var before = Files();
        var assignments = Json("""[{"name":"value","expr":{"lit":"updated"}}]""");
        var request = Request();
        await Assert.ThrowsAsync<InvalidDataException>(() => Update(Json("""{"lit":true}"""), assignments, request, budget: 1));
        Assert.Equal(before, Files());
        Assert.Null(catalog.Reconcile(name, request.OperationId));
        var memoryFailure = await Record.ExceptionAsync(() => Update(Json("""{"lit":true}"""), assignments,
            options: Options with { MaxMemoryBytes = 1024 }));
        Assert.True(memoryFailure is StateLimitException or InvalidDataException);
        Assert.Equal(before, Files());
        var longString = JsonSerializer.SerializeToElement(new[] { new { name = "value", expr = new { lit = new string('x', 5000) } } });
        await Assert.ThrowsAsync<InvalidDataException>(() => Update(Json("""{"lit":true}"""), longString,
            options: Options with { MaxMemoryBytes = 64L << 10 }));
        Assert.Equal(before, Files());
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Update(Json("""{"lit":true}"""), assignments, token: cancellation.Token));
        Assert.Equal(before, Files());
    }

    [Fact]
    public async Task RejectsImplicitPrecisionLossAndFloatingArithmeticOverflowAtomically()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, true), new Field("value", DoubleType.Default, true)], null);
        await Create([[9_007_199_254_740_993L, double.MaxValue]], schema);
        var before = Files();
        await Assert.ThrowsAsync<ArgumentException>(() => Update(Json("""{"lit":false}"""),
            Json("""[{"name":"value","expr":{"op":"coalesce","args":[{"col":"id"},{"lit":0.0}]}}]"""), Request(schema)));
        await Assert.ThrowsAsync<ArgumentException>(() => Update(Json("""{"lit":false}"""),
            Json("""[{"name":"value","expr":{"op":"if","arg":{"lit":true},"left":{"col":"id"},"right":{"lit":0.0}}}]"""), Request(schema)));
        foreach (string operation in new[] { "mul", "div" })
        {
            var assignments = Json("[{\"name\":\"value\",\"expr\":{\"op\":\"" + operation +
                "\",\"left\":{\"col\":\"value\"},\"right\":{\"lit\":" + (operation == "mul" ? "2.0" : "1e-300") + "}}}]");
            await Assert.ThrowsAsync<OverflowException>(() => Update(Json("""{"lit":true}"""), assignments, Request(schema)));
        }
        Assert.Equal(before, Files());
    }

    [Fact]
    public async Task SameTypeBinaryAssignmentsSwapOriginalPayloads()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, true), new Field("left", BinaryType.Default, true),
            new Field("right", BinaryType.Default, true)], null);
        await Create([[1L, new byte[] { 0, 1, 255 }, new byte[] { 2, 3 }], [2L, null, new byte[] { 4 }]], schema);
        var receipt = await Update(Json("""{"lit":true}"""),
            Json("""[{"name":"left","expr":{"col":"right"}},{"name":"right","expr":{"col":"left"}}]"""), Request(schema));
        Assert.Equal(2, receipt.Rows);
        var rows = Rows(await catalog.LoadTableAsync(name));
        var first = Assert.Single(rows, row => Equals(row[0], 1L));
        Assert.Equal(new byte[] { 2, 3 }, Assert.IsType<byte[]>(first[1]));
        Assert.Equal(new byte[] { 0, 1, 255 }, Assert.IsType<byte[]>(first[2]));
        var second = Assert.Single(rows, row => Equals(row[0], 2L));
        Assert.Equal(new byte[] { 4 }, Assert.IsType<byte[]>(second[1]));
        Assert.Null(second[2]);
    }

    [Fact]
    public async Task HelperNameCollisionRetainsTheRealColumnMeaning()
    {
        var schema = new Schema([Schema.GetFieldByIndex(0), new Field("__qengine_update_match", Int64Type.Default, true)], null);
        await Create([[1L, 10L]], schema);
        await Update(Json("""{"lit":true}"""),
            Json("""[{"name":"id","expr":{"col":"__qengine_update_match"}},{"name":"__qengine_update_match","expr":{"col":"id"}}]"""), Request(schema));
        Assert.Equal(new object?[] { 10L, 1L }, Assert.Single(Rows(await catalog.LoadTableAsync(name))));
    }

    private Task<IcebergWriteReceipt> Update(JsonElement predicate, JsonElement assignments, IcebergWriteRequest? request = null,
        long budget = StageLimit, EngineOptions? options = null, CancellationToken token = default) =>
        IcebergRowMutation.UpdateAsync(catalog, request ?? Request(), predicate, assignments, options ?? Options, budget, token);

    private IcebergWriteRequest Request(Schema? schema = null) =>
        new(name, IcebergWriteMode.Overwrite, Guid.NewGuid(), IcebergDataWriter.SchemaJson(schema ?? Schema));

    private Task<IcebergWriteReceipt> Create(object?[][] rows, Schema? schema = null, bool partitioned = false) =>
        Write(IcebergWriteMode.Create, rows, schema ?? Schema, partitioned);

    private Task<IcebergWriteReceipt> Write(IcebergWriteMode mode, object?[][] rows, Schema schema, bool partitioned = false) =>
        catalog.WriteAsync(new(name, mode, Guid.NewGuid(), IcebergDataWriter.SchemaJson(schema),
            InitialPartition: partitioned ? [new("add", "id_identity", "id", "identity")] : null),
            (target, spec, directory, token) =>
            {
                var result = IcebergDataWriter.WriteWithDigest(Input(schema, rows), target, spec, directory, token);
                return new(result.Files, result.InputSha256);
            });

    private static Relation Input(Schema schema, object?[][] rows) => new(schema, token => ReadInput(schema, rows, token));

    private static IEnumerable<RecordBatch> ReadInput(Schema schema, object?[][] rows, CancellationToken token)
    {
        for (int offset = 0; offset < rows.Length; offset += 73)
        {
            token.ThrowIfCancellationRequested();
            int start = offset, count = Math.Min(73, rows.Length - offset);
            yield return BatchViews.Build(schema, count, column =>
                ArrowValues.Build(schema.GetFieldByIndex(column).DataType, rows.Skip(start).Take(count).Select(row => row[column])));
        }
    }

    private static object?[][] Rows(IcebergTable table)
    {
        var rows = new List<object?[]>();
        foreach (var batch in QueryEngine.BindIceberg(table).Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    rows.Add(batch.Arrays.Select(column => StructColumns.ReadPayload(column, row)).ToArray());
        return rows.ToArray();
    }

    private string[] Files() => Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order().ToArray();
    private static JsonElement Json(string value) => JsonDocument.Parse(value).RootElement.Clone();
    public void Dispose() => Directory.Delete(root, recursive: true);
}
