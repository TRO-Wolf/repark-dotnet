using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergRowMutationTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-row-mutation-").FullName;
    private readonly IcebergLocalCatalog catalog;
    private readonly string[] name = ["db", "rows"];
    private static readonly Schema Schema = new([new Field("id", Int64Type.Default, true),
        new Field("value", StringType.Default, true)], null);
    private static readonly EngineOptions Options = new(BatchSize: 17);
    private const long StageLimit = 16L << 20;

    public IcebergRowMutationTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Fact]
    public async Task DeleteRetainsFalseAndUnknownRowsAndPinnedSnapshot()
    {
        await Create([[1L, "a"], [2L, "b"], [null, "unknown"], [1L, "duplicate"]]);
        var pinned = await catalog.LoadTableAsync(name);
        var request = Request();
        var predicate = Predicate("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""");
        var result = await Apply(null, predicate, request);
        Assert.Equal(2, result.Rows);
        Assert.False(result.Unchanged);
        Assert.Equal(new[] { "b", "unknown" }, Values(await catalog.LoadTableAsync(name)));
        Assert.Equal(new[] { "a", "b", "duplicate", "unknown" }, Values(pinned));
        Assert.True((await Apply(null, predicate, request)).Replayed);
        var before = (await catalog.LoadTableAsync(name)).MetadataLocation;
        var noop = await Apply(null, Predicate("""{"lit":false}"""));
        Assert.True(noop.Unchanged);
        Assert.Equal(0, noop.Rows);
        Assert.Equal(before, (await catalog.LoadTableAsync(name)).MetadataLocation);
    }

    [Fact]
    public async Task OverwriteAcceptsCompleteReorderedColumnsAndCurrentPartitionSpec()
    {
        await Create([[1L, "old"], [2L, "keep"], [null, "unknown"]], partitioned: true);
        var reordered = new Schema([Schema.GetFieldByIndex(1), Schema.GetFieldByIndex(0)], null);
        var source = Input(reordered, [["new", 1L], ["also new", 1L]], 1);
        var result = await Apply(source, Predicate("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}"""),
            Request(IcebergDataWriter.SchemaJson(reordered)));
        Assert.Equal(2, result.Rows);
        var table = await catalog.LoadTableAsync(name);
        Assert.Equal(new[] { "also new", "keep", "new", "unknown" }, Values(table));
        await foreach (var task in new IcebergScanPlanner().PlanAsync(table))
        {
            Assert.Equal(table.Metadata.DefaultSpecId, task.SpecId);
            Assert.Single(task.Data.DataFile.Partition);
        }
    }

    [Fact]
    public async Task PrimitivePredicatePreservesNestedPayloadsAndNullableParentsWhileGatheringSurvivors()
    {
        var payload = new StructType([new Field("label", StringType.Default, true),
            new Field("tags", new ListType(new Field("element", StringType.Default, true)), true)]);
        var schema = new Schema([Schema.GetFieldByIndex(0), new Field("payload", payload, true)], null);
        object?[][] initial = [[0L, null], [1L, new object?[] { "old", new object?[] { "a", null } }],
            [2L, new object?[] { "keep", System.Array.Empty<object?>() }], [3L, new object?[] { null, null }]];
        await catalog.WriteAsync(new(name, IcebergWriteMode.Create, Guid.NewGuid(), IcebergDataWriter.SchemaJson(schema)),
            (target, spec, directory, token) =>
            {
                var staged = IcebergDataWriter.WriteWithDigest(Input(schema, initial), target, spec, directory, token);
                return new(staged.Files, staged.InputSha256);
            });
        var reordered = new Schema([schema.GetFieldByIndex(1), schema.GetFieldByIndex(0)], null);
        var source = Input(reordered, [[new object?[] { "new", new object?[] { "雪", "😀" } }, 1L]]);
        var predicate = Predicate("""{"op":"in","arg":{"col":"id"},"args":[{"lit":1},{"lit":3}]}""");
        await Apply(source, predicate, Request(IcebergDataWriter.SchemaJson(reordered)));
        var observed = new Dictionary<long, object?>();
        foreach (var batch in QueryEngine.BindIceberg(await catalog.LoadTableAsync(name)).Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    observed.Add(((Int64Array)batch.Column(0)).GetValue(row)!.Value, StructColumns.ReadPayload(batch.Column(1), row));
        Assert.Equal(3, observed.Count);
        Assert.Null(observed[0]);
        var retained = Assert.IsType<object?[]>(observed[2]);
        Assert.Equal("keep", retained[0]);
        Assert.Empty(Assert.IsType<object?[]>(retained[1]));
        var replacement = Assert.IsType<object?[]>(observed[1]);
        Assert.Equal("new", replacement[0]);
        Assert.Equal(new object?[] { "雪", "😀" }, Assert.IsType<object?[]>(replacement[1]));
    }

    [Fact]
    public async Task RetriesHashIncomingOnlyAcrossLaterTargetChangesAndPredicateChangesConflict()
    {
        await Create([[1L, "old"], [2L, "keep"]]);
        var request = Request();
        var predicate = Predicate("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""");
        var source = Input(Schema, [[1L, "new"]]);
        var written = await Apply(source, predicate, request);
        await Write(IcebergWriteMode.Append, [[3L, "later"]]);
        var location = (await catalog.LoadTableAsync(name)).MetadataLocation;
        var replayed = await Apply(source, predicate, request);
        Assert.True(replayed.Replayed);
        Assert.Equal(written.SnapshotId, replayed.SnapshotId);
        Assert.Equal(location, (await catalog.LoadTableAsync(name)).MetadataLocation);
        await Assert.ThrowsAsync<IcebergConflictException>(() => Apply(source,
            Predicate("""{"op":"eq","left":{"col":"id"},"right":{"lit":99}}"""), request));
        await Assert.ThrowsAsync<IcebergConflictException>(() => Apply(Input(Schema, [[1L, "changed"]]), predicate, request));
        Assert.Equal(new[] { "keep", "later", "new" }, Values(await catalog.LoadTableAsync(name)));
    }

    [Theory]
    [InlineData("{\"col\":\"id\"}")]
    [InlineData("{\"op\":\"eq\",\"left\":{\"col\":\"missing\"},\"right\":{\"lit\":1}}")]
    [InlineData("{\"op\":\"eq\",\"left\":{\"col\":\"id\"},\"right\":{\"lit\":\"bad type\"}}")]
    public async Task RejectsInvalidPredicateBeforeConsumingSource(string expression)
    {
        await Create([[1L, "old"]]);
        bool read = false;
        var source = new Relation(Schema, _ => { read = true; throw new InvalidOperationException("Should not read."); });
        await Assert.ThrowsAsync<ArgumentException>(() => Apply(source, Predicate(expression)));
        Assert.False(read);
        Assert.Single((await catalog.LoadTableAsync(name)).Metadata.Snapshots);
    }

    [Theory]
    [InlineData("{\"op\":\"currentTimestamp\"}")]
    [InlineData("{\"op\":\"random\"}")]
    [InlineData("{\"op\":\"getField\",\"arg\":{\"col\":\"id\"},\"field\":\"x\"}")]
    [InlineData("{\"op\":\"eq\",\"left\":{\"col\":\"id\",\"qualifier\":\"other\"},\"right\":{\"lit\":1}}")]
    [InlineData("{\"lit\":true,\"scalarSubquery\":{}}")]
    [InlineData("{\"lit\":true,\"existsSubquery\":{}}")]
    [InlineData("{\"lit\":true,\"inSubquery\":{}}")]
    public async Task RejectsNondeterministicAndUnsupportedPredicates(string expression)
    {
        await Create([[1L, "old"]]);
        await Assert.ThrowsAsync<NotSupportedException>(() => Apply(null, Predicate(expression)));
        Assert.Single((await catalog.LoadTableAsync(name)).Metadata.Snapshots);
    }

    [Fact]
    public async Task RejectsFalseUnknownMissingDuplicateAndIncompatibleIncomingAtomically()
    {
        await Create([[1L, "old"], [2L, "keep"]]);
        var predicate = Predicate("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""");
        var missing = new Schema([Schema.GetFieldByIndex(0)], null);
        var duplicate = new Schema([Schema.GetFieldByIndex(0), Schema.GetFieldByIndex(0)], null);
        var wrong = new Schema([new Field("id", Int32Type.Default, true), Schema.GetFieldByIndex(1)], null);
        var unsupported = new Schema([new Field("id", Int16Type.Default, true), Schema.GetFieldByIndex(1)], null);
        var before = Files();
        foreach (var source in new[] { Input(Schema, [[2L, "false"]]), Input(Schema, [[null, "unknown"]]),
            Input(missing, [[1L]]), Input(duplicate, [[1L, 1L]]), Input(wrong, [[1, "wrong"]]),
            new Relation(unsupported, _ => throw new InvalidOperationException("Must reject schema before read.")) })
        {
            var request = Request();
            await Assert.ThrowsAsync<ArgumentException>(() => Apply(source, predicate, request));
            Assert.Null(catalog.Reconcile(name, request.OperationId));
            Assert.Equal(before, Files());
        }
        Assert.Equal(new[] { "keep", "old" }, Values(await catalog.LoadTableAsync(name)));
    }

    [Fact]
    public async Task RejectsIncomingBatchSchemaChangesWithoutLeakingStagedFiles()
    {
        await Create([[1L, "old"], [2L, "keep"]]);
        var changed = new Schema([new Field("id", Int32Type.Default, true), Schema.GetFieldByIndex(1)], null);
        var source = new Relation(Schema, token => Input(changed, [[1, "new"]]).Read(token));
        var before = Files();
        await Assert.ThrowsAsync<InvalidDataException>(() => Apply(source,
            Predicate("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""")));
        Assert.Equal(before, Files());
    }

    [Theory]
    [InlineData("time")]
    [InlineData("uuid")]
    [InlineData("fixed[4]")]
    public async Task V2PrimitiveTargetTypesSucceedForEmptyNoMatchDelete(string type)
    {
        var schema = JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["type"] = "struct", ["schema-id"] = 0,
            ["fields"] = new[] { new { id = 1, name = "value", required = false, type } }
        });
        await catalog.WriteAsync(new(name, IcebergWriteMode.CreateEmpty, Guid.NewGuid(), schema),
            (_, _, _) => new([], new string('a', 64)));
        var receipt = await Apply(null, Predicate("""{"lit":false}"""), Request(schema));
        Assert.True(receipt.Unchanged);
        Assert.Equal(0, receipt.Rows);
    }

    [Fact]
    public async Task StreamsMoreRowsThanStateLimitAndReleasesIncomingBatchesBetweenReads()
    {
        await Create(Enumerable.Range(0, 1000).Select(row => new object?[] { (long)row, "old" }).ToArray());
        int enumerations = 0, disposed = 0;
        var source = new Relation(Schema, Read);
        var result = await Apply(source, Predicate("""{"op":"lt","left":{"col":"id"},"right":{"lit":10}}"""),
            options: Options with { MaxStateRows = 2 });
        Assert.Equal(10, result.Rows);
        Assert.Equal(1, enumerations);
        Assert.Equal(10, disposed);
        Assert.Equal(1000, Values(await catalog.LoadTableAsync(name)).Length);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            enumerations++;
            for (int row = 0; row < 10; row++)
            {
                token.ThrowIfCancellationRequested();
                Assert.Equal(row, disposed);
                yield return new TrackedBatch(Schema, [new Int64Array.Builder().Append(row).Build(),
                    new StringArray.Builder().Append("new").Build()], 1, () => disposed++);
            }
        }
    }

    [Fact]
    public async Task CancellationDuringIncomingDisposesBatchAndRemovesRetainedStaging()
    {
        await Create([[1L, "old"], [2L, "keep"]]);
        var before = Files();
        using var cancellation = new CancellationTokenSource();
        bool disposed = false;
        var source = new Relation(Schema, Read);
        var request = Request();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => Apply(source,
            Predicate("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}"""),
            request, token: cancellation.Token));
        Assert.True(disposed);
        Assert.Equal(before, Files());
        Assert.Null(catalog.Reconcile(name, request.OperationId));

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            yield return new TrackedBatch(Schema, [new Int64Array.Builder().Append(1).Build(),
                new StringArray.Builder().Append("new").Build()], 1, () => disposed = true);
            cancellation.Cancel();
            token.ThrowIfCancellationRequested();
        }
    }

    [Fact]
    public async Task CombinedStageBudgetCountsSurvivorsAndIncomingAndCleansBothOnFailure()
    {
        await Create([[1L, "old"], [2L, "keep"]]);
        var table = await catalog.LoadTableAsync(name);
        var schema = table.Metadata.CurrentSchema;
        var measurement = Path.Combine(root, "measure");
        var retained = IcebergDataWriter.WriteWithDigest(Input(Schema, [[2L, "keep"]]), schema, measurement);
        var incoming = IcebergDataWriter.WriteWithDigest(Input(Schema, [[1L, "new"]]), schema, measurement);
        var budget = retained.Files.Sum(file => file.FileSizeInBytes) + incoming.Files.Sum(file => file.FileSizeInBytes);
        Directory.Delete(measurement, recursive: true);
        var before = Files();
        var predicate = Predicate("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""");
        var request = Request();
        await Assert.ThrowsAsync<InvalidDataException>(() => Apply(Input(Schema, [[1L, "new"]]), predicate, request, budget - 1));
        Assert.Equal(before, Files());
        Assert.Null(catalog.Reconcile(name, request.OperationId));
        var result = await Apply(Input(Schema, [[1L, "new"]]), predicate, request, budget);
        Assert.Equal(1, result.Rows);
        Assert.Equal(new[] { "keep", "new" }, Values(await catalog.LoadTableAsync(name)));
    }

    [Fact]
    public async Task DeleteAllEmptyIncomingAndPredicateBoundsHaveExplicitSemantics()
    {
        await Create([[1L, "old"], [null, "null"]]);
        var unchanged = await Apply(Input(Schema, []), Predicate("""{"lit":false}"""));
        Assert.True(unchanged.Unchanged);
        var result = await Apply(Input(Schema, []), Predicate("""{"lit":true}"""));
        Assert.False(result.Unchanged);
        Assert.Equal(0, result.Rows);
        Assert.Empty(Values(await catalog.LoadTableAsync(name)));
        Assert.True((await Apply(null, Predicate("""{"lit":true}"""))).Unchanged);
        string deep = "{\"lit\":true}";
        for (int i = 0; i < 70; i++) deep = "{\"op\":\"not\",\"arg\":" + deep + "}";
        using var parsed = JsonDocument.Parse(deep, new JsonDocumentOptions { MaxDepth = 128 });
        await Assert.ThrowsAsync<ArgumentException>(() => Apply(null, parsed.RootElement));
        var large = JsonSerializer.SerializeToElement(new { lit = new string('x', 65_537) });
        await Assert.ThrowsAsync<ArgumentException>(() => Apply(null, large));
    }

    private Task<IcebergWriteReceipt> Apply(Relation? source, JsonElement predicate, IcebergWriteRequest? request = null,
        long budget = StageLimit, EngineOptions? options = null, CancellationToken token = default) =>
        IcebergRowMutation.ApplyAsync(catalog, request ?? Request(), source, predicate, options ?? Options, budget, token);

    private IcebergWriteRequest Request(string? schema = null) =>
        new(name, IcebergWriteMode.Overwrite, Guid.NewGuid(), schema ?? IcebergDataWriter.SchemaJson(Schema));

    private Task<IcebergWriteReceipt> Create(object?[][] rows, bool partitioned = false) => Write(IcebergWriteMode.Create, rows, partitioned);
    private Task<IcebergWriteReceipt> Write(IcebergWriteMode mode, object?[][] rows, bool partitioned = false) =>
        catalog.WriteAsync(new(name, mode, Guid.NewGuid(), IcebergDataWriter.SchemaJson(Schema),
            InitialPartition: partitioned ? [new("add", "id_bucket", "id", "bucket[2]")] : null), (schema, spec, directory, token) =>
        {
            var result = IcebergDataWriter.WriteWithDigest(Input(Schema, rows, 73), schema, spec, directory, token);
            return new(result.Files, result.InputSha256);
        });

    private static string[] Values(IcebergTable table)
    {
        var values = new List<string>();
        foreach (var batch in QueryEngine.BindIceberg(table).Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++) values.Add(((StringArray)batch.Column(1)).GetString(row) ?? "<null>");
        return values.Order(StringComparer.Ordinal).ToArray();
    }

    private string[] Files() => Directory.GetFiles(catalog.Files.Warehouse, "*", SearchOption.AllDirectories).Order().ToArray();
    private static JsonElement Predicate(string value) => JsonDocument.Parse(value).RootElement.Clone();
    private static Relation Input(Schema schema, object?[][] rows, int batchRows = 17) =>
        new(schema, token => ReadInput(schema, rows, batchRows, token));

    private static IEnumerable<RecordBatch> ReadInput(Schema schema, object?[][] rows, int batchRows, CancellationToken token)
    {
        for (int offset = 0; offset < rows.Length; offset += batchRows)
        {
            token.ThrowIfCancellationRequested();
            int start = offset, count = Math.Min(batchRows, rows.Length - offset);
            yield return new RecordBatch(schema, Enumerable.Range(0, schema.FieldsList.Count).Select(column =>
                ArrowValues.Build(schema.GetFieldByIndex(column).DataType, rows.Skip(start).Take(count).Select(row => row[column]))), count);
        }
    }

    private sealed class TrackedBatch(Schema schema, IEnumerable<IArrowArray> arrays, int length, Action disposed)
        : RecordBatch(schema, arrays, length)
    {
        private bool released;
        protected override void Dispose(bool disposing)
        {
            if (!disposing || released) return;
            released = true;
            try { base.Dispose(true); }
            finally { disposed(); }
        }
    }

    public void Dispose() => Directory.Delete(root, recursive: true);
}
