using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class IcebergRowMutationFileSelectionTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-mutation-files-").FullName;
    private readonly IcebergLocalCatalog catalog;
    private readonly string[] name = ["db", "rows"];
    private static readonly Schema Schema = new([new Field("id", Int64Type.Default, true),
        new Field("value", StringType.Default, true)], null);
    private static readonly EngineOptions Options = new(BatchSize: 2);

    public IcebergRowMutationFileSelectionTests()
    {
        catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
    }

    [Theory]
    [InlineData("""{"op":"lt","left":{"lit":"\uE000"},"right":{"col":"value"}}""", "\uE000", "\U00010000")]
    [InlineData("""{"op":"eq","left":{"col":"value"},"right":{"lit":"é"}}""", "e", "é")]
    [InlineData("""{"op":"ne","left":{"col":"value"},"right":{"lit":"é"}}""", "é", "e")]
    public async Task StringBoundsRespectUtf8OrderAndReversedLiterals(string expression, string keep, string remove)
    {
        await Write(IcebergWriteMode.Create, [[0L, keep]]);
        var original = Assert.Single(await Tasks()).Data.DataFile.FilePath;
        await Write(IcebergWriteMode.Append, [[1L, remove]]);
        Assert.Equal(1, (await Apply(null, expression)).Rows);
        Assert.Equal(original, Assert.Single(await Tasks()).Data.DataFile.FilePath);
        Assert.Equal(keep, Assert.Single(await Values()));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task NullCountsReuseDisjointFilesAndKeepMixedFiles(bool isNull)
    {
        await Write(IcebergWriteMode.Create, [[isNull ? 1L : null, "keep"]]);
        var original = Assert.Single(await Tasks()).Data.DataFile.FilePath;
        await Write(IcebergWriteMode.Append, [[null, "null"], [2L, "two"]]);
        var expression = JsonSerializer.Serialize(new { op = isNull ? "isnull" : "isnotnull", arg = new { col = "id" } });
        Assert.Equal(1, (await Apply(null, expression)).Rows);
        Assert.Contains(await Tasks(), task => task.Data.DataFile.FilePath == original);
        Assert.Equal(new[] { "keep", isNull ? "two" : "null" }, await Values());
    }

    [Theory]
    [InlineData("utf8")]
    [InlineData("counts")]
    [InlineData("all-null-with-bounds")]
    public async Task InvalidMetricsCannotHideMatches(string metric)
    {
        await Write(IcebergWriteMode.Create, [[1L, "hit"], [null, "second"]], file => metric switch
        {
            "utf8" => file with { LowerBounds = new Dictionary<int, byte[]> { [2] = [0xff] },
                UpperBounds = new Dictionary<int, byte[]> { [2] = [0xff] } },
            "counts" => file with { ValueCounts = new Dictionary<int, long> { [1] = 1 },
                NullValueCounts = new Dictionary<int, long> { [1] = 0 } },
            _ => file with { NullValueCounts = new Dictionary<int, long> { [1] = 2 } }
        });
        var expression = metric switch
        {
            "utf8" => """{"op":"eq","left":{"col":"value"},"right":{"lit":"hit"}}""",
            "counts" => """{"op":"isnull","arg":{"col":"id"}}""",
            _ => """{"op":"isnotnull","arg":{"col":"id"}}"""
        };
        Assert.Equal(1, (await Apply(null, expression)).Rows);
        Assert.Equal(metric == "counts" ? "hit" : "second", Assert.Single(await Values()));
    }

    [Fact]
    public async Task BooleanBoundsSkipFalseButInvalidBytesRequireEvaluation()
    {
        var schema = new Schema([new Field("value", BooleanType.Default, true)], null);
        await Write(IcebergWriteMode.Create, [[false]], inputSchema: schema);
        var original = Assert.Single(await Tasks()).Data.DataFile.FilePath;
        var invalid = new Dictionary<int, byte[]> { [1] = [2] };
        await Write(IcebergWriteMode.Append, [[true]], file => file with { LowerBounds = invalid, UpperBounds = invalid }, schema);
        Assert.Equal(1, (await Apply(null, """{"op":"eq","left":{"col":"value"},"right":{"lit":true}}""")).Rows);
        Assert.Equal(original, Assert.Single(await Tasks()).Data.DataFile.FilePath);
    }

    [Fact]
    public async Task ReplacesOnlyCandidatesReadsAllTheirRowsAndNeverOpensSkippedData()
    {
        await Write(IcebergWriteMode.Create, [[1L, "delete"], [2L, "survivor"], [null, "unknown"]],
            file => file with { FilePath = file.FilePath.Replace("file:///", "file:/", StringComparison.Ordinal) });
        await Write(IcebergWriteMode.Append, [[100L, "untouched"], [101L, "also untouched"]]);
        var before = await Tasks();
        var candidate = before.Single(task => task.Data.DataFile.RecordCount == 3).Data.DataFile;
        var skipped = before.Single(task => task.Data.DataFile.RecordCount == 2).Data;
        string path = catalog.Files.Resolve(skipped.DataFile.FilePath);
        byte[] original = File.ReadAllBytes(path);
        try
        {
            // An attempted footer or row read fails. Manifest metadata and file length stay intact.
            File.WriteAllBytes(path, new byte[original.Length]);
            var result = await Apply(null, """{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""");
            Assert.Equal(1, result.Rows);
            var after = await Tasks();
            Assert.DoesNotContain(after, task => task.Data.DataFile.FilePath == candidate.FilePath);
            var retained = after.Single(task => task.Data.DataFile.FilePath == skipped.DataFile.FilePath).Data;
            Assert.Equal(skipped.SnapshotId, retained.SnapshotId);
            Assert.Equal(skipped.SequenceNumber, retained.SequenceNumber);
            Assert.Equal(skipped.FileSequenceNumber, retained.FileSequenceNumber);
            Assert.Equal(skipped.DataFile.LowerBounds![1], retained.DataFile.LowerBounds![1]);
            Assert.Equal(skipped.DataFile.UpperBounds![1], retained.DataFile.UpperBounds![1]);
        }
        finally { File.WriteAllBytes(path, original); }
        Assert.Equal(new[] { "also untouched", "survivor", "unknown", "untouched" }, await Values());
    }

    [Fact]
    public async Task CandidateSelectionPlansOnceReportsOriginalPathsAndEmitsEveryCandidateRow()
    {
        await Write(IcebergWriteMode.Create, [[1L, "delete"], [2L, "survivor"], [null, "unknown"]]);
        await Write(IcebergWriteMode.Append, [[100L, "skip"]]);
        var table = await catalog.LoadTableAsync(name);
        var files = new CountingFiles(catalog.Files);
        var counted = await IcebergTable.LoadAsync(files, table.MetadataLocation);
        files.MetadataReads.Clear();
        var selected = new List<string>();
        var scan = NativeIcebergScan.BindForMutation(counted,
            Predicate("""{"op":"eq","left":{"col":"id"},"right":{"lit":1}}"""), Options, selected.Add);
        var rows = new List<string>();
        foreach (var batch in scan.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++) rows.Add(((StringArray)batch.Column(1)).GetString(row)!);
        Assert.Equal(new[] { "delete", "survivor", "unknown" }, rows);
        Assert.Single(selected);
        Assert.Equal(selected, files.DataReads);
        Assert.All(files.MetadataReads.Values, count => Assert.Equal(1, count));
        Assert.Equal(3, files.MetadataReads.Count); // one list and two manifests, with no planning rescan
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("one-bound")]
    [InlineData("wrong-width")]
    [InlineData("mismatched-width")]
    [InlineData("reversed")]
    public async Task UnknownAndMalformedStatisticsKeepTheFile(string kind)
    {
        await Write(IcebergWriteMode.Create, [[1L, "delete"], [2L, "keep"]], file => kind switch
        {
            "missing" => file with { LowerBounds = null, UpperBounds = null },
            "one-bound" => file with { UpperBounds = null },
            "wrong-width" => file with { LowerBounds = Bound(4, 100), UpperBounds = Bound(4, 101) },
            "mismatched-width" => file with { LowerBounds = Bound(8, 100), UpperBounds = Bound(4, 101) },
            "reversed" => file with { LowerBounds = Bound(8, 101), UpperBounds = Bound(8, 100) },
            _ => throw new InvalidOperationException()
        });
        var result = await Apply(null, """{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""");
        Assert.Equal(1, result.Rows);
        Assert.Equal(new[] { "keep" }, await Values());
    }

    [Theory]
    [InlineData("{\"op\":\"eq\",\"left\":{\"col\":\"id\"},\"right\":{\"lit\":9007199254740993}}")]
    [InlineData("{\"op\":\"in\",\"arg\":{\"col\":\"id\"},\"args\":[{\"lit\":9007199254740993},{\"lit\":null}]}")]
    [InlineData("{\"op\":\"between\",\"arg\":{\"col\":\"id\"},\"left\":{\"lit\":9007199254740993},\"right\":{\"lit\":9007199254740993}}")]
    public async Task IntegralSelectionAndResidualStayExactBeyondDoublePrecision(string expression)
    {
        await Write(IcebergWriteMode.Create, [[9_007_199_254_740_992L, "keep"]]);
        await Write(IcebergWriteMode.Append, [[9_007_199_254_740_993L, "delete"]]);
        await Write(IcebergWriteMode.Append, [[long.MaxValue, "maximum"]]);
        var before = await Tasks();
        var expected = before.Where(task => IcebergSingleValue.Decode("long", task.Data.DataFile.LowerBounds![1]) is long id &&
            id != 9_007_199_254_740_993L).Select(task => task.Data.DataFile.FilePath).Order().ToArray();
        Assert.Equal(1, (await Apply(null, expression)).Rows);
        Assert.Equal(expected, (await Tasks()).Select(task => task.Data.DataFile.FilePath).Order());
        Assert.Equal(new[] { "keep", "maximum" }, await Values());
    }

    [Theory]
    [InlineData("{\"op\":\"not\",\"arg\":{\"op\":\"eq\",\"left\":{\"col\":\"id\"},\"right\":{\"lit\":1}}}", "one,unknown")]
    [InlineData("{\"op\":\"or\",\"left\":{\"op\":\"eq\",\"left\":{\"col\":\"id\"},\"right\":{\"lit\":1}},\"right\":{\"op\":\"isnull\",\"arg\":{\"col\":\"id\"}}}", "two")]
    [InlineData("{\"op\":\"and\",\"left\":{\"op\":\"ge\",\"left\":{\"col\":\"id\"},\"right\":{\"lit\":1}},\"right\":{\"op\":\"le\",\"left\":{\"col\":\"id\"},\"right\":{\"lit\":1}}}", "two,unknown")]
    [InlineData("{\"op\":\"or\",\"left\":{\"op\":\"eq\",\"left\":{\"col\":\"id\"},\"right\":{\"lit\":1}},\"right\":{\"op\":\"eq\",\"left\":{\"col\":\"id\"},\"right\":{\"lit\":2}}}", "unknown")]
    [InlineData("{\"op\":\"eq\",\"left\":{\"op\":\"cast\",\"arg\":{\"col\":\"id\"},\"type\":\"string\"},\"right\":{\"lit\":\"1\"}}", "two,unknown")]
    [InlineData("{\"op\":\"eq\",\"left\":{\"op\":\"add\",\"left\":{\"col\":\"id\"},\"right\":{\"lit\":1}},\"right\":{\"lit\":2}}", "two,unknown")]
    public async Task BooleanCompositionAndUnsupportedProjectionKeepSqlTruthSemantics(string expression, string remaining)
    {
        await Write(IcebergWriteMode.Create, [[1L, "one"]]);
        await Write(IcebergWriteMode.Append, [[2L, "two"]]);
        await Write(IcebergWriteMode.Append, [[null, "unknown"]]);
        await Apply(null, expression);
        Assert.Equal(remaining.Split(','), await Values());
    }

    [Fact]
    public async Task NoMatchDeleteAndAddOnlyOverwriteKeepEveryOriginalIdentityAndUseOnlyIncomingBudget()
    {
        await Write(IcebergWriteMode.Create, [[1L, new string('x', 20_000)]]);
        await Write(IcebergWriteMode.Append, [[2L, "also keep"]]);
        var before = (await Tasks()).Select(task => task.Data.DataFile.FilePath).Order().ToArray();
        var metadata = (await catalog.LoadTableAsync(name)).MetadataLocation;
        const string expression = """{"op":"eq","left":{"col":"id"},"right":{"lit":99}}""";
        var unchanged = await Apply(null, expression);
        Assert.True(unchanged.Unchanged);
        Assert.Equal(metadata, (await catalog.LoadTableAsync(name)).MetadataLocation);
        // A single tiny incoming file fits; rewriting the old 20K value exceeds the writer's value cap.
        var added = await Apply(Input(Schema, [[99L, "added"]]), expression, options: Options with { MaxMemoryBytes = 64 << 10 });
        Assert.False(added.Unchanged);
        Assert.Equal(1, added.Rows);
        var after = (await Tasks()).Select(task => task.Data.DataFile.FilePath).ToHashSet(StringComparer.Ordinal);
        Assert.All(before, path => Assert.Contains(path, after));
        Assert.Equal(before.Length + 1, after.Count);
    }

    [Fact]
    public async Task MixedWriterSpecsAreEvaluatedPerFileAndNewSurvivorsUseCurrentSpec()
    {
        await Write(IcebergWriteMode.Create, [[1L, "delete"], [2L, "old survivor"]]);
        var table = await catalog.LoadTableAsync(name);
        await catalog.EvolvePartitionAsync(new(name, Guid.NewGuid(), table.Metadata.TableUuid, table.Metadata.CurrentSnapshotId,
            table.Metadata.CurrentSchemaId, table.Metadata.DefaultSpecId, [new("add", "id_partition", "id", "identity")]));
        await Write(IcebergWriteMode.Append, [[100L, "new keep"], [101L, "also new keep"]]);
        var original = await Tasks();
        Assert.Equal(new[] { 0, 1 }, original.Select(task => task.SpecId).Distinct().Order());
        var preserved = original.Where(task => task.SpecId == 1).Select(task => task.Data.DataFile.FilePath).Order().ToArray();
        await Apply(null, """{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""");
        var after = await Tasks();
        Assert.All(after, task => Assert.Equal(1, task.SpecId));
        Assert.All(preserved, path => Assert.Contains(after, task => task.Data.DataFile.FilePath == path));
        Assert.Equal(new[] { "also new keep", "new keep", "old survivor" }, await Values());
    }

    [Fact]
    public async Task PromotedTypesAndReusedColumnNamesFallBackWithoutLosingRows()
    {
        var integers = new Schema([new Field("id", Int32Type.Default, true), Schema.GetFieldByIndex(1)], null);
        await Write(IcebergWriteMode.Create, [[1, "delete"], [2, "keep"]], inputSchema: integers);
        var table = await catalog.LoadTableAsync(name);
        await catalog.EvolveSchemaAsync(new(name, Guid.NewGuid(), table.Metadata.TableUuid, table.Metadata.CurrentSnapshotId,
            table.Metadata.CurrentSchemaId, [new("promote", "id", Type: "long"), new("rename", "value", To: "note"),
                new("add", "value", Type: "string")]));
        var unchanged = await Apply(null, """{"op":"eq","left":{"col":"value"},"right":{"lit":"delete"}}""");
        Assert.True(unchanged.Unchanged); // the new 'value' is null, despite the physical old column's name
        Assert.Equal(1, (await Apply(null, """{"op":"eq","left":{"col":"id"},"right":{"lit":1}}""")).Rows);
        table = await catalog.LoadTableAsync(name);
        foreach (var batch in QueryEngine.BindIceberg(table).Read(default))
            using (batch)
            {
                Assert.Equal(2L, ((Int64Array)batch.Column(0)).GetValue(0));
                Assert.Equal("keep", ((StringArray)batch.Column(1)).GetString(0));
                Assert.True(batch.Column(2).IsNull(0));
            }
    }

    [Fact]
    public async Task OutOfRangeIntegralLiteralsDoNotWrapToThePhysicalColumnWidth()
    {
        var integers = new Schema([new Field("id", Int32Type.Default, true), Schema.GetFieldByIndex(1)], null);
        await Write(IcebergWriteMode.Create, [[1, "one"], [2, "two"]], inputSchema: integers);
        var paths = (await Tasks()).Select(task => task.Data.DataFile.FilePath).ToArray();
        Assert.True((await Apply(null, """{"op":"ge","left":{"col":"id"},"right":{"lit":2147483648}}""")).Unchanged);
        Assert.Equal(paths, (await Tasks()).Select(task => task.Data.DataFile.FilePath));
        Assert.Equal(2, (await Apply(null, """{"op":"lt","left":{"col":"id"},"right":{"lit":2147483648}}""")).Rows);
        Assert.Empty(await Values());
    }

    [Fact]
    public async Task UnsupportedThrowingConjunctCannotBeHiddenByAFilePredicate()
    {
        await Write(IcebergWriteMode.Create, [[1L, "not a number"]]);
        var before = (await catalog.LoadTableAsync(name)).MetadataLocation;
        await Assert.ThrowsAsync<FormatException>(() => Apply(null, """
            {"op":"and","left":{"op":"eq","left":{"op":"cast","arg":{"col":"value"},"type":"long"},"right":{"lit":1}},
              "right":{"op":"eq","left":{"col":"id"},"right":{"lit":99}}}
            """));
        Assert.Equal(before, (await catalog.LoadTableAsync(name)).MetadataLocation);
    }

    [Fact]
    public async Task MemoryLimitsRejectAtomicallyAndPathIndexAccountsForRetainedStrings()
    {
        await Write(IcebergWriteMode.Create, [[1L, "keep"]]);
        await Write(IcebergWriteMode.Append, [[2L, "keep"]]);
        await Write(IcebergWriteMode.Append, [[3L, "keep"]]);
        var before = Directory.GetFiles(root, "*", SearchOption.AllDirectories).Order().ToArray();
        await Assert.ThrowsAsync<StateLimitException>(() => Apply(null, """{"lit":false}""",
            options: Options with { MaxMemoryBytes = 1 }));
        Assert.Equal(before, Directory.GetFiles(root, "*", SearchOption.AllDirectories).Order());
        var limited = await Assert.ThrowsAsync<InvalidDataException>(() => Apply(null,
            """{"op":"isnull","arg":{"op":"add","left":{"col":"id"},"right":{"lit":1}}}""", options: Options with { MaxMemoryBytes = 8192 }));
        Assert.Contains("mutation file index", limited.Message, StringComparison.Ordinal);
        Assert.Equal(before, Directory.GetFiles(root, "*", SearchOption.AllDirectories).Order());
        var index = new IcebergRowMutation.MutationFileIndex(200);
        index.Add("0123456789");
        Assert.Throws<InvalidDataException>(() => index.Add("0123456789"));
        Assert.Single(index.Paths);
    }

    private async Task<IcebergWriteReceipt> Apply(Relation? incoming, string expression, EngineOptions? options = null)
    {
        var table = await catalog.LoadTableAsync(name);
        var request = new IcebergWriteRequest(name, IcebergWriteMode.Overwrite, Guid.NewGuid(),
            IcebergDataWriter.SchemaJson(QueryEngine.BindIceberg(table).Schema));
        return await IcebergRowMutation.ApplyAsync(catalog, request, incoming, Predicate(expression), options ?? Options, 16L << 20);
    }

    private Task<IcebergWriteReceipt> Write(IcebergWriteMode mode, object?[][] rows,
        Func<IcebergDataFile, IcebergDataFile>? describe = null, Schema? inputSchema = null) =>
        catalog.WriteAsync(new(name, mode, Guid.NewGuid(), IcebergDataWriter.SchemaJson(inputSchema ?? Schema)),
            (schema, spec, directory, token) =>
            {
                var output = IcebergDataWriter.WriteWithDigest(Input(inputSchema ?? Schema, rows), schema, spec, directory, token,
                    new() { RowGroupRows = 1 });
                return new(output.Files.Select(file => describe?.Invoke(file) ?? file).ToArray(), output.InputSha256);
            });

    private async Task<IcebergScanTask[]> Tasks()
    {
        var tasks = new List<IcebergScanTask>();
        await foreach (var task in new IcebergScanPlanner().PlanAsync(await catalog.LoadTableAsync(name))) tasks.Add(task);
        return tasks.ToArray();
    }

    private async Task<string[]> Values()
    {
        var values = new List<string>();
        foreach (var batch in QueryEngine.BindIceberg(await catalog.LoadTableAsync(name)).Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++) values.Add(((StringArray)batch.Column(1)).GetString(row)!);
        return values.Order(StringComparer.Ordinal).ToArray();
    }

    private static IReadOnlyDictionary<int, byte[]> Bound(int width, long value)
    {
        var bytes = new byte[width];
        if (width == 4) BinaryPrimitives.WriteInt32LittleEndian(bytes, checked((int)value));
        else BinaryPrimitives.WriteInt64LittleEndian(bytes, value);
        return new Dictionary<int, byte[]> { [1] = bytes };
    }

    private static JsonElement Predicate(string expression) => JsonDocument.Parse(expression).RootElement.Clone();
    private static Relation Input(Schema schema, object?[][] rows) => new(schema, token => Read(token, schema, rows));
    private static IEnumerable<RecordBatch> Read(CancellationToken token, Schema schema, object?[][] rows)
    {
        token.ThrowIfCancellationRequested();
        yield return new(schema, Enumerable.Range(0, schema.FieldsList.Count).Select(column =>
            ArrowValues.Build(schema.GetFieldByIndex(column).DataType, rows.Select(row => row[column]))), rows.Length);
    }

    private sealed class CountingFiles(IcebergLocalFileIO local) : IIcebergLocalReadSource
    {
        internal Dictionary<string, int> MetadataReads { get; } = new(StringComparer.Ordinal);
        internal List<string> DataReads { get; } = [];
        public ValueTask<Stream> OpenReadAsync(string location, CancellationToken cancellationToken = default)
        {
            MetadataReads[location] = MetadataReads.GetValueOrDefault(location) + 1;
            return local.OpenReadAsync(location, cancellationToken);
        }
        public IIcebergLocalReadSession CreateReadSession() => new Session(this, IcebergReadSession.Create(local));
        private sealed class Session(CountingFiles owner, IIcebergLocalReadSession inner) : IIcebergLocalReadSession
        {
            public string Resolve(string location, long expectedLength, CancellationToken cancellationToken = default)
            {
                owner.DataReads.Add(location);
                return inner.Resolve(location, expectedLength, cancellationToken);
            }
            public void Dispose() => inner.Dispose();
        }
    }

    public void Dispose() => Directory.Delete(root, true);
}
