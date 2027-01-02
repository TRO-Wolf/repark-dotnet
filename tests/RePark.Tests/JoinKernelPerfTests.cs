using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class JoinKernelPerfTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-join-kernels-");

    private void Write(string name, Field[] fields, IArrowArray[] columns)
    {
        var schema = new Schema(fields, null);
        using var stream = File.Create(Path.Combine(root.FullName, name));
        using var writer = new ArrowStreamWriter(stream, schema);
        using var batch = new RecordBatch(schema, columns, columns[0].Length);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private Relation Bind(string mode, EngineOptions options, Action<QueryMetrics> completed)
    {
        var plan = new
        {
            op = "join", how = mode, keys = new[] { "k" },
            left = new { op = "scan", name = "lhs" },
            right = new { op = "scan", name = "rhs" }
        };
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(plan),
            new Dictionary<string, string>
            {
                ["lhs"] = Path.Combine(root.FullName, "left.arrows"),
                ["rhs"] = Path.Combine(root.FullName, "right.arrows")
            }, options, completed);
    }

    private static IArrowArray Keys(bool wide, long?[] values)
    {
        if (wide)
        {
            var builder = new Int64Array.Builder();
            foreach (var value in values)
                if (value.HasValue) builder.Append(value.Value);
                else builder.AppendNull();
            return builder.Build();
        }
        var narrow = new Int32Array.Builder();
        foreach (var value in values)
            if (value.HasValue) narrow.Append(checked((int)value.Value));
            else narrow.AppendNull();
        return narrow.Build();
    }

    private void WriteLeft(bool wide, long?[] keys)
    {
        var array = Keys(wide, keys);
        Write("left.arrows", [new Field("a", Int32Type.Default, false), new Field("k", array.Data.DataType, true)],
            [new Int32Array.Builder().AppendRange(Enumerable.Range(0, keys.Length)).Build(), array]);
    }

    [Theory]
    [InlineData("left_semi", 10)]
    [InlineData("left_anti", 20)]
    public void ExistenceProjectionKeepsEscapedCompositeKeysAndNestedInput(string how, int expected)
    {
        string[] keys = ["café \"id\"", "a\\b"];
        Field Key(string name) => new(name, Int32Type.Default, true);
        Write("probe", [Key(keys[0]), Key(keys[1]), Key("id")],
            [Keys(false, [1, 1]), Keys(false, [2, 3]), Keys(false, [10, 20])]);
        Write("build", [Key(keys[1]), Key("extra"), Key(keys[0])],
            [Keys(false, [2, 3]), Keys(false, [9, 8]), Keys(false, [1, 1])]);
        var join = JsonSerializer.SerializeToElement(new
        {
            op = "join", how, keys,
            left = new { op = "scan", name = "p" },
            right = new { op = "limit", count = 1, input = new { op = "scan", name = "b" } }
        });
        var relation = QueryEngine.Bind(join, new Dictionary<string, string>
        {
            ["p"] = Path.Combine(root.FullName, "probe"),
            ["b"] = Path.Combine(root.FullName, "build")
        }, new EngineOptions());
        using var result = Assert.Single(relation.Read(default));
        Assert.Equal(3, result.ColumnCount);
        Assert.Equal(1, result.Length);
        Assert.Equal(expected, ((Int32Array)result.Column(2)).GetValue(0));
    }

    [Theory]
    [InlineData("left_semi", 1)]
    [InlineData("left_anti", 0)]
    public void DeepExistenceJoinRightSubtreesBeyondDepth64Succeed(string how, int expectedRows)
    {
        WriteLeft(false, [1]);
        Write("right.arrows", [new Field("k", Int32Type.Default, false), new Field("extra", Int32Type.Default, false)],
            [Keys(false, [1]), Keys(false, [9])]);
        var right = new System.Text.Json.Nodes.JsonObject { ["op"] = "scan", ["name"] = "rhs" };
        for (int i = 0; i < 70; i++)
            right = new System.Text.Json.Nodes.JsonObject { ["op"] = "limit", ["count"] = 10, ["input"] = right };
        var joinNode = new System.Text.Json.Nodes.JsonObject
        {
            ["op"] = "join",
            ["how"] = how,
            ["keys"] = new System.Text.Json.Nodes.JsonArray("k"),
            ["left"] = new System.Text.Json.Nodes.JsonObject { ["op"] = "scan", ["name"] = "lhs" },
            ["right"] = right
        };
        var plan = JsonSerializer.SerializeToElement(joinNode, new JsonSerializerOptions { MaxDepth = 256 });
        var relation = QueryEngine.Bind(plan, new Dictionary<string, string>
        {
            ["lhs"] = Path.Combine(root.FullName, "left.arrows"),
            ["rhs"] = Path.Combine(root.FullName, "right.arrows")
        }, new EngineOptions());
        int count = 0;
        foreach (var batch in relation.Read(default)) using (batch) count += batch.Length;
        Assert.Equal(expectedRows, count);
    }

    [Theory]
    [InlineData(false, "left_semi")]
    [InlineData(false, "left_anti")]
    [InlineData(true, "left_semi")]
    [InlineData(true, "left_anti")]
    public void ExistenceProbeOnSlicedNullableKeysOnlyRetainsUniqueBuildKeys(bool wide, string mode)
    {
        long min = wide ? long.MinValue : int.MinValue;
        long max = wide ? long.MaxValue : int.MaxValue;
        long?[] left = [7, null, -1, 0, 7, max, min, 9, null, 7, -1, 123, 0, null, 7];
        long?[] right = [null, 7, 7, min, null, -1, 7, max, null, 0, -1, min, 7, null, 0];
        WriteLeft(wide, left);
        var array = Keys(wide, right);
        Write("right.arrows", [new Field("b", Int32Type.Default, false), new Field("k", array.Data.DataType, true)],
            [new Int32Array.Builder().AppendRange(Enumerable.Range(0, right.Length)).Build(), array]);

        QueryMetrics? metrics = null;
        // Slicing at a non-byte boundary exercises the Arrow validity offset
        // on both inputs. The right contains 15 rows but only five distinct keys.
        var query = Bind(mode, new(BatchSize: 3, MaxStateRows: 5, MaxMemoryBytes: 640), m => metrics = m);
        Assert.Equal(new[] { "k", "a" }, query.Schema.FieldsList.Select(field => field.Name));
        var selected = new List<int>();
        foreach (var batch in query.Read(default))
            using (batch)
            {
                Assert.InRange(batch.Length, 1, 3);
                var ids = (Int32Array)batch.Column(1);
                for (int i = 0; i < batch.Length; i++) selected.Add(ids.GetValue(i)!.Value);
            }
        var expected = Enumerable.Range(0, left.Length).Where(i =>
            (left[i].HasValue && right.Contains(left[i])) == (mode == "left_semi"));
        Assert.Equal(expected, selected);
        Assert.NotNull(metrics);
        Assert.InRange(metrics.PeakMemoryBytes, 1, 640);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false, "left_semi", true)]
    [InlineData(false, "left_anti", true)]
    [InlineData(true, "left_semi", true)]
    [InlineData(true, "left_anti", true)]
    [InlineData(false, "left_semi", false)]
    [InlineData(true, "left_anti", false)]
    public void PackedBuildKeysHandleSignedRangesAndOptionalCompaction(bool wide, string mode, bool compact)
    {
        // Four occupied words with a hole every third key, across zero and
        // non-byte-aligned Arrow slices. A null's stored bits must not match.
        long?[] right = Enumerable.Range(-80, 161).Where(k => (k + 80) % 3 != 0)
            .Select(k => (long?)k).Append(null).ToArray();
        long?[] left = Enumerable.Range(-100, 201).Select(k => k % 13 == 0 ? (long?)null : k)
            .Concat([wide ? long.MinValue : int.MinValue, wide ? long.MaxValue : int.MaxValue, null]).ToArray();
        WriteLeft(wide, left);
        var rightArray = Keys(wide, [.. right, .. right]);
        Write("right.arrows", [new Field("k", rightArray.Data.DataType, true)], [rightArray]);

        // 512 bytes fits the sparse word map but cannot also fit the dense
        // array during compaction. Both must succeed, well below the old
        // 128-byte-per-key estimate.
        long budget = compact ? 640 : 512;
        QueryMetrics? metrics = null;
        var query = Bind(mode, new(BatchSize: 7, MaxMemoryBytes: budget, MaxStateRows: right.Length - 1), m => metrics = m);
        var actual = new List<int>();
        foreach (var batch in query.Read(default))
            using (batch)
            {
                var rowIds = (Int32Array)batch.Column(1);
                for (int i = 0; i < batch.Length; i++) actual.Add(rowIds.GetValue(i)!.Value);
            }
        Assert.Equal(Enumerable.Range(0, left.Length).Where(i =>
            (left[i].HasValue && right.Contains(left[i])) == (mode == "left_semi")), actual);
        Assert.NotNull(metrics);
        Assert.InRange(metrics.PeakMemoryBytes, compact ? 513L : 512L, budget);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(long.MinValue)]
    [InlineData(long.MaxValue - 127)]
    public void PackedRangeNearInt64LimitRejectsKeysOutsideRange(long first)
    {
        long last = first + 127;
        long otherEnd = first < 0 ? long.MaxValue : long.MinValue;
        long?[] left = [first, first + 63, first + 64, last, otherEnd, null];
        long?[] right = [first, first + 64, last, null, first];
        WriteLeft(true, left);
        Write("right.arrows", [new Field("k", Int64Type.Default, true)], [Keys(true, right)]);

        var query = Bind("left_semi", new(MaxMemoryBytes: 320, BatchSize: 3), _ => { });
        var actual = new List<int>();
        foreach (var batch in query.Read(default))
            using (batch)
            {
                var rowIds = (Int32Array)batch.Column(1);
                for (int i = 0; i < batch.Length; i++) actual.Add(rowIds.GetValue(i)!.Value);
            }
        Assert.Equal(new[] { 0, 2, 3 }, actual);
    }

    [Fact]
    public void PackedBuildStillChargesSparseWordsAndReleasesOnMemoryLimit()
    {
        WriteLeft(true, [long.MinValue, long.MaxValue]);
        Write("right.arrows", [new Field("k", Int64Type.Default, true)],
            [Keys(true, [long.MinValue, long.MinValue + 1, long.MaxValue])]);
        QueryMetrics? metrics = null;
        var query = Bind("left_semi", new(MaxMemoryBytes: 255), m => metrics = m);
        var error = Assert.Throws<StateLimitException>(() => query.Read(default).ToList());
        Assert.Contains("maxMemoryBytes", error.Message);
        Assert.NotNull(metrics);
        Assert.Equal(128, metrics.PeakMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void CancellingPackedExistenceProbeReleasesMemoryAndPreservesOutput()
    {
        WriteLeft(true, Enumerable.Repeat<long?>(-63, 20).ToArray());
        Write("right.arrows", [new Field("k", Int64Type.Default, true)],
            [Keys(true, Enumerable.Range(-64, 128).Select(i => (long?)i).ToArray())]);
        QueryMetrics? metrics = null;
        var query = Bind("left_semi", new(BatchSize: 7, MaxMemoryBytes: 640), m => metrics = m);
        using var source = new CancellationTokenSource();
        using var iterator = query.Read(source.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        Assert.Equal(7, output.Length);
        source.Cancel();
        Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(6, ((Int32Array)output.Column(1)).GetValue(6));
    }

    [Theory]
    [InlineData(false, "inner")]
    [InlineData(false, "left")]
    [InlineData(true, "inner")]
    [InlineData(true, "left")]
    public void HashJoinGathersRepeatedAndSkippedRowsAcrossBuildBatches(bool wide, string mode)
    {
        long?[] left = [1, 9, 2, 3, null, 4, 1, 5, 1];
        long?[] right = [1, 2, null, 3, 1, 4, null, 5];
        int?[] payload = [10, null, 12, 13, 14, 15, 16, 17];
        WriteLeft(wide, left);
        var array = Keys(wide, right);
        var numbers = new Int32Array.Builder();
        foreach (var value in payload)
            if (value.HasValue) numbers.Append(value.Value);
            else numbers.AppendNull();
        Write("right.arrows",
            [new Field("b", Int32Type.Default, true), new Field("k", array.Data.DataType, true),
                new Field("text", StringType.Default, false)],
            [numbers.Build(), array, new StringArray.Builder().AppendRange(right.Select((_, i) => $"v{i}")).Build()]);

        var expected = new List<(int, int?, string?)>();
        for (int i = 0; i < left.Length; i++)
        {
            var matches = Enumerable.Range(0, right.Length).Where(j => left[i].HasValue && right[j] == left[i]).ToArray();
            foreach (int j in matches) expected.Add((i, payload[j], $"v{j}"));
            if (matches.Length == 0 && mode == "left") expected.Add((i, null, null));
        }

        QueryMetrics? metrics = null;
        var query = Bind(mode, new(BatchSize: 3), m => metrics = m);
        // Keep outputs alive past completion to exercise both copied and shared
        // left columns after the join has disposed the input batches.
        var batches = query.Read(default).ToList();
        try
        {
            var actual = new List<(int, int?, string?)>();
            foreach (var batch in batches)
            {
                Assert.InRange(batch.Length, 1, 3);
                for (int i = 0; i < batch.Length; i++)
                    actual.Add((((Int32Array)batch.Column(0)).GetValue(i)!.Value,
                        ((Int32Array)batch.Column(2)).GetValue(i), ((StringArray)batch.Column(3)).GetString(i)));
            }
            Assert.Equal(expected, actual);
            Assert.NotNull(metrics);
            Assert.True(metrics.PeakMemoryBytes > 0);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
        }
        finally
        {
            foreach (var batch in batches) batch.Dispose();
        }
    }

    [Fact]
    public void AllNullBuildBatchDoesNotPinUnusedWidePayload()
    {
        WriteLeft(true, [1, null, -1]);
        Write("right.arrows", [new Field("k", Int64Type.Default, true), new Field("b", StringType.Default, false)],
            [Keys(true, [null, null]), new StringArray.Builder().AppendRange([new string('x', 32 * 1024), "y"]).Build()]);
        QueryMetrics? metrics = null;
        var query = Bind("left", new(MaxMemoryBytes: 1024, BatchSize: 3), m => metrics = m);
        using var output = Assert.Single(query.Read(default).ToList());
        Assert.Equal(3, output.Length);
        Assert.Equal(3, output.Column(2).NullCount);
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 1, 1024);
    }

    [Theory]
    [InlineData("left_anti", 3)]
    [InlineData("left_semi", 0)]
    public void NoBuildKeysNeedNoHashState(string mode, int expected)
    {
        WriteLeft(false, [1, null, -1]);
        Write("right.arrows", [new Field("k", Int32Type.Default, true)], [Keys(false, [null, null])]);
        QueryMetrics? metrics = null;
        var query = Bind(mode, new(BatchSize: 2, MaxMemoryBytes: 1, MaxStateRows: 1), m => metrics = m);
        int rows = 0;
        foreach (var batch in query.Read(default)) using (batch) rows += batch.Length;
        Assert.Equal(expected, rows);
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.PeakMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void CancellingSkewedInMemoryJoinDisposesBuildAndKeepsReturnedBatch()
    {
        WriteLeft(true, [7, 7]);
        Write("right.arrows", [new Field("k", Int64Type.Default, false), new Field("b", Int32Type.Default, false)],
            [Keys(true, Enumerable.Repeat<long?>(7, 75).ToArray()),
                new Int32Array.Builder().AppendRange(Enumerable.Range(0, 75)).Build()]);
        QueryMetrics? metrics = null;
        var query = Bind("inner", new(BatchSize: 3), m => metrics = m);
        using var source = new CancellationTokenSource();
        using var iterator = query.Read(source.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        Assert.Equal(3, output.Length);
        source.Cancel();
        Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(2, ((Int32Array)output.Column(2)).GetValue(2));
    }

    [Fact]
    public void DistinctBuildGuardStillFailsAndReleasesAccount()
    {
        WriteLeft(true, [1, 2]);
        Write("right.arrows", [new Field("k", Int64Type.Default, true)], [Keys(true, [1, 1, 2])]);
        QueryMetrics? metrics = null;
        var query = Bind("left_semi", new(MaxStateRows: 1), m => metrics = m);
        var error = Assert.Throws<StateLimitException>(() => query.Read(default).ToList());
        Assert.Contains("maxStateRows", error.Message);
        Assert.NotNull(metrics);
        Assert.True(metrics.PeakMemoryBytes > 0);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    public void Dispose() => root.Delete(recursive: true);
}
