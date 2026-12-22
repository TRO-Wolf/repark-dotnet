using System.Numerics;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class RuntimeJoinFilterTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-join-filter-");
    private string Spill => Path.Combine(root.FullName, "spill");
    private EngineOptions Options => new(BatchSize: 3, MaxStateRows: 4, MaxMemoryBytes: 32 * 1024,
        SpillDirectory: Spill);

    private void Write(string side, Field[] fields, IArrowArray[] columns)
    {
        var schema = new Schema(fields, null);
        using var file = File.Create(Path.Combine(root.FullName, side + ".arrows"));
        using var writer = new ArrowStreamWriter(file, schema);
        using var batch = new RecordBatch(schema, columns, columns[0].Length);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private static Int32Array Ids(int count) =>
        new Int32Array.Builder().AppendRange(Enumerable.Range(0, count)).Build();

    private void WriteIntegers(string side, long?[] keys)
    {
        var values = new Int64Array.Builder();
        foreach (var key in keys)
            if (key is { } value) values.Append(value); else values.AppendNull();
        Write(side, [new Field("k", Int64Type.Default, true), new Field(side + "_id", Int32Type.Default, false)],
            [values.Build(), Ids(keys.Length)]);
    }

    private static object Join(string mode, string[] keys) => new
    {
        op = "join", how = mode, keys,
        left = new { op = "scan", name = "left" }, right = new { op = "scan", name = "right" }
    };

    private Relation Bind(object plan, EngineOptions options, Action<QueryMetrics> completed) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), new Dictionary<string, string>
        {
            ["left"] = Path.Combine(root.FullName, "left.arrows"),
            ["right"] = Path.Combine(root.FullName, "right.arrows")
        }, options, completed);

    private static List<(int Left, int? Right)> Read(Relation query)
    {
        var rows = new List<(int, int?)>();
        int left = query.Schema.GetFieldIndex("left_id"), right = query.Schema.GetFieldIndex("right_id");
        foreach (var batch in query.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    rows.Add((((Int32Array)batch.Column(left)).GetValue(row)!.Value,
                        right < 0 ? null : ((Int32Array)batch.Column(right)).GetValue(row)));
        return rows.OrderBy(row => row.Item1).ThenBy(row => row.Item2).ToList();
    }

    private void AssertClean(QueryMetrics? metrics, EngineOptions options)
    {
        Assert.NotNull(metrics);
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    [Theory]
    [InlineData("inner")]
    [InlineData("left_semi")]
    public void SparseSpilledProbeRejectsBeforeWritingWithoutReplayingInputs(string mode)
    {
        long?[] left = [.. Enumerable.Range(0, 320).Select(i => (long?)i), null, null];
        long?[] right = Enumerable.Range(0, 96).Select(i => (long?)(i % 32 * 7)).ToArray();
        WriteIntegers("left", left);
        WriteIntegers("right", right);
        QueryMetrics? disabled = null, enabled = null;
        var options = Options;
        var plan = Join(mode, ["k"]);
        var baseline = Read(Bind(plan, options with { RuntimeJoinFilters = false }, m => disabled = m));
        var actual = Read(Bind(plan, options, m => enabled = m));
        Assert.Equal(baseline, actual);
        Assert.Equal(mode == "inner" ? 96 : 32, actual.Count);
        Assert.NotNull(enabled);
        Assert.NotNull(disabled);
        Assert.Equal(left.Length, enabled.JoinFilterProbeRows);
        Assert.InRange(enabled.JoinFilterRejectedRows, 280, left.Length - 32);
        Assert.InRange(enabled.JoinFilterBytes, 224, options.MaxMemoryBytes / 64);
        Assert.True(enabled.SpillBytesWritten < disabled.SpillBytesWritten);
        Assert.Equal(2, enabled.ArrowScans);
        Assert.Equal(left.Length + right.Length, enabled.ArrowRowsRead);
        Assert.Equal(0, disabled.JoinFilterBytes);
        Assert.Equal(0, disabled.JoinFilterProbeRows);
        AssertClean(enabled, options);
        AssertClean(disabled, options);
    }

    [Theory]
    [InlineData("left")]
    [InlineData("left_anti")]
    public void PreservingJoinModesRetainNullsAndDefiniteMisses(string mode)
    {
        WriteIntegers("left", [null, -1, 7, 9, null, 123]);
        WriteIntegers("right", Enumerable.Repeat<long?>(7, 13).Append(null).ToArray());
        QueryMetrics? metrics = null;
        var result = Read(Bind(Join(mode, ["k"]), Options, m => metrics = m));
        Assert.Equal(mode == "left" ? 18 : 5, result.Count);
        Assert.Contains(result, row => row.Left == 0);
        Assert.Contains(result, row => row.Left == 1);
        Assert.Contains(result, row => row.Left == 4);
        Assert.Contains(result, row => row.Left == 5);
        Assert.Equal(0, metrics!.JoinFilterBytes);
        Assert.Equal(0, metrics.JoinFilterProbeRows);
        AssertClean(metrics, Options);
    }

    [Theory]
    [InlineData("inner")]
    [InlineData("left_semi")]
    public void CompositeStringsNaNsAndSignedZerosHaveNoFalseNegatives(string mode)
    {
        double leftNaN = BitConverter.Int64BitsToDouble(0x7ff8_0000_0000_1234);
        double rightNaN = BitConverter.Int64BitsToDouble(0x7ff8_0000_0000_5678);
        (double? Number, string? Text)[] right = Enumerable.Range(0, 39)
            .Select(i => (i % 5) switch
            {
                0 => ((double?)rightNaN, "𝄞"), 1 => ((double?)-0d, ""),
                2 => ((double?)1, "Case"), 3 => ((double?)null, "null"), _ => ((double?)2, (string?)null)
            }).Prepend((5d, "seed-first")).Append((6d, "added-last")).ToArray();
        (double? Number, string? Text)[] left =
        [
            (leftNaN, "𝄞"), (0d, ""), (-0d, ""), (1d, "Case"), (1d, "case"),
            (null, "null"), (2d, null), (5d, "seed-first"), (6d, "added-last"), (9d, "absent")
        ];
        void WriteKeys(string side, (double? Number, string? Text)[] keys)
        {
            var numbers = new DoubleArray.Builder();
            var strings = new StringArray.Builder();
            foreach (var key in keys)
            {
                if (key.Number is { } number) numbers.Append(number); else numbers.AppendNull();
                if (key.Text is { } text) strings.Append(text); else strings.AppendNull();
            }
            Write(side, [new Field(side + "_id", Int32Type.Default, false),
                new Field("number", DoubleType.Default, true), new Field("text", StringType.Default, true)],
                [Ids(keys.Length), numbers.Build(), strings.Build()]);
        }
        WriteKeys("left", left);
        WriteKeys("right", right);
        var matches = (from i in Enumerable.Range(0, left.Length)
                       from j in Enumerable.Range(0, right.Length)
                       where left[i].Number is double l && right[j].Number is double r && l.Equals(r) &&
                           left[i].Text is not null && left[i].Text == right[j].Text
                       select (Left: i, Right: (int?)j)).ToList();
        if (mode == "left_semi") matches = matches.Select(row => (row.Left, (int?)null)).Distinct().ToList();
        QueryMetrics? metrics = null;
        var actual = Read(Bind(Join(mode, ["text", "number"]), Options, m => metrics = m));
        Assert.Equal(matches.OrderBy(row => row.Left).ThenBy(row => row.Right), actual);
        Assert.Equal(left.Length, metrics!.JoinFilterProbeRows);
        Assert.True(metrics.JoinFilterRejectedRows > 0);
        AssertClean(metrics, Options);
    }

    [Fact]
    public void BloomHashCollisionStillRequiresExactDownstreamKeyMatch()
    {
        // These unequal Int64 values share the same .NET hash code.
        Assert.Equal(1L.GetHashCode(), (1L << 32).GetHashCode());
        WriteIntegers("left", [1, 1L << 32]);
        WriteIntegers("right", Enumerable.Repeat<long?>(1, 13).ToArray());
        QueryMetrics? metrics = null;
        var rows = Read(Bind(Join("inner", ["k"]), Options, m => metrics = m));
        Assert.Equal(13, rows.Count);
        Assert.All(rows, row => Assert.Equal(0, row.Left));
        Assert.Equal(2, metrics!.JoinFilterProbeRows);
        Assert.Equal(0, metrics.JoinFilterRejectedRows);
        Assert.True(metrics.JoinFilterBytes > 0);
        AssertClean(metrics, Options);
    }

    [Theory]
    [InlineData(false, 0, 512)]
    [InlineData(false, 0, 2048)]
    [InlineData(true, 0, 512)]
    [InlineData(true, 3, 512)]
    [InlineData(true, 63, 512)]
    public void DenseChainFilterProvesEachBatchAndPreservesLateMisses(bool wide, int gap, int batchSize)
    {
        bool hasHole = gap != 0;
        long maximum = wide ? long.MaxValue : int.MaxValue;
        long minimum = maximum - (hasHole ? gap : 2);
        long outside = wide ? long.MinValue : int.MinValue;
        long middle = minimum + 1;
        const int batchLength = 1027;
        long?[] matches = Enumerable.Repeat<long?>(minimum, batchLength).ToArray();
        long?[] lateMiss = [.. matches.AsSpan(1), outside];
        var sources = new[]
        {
            Input("left_id", [matches, lateMiss, [minimum, null, middle, maximum]]),
            Input(null, [[outside, minimum, middle, maximum]]),
            Input("right_id", [hasHole ? [minimum, minimum, maximum] : [minimum, minimum, middle, maximum]])
        };
        var chain = JsonSerializer.SerializeToElement(new
        {
            op = "join", how = "inner", keys = new[] { "k" }, right = new { op = "input", index = 2 },
            left = new
            {
                op = "join", how = "inner", keys = new[] { "k" },
                left = new { op = "input", index = 0 }, right = new { op = "input", index = 1 }
            }
        });
        var options = new EngineOptions(BatchSize: batchSize, MaxMemoryBytes: 8 << 20) { JoinStrategy = JoinStrategy.BuildRight };
        QueryMetrics? metrics = null;
        var expected = Read(BindChain(options with { VectorizedJoinProbe = false }));
        var actual = Read(BindChain(options));
        Assert.Equal(expected, actual);
        Assert.Equal(batchLength * 4 + (hasHole ? 1 : 2), actual.Count);
        Assert.NotNull(metrics);
        Assert.Equal(batchLength * 2 + 4, metrics.JoinChainFilterRows);
        Assert.Equal(hasHole ? 3 : 2, metrics.JoinChainFilterRejectedRows);
        if (hasHole || batchSize > batchLength || !Vector.IsHardwareAccelerated)
            Assert.Equal(0, metrics.VectorJoinProbeRows);
        else Assert.True(metrics.VectorJoinProbeRows >= batchLength);
        AssertClean(metrics, options);

        Relation BindChain(EngineOptions settings)
        {
            var relation = JoinSequence.TryBind(chain, node => sources[node.GetProperty("index").GetInt32()], settings, [])!;
            return relation with { Read = token => QueryResources.Execute(relation, settings, token, m => metrics = m) };
        }

        Relation Input(string? id, long?[][] pages)
        {
            IArrowType type = wide ? Int64Type.Default : Int32Type.Default;
            var fields = new List<Field> { new("k", type, true) };
            if (id is not null) fields.Add(new Field(id, Int32Type.Default, false));
            var schema = new Schema(fields, null);
            return new Relation(schema, _ => pages.Select(values =>
            {
                var keys = ArrowValues.Build(type, values.Select(key => key is long value
                    ? (wide ? (object)value : (int)value) : null).ToArray());
                IArrowArray[] columns = id is null ? [keys] : [keys, Ids(values.Length)];
                return new RecordBatch(schema, columns, values.Length);
            }));
        }
    }

    [Fact]
    public void MultipleSpilledJoinsShareTheBudgetAndAccumulateFilterMetrics()
    {
        WriteIntegers("left", [1, 2, 3, 4, 999]);
        WriteIntegers("right", Enumerable.Range(0, 17).Select(i => (long?)(i % 4 + 1)).ToArray());
        var join = Join("inner", ["k"]);
        var inner = new
        {
            op = "project", input = join,
            columns = new[] { "k", "left_id" }.Select(name => new { name, expr = new { col = name } })
        };
        var outer = new
        {
            op = "join", how = "inner", keys = new[] { "k" }, left = inner,
            right = new { op = "scan", name = "right" }
        };
        QueryMetrics? metrics = null;
        var rows = Read(Bind(outer, Options, m => metrics = m));
        Assert.Equal(73, rows.Count);
        Assert.Equal(22, metrics!.JoinFilterProbeRows);
        Assert.Equal(1, metrics.JoinFilterRejectedRows);
        Assert.InRange(metrics.JoinFilterBytes, 448, Options.MaxMemoryBytes / 32);
        Assert.Equal(3, metrics.ArrowScans);
        AssertClean(metrics, Options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void InMemoryAndTinyBudgetJoinsSkipFilterAllocation(bool tinyBudget)
    {
        WriteIntegers("left", [1, 2, 9]);
        WriteIntegers("right", [1, 2, 3, 4, 5, 6]);
        var options = Options with { MaxStateRows = tinyBudget ? 2 : 100,
            MaxMemoryBytes = tinyBudget ? 12 * 1024 : Options.MaxMemoryBytes };
        QueryMetrics? metrics = null;
        Assert.Equal(2, Read(Bind(Join("inner", ["k"]), options, m => metrics = m)).Count);
        Assert.Equal(0, metrics!.JoinFilterBytes);
        Assert.Equal(0, metrics.JoinFilterProbeRows);
        Assert.Equal(tinyBudget, metrics.SpillRuns != 0);
        AssertClean(metrics, options);
    }

    [Fact]
    public void LargeFirstSpillUsesTheBoundedBitmapWithoutReplayingBuildInput()
    {
        WriteIntegers("left", [0, 25_000, 50_000, .. Enumerable.Range(100_000, 1000).Select(i => (long?)i)]);
        WriteIntegers("right", Enumerable.Range(0, 50_001).Select(i => (long?)i).ToArray());
        var options = Options with { BatchSize = 1024, MaxStateRows = 50_000, MaxMemoryBytes = 256 * 1024 * 1024 };
        QueryMetrics? metrics = null;
        Assert.Equal(3, Read(Bind(Join("inner", ["k"]), options, m => metrics = m)).Count);
        Assert.Equal(2 * 1024 * 1024 + 192, metrics!.JoinFilterBytes);
        Assert.InRange(metrics.JoinFilterRejectedRows, 990, 1000);
        Assert.Equal(2, metrics.ArrowScans);
        Assert.Equal(51_004, metrics.ArrowRowsRead);
        AssertClean(metrics, options);
    }

    [Fact]
    public void ProbeMemoryFailureReleasesAnActivatedFilterAndPartialPartitions()
    {
        WriteIntegers("right", Enumerable.Repeat<long?>(1, 17).ToArray());
        Write("left", [new Field("k", Int64Type.Default, false), new Field("left_id", Int32Type.Default, false),
            new Field("payload", StringType.Default, false)],
            [new Int64Array.Builder().AppendRange([1, 1, 1]).Build(), Ids(3),
                new StringArray.Builder().AppendRange(["a", "b", new string('x', 64 * 1024)]).Build()]);
        QueryMetrics? metrics = null;
        var query = Bind(Join("inner", ["k"]), Options, m => metrics = m);
        var error = Assert.Throws<StateLimitException>(() => Read(query));
        Assert.Contains("maxMemoryBytes", error.Message);
        Assert.Equal(3, metrics!.JoinFilterProbeRows);
        Assert.True(metrics.JoinFilterBytes > 0);
        AssertClean(metrics, Options);
    }

    [Fact]
    public void BuildDiskFailureReleasesAnUnactivatedFilterWithoutMetrics()
    {
        WriteIntegers("left", [1]);
        WriteIntegers("right", Enumerable.Range(0, 17).Select(i => (long?)i).ToArray());
        var options = Options with { MaxSpillBytes = 500 };
        QueryMetrics? metrics = null;
        var error = Assert.Throws<StateLimitException>(() => Read(Bind(Join("inner", ["k"]), options, m => metrics = m)));
        Assert.Contains("maxSpillBytes", error.Message);
        Assert.Equal(0, metrics!.JoinFilterProbeRows);
        Assert.Equal(0, metrics.JoinFilterBytes);
        AssertClean(metrics, options);
    }

    [Fact]
    public void CancellingSpilledOutputReleasesPartitionsAndKeepsReturnedBatchAlive()
    {
        WriteIntegers("left", Enumerable.Repeat<long?>(1, 19).Append(999).ToArray());
        WriteIntegers("right", Enumerable.Repeat<long?>(1, 17).ToArray());
        QueryMetrics? metrics = null;
        var query = Bind(Join("inner", ["k"]), Options, m => metrics = m);
        using var cancellation = new CancellationTokenSource();
        using var reader = query.Read(cancellation.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var output = reader.Current;
        cancellation.Cancel();
        Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        Assert.True(metrics!.JoinFilterBytes > 0);
        AssertClean(metrics, Options);
        Assert.Equal(1, ((Int64Array)output.Column(0)).GetValue(0));
    }

    public void Dispose() => root.Delete(recursive: true);
}
