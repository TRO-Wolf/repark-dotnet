using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;
using Xunit.Abstractions;

namespace RePark.Tests;

public sealed class BatchJoinProbeTests(ITestOutputHelper output) : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-batch-join-");
    private string Spill => Path.Combine(root.FullName, "spill");

    private void Write(string side, bool wide, long?[] keys, bool parquet = false)
    {
        IArrowArray key;
        if (wide)
        {
            var builder = new Int64Array.Builder();
            foreach (var value in keys)
                if (value is { } k) builder.Append(k); else builder.AppendNull();
            key = builder.Build();
        }
        else
        {
            var builder = new Int32Array.Builder();
            foreach (var value in keys)
                if (value is { } k) builder.Append(checked((int)k)); else builder.AppendNull();
            key = builder.Build();
        }
        var schema = new Schema([new Field("k", key.Data.DataType, true),
            new Field(side + "_id", Int32Type.Default, false),
            new Field(side + "_text", StringType.Default, true)], null);
        using var file = File.Create(Path.Combine(root.FullName, side + ".arrows"));
        using var writer = new ArrowStreamWriter(file, schema);
        using var batch = new RecordBatch(schema, [key,
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, keys.Length)).Build(),
            new StringArray.Builder().AppendRange(keys.Select((_, i) => i % 5 == 0 ? null : $"界𝄞{side}{i}")).Build()],
            keys.Length);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
        if (parquet)
        {
            using var parquetWriter = new ParquetSharp.Arrow.FileWriter(Path.Combine(root.FullName, side + ".parquet"), schema);
            parquetWriter.WriteRecordBatch(batch, 17);
        }
    }

    private Relation Bind(EngineOptions options, Action<QueryMetrics> complete, string mode = "inner", bool parquet = false) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(new
        {
            op = "join", how = mode, keys = new[] { "k" },
            left = new { op = parquet ? "parquet" : "scan", name = "left" },
            right = new { op = parquet ? "parquet" : "scan", name = "right" }
        }), new Dictionary<string, string>
        {
            ["left"] = Path.Combine(root.FullName, parquet ? "left.parquet" : "left.arrows"),
            ["right"] = Path.Combine(root.FullName, parquet ? "right.parquet" : "right.arrows")
        }, options, complete);

    private static List<string> Snapshot(Relation query)
    {
        // Retain results through execution cleanup to exercise Arrow ownership.
        var batches = query.Read(default).ToList();
        try
        {
            return batches.SelectMany(batch => Enumerable.Range(0, batch.Length).Select(row =>
                string.Join("|", batch.Arrays.Select(array => array switch
                {
                    Int32Array a => a.GetValue(row)?.ToString() ?? "null",
                    Int64Array a => a.GetValue(row)?.ToString() ?? "null",
                    StringArray a => a.GetString(row) ?? "null",
                    _ => throw new InvalidOperationException()
                })))).ToList();
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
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
    [InlineData("inner", true)]
    [InlineData("left", false)]
    public void InterleavedDuplicatesKeepBuildOrderAcrossPagesAndOutputBoundaries(string mode, bool accelerated)
    {
        // Break a proven distinct prefix, then revisit both its first and
        // last keys across several build pages. Include a singleton and misses.
        long?[] build = [.. Enumerable.Range(0, 512).Select(i => (long?)i),
            .. Enumerable.Range(0, 5000).Select(i => i % 3 == 0 ? (long?)null : i % 2 == 0 ? 511 : 0)];
        long?[] probe = [511, 12, null, 0, 512, 511];
        Write("right", true, build);
        Write("left", true, probe);
        var options = new EngineOptions(BatchSize: 512, MaxStateRows: build.Length, MaxMemoryBytes: 4 << 20)
            { JoinStrategy = JoinStrategy.BuildRight, BatchJoinProbe = accelerated };
        QueryMetrics? metrics = null;
        var actual = Snapshot(Bind(options, m => metrics = m, mode))
            .Select(row => row.Split('|')).Select(parts => $"{parts[1]}:{parts[3]}").ToArray();
        var expected = probe.SelectMany((key, index) =>
        {
            var matches = Enumerable.Range(0, build.Length)
                .Where(i => key.HasValue && key == build[i]).Select(i => $"{index}:{i}");
            return mode == "left" ? matches.DefaultIfEmpty($"{index}:null") : matches;
        });
        Assert.Equal(expected, actual);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData("inner", false)]
    [InlineData("inner", true)]
    [InlineData("left", false)]
    [InlineData("left", true)]
    public void SingleBatchIdsFollowBuildRowsOnlyWithoutSkippedKeys(string mode, bool gap)
    {
        // A null key creates a hole before a duplicate. A missing probe in
        // the left join must still produce nulls for both payload columns.
        long?[] build = [2, gap ? null : 3, 4, 2, 6, 2];
        long?[] probe = [2, 3, 6, null, 4, 99, 2];
        Write("right", true, build);
        Write("left", true, probe);
        var options = new EngineOptions(BatchSize: 512, MaxStateRows: 64, MaxMemoryBytes: 8 << 20,
            SpillDirectory: mode == "inner" ? Spill : null) { JoinStrategy = JoinStrategy.BuildRight };
        QueryMetrics? metrics = null;
        var actual = Snapshot(Bind(options, m => metrics = m, mode));
        var expected = probe.SelectMany((key, index) =>
        {
            var prefix = $"{key?.ToString() ?? "null"}|{index}|{Text("left", index)}|";
            var matches = Enumerable.Range(0, build.Length).Where(i => key.HasValue && key == build[i])
                .Select(i => $"{prefix}{i}|{Text("right", i)}");
            return mode == "left" ? matches.DefaultIfEmpty(prefix + "null|null") : matches;
        });
        Assert.Equal(expected, actual);
        AssertClean(metrics, options);

        static string Text(string side, int i) => i % 5 == 0 ? "null" : $"界𝄞{side}{i}";
    }

    [Fact]
    public void BufferedHandlesGatherNullableStringsAfterBuildAndProbeDisposal()
    {
        long?[] build = Enumerable.Range(0, 1536).Select(i => (long?)(i % 7)).ToArray();
        long?[] probe = [6, null, 0, 99, 5, 0, 2, 6];
        Write("right", true, build);
        Write("left", true, probe);
        var options = new EngineOptions(BatchSize: 512, MaxStateRows: build.Length,
            MaxMemoryBytes: 8 << 20, SpillDirectory: Spill) { JoinStrategy = JoinStrategy.BuildRight };
        QueryMetrics? metrics = null;
        // Snapshot holds every output until both inputs have been released.
        var actual = Snapshot(Bind(options, m => metrics = m));
        var expected = probe.SelectMany((key, index) => Enumerable.Range(0, build.Length)
            .Where(i => key == build[i])
            .Select(i => $"{key}|{index}|{Text("left", index)}|{i}|{Text("right", i)}"));
        Assert.Equal(expected, actual);
        Assert.Equal(build.Length, metrics!.BufferedInnerJoinRows);
        Assert.Equal(0, metrics.SpillRuns);
        AssertClean(metrics, options);

        static string Text(string side, int i) => i % 5 == 0 ? "null" : $"界𝄞{side}{i}";
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void SparseBitsetSkipsMissesWithoutDroppingDuplicateOutputs(bool wide, bool buffered)
    {
        // Too sparse for the direct map, small enough for the exact bitset.
        long min = wide ? long.MinValue : int.MinValue;
        long max = wide ? long.MaxValue : int.MaxValue;
        long?[] build = [.. Enumerable.Range(0, 1024).Select(i => (long?)(min + 257L * i)),
            .. Enumerable.Repeat<long?>(min, 513)];
        long?[] probe = [.. Enumerable.Repeat<long?>(min + 1, 2050), null, max, min, min,
            min + 257, null, build[1023], min + 257L * 1024, .. Enumerable.Repeat<long?>(max, 1100)];
        Write("right", wide, build);
        Write("left", wide, probe);
        var options = new EngineOptions(BatchSize: 512, MaxStateRows: build.Length,
            MaxMemoryBytes: 8 << 20, SpillDirectory: buffered ? Spill : null)
            { JoinStrategy = JoinStrategy.BuildRight };
        QueryMetrics? control = null, metrics = null;
        var expected = Snapshot(Bind(options with { BatchJoinProbe = false }, m => control = m));
        var actual = Snapshot(Bind(options, m => metrics = m));
        Assert.Equal(2 * 514 + 2, actual.Count);
        Assert.Equal(expected, actual);
        Assert.Equal(buffered ? build.Length : 0, metrics!.BufferedInnerJoinRows);
        Assert.Equal(0, metrics.SpillRuns);
        AssertClean(control, options);
        AssertClean(metrics, options);
    }

    public static IEnumerable<object[]> ProbeCases =>
        from wide in new[] { false, true }
        from path in new[] { "hash", "resident", "disk", "replay" }
        from dense in new[] { false, true }
        select new object[] { wide, path, dense };

    [Theory]
    [InlineData(false, "ordered")]
    [InlineData(true, "ordered")]
    [InlineData(false, "duplicate")]
    [InlineData(true, "null")]
    [InlineData(true, "disorder")]
    public void OrderedBuildPrefixPreservesLaterMatchesAndAccounting(bool wide, string tail)
    {
        long min = wide ? long.MinValue : int.MinValue, max = wide ? long.MaxValue : int.MaxValue;
        long?[] keys = [min, .. Enumerable.Range(1, 1535).Select(i => (long?)i), max];
        if (tail == "duplicate") keys[1024] = keys[1023];
        if (tail == "null") keys[1290] = null;
        if (tail == "disorder") (keys[1290], keys[1291]) = (keys[1291], keys[1290]);
        Write("right", wide, keys);
        Write("left", wide, [max, 1023, 1291, null, min, 1290, 1023, 1024, 5000]);
        var options = new EngineOptions(BatchSize: 512, MaxStateRows: keys.Length, MaxMemoryBytes: 2 << 20)
            { JoinStrategy = JoinStrategy.BuildRight };
        QueryMetrics? scalar = null, batch = null;
        var expected = Snapshot(Bind(options with { BatchJoinProbe = false }, m => scalar = m));
        Assert.Equal(expected, Snapshot(Bind(options, m => batch = m)));
        var decision = Assert.Single(batch!.JoinDecisions);
        Assert.Equal(keys.Length, decision.BuildRows);
        Assert.Equal(keys.Where(k => k.HasValue).Distinct().LongCount(), decision.DistinctKeys);
        Assert.Equal(Assert.Single(scalar!.JoinDecisions).BuildStateBytes, decision.BuildStateBytes);
        AssertClean(scalar, options);
        AssertClean(batch, options);
        Assert.Throws<StateLimitException>(() =>
            Snapshot(Bind(options with { MaxStateRows = keys.Length - 1 }, m => batch = m)));
        AssertClean(batch, options);
    }

    [Theory]
    [InlineData("ordered")]
    [InlineData("split")]
    [InlineData("duplicate")]
    [InlineData("reversed")]
    [InlineData("skew")]
    [InlineData("null")]
    public void IntegerPairBuildChecksEverySecondaryKeyAndKeepsDuplicateOrder(string tail)
    {
        const int size = 512;
        var first = new Field("a", Int32Type.Default, false);
        var second = new Field("b", Int64Type.Default, true);
        var left = new Schema([first, second], null);
        var right = new Schema([first, second, new Field("id", Int32Type.Default, false)], null);
        long[] secondary = [long.MaxValue, -1, long.MinValue, 0];
        var options = new EngineOptions(BatchSize: size, MaxStateRows: size * 2, MaxMemoryBytes: 2 << 20)
            { JoinStrategy = JoinStrategy.BuildRight };
        var scalar = Run(options with { BatchJoinProbe = false }, out _);
        var actual = Run(options, out var metrics);
        Assert.Equal(scalar, actual);
        Assert.Equal(size * 2, Assert.Single(metrics.JoinDecisions).BuildRows);
        AssertClean(metrics, options);
        if (tail == "split")
            Assert.Equal(["127|0|511", "127|0|512"], actual.Where(row => row.StartsWith("127|0|", StringComparison.Ordinal)));

        List<string> Run(EngineOptions settings, out QueryMetrics metrics)
        {
            QueryMetrics? completed = null;
            var join = RelationalOps.InnerJoin(new Relation(left, Probe), new Relation(right, Build), ["a", "b"], settings);
            var rows = Snapshot(new Relation(join.Schema, ct =>
                QueryResources.Execute(join, settings, ct, m => completed = m)));
            metrics = completed!;
            return rows;
        }

        IEnumerable<RecordBatch> Probe(CancellationToken ct)
        {
            int[] values = [0, 127, 128, 129, 130, 255];
            yield return new RecordBatch(left, [
                new Int32Array.Builder().AppendRange(values.SelectMany(v => Enumerable.Repeat(v, 4))).Build(),
                new Int64Array.Builder().AppendRange(values.SelectMany(_ => secondary)).Build()
            ], values.Length * 4);
        }

        IEnumerable<RecordBatch> Build(CancellationToken ct)
        {
            for (int start = 0; start < size * 2; start += size)
            {
                var a = new Int32Array.Builder();
                var b = new Int64Array.Builder();
                for (int i = start; i < start + size; i++)
                {
                    int x = i / 4;
                    long y = secondary[i % 4];
                    if (tail == "split" && i == size) (x, y) = (127, 0);
                    if (tail == "duplicate" && i == size + 3) y = secondary[0];
                    if (tail == "reversed" && i == size + 12) x = 0;
                    if (tail == "skew" && i >= size && i < size + 9) (x, y) = (128, i - size);
                    a.Append(x);
                    if (tail == "null" && i == size + 7) b.AppendNull(); else b.Append(y);
                }
                yield return new RecordBatch(right, [a.Build(), b.Build(),
                    new Int32Array.Builder().AppendRange(Enumerable.Range(start, size)).Build()], size);
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void OrderedBuildReleasesStateBeforeProbingOnFailure(bool cancelAtEnd)
    {
        using var stop = new CancellationTokenSource();
        var schema = new Schema([new Field("k", Int32Type.Default, false)], null);
        var options = new EngineOptions(BatchSize: 512, MaxMemoryBytes: cancelAtEnd ? 1 << 20 : 64 << 10)
            { JoinStrategy = JoinStrategy.BuildRight };
        var build = new Relation(schema, Read);
        var probe = new Relation(schema, _ => throw new InvalidOperationException("Probe opened before a successful build."));
        var join = RelationalOps.InnerJoin(probe, build, ["k"], options);
        QueryMetrics? metrics = null;
        var result = QueryResources.Execute(join, options, stop.Token, m => metrics = m);
        if (cancelAtEnd) Assert.Throws<OperationCanceledException>(() => result.ToList());
        else Assert.Throws<StateLimitException>(() => result.ToList());
        AssertClean(metrics, options);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var keys = new Int32Array.Builder().AppendRange(Enumerable.Range(0, 512)).Build();
            yield return new RecordBatch(schema, [keys], 512);
            if (cancelAtEnd) stop.Cancel();
        }
    }

    [Theory]
    [MemberData(nameof(ProbeCases))]
    public void BatchedAndScalarProbesPreserveExactOrderNullsDuplicatesAndSlices(bool wide, string path, bool dense)
    {
        long min = wide ? long.MinValue : int.MinValue, max = wide ? long.MaxValue : int.MaxValue;
        long?[] right = path == "replay" ? [.. Enumerable.Repeat<long?>(7, 40), null]
            : [.. Enumerable.Range(-24, 64).Select(i => (long?)i), 7, null, -1, 7];
        long?[] left = Enumerable.Range(0, 775).Select(i => i % 13 == 0 ? (long?)null : i % 86 - 40).ToArray();
        if (!dense)
        {
            right = [min, .. right, max, min];
            left = [min, null, max, .. left, min];
        }
        Write("left", wide, left);
        Write("right", wide, right);
        var options = new EngineOptions(BatchSize: 263, MaxStateRows: path == "disk" ? 16 : path == "replay" ? 8 : 4096,
            MaxMemoryBytes: 2 * 1024 * 1024, SpillDirectory: path == "hash" ? null : Spill)
        { JoinStrategy = JoinStrategy.BuildRight, RuntimeJoinFilters = false, ReorderJoins = false };
        QueryMetrics? scalar = null, batch = null;
        var expected = Snapshot(Bind(options with { BatchJoinProbe = false }, m => scalar = m));
        var actual = Snapshot(Bind(options, m => batch = m));
        Assert.NotEmpty(expected);
        Assert.Equal(expected, actual);
        Assert.Equal(0, scalar!.BatchJoinProbeRows);
        if (dense || path is "disk" or "replay") Assert.True(batch!.BatchJoinProbeRows > 0);
        else Assert.Equal(0, batch!.BatchJoinProbeRows);
        if (path is "disk" or "replay") Assert.True(batch.SpillRuns > 0);
        else Assert.Equal(0, batch.SpillRuns);
        AssertClean(scalar, options);
        AssertClean(batch, options);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void BuildLeftAndEarlyTerminationKeepOutputIndependentOfProbeBuffers(bool cancel, bool spill)
    {
        Write("left", true, [.. Enumerable.Repeat<long?>(7, spill ? 24 : 2), null], parquet: true);
        Write("right", true, Enumerable.Range(0, 777).Select(i => (long?)(i % 10)).ToArray(), parquet: true);
        var options = new EngineOptions(BatchSize: 17, MaxStateRows: spill ? 8 : 4096,
            SpillDirectory: spill ? Spill : null) { ReorderJoins = false };
        QueryMetrics? metrics = null;
        using var cts = new CancellationTokenSource();
        using var iterator = Bind(options, m => metrics = m, parquet: true).Read(cts.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var result = iterator.Current;
        var expected = ((Int32Array)result.Column(3)).Values.ToArray();
        if (cancel)
        {
            cts.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        else iterator.Dispose();
        Assert.Equal("left", (spill ? metrics!.SpillJoinDecisions : metrics!.JoinDecisions).Single().BuildSide);
        Assert.True(metrics.BatchJoinProbeRows > 0);
        AssertClean(metrics, options);
        Assert.Equal(expected, ((Int32Array)result.Column(3)).Values.ToArray());
    }

    [Fact]
    public void TinyMemoryBudgetUsesScalarFallbackWithoutChargingProbeBuffers()
    {
        Write("left", true, [7, null, 8, 7]);
        Write("right", true, [7]);
        var options = new EngineOptions(BatchSize: 2, MaxMemoryBytes: 4096)
        { JoinStrategy = JoinStrategy.BuildRight, ReorderJoins = false };
        QueryMetrics? metrics = null;
        var expected = Snapshot(Bind(options with { BatchJoinProbe = false }, _ => { }));
        Assert.Equal(expected, Snapshot(Bind(options, m => metrics = m)));
        Assert.Equal(0, metrics!.BatchJoinProbeRows);
        AssertClean(metrics, options);
    }

    [Fact]
    public void SpilledIntegerMissesAvoidPerRowBoxedProbeKeys()
    {
        const int count = 8192;
        Write("left", true, Enumerable.Range(1000, count).Select(i => (long?)i).ToArray());
        Write("right", true, Enumerable.Range(0, 256).Select(i => (long?)(i % 128)).ToArray());
        var options = new EngineOptions(BatchSize: 1024, MaxStateRows: 64, MaxMemoryBytes: 2 * 1024 * 1024,
            SpillDirectory: Spill)
        { RuntimeJoinFilters = false, JoinStrategy = JoinStrategy.BuildRight, ReorderJoins = false };
        QueryMetrics? metrics = null;
        var batch = Bind(options, m => metrics = m);
        var scalar = Bind(options with { BatchJoinProbe = false }, _ => { });
        static long Measure(Relation query)
        {
            long start = GC.GetAllocatedBytesForCurrentThread();
            foreach (var result in query.Read(default)) result.Dispose();
            return GC.GetAllocatedBytesForCurrentThread() - start;
        }
        Measure(batch);
        Measure(scalar);
        long scalarBytes = Measure(scalar), batchBytes = Measure(batch);
        output.WriteLine($"Batched spill probe allocated {batchBytes} bytes; scalar allocated {scalarBytes} bytes.");
        Assert.True(batchBytes + count * 8 < scalarBytes);
        Assert.Equal(count, metrics!.BatchJoinProbeRows);
        AssertClean(metrics, options);
    }

    public void Dispose() => root.Delete(recursive: true);
}
