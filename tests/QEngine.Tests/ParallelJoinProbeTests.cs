using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class ParallelJoinProbeTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-parallel-join-");
    private const int KeyCount = 16_384;
    private const int BatchSize = 65_539;

    private static long Key(int index, bool wide) => index switch
    {
        0 => wide ? long.MinValue : int.MinValue,
        1 => wide ? long.MaxValue : int.MaxValue,
        _ => (index - KeyCount / 2L) * 104_729
    };

    private void Write(string name, bool wide, IEnumerable<long?> keys, bool parquet = false)
    {
        long?[] values = keys.ToArray();
        IArrowArray array;
        if (wide)
        {
            var builder = new Int64Array.Builder();
            foreach (var key in values)
                if (key is { } value) builder.Append(value); else builder.AppendNull();
            array = builder.Build();
        }
        else
        {
            var builder = new Int32Array.Builder();
            foreach (var key in values)
                if (key is { } value) builder.Append(checked((int)value)); else builder.AppendNull();
            array = builder.Build();
        }
        var schema = new Schema([new Field("k", array.Data.DataType, true),
            new Field(name + "_id", Int32Type.Default, false),
            new Field(name + "_text", StringType.Default, true)], null);
        using var stream = File.Create(Path.Combine(root.FullName, name + ".arrows"));
        using var writer = new ArrowStreamWriter(stream, schema);
        using var batch = new RecordBatch(schema, [array,
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, values.Length)).Build(),
            new StringArray.Builder().AppendRange(values.Select((_, i) => i % 11 == 0 ? null : $"界𝄞{i}")).Build()], values.Length);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
        if (parquet)
        {
            using var parquetWriter = new ParquetSharp.Arrow.FileWriter(Path.Combine(root.FullName, name + ".parquet"), schema);
            parquetWriter.WriteRecordBatch(batch, BatchSize);
        }
    }

    private Relation Bind(EngineOptions options, Action<QueryMetrics> completed, string mode = "inner", bool parquet = false) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(new
        {
            op = "join", how = mode, keys = new[] { "k" },
            left = new { op = parquet ? "parquet" : "scan", name = "left" },
            right = new { op = parquet ? "parquet" : "scan", name = "right" }
        }), new Dictionary<string, string>
        {
            ["left"] = Path.Combine(root.FullName, parquet ? "left.parquet" : "left.arrows"),
            ["right"] = Path.Combine(root.FullName, parquet ? "right.parquet" : "right.arrows")
        }, options, completed);

    private EngineOptions Options(bool staged = false, bool buildLeft = false) =>
        new(BatchSize: BatchSize, MaxMemoryBytes: 64 * 1024 * 1024,
            SpillDirectory: staged ? Path.Combine(root.FullName, "spill") : null)
        {
            JoinStrategy = buildLeft ? JoinStrategy.Auto : JoinStrategy.BuildRight,
            ExecutionParallelism = 4, RuntimeJoinFilters = false, ReorderJoins = false
        };

    private static List<string> Snapshot(Relation query)
    {
        // Read after complete query cleanup to cover gathered and shared payload ownership.
        var batches = query.Read(default).ToArray();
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

    private static void Clean(QueryMetrics? metrics, EngineOptions options)
    {
        Assert.NotNull(metrics);
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        if (options.SpillDirectory is { } spill && Directory.Exists(spill))
            Assert.Empty(Directory.EnumerateFileSystemEntries(spill));
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    public void ParallelHashLookupPreservesExactOrderNullsDuplicatesSlicesAndOwnership(bool wide, bool staged, bool buildLeft)
    {
        long?[] build = [.. Enumerable.Range(0, KeyCount).Select(i => (long?)Key(i, wide)),
            null, Key(17, wide), Key(17, wide), Key(19, wide)];
        long?[] probe = Enumerable.Range(0, 140_003).Select(i =>
        {
            if (i % 23 == 0) return (long?)null;
            long key = Key((i / 13) % KeyCount, wide);
            return i % 13 == 0 ? key : key == (wide ? long.MaxValue : int.MaxValue) ? key - 1 : key + 1;
        }).ToArray();
        Write("left", wide, buildLeft ? build : probe, parquet: buildLeft);
        Write("right", wide, buildLeft ? probe : build, parquet: buildLeft);
        var options = Options(staged, buildLeft);
        QueryMetrics? scalar = null, parallel = null;
        var expected = Snapshot(Bind(options with { ParallelJoinProbe = false }, m => scalar = m, parquet: buildLeft));
        Assert.NotEmpty(expected);
        Assert.Equal(expected, Snapshot(Bind(options, m => parallel = m, parquet: buildLeft)));
        Assert.Equal(0, scalar!.ParallelJoinProbeRows);
        Assert.True(parallel!.ParallelJoinProbeRows >= 2 * BatchSize);
        Assert.InRange(parallel.MaxJoinProbeWorkers, 2, options.ExecutionParallelism);
        Assert.True(parallel.BatchJoinProbeRows >= parallel.ParallelJoinProbeRows);
        Assert.Equal(0, parallel.SparseJoinProbeRows);
        Assert.Equal(0, parallel.VectorJoinProbeRows);
        Assert.Equal(0, parallel.SpillRuns);
        Clean(scalar, options);
        Clean(parallel, options);
    }

    [Theory]
    [InlineData("disabled")]
    [InlineData("batch-disabled")]
    [InlineData("serial")]
    [InlineData("small-batch")]
    [InlineData("small-build")]
    [InlineData("dense")]
    [InlineData("headroom")]
    [InlineData("left")]
    public void IneligibleAndMemoryLimitedProbesUseExistingPaths(string reason)
    {
        int keyCount = reason == "small-build" ? KeyCount / 2 : KeyCount;
        bool dense = reason == "dense";
        Write("right", false, Enumerable.Range(0, keyCount).Select(i => (long?)(dense ? i : Key(i, false))));
        Write("left", false, Enumerable.Range(0, 70_003).Select(i => (long?)(dense ? i % keyCount : Key(i % keyCount, false))));
        var options = Options();
        options = reason switch
        {
            "disabled" => options with { ParallelJoinProbe = false },
            "batch-disabled" => options with { BatchJoinProbe = false },
            "serial" => options with { ExecutionParallelism = 1 },
            "small-batch" => options with { BatchSize = 8192 },
            "headroom" => options with { MaxMemoryBytes = 8 * 1024 * 1024 },
            _ => options
        };
        string mode = reason == "left" ? "left" : "inner";
        QueryMetrics? metrics = null;
        var expected = Snapshot(Bind(options with { BatchJoinProbe = false }, _ => { }, mode));
        Assert.Equal(expected, Snapshot(Bind(options, m => metrics = m, mode)));
        Assert.Equal(0, metrics!.ParallelJoinProbeRows);
        Assert.Equal(0, metrics.MaxJoinProbeWorkers);
        if (dense) Assert.True(metrics.BatchJoinProbeRows > 0);
        Clean(metrics, options);
    }

    [Fact]
    public void BoundedWindowSkipsAllMissBlocksAndKeepsAScalarTailInOrder()
    {
        const int rows = 327_683;
        Write("right", true, Enumerable.Range(0, KeyCount).Select(i => (long?)Key(i, true)));
        Write("left", true, Enumerable.Range(0, rows).Select(i =>
        {
            long key = Key(2 + i % (KeyCount - 2), true);
            return (long?)(i >= 65_536 && i % 101 == 0 ? key : key + 1);
        }));
        var options = Options() with { BatchSize = rows, ExecutionParallelism = 8, MaxMemoryBytes = 24 * 1024 * 1024 };
        QueryMetrics? metrics = null;
        var expected = Snapshot(Bind(options with { ParallelJoinProbe = false }, _ => { }));
        Assert.NotEmpty(expected);
        Assert.Equal(expected, Snapshot(Bind(options, m => metrics = m)));
        Assert.True(metrics!.ParallelJoinProbeRows > 0);
        // Headroom reduces the scratch window to 32k rows. The final three
        // rows are resolved synchronously without starting extra workers.
        Assert.Equal(rows, metrics.BatchJoinProbeRows);
        Assert.Equal(rows - 3, metrics.ParallelJoinProbeRows);
        Assert.Equal(2, metrics.MaxJoinProbeWorkers);
        Clean(metrics, options);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void ConcentratedHitsResetReusableStripesAcrossEmptyWindowsAndAShortTail(bool wide, bool staged)
    {
        const int window = 65_536;
        const int rows = 3 * window + 31;
        long?[] build = [.. Enumerable.Range(0, KeyCount).Select(i => (long?)Key(i, wide)),
            Key(17, wide), Key(17, wide)];
        Write("right", wide, build);
        Write("left", wide, Enumerable.Range(0, rows).Select(i =>
        {
            long key = Key(2 + i % (KeyCount - 2), wide);
            // Dense hits grow one stripe; subsequent empty and sparse stripes
            // must not expose its retained handles or stale row selections.
            bool hit = i < window / 4 || i >= 2 * window + 3 * window / 4 && i % 2 == 0 || i >= 3 * window;
            return (long?)(hit ? key : key + 1);
        }));
        var options = Options(staged) with { BatchSize = window };
        QueryMetrics? metrics = null;
        var expected = Snapshot(Bind(options with { ParallelJoinProbe = false }, _ => { }));
        Assert.NotEmpty(expected);
        Assert.Equal(expected, Snapshot(Bind(options, m => metrics = m)));
        Assert.Equal(3 * window, metrics!.ParallelJoinProbeRows);
        Assert.Equal(4, metrics.MaxJoinProbeWorkers);
        Clean(metrics, options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CancellationAndEarlyTerminationJoinWorkersAndKeepReturnedBatch(bool cancel)
    {
        Write("right", true, Enumerable.Range(0, KeyCount).Select(i => (long?)Key(i, true)));
        Write("left", true, Enumerable.Range(0, 140_003).Select(i => (long?)Key(i % KeyCount, true)));
        var options = Options();
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var iterator = Bind(options, m => metrics = m).Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var batch = iterator.Current;
        int[] ids = ((Int32Array)batch.Column(1)).Values.ToArray();
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        else iterator.Dispose();
        Assert.Equal(ids, ((Int32Array)batch.Column(1)).Values.ToArray());
        Assert.True(metrics!.ParallelJoinProbeRows > 0);
        Assert.InRange(metrics.MaxJoinProbeWorkers, 2, options.ExecutionParallelism);
        Clean(metrics, options);
    }

    public void Dispose() => root.Delete(recursive: true);
}
