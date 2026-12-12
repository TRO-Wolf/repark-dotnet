using System.Numerics;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class VectorJoinProbeTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-vector-join-");

    private void Write(string name, bool wide, long?[] keys)
    {
        IArrowArray array;
        if (wide)
        {
            var builder = new Int64Array.Builder();
            foreach (var key in keys)
                if (key is { } value) builder.Append(value); else builder.AppendNull();
            array = builder.Build();
        }
        else
        {
            var builder = new Int32Array.Builder();
            foreach (var key in keys)
                if (key is { } value) builder.Append(checked((int)value)); else builder.AppendNull();
            array = builder.Build();
        }
        var schema = new Schema([new Field("k", array.Data.DataType, true),
            new Field(name + "_id", Int32Type.Default, false)], null);
        using var stream = File.Create(Path.Combine(root.FullName, name + ".arrows"));
        using var writer = new ArrowStreamWriter(stream, schema);
        using var batch = new RecordBatch(schema, [array,
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, keys.Length)).Build()], keys.Length);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private Relation Bind(EngineOptions options, Action<QueryMetrics> complete) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(new
        {
            op = "join", how = "inner", keys = new[] { "k" },
            left = new { op = "scan", name = "left" },
            right = new { op = "scan", name = "right" }
        }), new Dictionary<string, string>
        {
            ["left"] = Path.Combine(root.FullName, "left.arrows"),
            ["right"] = Path.Combine(root.FullName, "right.arrows")
        }, options, complete);

    private static EngineOptions Options(int size = 521, string? spill = null) =>
        new(BatchSize: size, MaxMemoryBytes: 4 * 1024 * 1024, SpillDirectory: spill)
        {
            JoinStrategy = JoinStrategy.BuildRight, RuntimeJoinFilters = false, ReorderJoins = false
        };

    private static List<(int, int)> Snapshot(Relation query)
    {
        // Keep output alive after query cleanup and after the next probe blocks.
        var batches = query.Read(default).ToArray();
        try
        {
            return batches.SelectMany(batch => Enumerable.Range(0, batch.Length).Select(row =>
                (((Int32Array)batch.Column(1)).GetValue(row)!.Value,
                    ((Int32Array)batch.Column(2)).GetValue(row)!.Value))).ToList();
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    private static void Clean(QueryMetrics? metrics, EngineOptions options)
    {
        Assert.NotNull(metrics);
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(false, false, -32L)]
    [InlineData(true, false, -32L)]
    [InlineData(false, true, -32L)]
    [InlineData(true, true, -32L)]
    [InlineData(false, false, (long)int.MinValue)]
    [InlineData(false, false, (long)int.MaxValue - 63)]
    [InlineData(true, false, long.MinValue)]
    [InlineData(true, false, long.MaxValue - 63)]
    public void RangeRejectionPreservesSignedBoundsNullsHolesDuplicatesAndSlices(bool wide, bool resident, long first)
    {
        long miss = first < 0 ? (wide ? long.MaxValue : int.MaxValue) : (wide ? long.MinValue : int.MinValue);
        long?[] right = [.. Enumerable.Range(0, 64).Where(i => i % 3 != 0).Select(i => (long?)(first + i)),
            first + 1, first + 1, null];
        long?[] left = [.. Enumerable.Repeat<long?>(miss, 1100),
            .. Enumerable.Range(0, 530).Select(i => i % 17 == 0 ? (long?)null : first + i % 64),
            .. Enumerable.Repeat<long?>(miss, 1100), null, first + 1, first + 63];
        Write("left", wide, left);
        Write("right", wide, right);
        var options = Options(spill: resident ? Path.Combine(root.FullName, "spill") : null);
        QueryMetrics? scalar = null, vector = null, disabled = null;
        var expected = Snapshot(Bind(options with { VectorizedJoinProbe = false }, m => scalar = m));
        Assert.NotEmpty(expected);
        Assert.Equal(expected, Snapshot(Bind(options, m => vector = m)));
        Assert.Equal(expected, Snapshot(Bind(options with { BatchJoinProbe = false }, m => disabled = m)));
        Assert.Equal(0, scalar!.VectorJoinProbeRows);
        Assert.Equal(0, disabled!.VectorJoinProbeRows);
        if (Vector.IsHardwareAccelerated) Assert.True(vector!.VectorJoinProbeRows > 0);
        else Assert.Equal(0, vector!.VectorJoinProbeRows);
        Clean(scalar, options);
        Clean(vector, options);
        Clean(disabled, options);
        if (Directory.Exists(options.SpillDirectory))
            Assert.Empty(Directory.EnumerateFileSystemEntries(options.SpillDirectory!));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void DenseHitsAndSparseIndexesKeepScalarLookup(bool wide, bool sparse)
    {
        long?[] right = sparse ? [wide ? long.MinValue : int.MinValue, 7, wide ? long.MaxValue : int.MaxValue]
            : Enumerable.Range(-32, 64).Select(i => (long?)i).ToArray();
        Write("left", wide, Enumerable.Range(0, 2300).Select(i => right[i % right.Length]).ToArray());
        Write("right", wide, right);
        var options = Options();
        QueryMetrics? vector = null;
        var expected = Snapshot(Bind(options with { VectorizedJoinProbe = false }, _ => { }));
        Assert.Equal(expected, Snapshot(Bind(options, m => vector = m)));
        Assert.Equal(0, vector!.VectorJoinProbeRows);
        Clean(vector, options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SpilledAndReplayedDenseMissBlocksKeepResultsAndReleaseFiles(bool replay)
    {
        long?[] right = replay ? Enumerable.Repeat<long?>(7, 1024).ToArray()
            : [.. Enumerable.Repeat<long?>(7, 40), .. Enumerable.Repeat<long?>(8, 40)];
        // Int64 hashes XOR their halves. This out-of-range value has the same
        // hash as 7, so probe and build share a partition for every process seed.
        long miss = (1L << 32) | 6;
        Assert.Equal(7L.GetHashCode(), miss.GetHashCode());
        long?[] left = [.. Enumerable.Repeat<long?>(miss, replay ? 1024 : 8192),
            null, 7, 8];
        Write("left", true, left);
        Write("right", true, right);
        var options = Options(521, Path.Combine(root.FullName, "spill")) with { MaxStateRows = 64 };
        QueryMetrics? scalar = null, vector = null;
        var expected = Snapshot(Bind(options with { VectorizedJoinProbe = false }, m => scalar = m));
        Assert.NotEmpty(expected);
        Assert.Equal(expected, Snapshot(Bind(options, m => vector = m)));
        Assert.True(vector!.SpillRuns > 0);
        if (Vector.IsHardwareAccelerated) Assert.True(vector.VectorJoinProbeRows > 0);
        else Assert.Equal(0, vector.VectorJoinProbeRows);
        Assert.Equal(0, scalar!.VectorJoinProbeRows);
        Clean(scalar, options);
        Clean(vector, options);
        Assert.Empty(Directory.EnumerateFileSystemEntries(options.SpillDirectory!));
    }

    [Fact]
    public void MemoryFallbackAndCancellationReleaseProbeState()
    {
        Write("left", true, [7, 8, null, 7]);
        Write("right", true, [7]);
        var options = Options(2) with { MaxMemoryBytes = 4096 };
        QueryMetrics? metrics = null;
        Assert.Equal(2, Snapshot(Bind(options, m => metrics = m)).Count);
        Assert.Equal(0, metrics!.VectorJoinProbeRows);
        Assert.Equal(0, metrics.BatchJoinProbeRows);
        Clean(metrics, options);

        Write("left", true, [.. Enumerable.Repeat<long?>(10000, 1300), .. Enumerable.Repeat<long?>(7, 2300)]);
        Write("right", true, Enumerable.Range(0, 64).Select(i => (long?)i).ToArray());
        options = Options(521);
        using var cancellation = new CancellationTokenSource();
        using var iterator = Bind(options, m => metrics = m).Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var batch = iterator.Current;
        int[] ids = ((Int32Array)batch.Column(1)).Values.ToArray();
        cancellation.Cancel();
        Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        Assert.Equal(ids, ((Int32Array)batch.Column(1)).Values.ToArray());
        if (Vector.IsHardwareAccelerated) Assert.True(metrics!.VectorJoinProbeRows > 0);
        Clean(metrics, options);
    }

    public void Dispose() => root.Delete(recursive: true);
}
