using System.Numerics;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class SparseJoinProbeTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-sparse-probe-");

    private static EngineOptions Options => new(BatchSize: 263, MaxMemoryBytes: 4 << 20)
    {
        JoinStrategy = JoinStrategy.BuildRight, RuntimeJoinFilters = false, ReorderJoins = false
    };

    private static Relation Source(string side, bool wide, long?[] keys, int window = 263)
    {
        var type = wide ? (IArrowType)Int64Type.Default : Int32Type.Default;
        var schema = new Schema([new Field("k", type, true), new Field(side + "_id", Int32Type.Default, false)], null);
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            for (int first = 0; first < keys.Length; first += window)
            {
                token.ThrowIfCancellationRequested();
                int count = Math.Min(window, keys.Length - first);
                // Every batch has a non-byte-aligned Arrow validity offset,
                // independent of the 256-row probe block and output window.
                long?[] padded = [null, null, null, .. keys.AsSpan(first, count).ToArray(), null];
                IArrowArray array;
                if (wide)
                {
                    var builder = new Int64Array.Builder();
                    foreach (var key in padded)
                        if (key is { } value) builder.Append(value); else builder.AppendNull();
                    array = builder.Build();
                }
                else
                {
                    var builder = new Int32Array.Builder();
                    foreach (var key in padded)
                        if (key is { } value) builder.Append(checked((int)value)); else builder.AppendNull();
                    array = builder.Build();
                }
                using var owner = new BatchOwner(new RecordBatch(schema, [array,
                    new Int32Array.Builder().AppendRange(Enumerable.Range(first - 3, count + 4)).Build()], count + 4));
                yield return owner.Slice(3, count);
            }
        }
    }

    private static Relation Join(bool wide, long?[] left, long?[] right, EngineOptions options,
        Action<QueryMetrics> complete)
    {
        var plan = RelationalOps.InnerJoin(Source("left", wide, left), Source("right", wide, right), ["k"], options);
        return new Relation(plan.Schema, token => QueryResources.Execute(plan, options, token, complete));
    }

    private static List<(int Left, int Right)> Snapshot(Relation query)
    {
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
    [InlineData(false, false, -5000L)]
    [InlineData(true, false, -5000L)]
    [InlineData(false, true, -5000L)]
    [InlineData(true, true, -5000L)]
    [InlineData(false, false, (long)int.MinValue)]
    [InlineData(false, false, (long)int.MaxValue - 10000)]
    [InlineData(true, false, long.MinValue)]
    [InlineData(true, false, long.MaxValue - 10000)]
    public void BoundedSparseDomainsPreserveNullsDuplicatesOrderOffsetsAndSignedExtrema(bool wide, bool resident, long first)
    {
        long outside = first < 0 ? (wide ? long.MaxValue : int.MaxValue) : (wide ? long.MinValue : int.MinValue);
        long?[] right = [.. Enumerable.Range(0, 411).Select(i => (long?)(first + i * 24)),
            first + 24, null, first + 24];
        long?[] left = [.. Enumerable.Repeat<long?>(first + 1, 530),
            .. Enumerable.Range(0, 1600).Select(i => i % 17 == 0 ? (long?)null
                : i % 23 == 0 ? first + i % 411 * 24 : first + 1),
            .. Enumerable.Repeat<long?>(outside, 1100), first, null, first + 9840];
        // Cover both sides of every hit-mask word and block boundary.
        foreach (int row in new[] { 0, 63, 64, 127, 128, 191, 192, 255, 256, 262, 263, 319 })
            left[530 + row] = first + 24;
        var options = Options with { SpillDirectory = resident ? Path.Combine(root.FullName, "spill") : null };
        QueryMetrics? scalar = null, sparse = null, noVectors = null, disabled = null;
        var expected = Snapshot(Join(wide, left, right, options with { BatchJoinProbe = false }, m => scalar = m));
        Assert.NotEmpty(expected);
        Assert.Equal(expected, Snapshot(Join(wide, left, right, options, m => sparse = m)));
        Assert.Equal(expected, Snapshot(Join(wide, left, right, options with { VectorizedJoinProbe = false }, m => noVectors = m)));
        Assert.Equal(expected, Snapshot(Join(wide, left, right, options with { SparseJoinProbe = false }, m => disabled = m)));
        Assert.Equal(left.Length, sparse!.SparseJoinProbeRows);
        Assert.Equal(left.Count(key => key is null || !right.Contains(key)), sparse.SparseJoinProbeMisses);
        Assert.Equal(left.Length, sparse.BatchJoinProbeRows);
        Assert.Equal(sparse.SparseJoinProbeRows, noVectors!.SparseJoinProbeRows);
        Assert.Equal(sparse.SparseJoinProbeMisses, noVectors.SparseJoinProbeMisses);
        Assert.Equal(0, noVectors.VectorJoinProbeRows);
        Assert.Equal(0, scalar!.SparseJoinProbeRows);
        Assert.Equal(0, disabled!.SparseJoinProbeRows);
        Assert.Equal(0, disabled.BatchJoinProbeRows);
        if (Vector.IsHardwareAccelerated) Assert.True(sparse.VectorJoinProbeRows > 0);
        else Assert.Equal(0, sparse.VectorJoinProbeRows);
        foreach (var metrics in new[] { scalar, sparse, noVectors, disabled }) Clean(metrics, options);
        if (Directory.Exists(options.SpillDirectory)) Assert.Empty(Directory.EnumerateFileSystemEntries(options.SpillDirectory!));
    }

    [Theory]
    [InlineData(0L, 1000L)]
    [InlineData(0L, 65536L)]
    [InlineData(long.MinValue, long.MaxValue)]
    [InlineData(0L, 4L)]
    public void VerySparseLargeAndAlreadyDenseDomainsRetainExistingBehavior(long first, long last)
    {
        long?[] right = [first, last];
        long?[] left = [first, null, last, first, null, last];
        var options = Options;
        QueryMetrics? metrics = null;
        var expected = Snapshot(Join(true, left, right, options with { SparseJoinProbe = false }, _ => { }));
        Assert.Equal(expected, Snapshot(Join(true, left, right, options, m => metrics = m)));
        Assert.Equal(0, metrics!.SparseJoinProbeRows);
        Clean(metrics, options);
    }

    [Fact]
    public void StrictMemoryBudgetFallsBackWithoutRetainingOptionalProbeState()
    {
        long?[] left = [7, null, 31, 8, 7], right = [7, 31];
        var options = Options with { BatchSize = 2, MaxMemoryBytes = 8192 };
        QueryMetrics? metrics = null;
        var expected = Snapshot(Join(true, left, right, options with { BatchJoinProbe = false }, _ => { }));
        Assert.Equal(expected, Snapshot(Join(true, left, right, options, m => metrics = m)));
        Assert.Equal(0, metrics!.SparseJoinProbeRows);
        Assert.Equal(0, metrics.BatchJoinProbeRows);
        Clean(metrics, options);
    }

    [Fact]
    public void LargestAdmittedDomainKeepsEveryCompactPayloadOrdinalExact()
    {
        long?[] right = [.. Enumerable.Range(0, 16382).Select(i => (long?)(i * 4)), 65535];
        long?[] left = [0, 4, null, 65534, 65535, 65535, 65524, 65536, -1];
        var options = Options with { MaxMemoryBytes = 64 << 20 };
        QueryMetrics? metrics = null;
        var expected = Snapshot(Join(true, left, right, options with { SparseJoinProbe = false }, _ => { }));
        Assert.Equal(expected, Snapshot(Join(true, left, right, options, m => metrics = m)));
        Assert.Equal(left.Length, metrics!.SparseJoinProbeRows);
        Assert.Equal(4, metrics.SparseJoinProbeMisses);
        Clean(metrics, options);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void SpilledAndReplayedSparseBlocksPreserveEveryRowAndReleaseFiles(bool wide, bool replay)
    {
        long?[] right = [.. Enumerable.Range(0, 128).Select(i => (long?)(i * 5)),
            .. Enumerable.Range(0, 128).Select(i => (long?)(i * 5)), null];
        long?[] left = Enumerable.Range(0, 2200).Select(i => i % 13 == 0 ? (long?)null : i % 700).ToArray();
        var options = Options with { MaxStateRows = replay ? 8 : 128, SpillDirectory = Path.Combine(root.FullName, "spill") };
        QueryMetrics? metrics = null;
        var expected = Snapshot(Join(wide, left, right, options with { SparseJoinProbe = false }, _ => { }));
        Assert.Equal(expected, Snapshot(Join(wide, left, right, options, m => metrics = m)));
        Assert.True(metrics!.SpillRuns > 0);
        if (!replay) Assert.True(metrics.SparseJoinProbeRows > 0);
        Assert.InRange(metrics.SparseJoinProbeMisses, 0, metrics.SparseJoinProbeRows);
        Clean(metrics, options);
        Assert.Empty(Directory.EnumerateFileSystemEntries(options.SpillDirectory!));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void CancellationAndEarlyDisposalReleaseSparseStateAndKeepOutputAlive(bool cancel, bool resident)
    {
        long?[] right = Enumerable.Range(0, 411).Select(i => (long?)(i * 24)).ToArray();
        long?[] left = Enumerable.Range(0, 3000).Select(i => (long?)(i % 3 == 0 ? 24 : 1)).ToArray();
        var options = Options with { BatchSize = 17, SpillDirectory = resident ? Path.Combine(root.FullName, "spill") : null };
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var reader = Join(true, left, right, options, m => metrics = m).Read(cancellation.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var batch = reader.Current;
        var expected = ((Int32Array)batch.Column(1)).Values.ToArray();
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        else reader.Dispose();
        Assert.True(metrics!.SparseJoinProbeRows > 0);
        Clean(metrics, options);
        Assert.Equal(expected, ((Int32Array)batch.Column(1)).Values.ToArray());
        if (Directory.Exists(options.SpillDirectory)) Assert.Empty(Directory.EnumerateFileSystemEntries(options.SpillDirectory!));
    }

    public void Dispose() => root.Delete(recursive: true);
}
