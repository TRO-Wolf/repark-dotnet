using System.Reflection;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed partial class DirectPairReductionTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-direct-pairs-");
    private string Spill => Path.Combine(root.FullName, "spill");
    private static readonly Type Ops = typeof(RelationalOps);
    private static readonly Func<Relation, int[], Schema, EngineOptions, Relation> Ordered =
        Ops.GetMethod("OrderedDistinctCount", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<Relation, int[], Schema, EngineOptions, Relation>>();
    private readonly record struct Row(long? First, long? Second);
    private EngineOptions Options => new(BatchSize: 7, MaxStateRows: 4096, MaxMemoryBytes: 4 * 1024 * 1024,
        SpillDirectory: Spill, MaxSpillBytes: 32 * 1024 * 1024);

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void InMemoryPairsMatchArrowReductionForWidthsNullsExtremaAndMappedKeys(bool wideFirst, bool wideSecond)
    {
        var schema = PairSchema(wideFirst, wideSecond);
        long lowFirst = wideFirst ? long.MinValue : int.MinValue;
        long highFirst = wideFirst ? long.MaxValue : int.MaxValue;
        long lowSecond = wideSecond ? long.MinValue : int.MinValue;
        long highSecond = wideSecond ? long.MaxValue : int.MaxValue;
        Row[] seed = [new(null, null), new(null, lowSecond), new(null, highSecond), new(lowFirst, null),
            new(highFirst, null), new(lowFirst, lowSecond), new(highFirst, highSecond), new(0, 0), new(0, -1)];
        var rows = Enumerable.Range(0, 13).SelectMany(i => seed.Skip(i % seed.Length)
            .Concat(seed.Take(i % seed.Length))).Reverse().ToArray();
        foreach (int[] keys in new int[][] { [0], [1], [1, 0], [1, 1], [1, 0, 1] })
        {
            QueryMetrics? direct = null, arrow = null;
            var expected = Expected(rows, keys);
            Assert.Equal(expected, Read(Bind(rows, schema, keys, Options with { DirectPairReduction = false }, m => arrow = m)));
            Assert.Equal(expected, Read(Bind(rows, schema, keys, Options with { MaxSpillBytes = 1 }, m => direct = m)));
            Assert.Equal(0, arrow!.DirectPairReductionRows);
            Assert.Equal(rows.Length, direct!.DirectPairReductionRows);
            Assert.Equal(rows.Length, direct.IntegerPairSortRows);
            Assert.Equal(rows.Length, direct.TypedDistinctCountRows);
            Assert.Equal(rows.Length, direct.DistinctCountInputRows);
            Assert.Equal(seed.Length, direct.DistinctCountUniqueRows);
            Assert.Equal(0, direct.SpillRuns);
            Assert.True(direct.PeakMemoryBytes < arrow.PeakMemoryBytes);
            AssertClean(direct, Options);
            AssertClean(arrow, Options);
        }
    }

    [Theory]
    [InlineData(64, 4 * 1024 * 1024, true)]
    [InlineData(17, 64 * 1024, false)]
    public void SpillAndGenericSortFallbacksRetainTypedCountsWithoutClaimingDirectRows(int maxRows, long memory, bool pairSort)
    {
        var rows = Enumerable.Range(0, 611).Select(i => new Row(i % 31 == 0 ? null : i % 19,
            i % 37 == 0 ? null : i)).SelectMany(row => new[] { row, row }).Reverse().ToArray();
        var options = Options with { MaxStateRows = maxRows, MaxMemoryBytes = memory, BatchSize = 3 };
        QueryMetrics? metrics = null;
        Assert.Equal(Expected(rows, [1]), Read(Bind(rows, PairSchema(false, true), [1], options, m => metrics = m)));
        Assert.Equal(0, metrics!.DirectPairReductionRows);
        Assert.Equal(rows.Length, metrics.TypedDistinctCountRows);
        Assert.Equal(rows.Length, metrics.DistinctCountInputRows);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        Assert.Equal(pairSort ? rows.Length : 0, metrics.IntegerPairSortRows);
        Assert.True(metrics.SpillRuns > 0);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EarlyDisposalAndCancellationKeepOwnedOutputAndReleaseDirectState(bool cancel)
    {
        var rows = Enumerable.Range(0, 311).Select(i => new Row(i, i)).Reverse().ToArray();
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var iterator = Bind(rows, PairSchema(false, true), [0], Options, m => metrics = m)
            .Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        var retained = Values(output);
        Assert.InRange(output.Length, 1, Options.BatchSize);
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        iterator.Dispose();
        Assert.Equal(retained, Values(output));
        Assert.Equal(rows.Length, metrics!.DistinctCountInputRows);
        Assert.InRange(metrics.DirectPairReductionRows, 1, rows.Length);
        Assert.Equal(metrics.DirectPairReductionRows, metrics.TypedDistinctCountRows);
        Assert.Equal(0, metrics.SpillRuns);
        AssertClean(metrics, Options);
    }

    [Fact]
    public void EmptyAndDisabledTypedInputsDoNotClaimDirectRows()
    {
        QueryMetrics? metrics = null;
        var schema = PairSchema(true, false);
        Assert.Empty(Read(Bind([], schema, [0], Options, m => metrics = m)));
        Assert.Equal(0, metrics!.DirectPairReductionRows);
        Assert.Equal(0, metrics.TypedDistinctCountRows);
        Assert.Equal(0, metrics.DistinctCountInputRows);
        AssertClean(metrics, Options);
        Row[] rows = [new(null, 1), new(null, 1), new(1, 2), new(1, 3)];
        Assert.Equal(Expected(rows, [1]), Read(Bind(rows, schema, [1], Options with { TypedDistinctCount = false }, m => metrics = m)));
        Assert.Equal(0, metrics!.DirectPairReductionRows);
        Assert.Equal(0, metrics.TypedDistinctCountRows);
        Assert.Equal(rows.Length, metrics.DistinctCountInputRows);
        AssertClean(metrics, Options);
    }

    private Relation Bind(Row[] rows, Schema schema, int[] keys, EngineOptions options, Action<QueryMetrics> done)
    {
        return Bind(new Relation(schema, Input), keys, options, done);

        IEnumerable<RecordBatch> Input(CancellationToken ct)
        {
            foreach (var chunk in rows.Chunk(17))
            {
                ct.ThrowIfCancellationRequested();
                // Independent offsets also exercise pair extraction from slices.
                using var first = Column(chunk.Select(row => row.First), schema[0].DataType is Int64Type, 3);
                using var second = Column(chunk.Select(row => row.Second), schema[1].DataType is Int64Type, 11);
                yield return new RecordBatch(schema, [Slice(first, 3, chunk.Length), Slice(second, 11, chunk.Length)], chunk.Length);
            }
        }
    }

    private static Relation Bind(Relation input, int[] keys, EngineOptions options, Action<QueryMetrics> done)
    {
        var output = new Schema(keys.Select((key, index) => new Field($"g{index}", input.Schema[key].DataType, true))
            .Concat([new Field("n", Int64Type.Default, false), new Field("again", Int64Type.Default, false)]), null);
        var relation = Ordered(input, keys, output, options);
        return new Relation(output, ct => QueryResources.Execute(relation, options, ct, done));
    }

    private static Schema PairSchema(bool wideFirst, bool wideSecond) => new([
        new Field("a", wideFirst ? Int64Type.Default : Int32Type.Default, true),
        new Field("b", wideSecond ? Int64Type.Default : Int32Type.Default, true)
    ], null);

    private static IArrowArray Column(IEnumerable<long?> values, bool wide, int offset)
    {
        var padded = Enumerable.Repeat<long?>(123, offset).Concat(values).Append(123);
        if (wide)
        {
            var builder = new Int64Array.Builder();
            foreach (var value in padded) if (value.HasValue) builder.Append(value.Value); else builder.AppendNull();
            return builder.Build();
        }
        var narrow = new Int32Array.Builder();
        foreach (var value in padded) if (value.HasValue) narrow.Append(checked((int)value.Value)); else narrow.AppendNull();
        return narrow.Build();
    }

    private static IArrowArray Slice(IArrowArray array, int offset, int length) => array is Int32Array ints
        ? ints.Slice(offset, length) : ((Int64Array)array).Slice(offset, length);

    private static string[] Expected(Row[] rows, int[] keys)
    {
        var ordering = keys.Distinct().Concat(new[] { 0, 1 }.Except(keys)).ToArray();
        var sorted = rows.Distinct().OrderBy(row => ordering[0] == 0 ? row.First : row.Second);
        foreach (int column in ordering.Skip(1)) sorted = sorted.ThenBy(row => column == 0 ? row.First : row.Second);
        return sorted.GroupBy(row => string.Join("|", keys.Select(key => (key == 0 ? row.First : row.Second)?.ToString() ?? "NULL")))
            .Select(group => $"{group.Key}|{group.LongCount()}|{group.LongCount()}").ToArray();
    }

    private static string[] Read(Relation relation)
    {
        var result = new List<string>();
        foreach (var batch in relation.Read(default))
            using (batch)
            {
                Assert.Equal(relation.Schema, batch.Schema);
                result.AddRange(Values(batch));
            }
        return result.ToArray();
    }

    private static string[] Values(RecordBatch batch) => Enumerable.Range(0, batch.Length).Select(row => string.Join("|",
        Enumerable.Range(0, batch.ColumnCount).Select(column => batch.Column(column) switch
        {
            Int32Array ints => ints.GetValue(row)?.ToString() ?? "NULL",
            Int64Array longs => longs.GetValue(row)?.ToString() ?? "NULL",
            _ => throw new InvalidOperationException()
        }))).ToArray();

    private void AssertClean(QueryMetrics metrics, EngineOptions options)
    {
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 0, options.MaxMemoryBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    public void Dispose() => root.Delete(recursive: true);
}
