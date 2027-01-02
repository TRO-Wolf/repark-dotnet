using System.Reflection;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class TypedDistinctCountTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-typed-distinct-count-");
    private string Spill => Path.Combine(root.FullName, "spill");
    private static readonly Type Ops = typeof(QueryEngine).Assembly.GetType("RePark.RelationalOps", true)!;
    private static readonly Type Resources = typeof(QueryEngine).Assembly.GetType("RePark.QueryResources", true)!;
    private static readonly Func<Relation, int[], Schema, EngineOptions, Relation> Ordered =
        Ops.GetMethod("OrderedDistinctCount", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<Relation, int[], Schema, EngineOptions, Relation>>();
    private static readonly Func<Relation, EngineOptions, CancellationToken, Action<QueryMetrics>?, IEnumerable<RecordBatch>> Execute =
        Resources.GetMethod("Execute", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<Relation, EngineOptions, CancellationToken, Action<QueryMetrics>?, IEnumerable<RecordBatch>>>();
    private readonly record struct Row(long? First, long? Second);
    private EngineOptions Options => new(BatchSize: 7, MaxStateRows: 97, MaxMemoryBytes: 4 * 1024 * 1024,
        SpillDirectory: Spill, MaxSpillBytes: 32 * 1024 * 1024);

    [Theory]
    [InlineData(false, false, 1)]
    [InlineData(false, true, 1)]
    [InlineData(true, false, 1)]
    [InlineData(true, true, 1)]
    [InlineData(false, false, 7)]
    [InlineData(false, true, 7)]
    [InlineData(true, false, 7)]
    [InlineData(true, true, 7)]
    public void IntegerWidthsNullsExtremaAndMappedKeysMatchControl(bool wideFirst, bool wideSecond, int batchSize)
    {
        var schema = PairSchema(wideFirst, wideSecond);
        var rows = EdgeRows(wideFirst, wideSecond);
        var options = Options with { BatchSize = batchSize };
        foreach (int[] keys in new int[][] { [0], [1], [1, 0], [1, 1], [1, 0, 1] })
        {
            QueryMetrics? baseline = null, metrics = null;
            var expected = Expected(rows, keys);
            Assert.Equal(expected, Read(Bind(rows, schema, keys, options with { TypedDistinctCount = false }, m => baseline = m)));
            Assert.Equal(expected, Read(Bind(rows, schema, keys, options, m => metrics = m)));
            Assert.Equal(0, baseline!.TypedDistinctCountRows);
            Assert.Equal(rows.Length, metrics!.TypedDistinctCountRows);
            Assert.Equal(rows.Length, metrics.DistinctCountInputRows);
            Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
            Assert.Equal(baseline.DistinctCountUniqueRows, metrics.DistinctCountUniqueRows);
            AssertClean(metrics, options);
            AssertClean(baseline, options);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(17)]
    public void GenericSorterStillFeedsTypedReducerUnderSmallRowAndMemoryLimits(int maxRows)
    {
        var rows = Enumerable.Range(0, 311).Select(i => new Row(i % 19 == 0 ? null : i % 11,
            i % 23 == 0 ? null : i - 155L)).SelectMany(row => new[] { row, row }).Reverse().ToArray();
        var options = Options with { MaxStateRows = maxRows, MaxMemoryBytes = 64 * 1024, BatchSize = 3 };
        QueryMetrics? metrics = null;
        Assert.Equal(Expected(rows, [0]), Read(Bind(rows, PairSchema(false, true), [0], options, m => metrics = m)));
        Assert.Equal(rows.Length, metrics!.TypedDistinctCountRows);
        Assert.Equal(0, metrics.IntegerPairSortRows);
        AssertClean(metrics, options);
    }

    [Theory]
    [InlineData(0, false, true)]
    [InlineData(1, true, false)]
    [InlineData(0, true, true)]
    [InlineData(1, false, false)]
    public void SortedRunsResumeAcrossNullablePagesAndOutputRetries(int key, bool wideFirst, bool wideSecond)
    {
        // Repeated pairs and repeated final values meet both page boundaries
        // and full output buffers. The nulls force a change of kernel.
        var schema = PairSchema(wideFirst, wideSecond);
        var rows = Enumerable.Range(0, 37).SelectMany(i =>
            Enumerable.Range(0, i == 17 ? 3073 : 23).Select(j =>
            {
                long? k = i == 0 ? null : i - 18;
                long? v = i % 4 == 1 && j == 0 ? null : j / 5;
                return key == 0 ? new Row(k, v) : new Row(v, k);
            })).Reverse().ToArray();
        var options = Options with { BatchSize = 5, MaxStateRows = 257, DirectPairReduction = false };
        QueryMetrics? metrics = null;
        var result = Read(Bind(rows, schema, [key], options, m => metrics = m));
        Assert.Equal(Expected(rows, [key]), result);
        Assert.Equal(rows.Length, metrics!.TypedDistinctCountRows);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        Assert.True(metrics.SpillRuns > 0);
        AssertClean(metrics, options);
    }

    [Fact]
    public void DuplicateTuplesAndGroupsCrossSpillRunsAndEveryOutputPage()
    {
        var unique = Enumerable.Range(0, 2401).Select(i => new Row(i % 41 == 0 ? null : i % 31,
            i % 43 == 0 ? null : i == 1 ? long.MinValue : i == 2 ? long.MaxValue : i)).ToArray();
        var rows = unique.Concat(unique.Reverse()).Concat(unique).ToArray();
        var options = Options with { MaxStateRows = 64, BatchSize = 1 };
        QueryMetrics? metrics = null;
        Assert.Equal(Expected(rows, [0]), Read(Bind(rows, PairSchema(false, true), [0], options, m => metrics = m)));
        Assert.Equal(rows.Length, metrics!.TypedDistinctCountRows);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        Assert.True(metrics.SpillRuns > 1);
        AssertClean(metrics, options);
    }

    [Fact]
    public void OneNullableGroupRetainsItsCountAcrossAllPages()
    {
        var rows = Enumerable.Range(0, 911).Select(i => new Row(null, i % 113 == 0 ? null : i % 107)).ToArray();
        QueryMetrics? metrics = null;
        var options = Options with { BatchSize = 1, MaxStateRows = 64 };
        Assert.Equal(Expected(rows, [0]), Read(Bind(rows, PairSchema(true, false), [0], options, m => metrics = m)));
        Assert.Equal(rows.Length, metrics!.TypedDistinctCountRows);
        AssertClean(metrics, options);
    }

    [Fact]
    public void ProjectionChainsRetainDroppedTupleValuesAliasesAndRepeatedCounts()
    {
        var schema = PairSchema(false, true);
        var rows = EdgeRows(false, true);
        string path = Path.Combine(root.FullName, "input.arrows");
        Write(path, rows, schema);
        const string sql = """
            SELECT second,again,count(*) AS n,count(*) AS duplicate FROM
              (SELECT key AS second,key AS again FROM
                (SELECT b AS key FROM (SELECT DISTINCT a,b FROM t) AS d) AS p) AS q
            GROUP BY second,again
            """;
        QueryMetrics? metrics = null;
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql));
        var tables = new Dictionary<string, string> { ["t"] = path };
        Assert.Equal(Read(QueryEngine.Bind(plan, tables, Options with { TypedDistinctCount = false })),
            Read(QueryEngine.Bind(plan, tables, Options, m => metrics = m)));
        Assert.Equal(rows.Length, metrics!.TypedDistinctCountRows);
        Assert.Equal(rows.Distinct().LongCount(), metrics.DistinctCountUniqueRows);
        AssertClean(metrics, Options);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void ReducerReadsIndependentArrowSliceOffsets(bool wideFirst, bool wideSecond)
    {
        var schema = PairSchema(wideFirst, wideSecond);
        var rows = EdgeRows(wideFirst, wideSecond).OrderBy(r => r.Second).ThenBy(r => r.First).ToArray();
        int[] keys = [1, 0, 1];
        var output = Output(schema, keys);
        var options = Options with { BatchSize = 1024, MaxStateRows = 1024 };
        var relation = new Relation(output, ReadSlices);
        QueryMetrics? metrics = null;
        Assert.Equal(Expected(rows, keys), Read(new Relation(output, ct => Execute(relation, options, ct, m => metrics = m))));
        AssertClean(metrics, options);

        IEnumerable<RecordBatch> ReadSlices(CancellationToken ct)
        {
            var current = Resources.GetProperty("Current", BindingFlags.Static | BindingFlags.NonPublic)!.GetValue(null)!;
            using var memory = (IDisposable)Resources.GetMethod("MemoryAccount", BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(current, ["Sliced reducer test"])!;
            var reducerType = Ops.GetNestedType("IntegerDistinctCountReducer", BindingFlags.NonPublic)!;
            var reducer = Activator.CreateInstance(reducerType, BindingFlags.Instance | BindingFlags.NonPublic,
                null, [keys, output, options, memory], null)!;
            using var first = Column(rows.Select(r => r.First), wideFirst, 3);
            using var second = Column(rows.Select(r => r.Second), wideSecond, 11);
            using var batch = new RecordBatch(schema, [Slice(first, 3, rows.Length), Slice(second, 11, rows.Length)], rows.Length);
            var reduce = reducerType.GetMethod("Reduce", BindingFlags.Instance | BindingFlags.NonPublic, [typeof(RecordBatch), typeof(int), typeof(CancellationToken)])!;
            Assert.Equal(rows.Length, reduce.Invoke(reducer, [batch, 0, ct]));
            reducerType.GetMethod("Complete", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(reducer, null);
            yield return (RecordBatch)reducerType.GetMethod("Flush", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(reducer, [ct])!;
        }
    }

    [Fact]
    public void EmptyUnsupportedAndDisabledFusionDoNotClaimTypedRows()
    {
        QueryMetrics? metrics = null;
        var empty = Bind([], PairSchema(true, false), [1], Options, m => metrics = m);
        Assert.False(empty.Schema[1].IsNullable);
        Assert.Empty(Read(empty));
        Assert.Equal(0, metrics!.TypedDistinctCountRows);
        AssertClean(metrics, Options);

        string path = Path.Combine(root.FullName, "unsupported.arrows");
        var schema = new Schema([new Field("a", Int64Type.Default, true), new Field("b", StringType.Default, true)], null);
        using (var file = File.Create(path))
        using (var writer = new ArrowStreamWriter(file, schema))
        using (var batch = new RecordBatch(schema,
            [new Int64Array.Builder().Append(1).Append(1).Build(), new StringArray.Builder().Append("x").Append("y").Build()], 2))
        {
            writer.WriteStart();
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(
            "SELECT a,count(*) AS n FROM (SELECT DISTINCT a,b FROM t) AS d GROUP BY a"));
        var tables = new Dictionary<string, string> { ["t"] = path };
        Assert.Equal(["1|2"], Read(QueryEngine.Bind(plan, tables, Options, m => metrics = m)));
        Assert.Equal(2, metrics!.DistinctCountInputRows);
        Assert.Equal(0, metrics.TypedDistinctCountRows);
        AssertClean(metrics, Options);

        Write(path, EdgeRows(false, true), PairSchema(false, true));
        foreach (var options in new[] { Options with { FuseDistinctCount = false },
            Options with { SpillDirectory = null, TypedDistinctCount = false } })
        {
            Read(QueryEngine.Bind(plan, tables, options, m => metrics = m));
            Assert.Equal(0, metrics!.TypedDistinctCountRows);
            Assert.Equal(0, metrics.DistinctCountInputRows);
            AssertClean(metrics, options);
        }

        var resident = Options with { SpillDirectory = null };
        var expected = Read(QueryEngine.Bind(plan, tables, resident with { FuseDistinctCount = false }));
        Assert.Equal(expected, Read(QueryEngine.Bind(plan, tables, resident, m => metrics = m)));
        Assert.Equal(EdgeRows(false, true).Length, metrics!.TypedDistinctCountRows);
        Assert.Equal(metrics.TypedDistinctCountRows, metrics.DistinctCountInputRows);
        AssertClean(metrics, resident);
    }

    [Fact]
    public void QuotasCancellationAndEarlyDisposalReleaseStateAndPreserveRetainedOutput()
    {
        var rows = Enumerable.Range(0, 1101).Select(i => new Row(i, i)).ToArray();
        var schema = PairSchema(false, true);
        QueryMetrics? metrics = null;
        foreach (var options in new[] { Options with { MaxMemoryBytes = 128 }, Options with { MaxSpillBytes = 1 } })
        {
            Assert.Throws<StateLimitException>(() => Read(Bind(rows, schema, [0], options, m => metrics = m)));
            AssertClean(metrics, options);
        }
        foreach (bool cancel in new[] { false, true })
        {
            using var cancellation = new CancellationTokenSource();
            using var iterator = Bind(rows, schema, [0], Options, m => metrics = m).Read(cancellation.Token).GetEnumerator();
            Assert.True(iterator.MoveNext());
            using var output = iterator.Current;
            var retained = Values(output);
            Assert.NotEmpty(Directory.EnumerateFileSystemEntries(Spill));
            if (cancel)
            {
                cancellation.Cancel();
                Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
            }
            iterator.Dispose();
            Assert.Equal(retained, Values(output));
            Assert.InRange(metrics!.TypedDistinctCountRows, 1, rows.Length);
            Assert.Equal(rows.Length, metrics.DistinctCountInputRows);
            AssertClean(metrics, Options);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void PooledGroupPagesPreserveRetainedOutputAcrossRefillAndCancellation(bool cancel)
    {
        const int pageSize = 1024;
        var schema = PairSchema(false, true);
        var rows = Enumerable.Range(0, 3 * pageSize + 5)
            .SelectMany(i => new Row[] { new(i == 0 ? null : i, null), new(i == 0 ? null : i, i),
                new(i == 0 ? null : i, i) }).ToArray();
        var options = Options with { BatchSize = pageSize, MaxStateRows = 16 * pageSize };
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var reader = Bind(rows, schema, [0], options, m => metrics = m)
            .Read(cancellation.Token).GetEnumerator();

        Assert.True(reader.MoveNext());
        using var retained = reader.Current;
        Assert.Equal(pageSize, retained.Length);
        var expected = Expected(rows, [0]);
        Assert.Equal(expected[..pageSize], Values(retained));

        Assert.True(reader.MoveNext());
        using (var second = reader.Current)
            Assert.Equal(expected[pageSize..(2 * pageSize)], Values(second));
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        }
        else
        {
            var remaining = new List<string>();
            while (reader.MoveNext())
                using (var page = reader.Current) remaining.AddRange(Values(page));
            Assert.Equal(expected[(2 * pageSize)..], remaining);
        }
        reader.Dispose();
        Assert.Equal(expected[..pageSize], Values(retained));
        Assert.Equal(rows.Length, metrics!.DistinctCountInputRows);
        AssertClean(metrics, options);
    }

    private Relation Bind(Row[] rows, Schema schema, int[] keys, EngineOptions options, Action<QueryMetrics> done)
    {
        var input = new Relation(schema, ct => Input(rows, schema, ct));
        var relation = Ordered(input, keys, Output(schema, keys), options);
        return new Relation(relation.Schema, ct => Execute(relation, options, ct, done));
    }

    private static Schema PairSchema(bool wideFirst, bool wideSecond) => new([
        new Field("a", wideFirst ? Int64Type.Default : Int32Type.Default, true),
        new Field("b", wideSecond ? Int64Type.Default : Int32Type.Default, true)
    ], null);

    private static Schema Output(Schema input, int[] keys) => new(keys.Select((key, index) =>
        new Field($"g{index}", input[key].DataType, input[key].IsNullable))
        .Concat([new Field("n", Int64Type.Default, false), new Field("again", Int64Type.Default, false)]), null);

    private static Row[] EdgeRows(bool wideFirst, bool wideSecond)
    {
        long loA = wideFirst ? long.MinValue : int.MinValue, hiA = wideFirst ? long.MaxValue : int.MaxValue;
        long loB = wideSecond ? long.MinValue : int.MinValue, hiB = wideSecond ? long.MaxValue : int.MaxValue;
        Row[] seed = [new(null, null), new(null, 0), new(null, loB), new(null, hiB),
            new(0, null), new(0, 0), new(0, loB), new(0, hiB), new(loA, null), new(loA, loB),
            new(loA, hiB), new(hiA, null), new(hiA, loB), new(hiA, hiB), new(-1, -1), new(1, 1)];
        return Enumerable.Range(0, 9).SelectMany(i => seed.Skip(i).Concat(seed.Take(i))).Reverse().ToArray();
    }

    private static IEnumerable<RecordBatch> Input(Row[] rows, Schema schema, CancellationToken ct)
    {
        foreach (var chunk in rows.Chunk(17))
        {
            ct.ThrowIfCancellationRequested();
            using var first = Column(chunk.Select(r => r.First), schema[0].DataType is Int64Type, 3);
            using var second = Column(chunk.Select(r => r.Second), schema[1].DataType is Int64Type, 11);
            yield return new RecordBatch(schema, [Slice(first, 3, chunk.Length), Slice(second, 11, chunk.Length)], chunk.Length);
        }
    }

    private static IArrowArray Column(IEnumerable<long?> values, bool wide, int offset)
    {
        var padded = Enumerable.Repeat<long?>(123, offset).Concat(values).Append(123);
        if (wide)
        {
            var builder = new Int64Array.Builder();
            foreach (var value in padded) if (value.HasValue) builder.Append(value.Value); else builder.AppendNull();
            return builder.Build();
        }
        else
        {
            var builder = new Int32Array.Builder();
            foreach (var value in padded) if (value.HasValue) builder.Append(checked((int)value.Value)); else builder.AppendNull();
            return builder.Build();
        }
    }

    private static IArrowArray Slice(IArrowArray array, int offset, int length) => array is Int32Array ints
        ? ints.Slice(offset, length) : ((Int64Array)array).Slice(offset, length);

    private static string[] Expected(Row[] rows, int[] keys)
    {
        var ordering = keys.Distinct().Concat(new[] { 0, 1 }.Except(keys)).ToArray();
        var sorted = rows.Distinct().OrderBy(r => ordering[0] == 0 ? r.First : r.Second);
        foreach (int column in ordering.Skip(1)) sorted = sorted.ThenBy(r => column == 0 ? r.First : r.Second);
        return sorted.GroupBy(r => string.Join("|", keys.Select(key => (key == 0 ? r.First : r.Second)?.ToString() ?? "NULL")))
            .Select(g => $"{g.Key}|{g.LongCount()}|{g.LongCount()}").ToArray();
    }

    private static string[] Read(Relation relation)
    {
        var result = new List<string>();
        foreach (var batch in relation.Read(default))
            using (batch)
            {
                Assert.Equal(relation.Schema, batch.Schema);
                result.AddRange(Values(batch));
                foreach (var column in Enumerable.Range(0, batch.ColumnCount).Where(i => !batch.Schema[i].IsNullable))
                    Assert.Equal(0, batch.Column(column).NullCount);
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

    private static void Write(string path, Row[] rows, Schema schema)
    {
        using var file = File.Create(path);
        using var writer = new ArrowStreamWriter(file, schema);
        writer.WriteStart();
        foreach (var batch in Input(rows, schema, default)) using (batch) writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private void AssertClean(QueryMetrics? metrics, EngineOptions options)
    {
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 0, options.MaxMemoryBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    public void Dispose() => root.Delete(recursive: true);
}
