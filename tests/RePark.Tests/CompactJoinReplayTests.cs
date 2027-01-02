using System.Reflection;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;
using Xunit.Abstractions;

namespace RePark.Tests;

public sealed class CompactJoinReplayTests(ITestOutputHelper output) : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-compact-replay-");
    private string Spill => Path.Combine(root.FullName, "spill");
    private EngineOptions Options => new(BatchSize: 13, MaxStateRows: 128, MaxMemoryBytes: 4 << 20,
        SpillDirectory: Spill) { JoinStrategy = JoinStrategy.BuildRight, RuntimeJoinFilters = false };

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TypedReplayMatchesGenericPartitionOrderForOffsetsNullsExtremaAndPayload(bool wide)
    {
        long?[] build = BuildKeys(wide);
        long?[] probe = [null, .. build.Reverse(), null, -999_999, .. build.Skip(20).Take(97), null];
        QueryMetrics? generic = null, typed = null;
        var expected = Read(Bind(probe, build, wide, Options with { CompactJoinReplay = false }, m => generic = m));
        var actual = Read(Bind(probe, build, wide, Options, m => typed = m));
        Assert.Equal(expected, actual);
        Assert.Equal(build.Length - 1 + 97, actual.Length);
        Assert.Equal(build.Length - 1, typed!.CompactReplayBuildRows);
        Assert.Equal(probe.Count(key => key.HasValue), typed.CompactReplayProbeRows);
        Assert.Equal(typed.CompactReplayProbeRows, typed.ArrowJoinProbeRows);
        Assert.Equal(0, typed.CompactKeyBuildRows);
        Assert.Equal(0, typed.CompactKeyProbeRows);
        Assert.Equal(0, generic!.CompactReplayBuildRows);
        Assert.Equal(0, generic.CompactReplayProbeRows);
        Assert.Equal(generic.ArrowJoinProbeRows, typed.ArrowJoinProbeRows);
        Assert.True(typed.SpillRuns >= 2);
        AssertClean(typed, Options);
        AssertClean(generic, Options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void OversizedAndBudgetLimitedPartitionsRetainGenericReplayWithoutDuplicateOutput(bool skew)
    {
        long?[] build = skew ? Enumerable.Range(0, 600).Select(i => (long?)(i * 8)).ToArray() : BuildKeys(true);
        long?[] probe = [.. build.Reverse(), null, .. build.Take(31), skew ? 8000 : -999_999];
        var options = skew ? Options : Options with { MaxMemoryBytes = 64 << 10 };
        QueryMetrics? generic = null, typed = null;
        var expected = Read(Bind(probe, build, true, options with { CompactJoinReplay = false }, m => generic = m));
        Assert.Equal(expected, Read(Bind(probe, build, true, options, m => typed = m)));
        Assert.Equal(probe.Count(key => key.HasValue && build.Contains(key)), expected.Length);
        Assert.Equal(0, typed!.CompactReplayBuildRows);
        Assert.Equal(0, typed.CompactReplayProbeRows);
        Assert.True(typed.ArrowJoinProbeRows > 0);
        AssertClean(typed, options);
        AssertClean(generic!, options);
    }

    [Theory]
    [InlineData(false, false, true)]
    [InlineData(true, true, true)]
    [InlineData(true, false, false)]
    public void UnprovenPayloadAndDisabledCompactBuildsKeepOrdinaryJoinBehavior(bool unique, bool payload, bool compact)
    {
        long?[] build = BuildKeys(true);
        long?[] probe = [null, .. build, 3, 3, -999_999];
        var options = Options with { CompactKeyJoin = compact };
        QueryMetrics? generic = null, typed = null;
        Assert.Equal(Read(Bind(probe, build, true, options with { CompactJoinReplay = false }, m => generic = m,
                unique, payload)), Read(Bind(probe, build, true, options, m => typed = m, unique, payload)));
        Assert.Equal(0, typed!.CompactReplayBuildRows);
        Assert.Equal(0, typed.CompactReplayProbeRows);
        AssertClean(typed, options);
        AssertClean(generic!, options);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EarlyDisposalAndCancellationReleaseRunsAndKeepGatheredOutputAlive(bool cancel)
    {
        long?[] build = BuildKeys(true);
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var iterator = Bind([.. build.Reverse(), .. build], build, true, Options, m => metrics = m)
            .Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var batch = iterator.Current;
        string[] values = Values(batch);
        Assert.NotEmpty(values);
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        iterator.Dispose();
        Assert.Equal(values, Values(batch));
        Assert.True(metrics!.CompactReplayBuildRows > 0);
        Assert.True(metrics.CompactReplayProbeRows > 0);
        AssertClean(metrics, Options);
    }

    [Theory]
    [InlineData(3, 1 << 20)]
    [InlineData(10_000, 4096)]
    public void RefusedPartialCompactBuildHasNoDiagnosticsAndReleasesItsState(int maxRows, long memory)
    {
        var schema = new Schema([new Field("k", Int64Type.Default, false)], null);
        string path = Path.Combine(root.FullName, "partial.arrows");
        using (var file = File.Create(path))
        using (var writer = new ArrowStreamWriter(file, schema))
        using (var batch = new RecordBatch(schema,
            [new Int64Array.Builder().AppendRange(Enumerable.Range(0, 200).Select(i => (long)i)).Build()], 200))
        {
            writer.WriteStart();
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        var run = new SortRun(path, new FileInfo(path).Length, 2048);
        var options = Options with { MaxStateRows = maxRows, MaxMemoryBytes = memory };
        QueryMetrics? metrics = null;
        var build = typeof(RelationalOps).GetMethod("TryBuildCompactReplay", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<SortRun?, int, long, long, EngineOptions, CancellationToken, CompactJoinKeySet?>>();
        var plan = new Relation(schema, Input);
        Assert.Empty(QueryResources.Execute(plan, options, default, m => metrics = m));
        Assert.Equal(0, metrics!.CompactReplayBuildRows);
        Assert.Equal(0, metrics.CompactReplayProbeRows);
        AssertClean(metrics, options);

        IEnumerable<RecordBatch> Input(CancellationToken ct)
        {
            using var set = build(run, 0, 512, 200, options, ct);
            Assert.Null(set);
            yield break;
        }
    }

    [Fact]
    public void TypedReplayAvoidsPerBuildRowCaptureAllocations()
    {
        const int rows = 16_384;
        long?[] build = Enumerable.Range(0, rows).Select(i => (long?)i).ToArray();
        long?[] probe = build.Reverse().ToArray();
        var options = Options with { BatchSize = 257, MaxStateRows = 4096, MaxMemoryBytes = 32 << 20 };
        QueryMetrics? metrics = null;
        var generic = Bind(probe, build, true, options with { CompactJoinReplay = false }, _ => { });
        var typed = Bind(probe, build, true, options, m => metrics = m);
        Measure(generic);
        Measure(typed);
        long genericBytes = Measure(generic), typedBytes = Measure(typed);
        output.WriteLine($"Generic replay allocated {genericBytes} bytes and typed replay allocated {typedBytes} bytes.");
        Assert.True(typedBytes + rows * 64L < genericBytes,
            $"Generic replay allocated {genericBytes} bytes and typed replay allocated {typedBytes} bytes.");
        Assert.Equal(rows, metrics!.CompactReplayBuildRows);
        AssertClean(metrics, options);

        static long Measure(Relation relation)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            foreach (var batch in relation.Read(default)) batch.Dispose();
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
    }

    private Relation Bind(long?[] probe, long?[] build, bool wide, EngineOptions options, Action<QueryMetrics> done,
        bool unique = true, bool buildPayload = false)
    {
        var left = Source(probe, wide, true, false);
        var right = Source(build, wide, false, buildPayload) with { UniqueKey = unique ? 0 : null };
        var join = RelationalOps.InnerJoin(left, right, ["k"], options);
        return new Relation(join.Schema, ct => QueryResources.Execute(join, options, ct, done));
    }

    private static Relation Source(long?[] rows, bool wide, bool probe, bool buildPayload)
    {
        IArrowType keyType = wide ? Int64Type.Default : Int32Type.Default;
        var fields = new List<Field>();
        if (probe) fields.Add(new Field("id", Int32Type.Default, false));
        fields.Add(new Field("k", keyType, true));
        if (probe)
        {
            fields.Add(new Field("text", StringType.Default, true, new Dictionary<string, string> { ["tag"] = "probe" }));
            fields.Add(new Field("value", DoubleType.Default, true));
        }
        if (buildPayload) fields.Add(new Field("build_id", Int32Type.Default, false));
        var schema = new Schema(fields, null);
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            for (int start = 0; start < rows.Length; start += 97)
            {
                ct.ThrowIfCancellationRequested();
                int count = Math.Min(97, rows.Length - start);
                var padded = Enumerable.Repeat<long?>(123, 3).Concat(rows.Skip(start).Take(count)).Append(123);
                IArrowArray original;
                if (wide)
                {
                    var builder = new Int64Array.Builder();
                    foreach (var value in padded) if (value.HasValue) builder.Append(value.Value); else builder.AppendNull();
                    original = builder.Build();
                }
                else
                {
                    var builder = new Int32Array.Builder();
                    foreach (var value in padded) if (value.HasValue) builder.Append(checked((int)value.Value)); else builder.AppendNull();
                    original = builder.Build();
                }
                using var source = original;
                IArrowArray column = wide ? ((Int64Array)source).Slice(3, count) : ((Int32Array)source).Slice(3, count);
                var arrays = new List<IArrowArray>();
                if (probe) arrays.Add(new Int32Array.Builder().AppendRange(Enumerable.Range(start, count)).Build());
                arrays.Add(column);
                if (probe)
                {
                    var text = new StringArray.Builder();
                    var values = new DoubleArray.Builder();
                    for (int i = start; i < start + count; i++)
                    {
                        if (i % 5 == 0) text.AppendNull(); else text.Append(i % 3 == 0 ? "" : $"界𝄞{i}");
                        if (i % 7 == 0) values.AppendNull();
                        else values.Append(i % 2 == 0 ? -0d : BitConverter.Int64BitsToDouble(0x7ff8_0000_0000_0000L + i));
                    }
                    arrays.Add(text.Build());
                    arrays.Add(values.Build());
                }
                if (buildPayload) arrays.Add(new Int32Array.Builder().AppendRange(Enumerable.Range(start, count)).Build());
                yield return new RecordBatch(schema, arrays, count);
            }
        }
    }

    private static long?[] BuildKeys(bool wide) => [wide ? long.MinValue : int.MinValue,
        wide ? long.MaxValue : int.MaxValue, null, .. Enumerable.Range(-300, 600).Select(i => (long?)i)];

    private static string[] Read(Relation relation)
    {
        var batches = relation.Read(default).ToList();
        try { return batches.SelectMany(Values).ToArray(); }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    private static string[] Values(RecordBatch batch) => Enumerable.Range(0, batch.Length).Select(row => string.Join("|",
        batch.Arrays.Select(array => array.IsNull(row) ? "null" : array switch
        {
            Int32Array ints => ints.GetValue(row)!.Value.ToString(),
            Int64Array longs => longs.GetValue(row)!.Value.ToString(),
            StringArray text => text.GetString(row),
            DoubleArray values => BitConverter.DoubleToInt64Bits(values.GetValue(row)!.Value).ToString("X16"),
            _ => throw new InvalidOperationException(array.GetType().Name)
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
