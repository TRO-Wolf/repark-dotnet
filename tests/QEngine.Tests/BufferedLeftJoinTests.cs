using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class BufferedLeftJoinTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-left-prefix-");
    private bool started, finished;
    private readonly CancellationTokenSource stop = new();
    private readonly Schema probeSchema = new([new Field("k", Int32Type.Default, false)], null);
    private readonly Schema buildSchema = new([
        new Field("value", Int64Type.Default, false), new Field("k", Int32Type.Default, false)
    ], null);

    private EngineOptions Options => new(BatchSize: 11, MaxStateRows: 256,
        MaxMemoryBytes: 8 << 20, SpillDirectory: root.FullName);

    private Relation Plan(EngineOptions options, int cancelPart = -1, bool wideParent = false,
        int sparsePages = 0)
    {
        var left = new Relation(probeSchema, Probe);
        var right = new Relation(buildSchema, Build);
        var node = JsonSerializer.SerializeToElement(new { left = 0, right = 1, keys = new[] { "k" }, how = "left" });
        return RelationalOps.Join(node, input => input.GetInt32() == 0 ? left : right, options);

        IEnumerable<RecordBatch> Build(CancellationToken token)
        {
            Assert.False(started);
            started = true;
            try
            {
                for (int part = 0; part < 4; part++)
                {
                    var sourceKeys = Enumerable.Range(-17, 34);
                    if (part < sparsePages) sourceKeys = sourceKeys.Select(i => i % 2 == 0 ? -16 : 15);
                    using var keys = new Int32Array.Builder().AppendRange(sourceKeys).Build();
                    var values = Enumerable.Range(part * 32, 32).Select(i => (long)i);
                    if (part == cancelPart) stop.Cancel();
                    yield return BuildPage(new Int64Array.Builder().AppendRange(values).Build(),
                        ArrowArrayFactory.SliceShared(keys, 1, 32));
                    token.ThrowIfCancellationRequested();
                }
            }
            finally { finished = true; }
        }

        RecordBatch BuildPage(IArrowArray values, IArrowArray keys)
        {
            if (!wideParent) return new RecordBatch(buildSchema, [values, keys], 32);
            var parent = new Schema([.. buildSchema.FieldsList, new Field("text", StringType.Default, false)], null);
            var text = new StringArray.Builder().AppendRange(Enumerable.Repeat(new string('x', 4096), 32)).Build();
            using var owner = new BatchOwner(new RecordBatch(parent, [values, keys, text], 32));
            return BatchViews.Build(buildSchema, 32, i => ArrowArrayFactory.SliceShared(owner.Batch.Column(i), 0, 32),
                owner);
        }

        IEnumerable<RecordBatch> Probe(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            Assert.True(finished);
            var keys = new Int32Array.Builder().AppendRange(Enumerable.Range(-16, 33)).Build();
            yield return new RecordBatch(probeSchema, [keys], keys.Length);
        }
    }

    [Theory]
    [InlineData(256, 8192, false, true, false)]
    [InlineData(65, 8192, false, false, true)]
    [InlineData(256, 64, false, true, false)]
    [InlineData(256, 48, false, false, true)]
    [InlineData(256, 8192, true, false, false)]
    public void OnePassBuildTransfersEveryRowOnce(int rowLimit, int kibibytes, bool wideParent, bool buffered, bool spilled)
    {
        var options = Options with { MaxStateRows = rowLimit, MaxMemoryBytes = kibibytes * 1024L };
        QueryMetrics? metrics = null;
        var actual = new List<(int Key, long? Value)>();
        foreach (var batch in QueryResources.Execute(Plan(options, wideParent: wideParent), options, default, m => metrics = m))
        {
            using (batch)
            {
                var keys = (Int32Array)batch.Column(0);
                var values = (Int64Array)batch.Column(1);
                for (int i = 0; i < batch.Length; i++) actual.Add((keys.Values[i], values.GetValue(i)));
            }
        }
        var expected = new List<(int Key, long? Value)>();
        for (int key = -16; key < 16; key++)
            for (int part = 0; part < 4; part++)
                expected.Add((key, key + 16 + part * 32));
        expected.Add((16, null));
        // Spill can change the order between keys. It must keep the duplicate order within each key.
        if (spilled) Assert.Equal(expected, actual.OrderBy(item => item.Key));
        else Assert.Equal(expected, actual);
        Assert.Equal(buffered ? 128 : 0, metrics!.BufferedLeftJoinRows);
        Assert.Equal(spilled, metrics.SpillRuns != 0);
        Clean(metrics, options);
    }

    [Theory]
    [InlineData(10)]
    [InlineData(1000)]
    public void OversizedProbeRowsFailForMatchesAndMisses(int probeKey)
    {
        var options = Options with { BatchSize = 64, MaxMemoryBytes = 128 << 10 };
        var probe = new Schema([new Field("k", Int32Type.Default, false),
            new Field("text", StringType.Default, false)], null);
        var left = new Relation(probe, _ => [new RecordBatch(probe,
            [new Int32Array.Builder().Append(probeKey).Build(),
             new StringArray.Builder().Append(new string('界', 100_000)).Build()], 1)]);
        var right = new Relation(buildSchema, _ => [new RecordBatch(buildSchema,
            [new Int64Array.Builder().AppendRange(Enumerable.Range(0, 64).Select(i => (long)i)).Build(),
             new Int32Array.Builder().AppendRange(Enumerable.Range(0, 64)).Build()], 64)]);
        var node = JsonSerializer.SerializeToElement(new { left = 0, right = 1, keys = new[] { "k" }, how = "left" });
        var relation = RelationalOps.Join(node, input => input.GetInt32() == 0 ? left : right, options);
        QueryMetrics? metrics = null;
        using var reader = QueryResources.Execute(relation, options, default, m => metrics = m).GetEnumerator();
        var error = Assert.Throws<StateLimitException>(() => reader.MoveNext());
        Assert.Contains("maxMemoryBytes", error.Message);
        Assert.Equal(64, metrics!.BufferedLeftJoinRows);
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(root.EnumerateFileSystemInfos());
    }

    [Theory]
    [InlineData(65, 8192)]
    [InlineData(256, 48)]
    public void RefusingSpillAfterThePrefixReleasesTheSource(int rowLimit, int kibibytes)
    {
        var options = Options with { MaxStateRows = rowLimit, MaxMemoryBytes = kibibytes * 1024L, MaxSpillBytes = 1 };
        QueryMetrics? metrics = null;
        using var input = QueryResources.Execute(Plan(options), options, default, m => metrics = m).GetEnumerator();
        var error = Assert.Throws<StateLimitException>(() => input.MoveNext());
        Assert.Contains("maxSpillBytes", error.Message);
        Assert.Equal(0, metrics!.BufferedLeftJoinRows);
        Clean(metrics, options);
    }

    [Theory]
    [InlineData(-1, 8192)]
    [InlineData(1, 8192)]
    [InlineData(3, 96)]
    [InlineData(-1, 96)]
    public void CancellingDuringCaptureOrProbeReleasesThePrefix(int cancelPart, int kibibytes)
    {
        var options = Options with { MaxMemoryBytes = kibibytes * 1024L };
        QueryMetrics? metrics = null;
        using var input = QueryResources.Execute(Plan(options, cancelPart), options, stop.Token,
            m => metrics = m).GetEnumerator();
        if (cancelPart >= 0)
            Assert.Throws<OperationCanceledException>(() => input.MoveNext());
        else
        {
            Assert.True(input.MoveNext());
            using var first = input.Current;
            stop.Cancel();
            Assert.Throws<OperationCanceledException>(() => input.MoveNext());
            Assert.Equal(0L, ((Int64Array)first.Column(1)).GetValue(0));
        }
        input.Dispose();
        Clean(metrics!, options);
    }

    [Theory]
    [InlineData(4, false)]
    [InlineData(3, false)]
    [InlineData(3, true)]
    public void SparseSlicesCanFillTheWindowOrCancelAfterAdmission(int sparsePages, bool cancel)
    {
        var options = Options with { MaxMemoryBytes = 50 << 10, MaxSpillBytes = 1 };
        QueryMetrics? metrics = null;
        var plan = Plan(options, cancelPart: cancel ? 3 : -1, sparsePages: sparsePages);
        using var input = QueryResources.Execute(plan, options, stop.Token, m => metrics = m).GetEnumerator();
        if (cancel)
            Assert.Throws<OperationCanceledException>(() => input.MoveNext());
        else if (sparsePages == 3)
        {
            // The last page fills all the gaps and makes the full index too large.
            var error = Assert.Throws<StateLimitException>(() => input.MoveNext());
            Assert.Contains("maxSpillBytes", error.Message);
        }
        else
        {
            var values = new List<long>();
            int misses = 0;
            while (input.MoveNext())
            {
                using var batch = input.Current;
                var keys = (Int32Array)batch.Column(0);
                var payload = (Int64Array)batch.Column(1);
                for (int i = 0; i < batch.Length; i++)
                {
                    if (payload.GetValue(i) is not long value)
                    {
                        misses++;
                        continue;
                    }
                    Assert.Equal(value % 2 == 0 ? -16 : 15, keys.Values[i]);
                    values.Add(value);
                }
            }
            Assert.Equal(31, misses);
            Assert.Equal(Enumerable.Range(0, 128).OrderBy(n => n % 2).Select(n => (long)n), values);
            Assert.Equal(128, metrics!.BufferedLeftJoinRows);
            Assert.Equal(0, metrics.SpillRuns);
        }
        Clean(metrics!, options);
    }

    private void Clean(QueryMetrics metrics, EngineOptions options)
    {
        Assert.True(started && finished);
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(root.EnumerateFileSystemInfos());
    }

    public void Dispose()
    {
        stop.Dispose();
        root.Delete(true);
    }
}
