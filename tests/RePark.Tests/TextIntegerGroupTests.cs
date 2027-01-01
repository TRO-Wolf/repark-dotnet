using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class TextIntegerGroupTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-label-groups-");
    private QueryMetrics? metrics;
    private sealed record Row(byte[]? Label, long? Number, long? Value);
    private sealed record Result(string? Label, long? Number, long? Total);

    private IEnumerable<RecordBatch> Run(Row[] input, bool wide, bool enabled, int limit,
        CancellationTokenSource? stop = null)
    {
        var options = new EngineOptions(BatchSize: 23, MaxStateRows: limit, MaxMemoryBytes: 4 << 20,
            SpillDirectory: root.FullName, MaxSpillBytes: 16 << 20) { CompactStringGroups = enabled };
        var schema = new Schema([new Field("label", StringType.Default, true),
            new Field("n", wide ? Int64Type.Default : Int32Type.Default, true),
            new Field("v", Int64Type.Default, true)], null);
        var plan = JsonSerializer.SerializeToElement(new
        {
            keys = new[] { "label", "n" },
            metrics = new[] { new { fn = "sum", column = "v", name = "total" } }
        });
        var aggregate = RelationalOps.Aggregate(plan, new Relation(schema, Batches), options);
        metrics = null;
        return QueryResources.Execute(aggregate, options, stop?.Token ?? default, m => metrics = m);

        IEnumerable<RecordBatch> Batches(CancellationToken token)
        {
            foreach (var chunk in input.Chunk(23))
            {
                token.ThrowIfCancellationRequested();
                var text = new StringArray.Builder().Append("prefix");
                foreach (var row in chunk)
                    if (row.Label is null) text.AppendNull(); else text.Append(row.Label);
                using var labels = text.Build();
                var numbers = Enumerable.Repeat<long?>(777, 3).Concat(chunk.Select(r => r.Number));
                using var keys = wide
                    ? ArrowValues.Build(Int64Type.Default, numbers.Select(n => (object?)n))
                    : ArrowValues.Build(Int32Type.Default, numbers.Select(n => (object?)(int?)n));
                using var values = ArrowValues.Build(Int64Type.Default, chunk.Select(r => (object?)r.Value));
                yield return new RecordBatch(schema, [ArrowArrayFactory.SliceShared(labels, 1, chunk.Length),
                    ArrowArrayFactory.SliceShared(keys, 3, chunk.Length),
                    ArrowArrayFactory.SliceShared(values, 0, chunk.Length)], chunk.Length);
                stop?.Cancel();
            }
        }
    }

    private List<Result> Read(Row[] input, bool wide, bool enabled, int limit)
    {
        var rows = new List<Result>();
        foreach (var batch in Run(input, wide, enabled, limit))
            using (batch)
            {
                Assert.IsType<StringArray>(batch.Column(0));
                Assert.Equal(wide, batch.Column(1) is Int64Array);
                for (int i = 0; i < batch.Length; i++)
                {
                    long? number = batch.Column(1) is Int32Array narrow
                        ? narrow.GetValue(i) : ((Int64Array)batch.Column(1)).GetValue(i);
                    rows.Add(new(((StringArray)batch.Column(0)).GetString(i), number,
                        ((Int64Array)batch.Column(2)).GetValue(i)));
                }
            }
        Released();
        return rows;
    }

    private void Released()
    {
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(root.EnumerateFileSystemInfos());
    }

    [Theory]
    [InlineData(false, 64)]
    [InlineData(true, 64)]
    [InlineData(false, 8192)]
    [InlineData(true, 8192)]
    public void SlicedRepeatedLabelsPreserveAdmissionAndOrderedOverflow(bool wide, int limit)
    {
        byte[]?[] labels = ["ab"u8.ToArray(), "ab\0"u8.ToArray(), [], null,
            "café"u8.ToArray(), "東京"u8.ToArray(), [0xff], [0xfe], "\uFFFD"u8.ToArray(),
            Encoding.UTF8.GetBytes(new string('é', 32)), Encoding.UTF8.GetBytes(new string('x', 65))];
        long?[] numbers = [wide ? long.MinValue : int.MinValue, wide ? long.MaxValue : int.MaxValue, -1, 0, 1, null];
        var input = Enumerable.Range(0, 16).SelectMany(pass =>
            numbers.SelectMany(n => labels.Select(s => new Row(s, n, pass % 5 == 0 ? null : pass)))).ToArray();
        var reference = Read(input, wide, false, limit);
        var baseline = metrics!;
        Assert.Equal(0, baseline.TextIntegerGroupHits);
        var actual = Read(input, wide, true, limit);
        Assert.Equal(reference, actual);
        Assert.Equal(baseline.AggregateResidentGroups, metrics!.AggregateResidentGroups);
        Assert.Equal(baseline.AggregateOverflowRows, metrics.AggregateOverflowRows);
        Assert.Equal(baseline.SpillBytesWritten, metrics.SpillBytesWritten);
        Assert.Equal(limit == 64, metrics.AggregateOverflowRows > 0);
        Assert.Equal(0, metrics.CompactStringGroupHits + metrics.CompactStringGroupMisses);
        Assert.True(metrics.TextIntegerGroupHits > 0);
        Assert.True(metrics.TextIntegerGroupMisses > 0);
        Assert.Equal(16 * 7 * 5, metrics.TextIntegerGroupHits + metrics.TextIntegerGroupMisses);
    }

    [Fact]
    public void OverflowAndCancellationReleaseState()
    {
        var row = new Row("sample"u8.ToArray(), -1, 1);
        Row[] input = [row with { Value = long.MaxValue }, row];
        Assert.Throws<OverflowException>(() => Read(input, false, true, 64));
        Released();

        using var stop = new CancellationTokenSource();
        Assert.ThrowsAny<OperationCanceledException>(() =>
        {
            foreach (var batch in Run(Enumerable.Repeat(row, 80).ToArray(), true, true, 64, stop))
                batch.Dispose();
        });
        Released();
    }

    public void Dispose() => root.Delete(recursive: true);
}
