using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class BufferedDimensionJoinTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-dimension-");
    private readonly CancellationTokenSource stop = new();
    private int opens, closes, probes;
    private QueryMetrics? metrics;

    private EngineOptions Options => new(BatchSize: 8, MaxStateRows: 96, MaxMemoryBytes: 8 << 20,
        SpillDirectory: root.FullName) { JoinStrategy = JoinStrategy.BuildRight };

    private IEnumerable<RecordBatch> Join(EngineOptions options, bool wide = false, bool malformed = false)
    {
        var key = new Field("k", Int32Type.Default, false);
        var payload = new Schema([new Field("name", StringType.Default, true), key,
            new Field("ordinal", Int64Type.Default, false)], null);
        var probe = new Schema([key], null);
        var node = JsonSerializer.SerializeToElement(new { left = 0, right = 1, keys = new[] { "k" }, how = "inner" });
        var bound = RelationalOps.Join(node, input => input.GetInt32() == 0
            ? new Relation(probe, Probe) : new Relation(payload, Build), options);
        return QueryResources.Execute(bound, options, stop.Token, m => metrics = m);

        IEnumerable<RecordBatch> Build(CancellationToken token)
        {
            Assert.Equal(1, ++opens);
            try
            {
                for (int part = 0; part < 3; part++)
                {
                    token.ThrowIfCancellationRequested();
                    var names = new StringArray.Builder();
                    var ids = new Int32Array.Builder();
                    var ordinals = new Int64Array.Builder();
                    for (int i = -1; i <= 32; i++)
                    {
                        ids.Append(i % 4);
                        ordinals.Append(32L * part + i);
                        // Concatenating these invalid values would form one valid code point.
                        if (malformed && part == 2 && i is 0 or 1)
                            names.Append(new byte[] { i == 0 ? (byte)0xC3 : (byte)0xA9 });
                        else if (i == 8) names.AppendNull();
                        else names.Append($"é{part}/{i}");
                    }
                    var schema = payload;
                    var columns = new List<IArrowArray> { names.Build(), ids.Build(), ordinals.Build() };
                    if (wide && part == 2)
                    {
                        schema = new Schema([.. payload.FieldsList, new Field("unused", StringType.Default, false)], null);
                        columns.Add(new StringArray.Builder().AppendRange(Enumerable.Repeat(new string('x', 4096), 34)).Build());
                    }
                    using var owner = new BatchOwner(new RecordBatch(schema, columns, 34));
                    yield return BatchViews.Build(payload, 32,
                        i => ArrowArrayFactory.SliceShared(owner.Batch.Column(i), 1, 32), owner);
                }
            }
            finally { closes++; }
        }

        IEnumerable<RecordBatch> Probe(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            Assert.Equal(1, closes);
            Assert.Equal(1, ++probes);
            yield return new RecordBatch(probe, [new Int32Array.Builder().Append(0).Append(1).Build()], 2);
        }
    }

    [Theory]
    [InlineData(false, false, 96)]
    [InlineData(true, false, 96)]
    [InlineData(false, true, 96)]
    [InlineData(false, false, 70)]
    public void LateRefusalReplaysTheOwnedPrefixOnce(bool wide, bool malformed, int cap)
    {
        var actual = new List<(int Key, string? Name, long Ordinal)>();
        foreach (var batch in Join(Options with { MaxStateRows = cap }, wide, malformed))
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++)
                {
                    var name = (StringArray)batch.Column(1);
                    if (malformed && ((Int64Array)batch.Column(2)).Values[i] is 64 or 65)
                        Assert.True(name.GetBytes(i).SequenceEqual("�"u8));
                    actual.Add((((Int32Array)batch.Column(0)).Values[i], name.GetString(i),
                        ((Int64Array)batch.Column(2)).Values[i]));
                }
            }
        }
        var expected = from key in new[] { 0, 1 }
                       from i in Enumerable.Range(0, 96)
                       where i % 4 == key
                       select (key, malformed && i is 64 or 65 ? "�" : i % 32 == 8 ? null : $"é{i / 32}/{i % 32}", (long)i);
        Assert.Equal(expected, actual.OrderBy(r => r.Key));
        Assert.Equal(wide || malformed || cap < 96 ? 0 : 96, metrics!.BufferedInnerJoinRows);
        var decision = Assert.Single(metrics.SpillJoinDecisions);
        Assert.Equal(96, decision.BuildRows);
        Assert.Equal(cap < 96, decision.BuildSpilled);
        Assert.Equal(1, probes);
        Clean();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void HeldOutputSurvivesDisposalAndCancellation(bool cancel)
    {
        using var reader = Join(Options).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var output = reader.Current;
        if (cancel)
        {
            stop.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        }
        reader.Dispose();
        Assert.Equal(96, metrics!.BufferedInnerJoinRows);
        Clean();
        Assert.Equal("é0/0", ((StringArray)output.Column(1)).GetString(0));
        Assert.Equal(28, ((Int64Array)output.Column(2)).Values[7]);
    }

    private void Clean()
    {
        Assert.Equal(1, opens);
        Assert.Equal(1, closes);
        Assert.InRange(metrics!.PeakMemoryBytes, 1, Options.MaxMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(root.EnumerateFileSystemInfos());
    }

    public void Dispose()
    {
        stop.Dispose();
        root.Delete(recursive: true);
    }
}
