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

    public enum BuildCase { Normal, SingleRowTail, WideOwner, MalformedText, NullKey, RowLimit, Disabled }

    private IEnumerable<RecordBatch> Join(EngineOptions options, BuildCase scenario = BuildCase.Normal)
    {
        bool nullKey = scenario == BuildCase.NullKey;
        var key = new Field("k", Int32Type.Default, nullKey);
        var payload = new Schema([new Field("name", StringType.Default, true), key,
            new Field("ordinal", Int64Type.Default, false)], null);
        bool swapped = options.JoinStrategy == JoinStrategy.Auto;
        var probe = new Schema([key, new Field("probe_id", Int32Type.Default, false)], null);
        var node = JsonSerializer.SerializeToElement(new { left = 0, right = 1, keys = new[] { "k" }, how = "inner" });
        var build = new Relation(payload, Build)
        {
            // The estimate can choose the side, but actual rows must govern admission.
            Estimate = _ => new RelationEstimate(96, 3072, false, "parquet-footer")
                { PredictedRows = 1, PredictedBytes = 32 }
        };
        var stream = new Relation(probe, Probe) { Estimate = _ => new RelationEstimate(2, 16, true, "test") };
        int buildIndex = swapped ? 0 : 1;
        var bound = RelationalOps.Join(node, input => input.GetInt32() == buildIndex ? build : stream, options);
        Assert.Equal(swapped ? new[] { "name", "k", "ordinal", "probe_id" } : ["k", "probe_id", "name", "ordinal"],
            bound.Schema.FieldsList.Select(field => field.Name));
        Assert.Equal(nullKey, bound.Schema[swapped ? 1 : 0].IsNullable);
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
                        if (nullKey && part == 2 && i == 0) ids.AppendNull();
                        else ids.Append(i % 4);
                        ordinals.Append(32L * part + i);
                        // Concatenating these invalid values would form one valid code point.
                        if (scenario == BuildCase.MalformedText && part == 2 && i is 0 or 1)
                            names.Append(new byte[] { i == 0 ? (byte)0xC3 : (byte)0xA9 });
                        else if (i == 8) names.AppendNull();
                        else names.Append($"é{part}/{i}");
                    }
                    var schema = payload;
                    var columns = new List<IArrowArray> { names.Build(), ids.Build(), ordinals.Build() };
                    if (scenario == BuildCase.WideOwner && part == 2)
                    {
                        schema = new Schema([.. payload.FieldsList, new Field("unused", StringType.Default, false)], null);
                        columns.Add(new StringArray.Builder().AppendRange(Enumerable.Repeat(new string('x', 4096), 34)).Build());
                    }
                    using var owner = new BatchOwner(new RecordBatch(schema, columns, 34));
                    int count = scenario == BuildCase.SingleRowTail && part == 2 ? 1 : 32;
                    yield return BatchViews.Build(payload, count,
                        i => ArrowArrayFactory.SliceShared(owner.Batch.Column(i), 1, count), owner);
                }
            }
            finally { closes++; }
        }

        IEnumerable<RecordBatch> Probe(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            Assert.Equal(1, closes);
            Assert.Equal(1, ++probes);
            yield return new RecordBatch(probe, [new Int32Array.Builder().Append(0).Append(1).Build(),
                new Int32Array.Builder().Append(42).Append(43).Build()], 2);
        }
    }

    [Theory]
    [InlineData(false, BuildCase.Normal)]
    [InlineData(false, BuildCase.SingleRowTail)]
    [InlineData(false, BuildCase.WideOwner)]
    [InlineData(false, BuildCase.MalformedText)]
    [InlineData(false, BuildCase.RowLimit)]
    [InlineData(true, BuildCase.Normal)]
    [InlineData(true, BuildCase.SingleRowTail)]
    [InlineData(true, BuildCase.WideOwner)]
    [InlineData(true, BuildCase.MalformedText)]
    [InlineData(true, BuildCase.NullKey)]
    [InlineData(true, BuildCase.RowLimit)]
    [InlineData(true, BuildCase.Disabled)]
    public void ReplaysTheOwnedPrefixOnceOnEitherBuildSide(bool swapped, BuildCase scenario)
    {
        bool malformed = scenario == BuildCase.MalformedText;
        bool nullKey = scenario == BuildCase.NullKey;
        var options = Options with
        {
            MaxStateRows = scenario == BuildCase.RowLimit ? 70 : 96,
            ArrowJoinSpill = scenario != BuildCase.Disabled,
            JoinStrategy = swapped ? JoinStrategy.Auto : JoinStrategy.BuildRight
        };
        var actual = new List<(int Key, string? Name, long Ordinal)>();
        foreach (var batch in Join(options, scenario))
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++)
                {
                    int key = ((Int32Array)batch.Column(swapped ? 1 : 0)).Values[i];
                    var name = (StringArray)batch.Column(swapped ? 0 : 2);
                    long ordinal = ((Int64Array)batch.Column(swapped ? 2 : 3)).Values[i];
                    Assert.Equal(42 + key, ((Int32Array)batch.Column(swapped ? 3 : 1)).Values[i]);
                    if (malformed && ordinal is 64 or 65)
                        Assert.True(name.GetBytes(i).SequenceEqual("�"u8));
                    actual.Add((key, name.GetString(i), ordinal));
                }
            }
        }
        int buildRows = scenario == BuildCase.SingleRowTail ? 65 : 96;
        var expected = from key in new[] { 0, 1 }
                       from i in Enumerable.Range(0, buildRows)
                       where i % 4 == key && !(nullKey && i == 64)
                       select (key, malformed && i is 64 or 65 ? "�" : i % 32 == 8 ? null : $"é{i / 32}/{i % 32}", (long)i);
        Assert.Equal(expected, actual.OrderBy(r => r.Key));
        bool buffered = scenario is BuildCase.Normal or BuildCase.SingleRowTail;
        Assert.Equal(buffered ? buildRows : 0, metrics!.BufferedInnerJoinRows);
        var decision = Assert.Single(metrics.SpillJoinDecisions);
        Assert.Equal(swapped ? "left" : "right", decision.BuildSide);
        Assert.Equal(nullKey ? buildRows - 1 : buildRows, decision.BuildRows);
        Assert.Equal(scenario == BuildCase.RowLimit, decision.BuildSpilled);
        Assert.Equal(1, probes);
        Clean();
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void HeldOutputSurvivesDisposalAndCancellation(bool swapped, bool cancel)
    {
        var options = Options with { JoinStrategy = swapped ? JoinStrategy.Auto : JoinStrategy.BuildRight };
        using var reader = Join(options).GetEnumerator();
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
        Assert.Equal("é0/0", ((StringArray)output.Column(swapped ? 0 : 2)).GetString(0));
        Assert.Equal(28, ((Int64Array)output.Column(swapped ? 2 : 3)).Values[7]);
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
