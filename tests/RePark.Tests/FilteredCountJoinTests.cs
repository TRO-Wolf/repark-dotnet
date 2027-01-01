using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class FilteredCountJoinTests : IDisposable
{
    private readonly DirectoryInfo spill = Directory.CreateTempSubdirectory("repark-count-join-");
    private static readonly Field Key = new("k", Int64Type.Default, true);
    private static readonly Schema LeftSchema = new([Key, new Field("id", Int32Type.Default, false)], null);
    private static readonly Schema RightSchema = new([Key], null);

    [Theory]
    [InlineData(1024, true, false)]
    [InlineData(1025, true, false)]
    [InlineData(2048, true, false)]
    [InlineData(2049, true, true)]
    [InlineData(1025, false, true)]
    public void OnlyProvenCountKeysUseHalfTheStateRows(int rows, bool count, bool spilled)
    {
        var actual = Run(rows, count, false, false);
        var expected = Enumerable.Range(0, rows).Where(i => Value(i) is not null and >= -20);
        Assert.Equal(expected, actual.Ids.Order());
        var decision = Assert.Single(actual.Metrics.SpillJoinDecisions);
        Assert.Equal(spilled, decision.BuildSpilled);
        Assert.Equal(spilled ? 6144 : rows, decision.BuildRows);
        Assert.Equal(spilled, actual.Metrics.SpillRuns > 0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void NewlyAdmittedPrefixStillEvaluatesTheWholeBuild(bool allNull) =>
        Assert.Throws<IOException>(() => Run(1025, true, allNull, true));

    private static long? Value(int i) => i % 29 == 0 ? null : (i % 73) - 31;

    private (List<int> Ids, QueryMetrics Metrics) Run(int rows, bool count, bool allNull, bool fail)
    {
        var options = new EngineOptions(BatchSize: 512, MaxStateRows: 4096, MaxMemoryBytes: 64L << 20,
            SpillDirectory: spill.FullName) { CompactKeyJoin = true, ArrowJoinSpill = true };
        var left = new Relation(LeftSchema, ReadLeft)
        {
            Estimate = _ => new RelationEstimate(rows, 128_000, false, "inner-join")
        };
        var right = new Relation(RightSchema, ReadRight) { UniqueKey = 0, IsFilteredDistinctCount = count };
        var join = RelationalOps.InnerJoin(left, right, ["k"], options);
        QueryMetrics? metrics = null;
        var ids = new List<int>();
        try
        {
            foreach (var page in QueryResources.Execute(join, options, CancellationToken.None, m => metrics = m))
                using (page)
                {
                    var id = (Int32Array)page.Column(1);
                    var keys = (Int64Array)page.Column(0);
                    for (int i = 0; i < page.Length; i++)
                    {
                        int index = id.Values[i];
                        Assert.Equal(Value(index), keys.GetValue(i));
                        ids.Add(index);
                    }
                }
        }
        finally
        {
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
            Assert.Empty(spill.EnumerateFileSystemInfos());
        }
        return (ids, metrics!);

        IEnumerable<RecordBatch> ReadLeft(CancellationToken token)
        {
            foreach (var chunk in Enumerable.Range(0, rows).Chunk(512))
            {
                var labels = new Int64Array.Builder();
                foreach (int i in chunk)
                {
                    if (!allNull && Value(i) is long key) labels.Append(key);
                    else labels.AppendNull();
                }
                yield return new RecordBatch(LeftSchema, [labels.Build(),
                    new Int32Array.Builder().AppendRange(chunk).Build()], chunk.Length);
            }
        }
        IEnumerable<RecordBatch> ReadRight(CancellationToken token)
        {
            foreach (int first in Enumerable.Range(0, 12))
            {
                if (fail && first == 1) throw new IOException("Failure in trailing input");
                var keys = new Int64Array.Builder();
                for (int row = 0; row < 512; row++) keys.Append(first * 512L + row - (fail ? 32 : 20));
                yield return new RecordBatch(RightSchema, [keys.Build()], 512);
            }
        }
    }

    public void Dispose() => spill.Delete(recursive: true);
}
