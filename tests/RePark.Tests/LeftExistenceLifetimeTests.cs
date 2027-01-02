using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class LeftExistenceLifetimeTests : IDisposable
{
    private readonly DirectoryInfo spill = Directory.CreateTempSubdirectory("repark-existence-");
    private static readonly Field Key = new("k", Int32Type.Default, false);
    private static readonly Schema LeftSchema = new([Key, new Field("text", StringType.Default, false)], null);
    private static readonly Schema RightSchema = new([Key], null);

    private sealed class Page(IArrowArray[] arrays) : RecordBatch(LeftSchema, arrays, arrays[0].Length)
    {
        internal int Closes { get; private set; }

        protected override void Dispose(bool disposing)
        {
            if (disposing) Closes++;
            base.Dispose(disposing);
        }
    }

    [Theory]
    [InlineData("empty")]
    [InlineData("error")]
    [InlineData("cancel")]
    [InlineData("left-cancel")]
    [InlineData("quota")]
    [InlineData("first")]
    [InlineData("all")]
    public void OverflowKeepsPrefixChargedAndOwnedEvenWhenProbeNeverStarts(string path)
    {
        var options = new EngineOptions(BatchSize: 512, MaxStateRows: 4096, MaxMemoryBytes: 64L << 20,
            SpillDirectory: spill.FullName) { CompactKeyJoin = true, ArrowJoinSpill = true };
        using var cancellation = new CancellationTokenSource();
        var pages = new List<Page>();
        int opens = 0, closes = 0;
        long duringBuild = 0;
        var left = new Relation(LeftSchema, ReadLeft)
        {
            Estimate = _ => new RelationEstimate(2000, 600_000, ExactRows: false, Source: "test")
        };
        var right = new Relation(RightSchema, ReadRight)
        {
            Estimate = _ => new RelationEstimate(50_000, 200_000, ExactRows: false, Source: "test")
        };
        var join = RelationalOps.JoinPrepared(left, right, [0], [0], "left_semi", options);
        QueryMetrics? metrics = null;
        var result = new List<int>();
        void Run()
        {
            foreach (var batch in QueryResources.Execute(join, options, cancellation.Token, m => metrics = m))
            {
                using (batch)
                {
                    var ids = (Int32Array)batch.Column(0);
                    var text = (StringArray)batch.Column(1);
                    for (int row = 0; row < batch.Length; row++)
                    {
                        int id = ids.Values[row];
                        Assert.Equal((char)('a' + id), text.GetString(row)[0]);
                        result.Add(id);
                    }
                }
                if (path == "first") break;
            }
        }
        if (path == "error") Assert.Throws<IOException>(Run);
        else if (path is "cancel" or "left-cancel") Assert.ThrowsAny<OperationCanceledException>(Run);
        else if (path == "quota") Assert.Throws<StateLimitException>(Run);
        else Run();

        Assert.Equal(1, opens);
        Assert.Equal(1, closes);
        Assert.Equal(path == "all" ? 4 : 3, pages.Count);
        Assert.All(pages, p => Assert.Equal(1, p.Closes));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Empty(spill.EnumerateFileSystemInfos());
        if (path is not ("left-cancel" or "quota"))
            Assert.True(duringBuild >= 3L * 512 * 257, $"Only {duringBuild} bytes held during right build.");
        int accepted = path switch { "first" => 1, "all" => 4, _ => 0 };
        Assert.Equal(Enumerable.Range(0, accepted).SelectMany(id => Enumerable.Repeat(id, 512)), result);

        IEnumerable<RecordBatch> ReadLeft(CancellationToken token)
        {
            opens++;
            using var pressure = QueryResources.Current.MemoryAccount("Test pressure");
            try
            {
                for (int page = 0; page < 4; page++)
                {
                    var text = new StringArray.Builder();
                    string value = new((char)('a' + page), 257);
                    for (int row = 0; row < 512; row++) text.Append(value);
                    var batch = new Page([new Int32Array.Builder().AppendRange(Enumerable.Repeat(page, 512)).Build(),
                        text.Build()]);
                    pages.Add(batch);
                    if (page == 2 && path == "left-cancel") cancellation.Cancel();
                    if (page == 2 && path == "quota") pressure.Reserve(pressure.AvailableBytes - 1024);
                    yield return batch;
                }
            }
            finally { closes++; }
        }

        IEnumerable<RecordBatch> ReadRight(CancellationToken token)
        {
            duringBuild = options.MaxMemoryBytes - QueryResources.Current.AvailableMemoryBytes;
            if (path == "empty") yield break;
            if (path == "error") throw new IOException("right build failed");
            if (path == "cancel") cancellation.Cancel();
            token.ThrowIfCancellationRequested();
            yield return new RecordBatch(RightSchema,
                [new Int32Array.Builder().Append(0).Append(1).Append(2).Append(3).Build()], 4);
        }
    }

    public void Dispose() => spill.Delete(recursive: true);
}
