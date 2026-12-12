using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class WorkerParquetPageTests : IDisposable
{
    private readonly string path = Path.GetTempFileName();
    private readonly WorkerParquetPages pages = new();
    private static readonly Schema Schema = new([new Field("v", Int64Type.Default, true)], null);
    private static readonly ParquetGroup[] Groups = [new(3, 2), new(5, 2)];

    private WorkerParquetPages.Scan Open(int batchSize = 8192)
    {
        using var handle = File.OpenHandle(path);
        return pages.TryOpen(handle, Schema, batchSize, 4, default)!;
    }

    private static IEnumerable<RecordBatch> Source()
    {
        for (int i = 0; i < 2; i++)
            yield return new RecordBatch(Schema, [new Int64Array.Builder().Append(i).AppendNull().Build()], 2);
    }

    private void Fill()
    {
        using var scan = Open();
        foreach (var batch in scan.Capture(Schema, [2], Groups, Source(), default)) batch.Dispose();
        Assert.InRange(pages.Bytes, 1, 32L << 20);
    }

    public WorkerParquetPageTests()
    {
        File.WriteAllBytes(path, [11, 22, 33]);
        pages.BeginRequest(new EngineOptions());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void PartialCaptureNeverPublishesAndLaterScansCanRetry(bool cancel)
    {
        using (var scan = Open())
        using (var stop = new CancellationTokenSource())
        using (var reader = scan.Capture(Schema, [2], Groups, Source(), stop.Token).GetEnumerator())
        {
            Assert.True(reader.MoveNext());
            reader.Current.Dispose();
            if (cancel)
            {
                stop.Cancel();
                Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
            }
        }
        Assert.Equal(0, pages.Bytes);
        Fill();
    }

    [Fact]
    public void OnlyMatchingColumnsGroupsAndBatchShapeCanReplay()
    {
        Fill();
        using (var other = Open(4096)) Assert.Null(other.Replay(Schema, [2], Groups, default));
        using var current = Open();
        Assert.Null(current.Replay(Schema, [1], Groups, default));
        Assert.Null(current.Replay(Schema, [2], [new(2, 2), new(5, 2)], default));
        using var handle = File.OpenHandle(path);
        Assert.Null(pages.TryOpen(handle, Schema, 8192, 4, default));
        Assert.Equal(0, pages.ReusedGroups);
    }

    [Fact]
    public void ReaderKeepsAnImmutableImageAndAnEvictedReplayOwnsItsArrowBuffers()
    {
        Fill();
        RecordBatch retained;
        using (var scan = Open())
        {
            File.WriteAllBytes(path, [44, 22, 33]);
            using var image = scan.Open();
            Assert.Equal(11, image.ReadByte());
            Assert.False(image.CanWrite);
            using var reader = scan.Replay(Schema, [2], Groups, default)!.GetEnumerator();
            Assert.True(reader.MoveNext());
            retained = reader.Current;
        }
        using (retained)
        using (var newer = Open())
        {
            Assert.Null(newer.Replay(Schema, [2], Groups, default));
            Assert.Equal(0, pages.Bytes);
            var values = (Int64Array)retained.Column(0);
            Assert.Equal(0, values.GetValue(0));
            Assert.True(values.IsNull(1));
        }
    }

    [Fact]
    public void LowerLimitsOrOptOutDiscardTheEntryAndResetRequestMetrics()
    {
        foreach (var option in new[] { new EngineOptions(MaxStateRows: 3), new EngineOptions(MaxMemoryBytes: 1024),
                     new EngineOptions { ReuseParquetPages = false } })
        {
            pages.BeginRequest(new EngineOptions());
            Fill();
            using (var scan = Open())
                foreach (var batch in scan.Replay(Schema, [2], Groups, default)!) batch.Dispose();
            Assert.Equal(4, pages.ReusedRows);
            pages.BeginRequest(option);
            Assert.Equal(0, pages.Bytes);
            Assert.Equal(0, pages.ReusedRows);
            Assert.Equal(0, pages.ReusedGroups);
        }
    }

    public void Dispose() => File.Delete(path);
}
