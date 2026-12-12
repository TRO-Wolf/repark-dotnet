using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetScanTests : IDisposable
{
    private readonly string path = Path.GetTempFileName();

    private static void Write(string destination, int start)
    {
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("text", StringType.Default, true)], null);
        using var writer = new FileWriter(destination, schema);
        using var batch = new RecordBatch(schema, [
            new Int32Array.Builder().AppendRange(Enumerable.Range(start, 25)).Build(),
            new StringArray.Builder().AppendRange(Enumerable.Range(start, 25).Select(i => i % 3 == 0 ? null : i.ToString())).Build()],
            25);
        writer.WriteRecordBatch(batch, 3);
    }

    private Relation Bind(int parallelism, Action<QueryMetrics> onCompleted)
    {
        var plan = JsonSerializer.SerializeToElement(new { op = "parquet", name = "t" });
        return QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = path },
            new EngineOptions(BatchSize: 2) { ParquetParallelism = parallelism }, onCompleted);
    }

    private static List<int> Drain(IEnumerable<RecordBatch> batches)
    {
        var ids = new List<int>();
        foreach (var batch in batches)
            using (batch)
            {
                Assert.InRange(batch.Length, 1, 2);
                var numbers = (Int32Array)batch.Column(0);
                var text = (StringArray)batch.Column(1);
                for (int i = 0; i < batch.Length; i++)
                {
                    int id = numbers.GetValue(i)!.Value;
                    ids.Add(id);
                    Assert.Equal(id % 3 == 0 ? null : id.ToString(), text.GetString(i));
                }
            }
        return ids;
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(4)]
    [InlineData(8)]
    public void DirectScansPreserveOrderAndRespectWidth(int parallelism)
    {
        Write(path, 0);
        QueryMetrics? metrics = null;
        var relation = Bind(parallelism, m => metrics = m);
        Assert.Equal(Enumerable.Range(0, 25), Drain(relation.Read(default)));
        Assert.Equal(9, metrics!.ParquetRowGroupsRead);
        Assert.Equal(18, metrics.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.ParquetRowGroupsSkipped);
        Assert.Equal(parallelism, metrics.MaxParquetReadersPerScan);

        using (var iter = relation.Read(default).GetEnumerator())
        {
            Assert.True(iter.MoveNext());
            using var first = iter.Current;
            iter.Dispose();
            // A yielded batch remains valid after all native readers are closed.
            Assert.Equal(1, ((Int32Array)first.Column(0)).GetValue(1));
        }
        Assert.InRange(metrics.ParquetRowGroupsRead, 1, parallelism);
        Assert.Equal(2 * metrics.ParquetRowGroupsRead, metrics.ParquetColumnChunksRead);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void ParallelCancellationJoinsWorkersAndTheBoundRelationCanBeReadAgain()
    {
        Write(path, 0);
        QueryMetrics? metrics = null;
        var relation = Bind(4, m => metrics = m);
        using var cancel = new CancellationTokenSource();
        using (var iter = relation.Read(cancel.Token).GetEnumerator())
        {
            Assert.True(iter.MoveNext());
            using var first = iter.Current;
            cancel.Cancel();
            Assert.Throws<OperationCanceledException>(() => iter.MoveNext());
        }
        Assert.InRange(metrics!.ParquetRowGroupsRead, 1, 4);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(Enumerable.Range(0, 25), Drain(relation.Read(default)));
        Assert.Equal(9, metrics!.ParquetRowGroupsRead);
    }

    [Fact]
    public void ParallelReadersNeverMixVersionsAndReExecutionSeesReplacement()
    {
        // POSIX permits an atomic replacement while an existing handle is open.
        if (OperatingSystem.IsWindows()) return;
        Write(path, 0);
        var relation = Bind(3, _ => { });
        string replacement = Path.GetTempFileName();
        try
        {
            Write(replacement, 100);
            using (var iter = relation.Read(default).GetEnumerator())
            {
                Assert.True(iter.MoveNext());
                using (var first = iter.Current) Assert.Equal(0, ((Int32Array)first.Column(0)).GetValue(0));
                File.Move(replacement, path, overwrite: true);
                var ids = new List<int>();
                while (iter.MoveNext())
                    using (var batch = iter.Current)
                        for (int i = 0; i < batch.Length; i++)
                            ids.Add(((Int32Array)batch.Column(0)).GetValue(i)!.Value);
                Assert.Equal(Enumerable.Range(2, 23), ids);
            }
            Assert.Equal(Enumerable.Range(100, 25), Drain(relation.Read(default)));
        }
        finally { File.Delete(replacement); }
    }

    public void Dispose() => File.Delete(path);
}
