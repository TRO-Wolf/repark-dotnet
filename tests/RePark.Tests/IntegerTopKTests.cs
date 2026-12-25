using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class IntegerTopKTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("integer-topk-");
    private const int Rows = 193;
    private const int Limit = 29;
    private string Input => Path.Combine(root.FullName, "input.arrows");

    private static long? Key(int row, bool wide) => row % 11 == 0 ? null : row % 9 == 0
        ? wide ? long.MinValue : int.MinValue : row % 13 == 0 ? wide ? long.MaxValue : int.MaxValue : row % 7 - 3;
    private static int? Tie(int row) => row % 5 == 0 ? null : row % 3;

    private void Write(bool wide)
    {
        var schema = new Schema([
            new Field("id", Int32Type.Default, false), new Field("k", wide ? Int64Type.Default : Int32Type.Default, true),
            new Field("tie", Int32Type.Default, true), new Field("payload", StringType.Default, false)], null);
        using var writer = new ArrowStreamWriter(File.Create(Input), schema);
        writer.WriteStart();
        foreach (var chunk in Enumerable.Range(0, Rows).Chunk(47))
        {
            var narrow = new Int32Array.Builder();
            var longs = new Int64Array.Builder();
            var ties = new Int32Array.Builder();
            foreach (int row in chunk)
            {
                if (Key(row, wide) is long value)
                {
                    longs.Append(value);
                    if (!wide) narrow.Append((int)value);
                }
                else { longs.AppendNull(); narrow.AppendNull(); }
                if (Tie(row) is int tie) ties.Append(tie); else ties.AppendNull();
            }
            using var batch = new RecordBatch(schema, [
                new Int32Array.Builder().AppendRange(chunk).Build(), wide ? longs.Build() : narrow.Build(), ties.Build(),
                new StringArray.Builder().AppendRange(chunk.Select(i => $"payload-{i}-界")).Build()], chunk.Length);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    private Relation Bind(bool descending, bool? first, bool secondary, EngineOptions options, Action<QueryMetrics> done)
    {
        var key = new Dictionary<string, object?> { ["column"] = "k", ["descending"] = descending };
        if (first.HasValue) key["nullsFirst"] = first.Value;
        var keys = new List<Dictionary<string, object?>> { key };
        if (secondary) keys.Add(new() { ["column"] = "tie", ["descending"] = !descending, ["nullsFirst"] = false });
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(new
        {
            op = "limit", count = Limit, input = new { op = "sort", input = new { op = "scan", name = "t" }, keys }
        }), new Dictionary<string, string> { ["t"] = Input }, options, done);
    }

    private static int[] Read(Relation relation)
    {
        var ids = new List<int>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                {
                    int id = ((Int32Array)batch.Column(0)).GetValue(row)!.Value;
                    Assert.Equal($"payload-{id}-界", ((StringArray)batch.Column(3)).GetString(row));
                    ids.Add(id);
                }
        return ids.ToArray();
    }

    [Theory]
    [InlineData(false, null)]
    [InlineData(true, null)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public void TypedRejectionPreservesSignedExtremesNullPlacementStableTiesAndSlicedBatches(bool descending, bool? first)
    {
        foreach (bool wide in new[] { false, true })
        foreach (bool secondary in new[] { false, true })
        {
            Write(wide);
            bool nullsFirst = first ?? !descending;
            var expected = Enumerable.Range(0, Rows).OrderBy(i => Key(i, wide).HasValue ? nullsFirst ? 1 : 0 : nullsFirst ? 0 : 1);
            expected = descending ? expected.ThenByDescending(i => Key(i, wide)) : expected.ThenBy(i => Key(i, wide));
            if (secondary)
            {
                expected = expected.ThenBy(i => !Tie(i).HasValue);
                expected = descending ? expected.ThenBy(Tie) : expected.ThenByDescending(Tie);
            }
            QueryMetrics? metrics = null;
            // IPC scan slices each 47-row physical batch into five-row views with offsets.
            var options = new EngineOptions(BatchSize: 5, MaxMemoryBytes: 64 * 1024);
            Assert.Equal(expected.Take(Limit), Read(Bind(descending, first, secondary, options, m => metrics = m)));
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
        }
    }

    [Fact]
    public void RejectedIntegerRowsDoNotAllocateBoxedKeys()
    {
        const int count = 100_000;
        var schema = new Schema([new Field("k", Int64Type.Default, false)], null);
        using var values = new Int64Array.Builder().AppendRange(Enumerable.Range(0, count + 7).Select(i => -(long)i)).Build();
        var batch = new RecordBatch(schema, [ArrowArrayFactory.SliceShared(values, 7, count)], count);
        Assert.Equal(7, batch.Column(0).Offset);
        var source = new Relation(schema, _ => [batch]);
        var sort = JsonSerializer.SerializeToElement(new
        {
            input = new { }, keys = new[] { new { column = "k", descending = true } }
        });
        var options = new EngineOptions(MaxMemoryBytes: 4096);
        var query = RelationalOps.TopK(sort, _ => source, 1, options);
        long before = GC.GetAllocatedBytesForCurrentThread();
        foreach (var output in QueryResources.Execute(query, options, default, null))
            using (output) Assert.Equal(-7L, ((Int64Array)output.Column(0)).GetValue(0));
        // Boxing every rejected Int64 would allocate at least 2.4 MB here.
        Assert.InRange(GC.GetAllocatedBytesForCurrentThread() - before, 0, 256 * 1024);
    }

    [Fact]
    public void BudgetFailureCancellationAndEarlyDisposeReleaseHeapWithoutInvalidatingOutput()
    {
        Write(true);
        QueryMetrics? metrics = null;
        var options = new EngineOptions(BatchSize: 5, MaxMemoryBytes: 64 * 1024);
        Assert.Throws<StateLimitException>(() => Read(Bind(true, false, true, options with { MaxMemoryBytes = 64 }, m => metrics = m)));
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        using var cancellation = new CancellationTokenSource();
        using var iterator = Bind(true, false, true, options, m => metrics = m).Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        int first = ((Int32Array)output.Column(0)).GetValue(0)!.Value;
        cancellation.Cancel();
        Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal($"payload-{first}-界", ((StringArray)output.Column(3)).GetString(0));
        using (var early = Bind(false, true, false, options, m => metrics = m).Read(default).GetEnumerator())
        {
            Assert.True(early.MoveNext());
            early.Current.Dispose();
        }
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
    }

    public void Dispose() => root.Delete(recursive: true);
}
