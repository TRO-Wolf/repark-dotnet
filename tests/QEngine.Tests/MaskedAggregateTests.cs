using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class MaskedAggregateTests : IDisposable
{
    private static readonly Decimal128Type AmountType = new(18, 2);
    private static readonly Schema InputSchema = new([
        new Field("key", Int32Type.Default, false), new Field("members", Int32Type.Default, false),
        new Field("subset", Int32Type.Default, false), new Field("flag", BooleanType.Default, false),
        new Field("value", DoubleType.Default, true), new Field("order", Int64Type.Default, true),
        new Field("amount", AmountType, true)
    ], null);
    private const string Plan = """
        {"op":"maskedAggregate","input":{"op":"scan","name":"t"},
         "key":"key","mask":"members","subsetMask":"subset","flag":"flag",
         "labelColumn":"label","labels":["a","b","c"],"metrics":[
           {"fn":"count","name":"n"},
           {"fn":"count","name":"selected","subsetValue":true,"flagValue":false},
           {"fn":"min_by","name":"first","column":"value","orderBy":"order"},
           {"fn":"max_by","name":"last","column":"value","orderBy":"order"},
           {"fn":"min","name":"low","column":"value"},
           {"fn":"max","name":"high","column":"value","subsetValue":false},
           {"fn":"sum","name":"sum","column":"amount","flagValue":true}
         ]}
        """;

    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-masked-aggregate-");
    private string InputPath => Path.Combine(root.FullName, "input.arrows");

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(1024)]
    public void SharedStatesSplitWithoutDuplicatingRowsOrChangingMetricSemantics(int batchSize)
    {
        Write([
            (10, 7, 0, false, null, 3, 1.10m),
            (10, 7, 0, true, double.NaN, 3, 2.20m),
            (10, 5, 4, true, 25, 5, 3.30m),
            (10, 6, 2, false, 30, 5, 4.40m),
            (10, 4, 0, true, -18, null, 5.50m),
            (20, 3, 3, true, 42, 9, -1.20m),
            (20, 7, 0, true, 50, 10, null),
            (30, 0, 0, false, null, null, null)
        ], split: 4);
        QueryMetrics? counters = null;
        var rows = Read(Bind(new(BatchSize: batchSize), m => counters = m), batchSize);
        Assert.Equal(new Dictionary<(int, string), Result>
        {
            [(10, "a")] = new(3, 0, null, 25, 25, double.NaN, 5.50m),
            [(10, "b")] = new(3, 1, null, 30, 30, double.NaN, 2.20m),
            [(10, "c")] = new(5, 0, null, 25, -18, double.NaN, 11.00m),
            [(20, "a")] = new(2, 0, 42, 50, 42, 50, -1.20m),
            [(20, "b")] = new(2, 0, 42, 50, 42, 50, -1.20m),
            [(20, "c")] = new(1, 0, 50, 50, 50, 50, null),
        }.OrderBy(row => row.Key), rows.OrderBy(row => row.Key));
        Assert.NotNull(counters);
        Assert.Equal(1, counters.ArrowScans);
        Assert.Equal(8, counters.ArrowRowsRead);
        Assert.Equal(2, counters.ArrowBatchesRead);
        Assert.True(counters.PeakMemoryBytes > 0);
        Assert.Equal(0, counters.CurrentMemoryBytes);
        Assert.Equal(0, counters.CurrentSpillBytes);
    }

    [Fact]
    public void RejectsUnsortedKeysAndInvalidMasksAndReleasesStateOnLimitsOrCancellation()
    {
        QueryMetrics? counters = null;
        Action<QueryMetrics> capture = metrics => counters = metrics;
        Write([(2, 7, 0, false, 1, 1, null), (1, 7, 0, false, 2, 2, null)], split: 1);
        Assert.Throws<ArgumentException>(() => Read(Bind(new(BatchSize: 1), capture), 1));
        Assert.Equal(0, counters!.CurrentMemoryBytes);

        Write([(1, 7, 0, true, 1, 1, null), (1, 5, 2, false, 2, 2, null)], split: 1);
        Assert.Throws<ArgumentException>(() => Read(Bind(new(), capture), 8192));
        Assert.Equal(0, counters!.CurrentMemoryBytes);

        Write([(1, 7, 0, false, 1, 1, null), (1, 5, 4, false, 2, 2, null),
            (2, 7, 0, false, 3, 3, null)], split: 2);
        Assert.Throws<StateLimitException>(() => Read(Bind(new(MaxMemoryBytes: 256), capture), 8192));
        Assert.Equal(0, counters!.CurrentMemoryBytes);
        Assert.Throws<StateLimitException>(() => Read(Bind(new(MaxStateRows: 2), capture), 8192));
        Assert.Equal(0, counters!.CurrentMemoryBytes);

        using var cancellation = new CancellationTokenSource();
        using var enumerator = Bind(new(BatchSize: 1), capture).Read(cancellation.Token).GetEnumerator();
        Assert.True(enumerator.MoveNext());
        enumerator.Current.Dispose();
        cancellation.Cancel();
        Assert.Throws<OperationCanceledException>(() => enumerator.MoveNext());
        Assert.Equal(0, counters!.CurrentMemoryBytes);
    }

    private Relation Bind(EngineOptions options, Action<QueryMetrics> completed)
    {
        using var plan = JsonDocument.Parse(Plan);
        return QueryEngine.Bind(plan.RootElement, new Dictionary<string, string> { ["t"] = InputPath }, options, completed);
    }

    private readonly record struct Result(long Count, long Selected, double? First, double? Last, double? Low,
        double? High, decimal? Sum);

    private static Dictionary<(int, string), Result> Read(Relation relation, int batchSize)
    {
        var output = new Dictionary<(int, string), Result>();
        foreach (var batch in relation.Read(default))
        {
            using (batch)
            {
                Assert.InRange(batch.Length, 1, batchSize);
                for (int row = 0; row < batch.Length; row++)
                {
                    var key = (((Int32Array)batch.Column(0)).GetValue(row)!.Value,
                        ((StringArray)batch.Column(1)).GetString(row));
                    output.Add(key, new Result(((Int64Array)batch.Column(2)).GetValue(row)!.Value,
                        ((Int64Array)batch.Column(3)).GetValue(row)!.Value, ((DoubleArray)batch.Column(4)).GetValue(row),
                        ((DoubleArray)batch.Column(5)).GetValue(row), ((DoubleArray)batch.Column(6)).GetValue(row),
                        ((DoubleArray)batch.Column(7)).GetValue(row), ((Decimal128Array)batch.Column(8)).GetValue(row)));
                }
            }
        }
        return output;
    }

    private void Write((int Key, int Members, int Subset, bool Flag, double? Value, long? Order, decimal? Amount)[] rows,
        int split)
    {
        using var file = File.Create(InputPath);
        using var writer = new ArrowStreamWriter(file, InputSchema);
        writer.WriteStart();
        foreach (var chunk in rows.Chunk(split))
        {
            var values = new DoubleArray.Builder();
            var orders = new Int64Array.Builder();
            var amounts = new Decimal128Array.Builder(AmountType);
            foreach (var row in chunk)
            {
                if (row.Value is { } value) values.Append(value); else values.AppendNull();
                if (row.Order is { } order) orders.Append(order); else orders.AppendNull();
                if (row.Amount is { } amount) amounts.Append(amount); else amounts.AppendNull();
            }
            using var batch = new RecordBatch(InputSchema, [
                new Int32Array.Builder().AppendRange(chunk.Select(row => row.Key)).Build(),
                new Int32Array.Builder().AppendRange(chunk.Select(row => row.Members)).Build(),
                new Int32Array.Builder().AppendRange(chunk.Select(row => row.Subset)).Build(),
                new BooleanArray.Builder().AppendRange(chunk.Select(row => row.Flag)).Build(),
                values.Build(), orders.Build(), amounts.Build()
            ], chunk.Length);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    public void Dispose() => root.Delete(recursive: true);
}
