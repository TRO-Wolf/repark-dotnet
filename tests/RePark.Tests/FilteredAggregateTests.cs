using System.Buffers.Binary;
using System.Numerics;
using System.Reflection;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed class FilteredAggregateTests : IDisposable
{
    private static readonly Decimal128Type Amount = new(15, 2);
    private static readonly Type Ops = typeof(QueryEngine).Assembly.GetType("RePark.RelationalOps", true)!;
    private static readonly Func<JsonElement, Relation, JsonElement, EngineOptions, Relation?> TryFusion = Ops
        .GetMethod("TryFilteredAggregate", BindingFlags.Static | BindingFlags.NonPublic)!
        .CreateDelegate<Func<JsonElement, Relation, JsonElement, EngineOptions, Relation?>>();
    private static readonly Func<Relation, EngineOptions, CancellationToken, Action<QueryMetrics>?, IEnumerable<RecordBatch>> Execute =
        typeof(QueryEngine).Assembly.GetType("RePark.QueryResources", true)!
            .GetMethod("Execute", BindingFlags.Static | BindingFlags.NonPublic)!
            .CreateDelegate<Func<Relation, EngineOptions, CancellationToken, Action<QueryMetrics>?, IEnumerable<RecordBatch>>>();
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-filtered-aggregate-");
    private string ArrowPath => Path.Combine(root.FullName, "input.arrows");
    private string ParquetPath => Path.Combine(root.FullName, "input.parquet");

    [Theory]
    [InlineData("b - a")]
    [InlineData("a + b")]
    [InlineData("a * b")]
    [InlineData("b * b")]
    public void DirectDecimalOperandsPreserveOrderScaleAndNullsAcrossSelections(string expression)
    {
        var rate = new Decimal128Type(9, 4);
        var schema = new Schema([new Field("a", Amount, true), new Field("b", rate, true),
            new Field("gate", Int32Type.Default, false)], null);
        using var batch = new RecordBatch(schema, [Decimals(Amount, 11, i => i - 8, i => i != 5),
            Decimals(rate, 11, i => i * 17 - 3, i => i != 8),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, 11)).Build()], 11);
        Write(batch);
        string sql = $"SELECT sum({expression}) AS s, count({expression}) AS n FROM t WHERE gate >= 2";
        var options = new EngineOptions(BatchSize: 3);
        QueryMetrics? metrics = null;
        using var expected = Assert.Single(Bind(sql, options with { BatchDecimalExpressions = false },
            _ => { }).Read(default));
        var plan = Bind(sql, options, m => metrics = m);
        using var actual = Assert.Single(plan.Read(default));
        Equal(expected, actual);
        Assert.Equal(18, metrics!.BatchDecimalRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        using var repeated = Assert.Single(plan.Read(default));
        Equal(actual, repeated);
    }

    [Theory]
    [InlineData(1, true, true, false)]
    [InlineData(7, false, true, false)]
    [InlineData(1024, true, false, false)]
    [InlineData(7, true, true, true)]
    public void TpchQ6SelectedProductsCountsNullsAndSlicedBatchesMatchFallback(int batchSize,
        bool decimals, bool predicates, bool parquet)
    {
        const int length = 263;
        var schema = new Schema([new Field("price", Amount, true), new Field("discount", Amount, true),
            new Field("qty", Int32Type.Default, true), new Field("day", Date32Type.Default, true)], null);
        var quantity = new Int32Array.Builder();
        var day = new Date32Array.Builder();
        int selected = 0, present = 0;
        BigInteger priceSum = 0, productSum = 0;
        for (int i = 0; i < length; i++)
        {
            if (i % 11 == 0) quantity.AppendNull(); else quantity.Append(i % 31);
            if (i % 19 == 0) day.AppendNull(); else day.Append(new DateTime(i % 5 == 0 ? 1993 : 1994, 6, 1));
            if (i % 17 == 0 || i % 11 == 0 || i % 19 == 0 || i % 5 == 0 ||
                i % 11 is < 5 or > 7 || i % 31 >= 24) continue;
            selected++;
            if (i % 13 == 0) continue;
            present++;
            priceSum += (i - 130) * 12345;
            productSum += (BigInteger)((i - 130) * 12345) * (i % 11);
        }
        using var input = new RecordBatch(schema, [Decimals(Amount, length, i => (i - 130) * 12345, i => i % 13 != 0),
            Decimals(Amount, length, i => i % 11, i => i % 17 != 0), quantity.Build(), day.Build()], length);
        Write(input, parquet);
        const string sql = """
            SELECT count(*) AS n,count(price) AS p,count(discount) AS d,
                   sum(price) AS s,sum(price * discount) AS revenue,count(price * discount) AS products
            FROM t WHERE day >= DATE '1994-01-01' AND day < DATE '1995-01-01'
              AND discount >= 0.05BD AND discount <= 0.07BD AND qty < 24
            """;
        var options = new EngineOptions(BatchSize: batchSize)
            { BatchDecimalExpressions = decimals, BatchPredicates = predicates };
        QueryMetrics? counters = null;
        using var fused = Assert.Single(Bind(sql, options, m => counters = m, parquet).Read(default));
        using var ordinary = Assert.Single(Bind(sql, options with { FuseFilteredAggregate = false }, _ => { }, parquet).Read(default));
        Equal(ordinary, fused);
        Assert.Equal([selected, present, selected], Enumerable.Range(0, 3)
            .Select(i => (int)((Int64Array)fused.Column(i)).GetValue(0)!.Value).ToArray());
        Assert.Equal((Int128)priceSum, Coefficient((Decimal128Array)fused.Column(3)));
        Assert.Equal((Int128)productSum, Coefficient((Decimal128Array)fused.Column(4)));
        Assert.Equal(present, ((Int64Array)fused.Column(5)).GetValue(0));
        Assert.Equal(length, counters!.FusedAggregateInputRows);
        Assert.Equal(selected, counters.FusedAggregateSelectedRows);
        Assert.Equal(decimals ? selected * 2 : 0, counters.BatchDecimalRows);
        Assert.Equal(predicates ? length : 0, counters.BatchPredicateRows);
        Assert.True(counters.PeakMemoryBytes > 0);
        Assert.Equal(0, counters.CurrentMemoryBytes);
        Assert.Equal(0, counters.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EmptyAndAllNullSelectionsKeepOneGlobalResult(bool selectNulls)
    {
        var schema = new Schema([new Field("a", Amount, true), new Field("b", Amount, true),
            new Field("gate", Int32Type.Default, false)], null);
        using var batch = new RecordBatch(schema, [Decimals(Amount, 9, _ => 1, i => i % 2 != 0),
            Decimals(Amount, 9, _ => 3), new Int32Array.Builder().AppendRange(Enumerable.Range(0, 9)).Build()], 9);
        Write(batch);
        string predicate = selectNulls ? "gate = 0 OR gate = 2 OR gate = 4" : "gate < 0";
        QueryMetrics? counters = null;
        using var output = Assert.Single(Bind($"SELECT count(*) AS n,count(a) AS p,sum(a) AS s,sum(a*b) AS v FROM t WHERE {predicate}",
            new(BatchSize: 2), m => counters = m).Read(default));
        Assert.Equal(selectNulls ? 3 : 0, ((Int64Array)output.Column(0)).GetValue(0));
        Assert.Equal(0, ((Int64Array)output.Column(1)).GetValue(0));
        Assert.True(output.Column(2).IsNull(0));
        Assert.True(output.Column(3).IsNull(0));
        Assert.Equal(9, counters!.FusedAggregateInputRows);
        Assert.Equal(selectNulls ? 3 : 0, counters.FusedAggregateSelectedRows);
        Assert.Equal(0, counters.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(2)]
    [InlineData(100)]
    public void WidePrefixesCancelExactlyAndFinalPrecisionOverflowStillFails(int batchSize)
    {
        var wideType = new Decimal128Type(38, 2);
        Int128 wide = (Int128)BigInteger.Parse("90000000000000000000000000000000000000");
        Int128?[] values = [wide, wide, wide, -wide, -wide, -wide, null, -13, 7];
        var schema = new Schema([new Field("a", wideType, true)], null);
        using (var input = new RecordBatch(schema, [Decimals(wideType, values.Length,
            i => values[i] ?? 0, i => values[i].HasValue)], values.Length)) Write(input);
        QueryMetrics? counters = null;
        using var output = Assert.Single(Bind("SELECT count(a) AS n,sum(a) AS s,sum(a+0BD) AS e FROM t WHERE a IS NOT NULL",
            new(BatchSize: batchSize), m => counters = m).Read(default));
        Assert.Equal(8, ((Int64Array)output.Column(0)).GetValue(0));
        Assert.Equal((Int128)(-6), Coefficient((Decimal128Array)output.Column(1)));
        Assert.Equal((Int128)(-6), Coefficient((Decimal128Array)output.Column(2)));
        Assert.Equal(0, counters!.CurrentMemoryBytes);
        using (var input = new RecordBatch(schema, [Decimals(wideType, 2, _ => wide)], 2)) Write(input);
        Assert.Throws<OverflowException>(() => Bind("SELECT sum(a) AS s FROM t WHERE a IS NOT NULL",
            new(BatchSize: batchSize), m => counters = m).Read(default).ToList());
        Assert.Equal(0, counters.CurrentMemoryBytes);
        Assert.Equal(0, counters.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void WideProductIntermediatesAndRoundingMatchOrdinaryProjection(bool decimals)
    {
        var type = new Decimal128Type(38, 20);
        Int128 coefficient = (Int128)BigInteger.Pow(10, 30);
        var schema = new Schema([new Field("a", type, true), new Field("b", type, true)], null);
        using var input = new RecordBatch(schema, [Decimals(type, 5, i => i % 2 == 0 ? coefficient + 5 : -coefficient - 5),
            Decimals(type, 5, i => i == 4 ? 1 : coefficient + 12345)], 5);
        Write(input);
        const string sql = "SELECT sum(a*b) AS s,count(a*b) AS n FROM t WHERE a IS NOT NULL";
        QueryMetrics? counters = null;
        var options = new EngineOptions(BatchSize: 3) { BatchDecimalExpressions = decimals };
        using var ordinary = Assert.Single(Bind(sql, options with { FuseFilteredAggregate = false }, _ => { }).Read(default));
        using var fused = Assert.Single(Bind(sql, options, m => counters = m).Read(default));
        Equal(ordinary, fused);
        Assert.Equal(decimals ? 10 : 0, counters!.BatchDecimalRows);
        Assert.Equal(0, counters.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void MultipleArgumentsAndEagerNullableSubtreesPreserveFirstExpressionFailure(bool nullLeft)
    {
        var big = new Decimal128Type(38, 0);
        var small = new Decimal128Type(1, 0);
        var schema = new Schema([new Field("a", big, true), new Field("b", big, true),
            new Field("c", small, false), new Field("d", small, false)], null);
        Int128 wide = (Int128)BigInteger.Pow(10, 37);
        using var input = new RecordBatch(schema, [Decimals(big, 2, i => i == 0 ? 0 : wide, i => !nullLeft || i != 0),
            Decimals(big, 2, _ => 10), Decimals(small, 2, i => i == 0 ? 100 : 0), Decimals(small, 2, _ => 0)], 2);
        Write(input);
        foreach (string expressions in new[] { "sum(a*b) AS x,sum(c+d) AS y", "sum((a*b)+(c+d)) AS x" })
        {
            string sql = $"SELECT {expressions} FROM t WHERE b > 0BD";
            string? expected = null;
            foreach (var (fuse, decimals) in new[] { (false, false), (true, false), (true, true) })
            {
                QueryMetrics? counters = null;
                var exception = Assert.Throws<OverflowException>(() => Bind(sql,
                    new() { FuseFilteredAggregate = fuse, BatchDecimalExpressions = decimals }, m => counters = m)
                    .Read(default).ToList());
                expected ??= exception.Message;
                Assert.Equal(expected, exception.Message);
                Assert.Equal(0, counters!.CurrentMemoryBytes);
            }
        }
    }

    [Fact]
    public void RejectedRowsNeverEvaluateOverflowingProductsAndTinyBudgetsFallBack()
    {
        var type = new Decimal128Type(38, 0);
        var schema = new Schema([new Field("a", type, false), new Field("b", type, false),
            new Field("gate", Int32Type.Default, false)], null);
        using var input = new RecordBatch(schema, [Decimals(type, 3, i => i == 1 ? 2 : (Int128)BigInteger.Pow(10, 37)),
            Decimals(type, 3, _ => 10), new Int32Array.Builder().AppendRange([0, 1, 0]).Build()], 3);
        Write(input);
        QueryMetrics? counters = null;
        using var output = Assert.Single(Bind("SELECT sum(a*b) AS s FROM t WHERE gate = 1", new(), m => counters = m).Read(default));
        Assert.Equal((Int128)20, Coefficient((Decimal128Array)output.Column(0)));
        Assert.Equal(3, counters!.FusedAggregateInputRows);
        Assert.Equal(1, counters.FusedAggregateSelectedRows);
        using var count = Assert.Single(Bind("SELECT count(*) AS n FROM t WHERE gate = 1",
            new(MaxMemoryBytes: 512), m => counters = m).Read(default));
        Assert.Equal(1, ((Int64Array)count.Column(0)).GetValue(0));
        Assert.Equal(0, counters.FusedAggregateInputRows);
        Assert.Equal(0, counters.CurrentMemoryBytes);
    }

    [Fact]
    public void UnsupportedAggregatesFallBackAndPredicateBindingPrecedesMetricBinding()
    {
        var schema = new Schema([new Field("a", Amount, true), new Field("gate", Int32Type.Default, false),
            new Field("__filtered_arg_0", Amount, true)], null);
        using var input = new RecordBatch(schema, [Decimals(Amount, 3, i => i + 1),
            new Int32Array.Builder().AppendRange([0, 1, 0]).Build(), Decimals(Amount, 3, _ => 1)], 3);
        Write(input);
        foreach (string metrics in new[] { "sum(gate) AS s", "avg(a) AS a", "count(gate+1) AS n" })
        {
            QueryMetrics? counters = null;
            foreach (var batch in Bind($"SELECT {metrics} FROM t WHERE gate = 0", new(), m => counters = m).Read(default)) batch.Dispose();
            Assert.Equal(0, counters!.FusedAggregateInputRows);
        }
        using var output = Assert.Single(Bind("SELECT sum(a*__filtered_arg_0) AS s FROM t WHERE gate = 0", new(), _ => { }).Read(default));
        Assert.Equal((Int128)4, Coefficient((Decimal128Array)output.Column(0)));
        foreach (bool fuse in new[] { false, true })
        {
            var error = Assert.Throws<ArgumentException>(() => Bind("SELECT sum(missing_metric) AS s FROM t WHERE missing_predicate > 0",
                new() { FuseFilteredAggregate = fuse }, _ => { }));
            Assert.Contains("missing_predicate", error.Message);
            var conflictingArguments = JsonSerializer.Deserialize<JsonElement>("""
                {"op":"aggregate","keys":[],"metrics":[{"fn":"sum","name":"s","column":"missing_metric","expr":{"col":"a"}}],
                 "input":{"op":"filter","predicate":{"op":"eq","left":{"col":"gate"},"right":{"lit":0}},
                          "input":{"op":"scan","name":"t"}}}
                """);
            error = Assert.Throws<ArgumentException>(() => QueryEngine.Bind(conflictingArguments,
                new Dictionary<string, string> { ["t"] = ArrowPath }, new() { FuseFilteredAggregate = fuse }));
            Assert.Contains("either 'column' or 'expr'", error.Message);
        }
    }

    [Fact]
    public void CancellationReleasesSelectionAndStateAndDenseProductsAllocateNoValueArrays()
    {
        const int length = 100003;
        var schema = new Schema([new Field("a", Amount, false), new Field("b", Amount, false)], null);
        using var input = new RecordBatch(schema, [Decimals(Amount, length, i => i % 37), Decimals(Amount, length, _ => 6)], length);
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse("SELECT sum(a*b) AS s FROM t WHERE a >= 0BD"));
        while (plan.GetProperty("op").GetString() != "aggregate") plan = plan.GetProperty("input");
        var predicate = plan.GetProperty("input").GetProperty("predicate");
        var options = new EngineOptions(BatchSize: length);
        using var cancellation = new CancellationTokenSource();
        bool cancelAfterBatch = false;
        var source = new Relation(schema, Source);
        var fused = Assert.IsType<Relation>(TryFusion(plan, source, predicate, options));
        QueryMetrics? counters = null;
        void Drain(CancellationToken token = default)
        {
            foreach (var output in Execute(fused, options, token, m => counters = m)) output.Dispose();
        }
        Drain();
        Drain();
        long before = GC.GetAllocatedBytesForCurrentThread();
        Drain();
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        Assert.InRange(allocated, 0, 65536);
        Assert.Equal(length, counters!.BatchDecimalRows);
        Assert.Equal(0, counters.CurrentMemoryBytes);
        cancelAfterBatch = true;
        Assert.Throws<OperationCanceledException>(() => Drain(cancellation.Token));
        Assert.Equal(length, counters.FusedAggregateInputRows);
        Assert.Equal(0, counters.CurrentMemoryBytes);
        Assert.Equal(0, counters.CurrentSpillBytes);

        IEnumerable<RecordBatch> Source(CancellationToken token)
        {
            yield return new RecordBatch(schema, Enumerable.Range(0, 2).Select(i => ((Decimal128Array)input.Column(i)).Slice(0, length)), length);
            if (!cancelAfterBatch) yield break;
            cancellation.Cancel();
            token.ThrowIfCancellationRequested();
        }
    }

    private Relation Bind(string sql, EngineOptions options, Action<QueryMetrics> completed, bool parquet = false)
    {
        string json = JsonSerializer.Serialize(SqlPlanner.Parse(sql));
        if (parquet) json = json.Replace("\"op\":\"scan\"", "\"op\":\"parquet\"", StringComparison.Ordinal);
        return QueryEngine.Bind(JsonSerializer.Deserialize<JsonElement>(json),
            new Dictionary<string, string> { ["t"] = parquet ? ParquetPath : ArrowPath }, options, completed);
    }

    private void Write(RecordBatch batch, bool parquet = false)
    {
        if (parquet)
        {
            using var writer = new FileWriter(ParquetPath, batch.Schema);
            writer.WriteRecordBatch(batch, 31);
            return;
        }
        using var stream = File.Create(ArrowPath);
        using var arrow = new ArrowStreamWriter(stream, batch.Schema);
        arrow.WriteStart();
        arrow.WriteRecordBatch(batch);
        arrow.WriteEnd();
    }

    private static Decimal128Array Decimals(Decimal128Type type, int length, Func<int, Int128> coefficient,
        Func<int, bool>? present = null)
    {
        var values = new byte[length * 16];
        var validity = new ArrowBuffer.BitmapBuilder();
        int nulls = 0;
        for (int i = 0; i < length; i++)
        {
            bool valid = present?.Invoke(i) ?? true;
            BinaryPrimitives.WriteInt128LittleEndian(values.AsSpan(i * 16, 16), valid ? coefficient(i) : Int128.MaxValue);
            validity.Append(valid);
            if (!valid) nulls++;
        }
        return new(new ArrayData(type, length, nulls, 0, [validity.Build(), new ArrowBuffer(values)]));
    }

    private static Int128? Coefficient(Decimal128Array array) => array.IsNull(0) ? null :
        BinaryPrimitives.ReadInt128LittleEndian(array.GetBytes(0));

    private static void Equal(RecordBatch expected, RecordBatch actual)
    {
        Assert.Equal(expected.ColumnCount, actual.ColumnCount);
        for (int i = 0; i < expected.ColumnCount; i++)
        {
            Assert.Equal(expected.Schema[i].ToString(), actual.Schema[i].ToString());
            Assert.Equal(expected.Column(i).IsNull(0), actual.Column(i).IsNull(0));
            if (expected.Column(i) is Decimal128Array d) Assert.Equal(Coefficient(d), Coefficient((Decimal128Array)actual.Column(i)));
            else Assert.Equal(((Int64Array)expected.Column(i)).GetValue(0), ((Int64Array)actual.Column(i)).GetValue(0));
        }
    }

    public void Dispose() => root.Delete(recursive: true);
}
