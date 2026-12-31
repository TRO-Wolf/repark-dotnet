using System.Buffers.Binary;
using System.Numerics;
using System.Reflection;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class DecimalReductionTests : IDisposable
{
    private static readonly Decimal128Type AmountType = new(38, 2);
    private static readonly BigInteger Wide = BigInteger.Parse("90000000000000000000000000000000000000");
    private static readonly MethodInfo Reduce = typeof(QueryEngine).Assembly.GetType("RePark.DecimalReduction", true)!
        .GetMethod("Sum", BindingFlags.Static | BindingFlags.NonPublic)!;
    private static readonly MethodInfo ToBigInteger = Reduce.ReturnType.GetMethod("ToBigInteger", BindingFlags.Instance | BindingFlags.NonPublic)!;
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-decimal-reduction-");
    private string InputPath => Path.Combine(root.FullName, "input.arrows");

    private static BigInteger Sum(Decimal128Array array, int start, int end, BigInteger basis, CancellationToken ct = default)
    {
        BigInteger mask = (BigInteger.One << 128) - 1;
        Int128 low = unchecked((Int128)(UInt128)(basis & mask));
        long high = checked((long)(basis >> 128));
        try
        {
            object total = Reduce.Invoke(null, [array, start, end, low, high, ct])!;
            return (BigInteger)ToBigInteger.Invoke(total, null)!;
        }
        catch (TargetInvocationException ex) when (ex.InnerException is OperationCanceledException)
        {
            throw ex.InnerException;
        }
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(1, false)]
    [InlineData(7, false)]
    [InlineData(15, true)]
    [InlineData(17, false)]
    public void SlicedNullableRangesMatchExactScalarWithWideInitialTotals(int offset, bool allNull)
    {
        const int length = 8277;
        var random = new Random(4923);
        Int128?[] rows = Enumerable.Range(0, length).Select(i => allNull || i % 7 == 2 ? (Int128?)null :
            i % 31 == 0 ? (Int128)(i % 2 == 0 ? Wide : -Wide) : random.NextInt64(-1_000_000_000, 1_000_000_000)).ToArray();
        using var input = Array(rows, arbitraryNullPayload: true);
        using var sliced = (Decimal128Array)input.Slice(offset, length - offset);
        foreach (int end in new[] { 3, 4, 31, 32, 33, 63, 64, 65, 4095, 4096, 4097, length - offset })
            foreach (BigInteger basis in new[] { BigInteger.Zero, Wide * 1000, -Wide * 1000 })
            {
                BigInteger expected = basis;
                foreach (var value in rows.Skip(offset + 3).Take(end - 3))
                    if (value is { } coefficient) expected += coefficient;
                Assert.Equal(expected, Sum(sliced, 3, end, basis));
            }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DenseAndMaskedNarrowVectorsAndLateWideOutliersRemainExact(bool nullable)
    {
        Int128?[] rows = Enumerable.Range(0, 8197)
            .Select(i => nullable && i % 11 == 0 ? (Int128?)null : (Int128)(i % 37 - 18) * 100000).ToArray();
        foreach (int outlier in new[] { -1, 0, 1, 32, 4095, 4096, 8195 })
        {
            var changed = (Int128?[])rows.Clone();
            if (outlier >= 0) changed[outlier] = (Int128)Wide;
            using var input = Array(changed, arbitraryNullPayload: true);
            BigInteger expected = changed.Aggregate(BigInteger.Zero, (s, v) => s + (BigInteger)(v ?? 0));
            Assert.Equal(expected, Sum(input, 0, input.Length, 0));
        }
    }

    [Fact]
    public void KernelDoesNotAllocatePerValueAndObservesCancellation()
    {
        using var small = Array(Enumerable.Repeat<Int128?>((Int128)Wide, 8197).ToArray());
        using var large = Array(Enumerable.Repeat<Int128?>((Int128)Wide, 100003).ToArray());
        Sum(small, 0, small.Length, 0);
        Sum(large, 0, large.Length, 0);
        long allocated = ThreadAllocation.Least(() =>
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            var actual = Sum(large, 0, large.Length, 0);
            long bytes = GC.GetAllocatedBytesForCurrentThread() - before;
            Assert.Equal(Wide * large.Length, actual);
            return bytes;
        });
        Assert.InRange(allocated, 0, 4096);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        Assert.Throws<OperationCanceledException>(() => Sum(large, 0, large.Length, 0, cancellation.Token));
    }

    [Theory]
    [InlineData(false, 127)]
    [InlineData(false, 4099)]
    [InlineData(true, 127)]
    public void GlobalAndGroupedRunsPreserveWideCancellationNullsAndAverageRounding(bool ordered, int batchSize)
    {
        Int128?[] pattern = [(Int128)Wide, (Int128)Wide, (Int128)Wide, -(Int128)Wide,
            -(Int128)Wide, -(Int128)Wide, 7, null, -13];
        var rows = Enumerable.Range(0, 9000).Select(i =>
            (Key: i < 4500 ? 1 : i < 8991 ? 2 : 3, Amount: i >= 8991 ? null : pattern[i % pattern.Length])).ToArray();
        Write(rows);
        QueryMetrics? counters = null;
        Relation Bind(string sql) => QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = InputPath },
            new EngineOptions(BatchSize: batchSize, SpillDirectory: ordered ? Path.Combine(root.FullName, "spill") : null),
            m => counters = m);
        var actual = new Dictionary<int, (long Count, Int128? Sum, Int128? Average)>();
        foreach (var batch in Bind("SELECT k,count(amount) AS n,sum(amount) AS s,avg(amount) AS a FROM t GROUP BY k").Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    actual.Add(((Int32Array)batch.Column(0)).GetValue(row)!.Value, Read(batch, row, 1));
        foreach (var group in rows.GroupBy(r => r.Key)) Assert.Equal(Expected(group.Select(r => r.Amount)), actual[group.Key]);
        Assert.Equal(0, counters!.CurrentMemoryBytes);
        Assert.Equal(0, counters.CurrentSpillBytes);
        using var global = Assert.Single(Bind("SELECT count(amount) AS n,sum(amount) AS s,avg(amount) AS a FROM t").Read(default));
        Assert.Equal(Expected(rows.Select(r => r.Amount)), Read(global, 0, 0));
        Assert.Equal(0, counters!.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(8)]
    [InlineData(9)]
    public void SmallDecimalBatchesCarryAHighLimbAcrossNullsAndOppositeSigns(int batchSize)
    {
        Int128 large = (Int128)Wide;
        Int128?[] amounts = [large, null, large, 17, null, null, -3, large,
            null, -large, 7, -large, null, -large, 2, null, -11];
        Write(amounts.Select(value => (1, value)).ToArray());
        QueryMetrics? counters = null;
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(
            "SELECT count(amount) AS n,sum(amount) AS s,avg(amount) AS a FROM t")),
            new Dictionary<string, string> { ["t"] = InputPath }, new EngineOptions(BatchSize: batchSize),
            m => counters = m);
        using var result = Assert.Single(relation.Read(default));
        Assert.Equal(Expected(amounts), Read(result, 0, 0));
        Assert.Equal(0, counters!.CurrentMemoryBytes);
        Assert.Equal(0, counters.CurrentSpillBytes);
    }

    [Fact]
    public void ScalarGroupsAndMaskedSplitsKeepWideTotalsIndependent()
    {
        // Both masks start with a wide total, then split and independently cross
        // the Int128 boundary in both directions before returning to small sums.
        (int Key, Int128? Amount, int Mask)[] rows = [
            (1, (Int128)Wide, 3), (1, (Int128)Wide, 3),
            (1, (Int128)Wide, 1), (1, -(Int128)Wide, 2),
            (1, -(Int128)Wide, 3), (1, -(Int128)Wide, 3),
            (1, -(Int128)Wide, 1), (1, (Int128)Wide, 2), (1, 100, 1), (1, 200, 2)];
        Write(rows.Select(r => (r.Key, r.Amount)).ToArray(), rows.Select(r => r.Mask).ToArray());
        const string plan = """
            {"op":"maskedAggregate","input":{"op":"scan","name":"t"},"key":"k","mask":"mask",
             "labelColumn":"label","labels":["a","b"],"metrics":[
               {"fn":"count","column":"amount","name":"n"},
               {"fn":"sum","column":"amount","name":"s"},
               {"fn":"avg","column":"amount","name":"a"}]}
            """;
        var relation = QueryEngine.Bind(JsonSerializer.Deserialize<JsonElement>(plan),
            new Dictionary<string, string> { ["t"] = InputPath }, new EngineOptions(BatchSize: 3));
        var actual = new Dictionary<string, (long Count, Int128? Sum, Int128? Average)>();
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    actual.Add(((StringArray)batch.Column(1)).GetString(row), Read(batch, row, 2));
        for (int bit = 0; bit < 2; bit++)
            Assert.Equal(Expected(rows.Where(r => (r.Mask & (1 << bit)) != 0).Select(r => r.Amount)), actual[bit == 0 ? "a" : "b"]);

        // Alternating keys force Accumulator.Add rather than contiguous AddRange.
        var scalar = Enumerable.Range(0, 18).Select(i => (Key: i % 2,
            Amount: (Int128?)(i < 6 ? (Int128)Wide : i < 12 ? -(Int128)Wide : 3))).ToArray();
        Write(scalar);
        relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(
            "SELECT k,count(amount) AS n,sum(amount) AS s,avg(amount) AS a FROM t GROUP BY k")),
            new Dictionary<string, string> { ["t"] = InputPath }, new EngineOptions(BatchSize: 5));
        foreach (var batch in relation.Read(default))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                {
                    int key = ((Int32Array)batch.Column(0)).GetValue(row)!.Value;
                    Assert.Equal(Expected(scalar.Where(r => r.Key == key).Select(r => r.Amount)), Read(batch, row, 1));
                }
    }

    [Theory]
    [InlineData("sum")]
    [InlineData("avg")]
    public void FinalPrecisionOverflowStillFailsAndReleasesResources(string aggregate)
    {
        Write([(1, (Int128)Wide), (1, (Int128)Wide)]);
        QueryMetrics? counters = null;
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse($"SELECT {aggregate}(amount) AS s FROM t")),
            new Dictionary<string, string> { ["t"] = InputPath }, new EngineOptions(), m => counters = m);
        Assert.Throws<OverflowException>(() => relation.Read(default).ToList());
        Assert.Equal(0, counters!.CurrentMemoryBytes);
        Assert.Equal(0, counters.CurrentSpillBytes);
    }

    private static (long Count, Int128? Sum, Int128? Average) Expected(IEnumerable<Int128?> source)
    {
        var rows = source.Where(v => v.HasValue).Select(v => v!.Value).ToArray();
        if (rows.Length == 0) return (0, null, null);
        BigInteger sum = rows.Aggregate(BigInteger.Zero, (s, v) => s + v);
        BigInteger average = BigInteger.DivRem(sum * 10000, rows.Length, out BigInteger remainder);
        if (BigInteger.Abs(remainder) * 2 >= rows.Length) average += remainder.Sign;
        return (rows.Length, (Int128)sum, (Int128)average);
    }

    private static (long Count, Int128? Sum, Int128? Average) Read(RecordBatch batch, int row, int start) =>
        (((Int64Array)batch.Column(start)).GetValue(row)!.Value,
            Coefficient((Decimal128Array)batch.Column(start + 1), row), Coefficient((Decimal128Array)batch.Column(start + 2), row));

    private static Int128? Coefficient(Decimal128Array array, int row) => array.IsNull(row)
        ? null : BinaryPrimitives.ReadInt128LittleEndian(array.GetBytes(row));

    private static Decimal128Array Array(Int128?[] rows, bool arbitraryNullPayload = false)
    {
        var values = new ArrowBuffer.Builder<byte>();
        var validity = new ArrowBuffer.BitmapBuilder();
        Span<byte> bytes = stackalloc byte[16];
        foreach (var row in rows)
        {
            BinaryPrimitives.WriteInt128LittleEndian(bytes, row ?? (arbitraryNullPayload ? Int128.MinValue : 0));
            values.Append(bytes);
            validity.Append(row.HasValue);
        }
        return new Decimal128Array(new ArrayData(AmountType, rows.Length, rows.Count(v => !v.HasValue), 0,
            [validity.Build(), values.Build()]));
    }

    private void Write((int Key, Int128? Amount)[] rows, int[]? masks = null)
    {
        var schema = new Schema([new Field("k", Int32Type.Default, false), new Field("amount", AmountType, true),
            new Field("mask", Int32Type.Default, false)], null);
        using var file = File.Create(InputPath);
        using var writer = new ArrowStreamWriter(file, schema);
        writer.WriteStart();
        int position = 0;
        foreach (var chunk in rows.Chunk(2073))
        {
            using var batch = new RecordBatch(schema, [new Int32Array.Builder().AppendRange(chunk.Select(r => r.Key)).Build(),
                Array(chunk.Select(r => r.Amount).ToArray()),
                new Int32Array.Builder().AppendRange(masks is null ? Enumerable.Repeat(3, chunk.Length) : masks.Skip(position).Take(chunk.Length)).Build()], chunk.Length);
            writer.WriteRecordBatch(batch);
            position += chunk.Length;
        }
        writer.WriteEnd();
    }

    public void Dispose() => root.Delete(recursive: true);
}
