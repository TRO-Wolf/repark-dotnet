using System.Buffers.Binary;
using System.Numerics;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class MultiDecimalAggregateTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-multi-decimal-");
    private string InputPath => Path.Combine(root.FullName, "input.arrows");
    private const string Metrics = "count(*) AS n,count(a) AS na,sum(a) AS sa,avg(a) AS aa,sum(a) AS sa2," +
        "avg(a) AS aa2,sum(b) AS sb,avg(b) AS ab,count(b) AS nb";

    [Theory]
    [InlineData(false, false, 31, 0)]
    [InlineData(false, false, 8192, 20)]
    [InlineData(true, false, 31, 2)]
    [InlineData(true, true, 31, 20)]
    [InlineData(true, true, 8192, 0)]
    public void SharedTotalsPreserveScalesNullsSlicedBatchesAndGroupOrder(bool grouped, bool spill,
        int batchSize, int scale)
    {
        var type = new Decimal128Type(28, scale);
        var rows = Enumerable.Range(0, 1337).Select(i =>
            (Key: i / 223, A: i / 223 == 5 || i % 11 == 3 ? (Int128?)null : (i % 43 - 21) * 731,
                B: i % 7 == 2 ? (Int128?)null : (i % 31 - 15) * 9)).ToArray();
        Write(type, rows);
        string sql = grouped ? $"SELECT k,{Metrics} FROM t GROUP BY k" : $"SELECT {Metrics} FROM t";
        var options = new EngineOptions(BatchSize: batchSize,
            SpillDirectory: spill ? Path.Combine(root.FullName, "spill") : null);
        var expected = Read(Bind(sql, options with { FuseMultiAggregate = false }));
        QueryMetrics? counters = null;
        Assert.Equal(expected, Read(Bind(sql, options, m => counters = m)));
        Assert.True(counters!.MultiAggregateRows > 0);
        Assert.Equal(counters.MultiAggregateRows * 9, counters.MultiAggregateMetricUpdates);
        Assert.Equal(0, counters.CurrentMemoryBytes);
        Assert.Equal(0, counters.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void WideInitialTotalsAndWithinBatchCancellationStayExact(bool grouped)
    {
        Int128 wide = (Int128)BigInteger.Parse("90000000000000000000000000000000000000");
        // The first two batches widen every live accumulator; later batches
        // return it to inline storage before the next cycle begins.
        Int128?[] pattern = [wide, wide, wide, -wide, -wide, -wide, null, 7, -13];
        var rows = Enumerable.Range(0, 1152).Select(i =>
            (Key: i / 576, A: pattern[i % pattern.Length], B: pattern[i % pattern.Length])).ToArray();
        Write(new(38, 2), rows, frameSize: 32);
        string sql = grouped ? $"SELECT k,{Metrics} FROM t GROUP BY k" : $"SELECT {Metrics} FROM t";
        var options = new EngineOptions(BatchSize: 8);
        QueryMetrics? counters = null;
        Assert.Equal(Read(Bind(sql, options with { FuseMultiAggregate = false })),
            Read(Bind(sql, options, m => counters = m)));
        Assert.True(counters!.MultiAggregateRows > 0);
        Assert.Equal(0, counters.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData("sum")]
    [InlineData("avg")]
    public void FinalPrecisionOverflowAndCancellationReleaseSummaryScratch(string function)
    {
        Int128 wide = (Int128)BigInteger.Parse("90000000000000000000000000000000000000");
        Write(new(38, 2), Enumerable.Range(0, 32).Select(_ => (0, (Int128?)wide, (Int128?)wide)).ToArray());
        string sql = $"SELECT {function}(a) AS a,{function}(a) AS a2,count(a) AS n FROM t";
        foreach (bool enabled in new[] { false, true })
        {
            QueryMetrics? counters = null;
            var query = Bind(sql, new() { FuseMultiAggregate = enabled }, m => counters = m);
            Assert.Throws<OverflowException>(() => Read(query));
            Assert.Equal(0, counters!.CurrentMemoryBytes);
            Assert.Equal(0, counters.CurrentSpillBytes);
            using var cancel = new CancellationTokenSource();
            cancel.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => Read(query, cancel.Token));
            Assert.Equal(0, counters.CurrentMemoryBytes);
        }
    }

    [Theory]
    [InlineData("single")]
    [InlineData("sum-count")]
    [InlineData("short")]
    [InlineData("mixed")]
    [InlineData("ordered")]
    [InlineData("low-memory")]
    [InlineData("limit")]
    public void IneligibleMetricsAndSmallBudgetsKeepOriginalReducers(string mode)
    {
        Write(new(15, 2), Enumerable.Range(0, 173)
            .Select(i => (i % 3, (Int128?)(i - 86), (Int128?)(i * 17))).ToArray());
        string sql = mode switch
        {
            "single" => "SELECT sum(a) AS a,sum(b) AS b FROM t",
            "sum-count" => "SELECT sum(a) AS a,count(a) AS n,count(*) AS all_rows FROM t",
            "short" => $"SELECT k,{Metrics} FROM t GROUP BY k",
            "mixed" => "SELECT sum(a) AS a,avg(a) AS a2,sum(k) AS k FROM t",
            "ordered" => "SELECT sum(a) AS a,avg(a) AS a2,min_by(b,k) AS b FROM t",
            "limit" => "SELECT " + string.Join(",", Enumerable.Range(0, 129).Select(i => $"sum(a) AS a{i}")) + " FROM t",
            _ => $"SELECT {Metrics} FROM t"
        };
        var options = new EngineOptions(BatchSize: 31);
        QueryMetrics? reference = null;
        var expected = Read(Bind(sql, options with { FuseMultiAggregate = false }, m => reference = m));
        if (mode == "low-memory") options = options with { MaxMemoryBytes = reference!.PeakMemoryBytes };
        QueryMetrics? counters = null;
        Assert.Equal(expected, Read(Bind(sql, options, m => counters = m)));
        Assert.Equal(0, counters!.MultiAggregateRows);
        Assert.Equal(0, counters.CurrentMemoryBytes);
    }

    private Relation Bind(string sql, EngineOptions options, Action<QueryMetrics>? completed = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = InputPath }, options, completed);

    private static string[] Read(Relation input, CancellationToken token = default)
    {
        var result = new List<string>();
        foreach (var batch in input.Read(token))
            using (batch)
                for (int row = 0; row < batch.Length; row++)
                    result.Add(string.Join("|", Enumerable.Range(0, batch.ColumnCount).Select(column =>
                        batch.Column(column) switch
                        {
                            Decimal128Array a => a.IsNull(row) ? "null" : BinaryPrimitives.ReadInt128LittleEndian(a.GetBytes(row)).ToString(),
                            Int32Array a => a.GetValue(row)?.ToString(),
                            Int64Array a => a.GetValue(row)?.ToString(),
                            _ => throw new InvalidOperationException()
                        })));
        return result.ToArray();
    }

    private void Write(Decimal128Type type, (int Key, Int128? A, Int128? B)[] rows, int frameSize = 97)
    {
        var schema = new Schema([new Field("k", Int32Type.Default, false), new Field("a", type, true),
            new Field("b", type, true)], null);
        using var stream = File.Create(InputPath);
        using var writer = new ArrowStreamWriter(stream, schema);
        writer.WriteStart();
        foreach (var frame in rows.Chunk(frameSize))
        {
            Decimal128Array Decimal(bool second)
            {
                var values = new byte[frame.Length * 16];
                var bitmap = new ArrowBuffer.BitmapBuilder();
                int nulls = 0;
                for (int i = 0; i < frame.Length; i++)
                {
                    var value = second ? frame[i].B : frame[i].A;
                    BinaryPrimitives.WriteInt128LittleEndian(values.AsSpan(i * 16, 16), value ?? Int128.MinValue);
                    bitmap.Append(value.HasValue);
                    if (!value.HasValue) nulls++;
                }
                return new(new ArrayData(type, frame.Length, nulls, 0, [bitmap.Build(), new ArrowBuffer(values)]));
            }
            using var batch = new RecordBatch(schema, [new Int32Array.Builder().AppendRange(frame.Select(r => r.Key)).Build(),
                Decimal(false), Decimal(true)], frame.Length);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    public void Dispose() => root.Delete(recursive: true);
}
