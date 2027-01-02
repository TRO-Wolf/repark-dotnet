using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests : IDisposable
{
    private readonly string path = Path.GetTempFileName();
    private const string Sql = "SELECT a,b,SUM(v) AS s FROM t GROUP BY a,b";
    private static readonly Int128 Wide = Int128.Parse(new string('9', 38));

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void PairGroupsMatchOrdinaryStateAcrossSlicesAndWidePrefixes(bool firstWide, bool secondWide)
    {
        long first = firstWide ? long.MinValue : int.MinValue;
        long second = secondWide ? long.MaxValue : int.MaxValue;
        Write(firstWide, secondWide, [
            (first, second, Wide), (null, 0, 31), (0, null, 47), (first, second, Wide),
            (null, null, null), (0, 0, null), (first, second, -Wide), (0, null, 3),
            (0, 0, -3), (first, second, -Wide), (first, second, 1), (null, 0, null)
        ]);
        var options = new EngineOptions(BatchSize: 3);
        QueryMetrics? baseline = null, optimized = null;
        var ordinary = Bind(options with { BatchDecimalExpressions = false }, x => baseline = x);
        var typed = Bind(options, x => optimized = x);
        Assert.True(QueryEngine.SchemaMatches(ordinary.Schema, typed.Schema));
        var expected = Read(ordinary);
        Assert.Equal([$"{first}|{second}|1", "|0|31", "0||50", "||", "0|0|-3"], expected);
        Assert.Equal(expected, Read(typed));
        Assert.Equal(0, baseline!.PairDecimalGroupRows);
        Assert.Equal(12, optimized!.PairDecimalGroupRows);
        Assert.Equal(baseline.PeakMemoryBytes, optimized.PeakMemoryBytes);
        Assert.Equal(0, optimized.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void PairIndexGrowthKeepsChainsNullMasksAndFirstOccurrenceOrder(bool nullable)
    {
        const int count = 4097;
        var rows = new List<(long? A, long? B, Int128? Value)>();
        for (int pass = 0; pass < 3; pass++)
            for (int i = 0; i < count; i++)
            {
                int key = (i * 37 + pass) % count;
                long? a = nullable && key % 11 == 0 ? null : key;
                long? b = nullable && key % 17 == 0 ? null : -key;
                rows.Add((a, b, nullable && key % 19 == 0 ? null : pass + 1));
            }
        Write(true, false, rows.ToArray());
        int distinct = rows.Select(row => (row.A, row.B)).Distinct().Count();
        var options = new EngineOptions(BatchSize: 257, MaxStateRows: distinct);
        QueryMetrics? baseline = null, candidate = null;
        var ordinary = Bind(options with { BatchDecimalExpressions = false }, x => baseline = x);
        var typed = Bind(options, x => candidate = x);
        Assert.True(QueryEngine.SchemaMatches(ordinary.Schema, typed.Schema));
        var actual = Read(typed);
        Assert.Equal(distinct, actual.Count);
        Assert.Equal(Read(ordinary), actual);
        Assert.Equal(rows.Count, candidate!.PairDecimalGroupRows);
        Assert.Equal(baseline!.PeakMemoryBytes, candidate.PeakMemoryBytes);
        Assert.Equal(0, candidate.CurrentMemoryBytes);

        var tight = options with { MaxStateRows = distinct - 1 };
        Assert.Throws<StateLimitException>(() => Read(Bind(tight, x => candidate = x)));
        Assert.Equal(0, candidate.CurrentMemoryBytes);
    }

    [Fact]
    public void LimitsOverflowAndCancellationReleaseReservations()
    {
        Write(true, true, [(1, 2, Wide), (1, 2, 1), (1, 3, 4)]);
        foreach (bool typed in new[] { false, true })
        {
            var options = new EngineOptions { BatchDecimalExpressions = typed };
            QueryMetrics? metrics = null;
            Relation Plan(EngineOptions settings) => Bind(settings, x => metrics = x);
            Assert.Throws<StateLimitException>(() => Read(Plan(options with { MaxStateRows = 1 })));
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Throws<StateLimitException>(() => Read(Plan(options with { MaxMemoryBytes = 1 })));
            Assert.Equal(0, metrics.CurrentMemoryBytes);
            Assert.Throws<OverflowException>(() => Read(Plan(options)));
            Assert.Equal(0, metrics.CurrentMemoryBytes);
        }

        Write(true, false, [(2, 3, 8), (4, 5, 9)]);
        QueryMetrics? report = null;
        using var cancel = new CancellationTokenSource();
        using var reader = Bind(new(BatchSize: 1), x => report = x).Read(cancel.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var first = reader.Current;
        cancel.Cancel();
        Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        Assert.Equal(0, report!.CurrentMemoryBytes);
        Assert.Equal(2, ((Int64Array)first.Column(0)).GetValue(0));
    }

    private Relation Bind(EngineOptions options, Action<QueryMetrics> completed) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(Sql)),
            new Dictionary<string, string> { ["t"] = path }, options, completed);

    private static List<string> Read(Relation relation)
    {
        var result = new List<string>();
        foreach (var batch in relation.Read(default))
        {
            using (batch)
                for (int i = 0; i < batch.Length; i++)
                    result.Add(string.Join("|", batch.Arrays.Select(column => column switch
                    {
                        Int64Array a => a.GetValue(i)?.ToString(),
                        Int32Array a => a.GetValue(i)?.ToString(),
                        Decimal128Array a => DecimalMath.Read(a, i)?.ToString(),
                        _ => throw new InvalidOperationException()
                    })));
        }
        return result;
    }

    private void Write(bool firstWide, bool secondWide, (long? A, long? B, Int128? Value)[] rows)
    {
        static IArrowArray Keys(bool wide, IEnumerable<long?> keys)
        {
            if (wide)
            {
                var builder = new Int64Array.Builder();
                foreach (var key in keys) builder.Append(key);
                return builder.Build();
            }
            var ints = new Int32Array.Builder();
            foreach (var key in keys) ints.Append((int?)key);
            return ints.Build();
        }
        var a = Keys(firstWide, rows.Select(r => r.A));
        var b = Keys(secondWide, rows.Select(r => r.B));
        var type = new Decimal128Type(38, 2);
        var decimals = new Decimal128Array.Builder(type);
        foreach (var row in rows)
            if (row.Value is { } number) DecimalMath.Append(decimals, number);
            else decimals.AppendNull();
        var schema = new Schema([new Field("a", a.Data.DataType, true), new Field("b", b.Data.DataType, true),
            new Field("v", type, true)], null);
        using var batch = new RecordBatch(schema, [a, b, decimals.Build()], rows.Length);
        using var stream = File.Create(path);
        using var writer = new ArrowStreamWriter(stream, schema);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    public void Dispose() => File.Delete(path);
}
