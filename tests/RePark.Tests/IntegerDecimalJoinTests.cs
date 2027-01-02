using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;
using Xunit.Abstractions;

namespace RePark.Tests;

public sealed class IntegerDecimalJoinTests(ITestOutputHelper output) : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-decimal-pair-");
    private static readonly Decimal128Type DecimalType = new(38, 6);

    private void Write(string name, bool wide, long?[] integers, Int128?[] decimals, bool parquet = false)
    {
        var narrow = new Int32Array.Builder();
        var full = new Int64Array.Builder();
        var coefficient = new Decimal128Array.Builder(DecimalType);
        Span<byte> bytes = stackalloc byte[16];
        for (int i = 0; i < integers.Length; i++)
        {
            if (integers[i] is { } value)
            {
                if (wide) full.Append(value); else narrow.Append(checked((int)value));
            }
            else if (wide) full.AppendNull(); else narrow.AppendNull();
            if (decimals[i] is { } raw)
            {
                BinaryPrimitives.WriteInt128LittleEndian(bytes, raw);
                coefficient.Append(bytes);
            }
            else coefficient.AppendNull();
        }
        IArrowArray integer = wide ? full.Build() : narrow.Build();
        var schema = new Schema([new Field("i", integer.Data.DataType, true),
            new Field("d", DecimalType, true), new Field(name + "_id", Int32Type.Default, false)], null);
        using var stream = File.Create(Path.Combine(root.FullName, name + ".arrows"));
        using var writer = new ArrowStreamWriter(stream, schema);
        using var batch = new RecordBatch(schema, [integer, coefficient.Build(),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, integers.Length)).Build()], integers.Length);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
        if (parquet)
        {
            using var parquetWriter = new ParquetSharp.Arrow.FileWriter(Path.Combine(root.FullName, name + ".parquet"), schema);
            parquetWriter.WriteRecordBatch(batch);
        }
    }

    private Relation Bind(bool enabled, bool reverse, string how, int batchSize, Action<QueryMetrics> completed, bool parquet = false) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(new
        {
            op = "join", how, keys = reverse ? new[] { "d", "i" } : new[] { "i", "d" },
            left = new { op = parquet ? "parquet" : "scan", name = "left" },
            right = new { op = parquet ? "parquet" : "scan", name = "right" }
        }), new Dictionary<string, string>
        {
            ["left"] = Path.Combine(root.FullName, parquet ? "left.parquet" : "left.arrows"),
            ["right"] = Path.Combine(root.FullName, parquet ? "right.parquet" : "right.arrows")
        }, new EngineOptions(BatchSize: batchSize, MaxMemoryBytes: 32 * 1024 * 1024)
        { BatchJoinProbe = enabled, JoinStrategy = parquet ? JoinStrategy.Auto : JoinStrategy.BuildRight, ReorderJoins = false }, completed);

    private static List<string> Snapshot(Relation relation)
    {
        // Access retained outputs after the join has disposed its build state.
        var batches = relation.Read(default).ToList();
        try
        {
            return batches.SelectMany(batch => Enumerable.Range(0, batch.Length).Select(row =>
                string.Join("|", batch.Arrays.Select(array => array switch
                {
                    Int32Array a => a.GetValue(row)?.ToString() ?? "null",
                    Int64Array a => a.GetValue(row)?.ToString() ?? "null",
                    Decimal128Array a => a.IsNull(row) ? "null" : BinaryPrimitives.ReadInt128LittleEndian(a.GetBytes(row)).ToString(),
                    _ => throw new InvalidOperationException()
                })))).ToList();
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    [Theory]
    [InlineData(false, false, "inner")]
    [InlineData(false, true, "inner")]
    [InlineData(true, false, "inner")]
    [InlineData(true, true, "inner")]
    [InlineData(false, false, "left")]
    [InlineData(false, true, "left")]
    [InlineData(true, false, "left")]
    [InlineData(true, true, "left")]
    public void TypedPairsMatchGenericWithNullsDuplicatesSignedBoundsAndSlices(bool wide, bool reverse, string how)
    {
        long min = wide ? long.MinValue : int.MinValue, max = wide ? long.MaxValue : int.MaxValue;
        Int128 high = Int128.Parse("99999999999999999999999999999999999999");
        Write("left", wide, [7, null, min, max, 7, 7, -1, 0, 7, min, max, 8],
            [12, 12, high, -high, 12, null, -12, 0, 13, high, -high, 14]);
        Write("right", wide, [7, 7, min, max, null, 7, -1, 0, 10],
            [12, 12, high, -high, 12, null, -12, 0, 15]);
        var expected = Snapshot(Bind(false, reverse, how, 3, _ => { }));
        QueryMetrics? metrics = null;
        var actual = Snapshot(Bind(true, reverse, how, 3, m => metrics = m));
        Assert.NotEmpty(expected);
        Assert.Equal(expected, actual);
        Assert.Equal(how == "inner" ? 10 : 14, actual.Count);
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.InRange(metrics.PeakMemoryBytes, 1, 32 * 1024 * 1024);
    }

    [Fact]
    public void TypedBuildAvoidsPerKeyObjects()
    {
        const int count = 16000;
        Write("left", true, [-1], [1]);
        Write("right", true, Enumerable.Range(0, count).Select(i => (long?)i).ToArray(),
            Enumerable.Range(0, count).Select(i => (Int128?)i).ToArray());
        var generic = Bind(false, false, "inner", 1024, _ => { });
        var typed = Bind(true, false, "inner", 1024, _ => { });
        static long Measure(Relation relation)
        {
            long start = GC.GetAllocatedBytesForCurrentThread();
            foreach (var batch in relation.Read(default)) batch.Dispose();
            return GC.GetAllocatedBytesForCurrentThread() - start;
        }
        Measure(generic);
        Measure(typed);
        long genericBytes = Measure(generic), typedBytes = Measure(typed);
        output.WriteLine($"Generic build: {genericBytes}; typed build: {typedBytes} allocated bytes.");
        Assert.True(typedBytes + count * 48 < genericBytes);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void SwappedBuildPreservesLogicalColumnsAndDuplicateOrder(bool wide, bool reverse)
    {
        Write("left", wide, [7, null, 7], [12, 12, 12], parquet: true);
        Write("right", wide, Enumerable.Range(0, 300).Select(i => (long?)(i % 10)).ToArray(),
            Enumerable.Range(0, 300).Select(i => (Int128?)(i % 10 == 7 ? 12 : 13)).ToArray(), parquet: true);
        QueryMetrics? metrics = null;
        var expected = Snapshot(Bind(false, reverse, "inner", 17, _ => { }, parquet: true));
        Assert.Equal(expected, Snapshot(Bind(true, reverse, "inner", 17, m => metrics = m, parquet: true)));
        Assert.Equal(60, expected.Count);
        Assert.Equal("left", Assert.Single(metrics!.JoinDecisions).BuildSide);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void BufferedKeyOnlyPairsKeepDuplicateMatchesAndReplayOnNulls(bool wide, bool reverse)
    {
        Int128 large = Int128.Parse("91000000000000000000000000000000000000");
        Write("left", wide, [7, 7, 5, -1, null, 7], [large, -large, null, 1, large, large]);
        string keys = reverse ? "d,i" : "i,d";
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(
            $"SELECT i,d,left_id FROM l JOIN (SELECT i,d FROM r) AS b USING ({keys})"));
        var paths = new Dictionary<string, string>
        {
            ["l"] = Path.Combine(root.FullName, "left.arrows"),
            ["r"] = Path.Combine(root.FullName, "right.arrows")
        };
        var options = new EngineOptions(BatchSize: 128, MaxMemoryBytes: 8 << 20,
            SpillDirectory: Path.Combine(root.FullName, "spill"))
        { JoinStrategy = JoinStrategy.BuildRight, ReorderJoins = false };
        foreach (bool nullable in new[] { false, true })
        {
            Write("right", wide, [7, -1, 7, 7, 5, .. Enumerable.Repeat<long?>(99, 123)],
                [large, 1, -large, large, nullable ? null : 2, .. Enumerable.Repeat<Int128?>(3, 123)]);
            QueryMetrics? report = null;
            var expected = Snapshot(QueryEngine.Bind(plan, paths, options with { BatchJoinProbe = false }));
            var actual = Snapshot(QueryEngine.Bind(plan, paths, options, m => report = m));
            Assert.Equal(6, actual.Count);
            Assert.Equal(expected, actual);
            Assert.Equal(nullable ? 0 : 128, report!.BufferedInnerJoinRows);
            Assert.Equal(0, report.CurrentMemoryBytes);
            Assert.Equal(0, report.CurrentSpillBytes);
        }
    }

    public void Dispose() => root.Delete(recursive: true);
}
