using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class JoinBuildProjectionTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-join-projection-");
    private static readonly IArrowType[] Types = [Int32Type.Default, Int64Type.Default, DoubleType.Default,
        Date32Type.Default, new TimestampType(TimeUnit.Nanosecond, "UTC"), new Decimal128Type(38, 7), Int64Type.Default];

    private static object?[] Row(int i) => [i, i % 19 == 0 ? null : i % 13,
        i % 7 == 0 ? null : i - 50, i % 5 == 0 ? null : long.MinValue + i,
        i % 11 == 0 ? null : i % 3 == 0 ? -0d : BitConverter.Int64BitsToDouble(0x7ff8000000001234),
        i % 3 == 0 ? null : i - 30, i % 17 == 0 ? null : -1234567890123456789L + i,
        i % 23 == 0 ? null : Int128.Parse("123456789012345678901234567890") + i, null];

    private void Write(string side, object?[][] rows)
    {
        IArrowType[] types = [Int32Type.Default, Int32Type.Default, .. Types];
        var schema = new Schema(types.Select((t, i) => new Field(i == 1 ? "k" : side + i, t, true)), null);
        using var batch = new RecordBatch(schema,
            types.Select((type, i) => ArrowValues.Build(type, rows.Select(row => row[i]))).ToArray(), rows.Length);
        using var writer = new ParquetSharp.Arrow.FileWriter(Path.Combine(root.FullName, side + ".parquet"), schema);
        writer.WriteRecordBatch(batch, 29);
    }

    private static string Text(object? value) => value switch
    {
        null => "null", double number => BitConverter.DoubleToInt64Bits(number).ToString(), _ => value.ToString()!
    };
    private static string Text(IEnumerable<object?> row) => string.Join("|", row.Select(Text));

    [Theory]
    [InlineData(false, "inner")]
    [InlineData(false, "left")]
    [InlineData(true, "inner")]
    public void TypedProjectionPreservesRawValuesNullsDuplicateOrderAndSlicedSources(bool buildLeft, string mode)
    {
        object?[][] left = Enumerable.Range(0, buildLeft ? 45 : 775).Select(Row).ToArray();
        object?[][] right = Enumerable.Range(0, buildLeft ? 775 : 45).Select(Row).ToArray();
        Write("left", left);
        Write("right", right);
        QueryMetrics? metrics = null;
        var options = new EngineOptions(BatchSize: 17, MaxMemoryBytes: 4 * 1024 * 1024)
        { JoinStrategy = buildLeft ? JoinStrategy.Auto : JoinStrategy.BuildRight, ReorderJoins = false };
        var query = QueryEngine.Bind(JsonSerializer.SerializeToElement(new
        {
            op = "join", how = mode, keys = new[] { "k" },
            left = new { op = "parquet", name = "left" }, right = new { op = "parquet", name = "right" }
        }), new Dictionary<string, string>
        {
            ["left"] = Path.Combine(root.FullName, "left.parquet"),
            ["right"] = Path.Combine(root.FullName, "right.parquet")
        }, options, m => metrics = m);
        // Hold every output through cleanup so copied build buffers must survive.
        var batches = query.Read(default).ToList();
        try
        {
            var actual = batches.SelectMany(batch => Enumerable.Range(0, batch.Length)
                .Select(i => Text(batch.Arrays.Select(array => ArrowValues.Get(array, i))))).ToArray();
            var pairs = buildLeft
                ? right.SelectMany(r => left.Where(l => l[1] is not null && Equals(l[1], r[1])).Select(l => (l, r)))
                : left.SelectMany(l => right.Where(r => l[1] is not null && Equals(l[1], r[1]))
                    .DefaultIfEmpty(mode == "left" ? new object?[9] : null!)
                    .Where(r => r is not null).Select(r => (l, r)));
            Assert.Equal(pairs.Select(pair => Text(pair.l.Concat(pair.r.Where((_, i) => i != 1)))), actual);
            Assert.NotNull(metrics);
            if (mode == "inner") Assert.Equal(buildLeft ? "left" : "right", metrics.JoinDecisions.Single().BuildSide);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    public void Dispose() => root.Delete(recursive: true);
}
