using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp;
using ParquetSharp.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed class AdaptiveJoinKernelTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-adaptive-join-");

    private void Write(string name, Field[] fields, IArrowArray[] arrays, int rowGroupSize = 4)
    {
        var schema = new Schema(fields, null);
        // Do not dictionary-encode equal floating values: the test needs to
        // distinguish the physical bits of +0 and -0 (and of distinct NaNs).
        using var writerBuilder = new WriterPropertiesBuilder();
        using var arrowBuilder = new ArrowWriterPropertiesBuilder();
        using var writerProperties = writerBuilder.DisableDictionary().Build();
        using var arrowProperties = arrowBuilder.StoreSchema().Build();
        using var writer = new FileWriter(Path.Combine(root.FullName, name), schema, writerProperties, arrowProperties);
        using var batch = new RecordBatch(schema, arrays, arrays[0].Length);
        writer.WriteRecordBatch(batch, rowGroupSize);
    }

    private Relation Bind(string[] keys, EngineOptions options, Action<QueryMetrics> completed) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(new
        {
            op = "join", how = "inner", keys,
            left = new { op = "parquet", name = "lhs" },
            right = new { op = "parquet", name = "rhs" }
        }), new Dictionary<string, string>
        {
            ["lhs"] = Path.Combine(root.FullName, "left.parquet"),
            ["rhs"] = Path.Combine(root.FullName, "right.parquet")
        }, options, completed);

    private static Int32Array Ids(int count) => new Int32Array.Builder().AppendRange(Enumerable.Range(0, count)).Build();

    private static DoubleArray Doubles(IEnumerable<double?> values)
    {
        var builder = new DoubleArray.Builder();
        foreach (var value in values)
            if (value is { } number) builder.Append(number);
            else builder.AppendNull();
        return builder.Build();
    }

    [Fact]
    public void BuildLeftPreservesCompositeKeysNullsBitsAndOriginalOutputFields()
    {
        const long leftNaNBits = 0x7ff8_0000_0000_1234, rightNaNBits = 0x7ff8_0000_0000_5678;
        double leftNaN = BitConverter.Int64BitsToDouble(leftNaNBits), rightNaN = BitConverter.Int64BitsToDouble(rightNaNBits);
        double?[] leftKeys = [2, -0d, 0d, leftNaN, null, -0d, -0d];
        string?[] leftTags = ["z", "grp", "grp", "grp", "grp", null, "other"];
        string?[] leftText = ["ignored", null, "", "𝄞", "ignored", "ignored", "ignored"];
        const int rightCount = 62;
        double?[] rightKeys = Enumerable.Range(0, rightCount).Select<int, double?>(i => (i % 7) switch
        {
            1 => rightNaN, 2 => 9d, 3 => null, _ => 0d
        }).ToArray();
        string?[] rightTags = Enumerable.Range(0, rightCount).Select(i => (i % 7) switch
        {
            5 => null, 6 => "different", _ => "grp"
        }).ToArray();
        string?[] rightText = Enumerable.Range(0, rightCount).Select(i => i % 3 == 0 ? null : new string('a', i)).ToArray();

        Write("left.parquet", [
            new Field("left_id", Int32Type.Default, false, new Dictionary<string, string> { ["side"] = "left" }),
            new Field("k", DoubleType.Default, true, new Dictionary<string, string> { ["representative"] = "left" }),
            new Field("left_text", StringType.Default, true),
            new Field("tag", StringType.Default, true)],
            [Ids(leftKeys.Length), Doubles(leftKeys), new StringArray.Builder().AppendRange(leftText).Build(),
                new StringArray.Builder().AppendRange(leftTags).Build()]);
        Write("right.parquet", [
            new Field("right_id", Int32Type.Default, false, new Dictionary<string, string> { ["side"] = "right" }),
            new Field("tag", StringType.Default, true),
            new Field("right_text", StringType.Default, true),
            new Field("k", DoubleType.Default, true)],
            [Ids(rightCount), new StringArray.Builder().AppendRange(rightTags).Build(),
                new StringArray.Builder().AppendRange(rightText).Build(), Doubles(rightKeys)]);

        var expected = (from i in Enumerable.Range(0, leftKeys.Length)
                        from j in Enumerable.Range(0, rightCount)
                        where leftTags[i] is not null && leftTags[i] == rightTags[j] &&
                              leftKeys[i] is double l && rightKeys[j] is double r && l.Equals(r)
                        select (i, BitConverter.DoubleToInt64Bits(leftKeys[i]!.Value), leftText[i], leftTags[i], j, rightText[j]))
            .ToArray();
        long autoPeak = 0;
        foreach (var strategy in new[] { JoinStrategy.Auto, JoinStrategy.BuildRight })
        {
            QueryMetrics? metrics = null;
            var query = Bind(["tag", "k"], new EngineOptions(BatchSize: 3) { JoinStrategy = strategy }, m => metrics = m);
            Assert.Equal(new[] { "left_id", "k", "left_text", "tag", "right_id", "right_text" },
                query.Schema.FieldsList.Select(field => field.Name));
            Assert.Equal(new[] { false, true, true, true, false, true },
                query.Schema.FieldsList.Select(field => field.IsNullable));
            Assert.Equal(new[] { ArrowTypeId.Int32, ArrowTypeId.Double, ArrowTypeId.String, ArrowTypeId.String,
                ArrowTypeId.Int32, ArrowTypeId.String }, query.Schema.FieldsList.Select(field => field.DataType.TypeId));
            Assert.Equal("left", query.Schema[0].Metadata["side"]);
            Assert.Equal("left", query.Schema[1].Metadata["representative"]);
            Assert.Equal("right", query.Schema[4].Metadata["side"]);

            // Keep all results through iterator completion to verify ownership of
            // assembled batches whose inputs are already disposed.
            var batches = query.Read(default).ToList();
            try
            {
                var actual = new List<(int, long, string?, string?, int, string?)>();
                foreach (var batch in batches)
                {
                    Assert.Same(query.Schema, batch.Schema);
                    Assert.InRange(batch.Length, 1, 3);
                    for (int row = 0; row < batch.Length; row++)
                        actual.Add((((Int32Array)batch.Column(0)).GetValue(row)!.Value,
                            BitConverter.DoubleToInt64Bits(((DoubleArray)batch.Column(1)).GetValue(row)!.Value),
                            ((StringArray)batch.Column(2)).GetString(row), ((StringArray)batch.Column(3)).GetString(row),
                            ((Int32Array)batch.Column(4)).GetValue(row)!.Value, ((StringArray)batch.Column(5)).GetString(row)));
                }
                Assert.Equal(expected, actual.OrderBy(x => x.Item1).ThenBy(x => x.Item5));
            }
            finally
            {
                foreach (var batch in batches) batch.Dispose();
            }

            Assert.NotNull(metrics);
            Assert.Equal(18, metrics.ParquetRowGroupsRead);
            Assert.Equal(72, metrics.ParquetColumnChunksRead);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
            if (strategy == JoinStrategy.Auto) autoPeak = metrics.PeakMemoryBytes;
            else Assert.InRange(autoPeak, 1, metrics.PeakMemoryBytes - 1);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void BuildLeftChargesSelectedSideAndSupportsKeyOnlyProbe(bool wide)
    {
        IArrowArray Key(bool left)
        {
            int count = left ? 3 : 128;
            if (wide)
            {
                var builder = new Int64Array.Builder().AppendRange(Enumerable.Repeat(long.MinValue, count));
                return left ? builder.AppendNull().Build() : builder.Build();
            }
            var narrow = new Int32Array.Builder().AppendRange(Enumerable.Repeat(int.MinValue, count));
            return left ? narrow.AppendNull().Build() : narrow.Build();
        }

        var type = wide ? (IArrowType)Int64Type.Default : Int32Type.Default;
        Write("left.parquet", [new Field("id", Int32Type.Default, false), new Field("k", type, true)], [Ids(4), Key(true)]);
        Write("right.parquet", [new Field("k", type, false)], [Key(false)]);
        var options = new EngineOptions(BatchSize: 2, MaxStateRows: 4, MaxMemoryBytes: 16_384);
        QueryMetrics? metrics = null;
        var query = Bind(["k"], options, m => metrics = m);
        Assert.Equal(new[] { "id", "k" }, query.Schema.FieldsList.Select(field => field.Name));
        var counts = new int[4];
        foreach (var batch in query.Read(default))
            using (batch)
            {
                Assert.InRange(batch.Length, 1, 2);
                Assert.Equal(2, batch.ColumnCount);
                Assert.Equal(0, batch.Column(1).NullCount);
                var ids = (Int32Array)batch.Column(0);
                for (int row = 0; row < batch.Length; row++)
                    counts[ids.GetValue(row)!.Value]++;
            }
        Assert.Equal(new[] { 128, 128, 128, 0 }, counts);
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(33, metrics.ParquetRowGroupsRead);

        var fixedRight = Bind(["k"], options with { JoinStrategy = JoinStrategy.BuildRight }, m => metrics = m);
        var error = Assert.Throws<StateLimitException>(() => fixedRight.Read(default).ToList());
        Assert.Contains("maxStateRows", error.Message);
        Assert.Equal(0, metrics.CurrentMemoryBytes);

        var exhausted = Bind(["k"], options with { MaxMemoryBytes = 1 }, m => metrics = m);
        error = Assert.Throws<StateLimitException>(() => exhausted.Read(default).ToList());
        Assert.Contains("maxMemoryBytes", error.Message);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CancelBuildLeftProbeKeepsCopiedAndSharedResults(bool contiguous)
    {
        int[] leftKeys = [1, 2, 3, 4, 5, 6, 7];
        int[] rightKeys = Enumerable.Range(0, 73).Select(i => contiguous ? i % 7 + 1 : 1).ToArray();
        if (!contiguous) System.Array.Fill(leftKeys, 1);
        Write("left.parquet", [new Field("left_id", Int32Type.Default, false), new Field("k", Int32Type.Default, false)],
            [Ids(leftKeys.Length), new Int32Array.Builder().AppendRange(leftKeys).Build()]);
        Write("right.parquet", [new Field("k", Int32Type.Default, false), new Field("right_id", Int32Type.Default, false)],
            [new Int32Array.Builder().AppendRange(rightKeys).Build(), Ids(rightKeys.Length)]);

        QueryMetrics? metrics = null;
        var query = Bind(["k"], new EngineOptions(BatchSize: 3, MaxStateRows: 8), m => metrics = m);
        using var cancellation = new CancellationTokenSource();
        using var reader = query.Read(cancellation.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var output = reader.Current;
        Assert.Equal(3, output.Length);
        cancellation.Cancel();
        Assert.Throws<OperationCanceledException>(() => reader.MoveNext());
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(2, ((Int32Array)output.Column(0)).GetValue(2));
        Assert.Equal(contiguous ? 3 : 1, ((Int32Array)output.Column(1)).GetValue(2));
        Assert.Equal(contiguous ? 2 : 0, ((Int32Array)output.Column(2)).GetValue(2));
    }

    public void Dispose() => root.Delete(recursive: true);
}
