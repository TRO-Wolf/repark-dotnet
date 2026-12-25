using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class GroupedRunTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-grouped-run-test-");
    private string PathName => Path.Combine(root.FullName, "input.arrows");

    private Relation Bind(string sql, int batchSize, Action<QueryMetrics>? sink = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
            new Dictionary<string, string> { ["t"] = PathName }, new(BatchSize: batchSize), sink);

    [Fact]
    public void DateRunsMatchScalarAcrossSlicedBatchesNullsAndRevisitedGroups()
    {
        // Mixed sorted and unsorted runs; some lengths straddle a batch or a
        // validity-byte boundary. A batch size of three forces the scalar path.
        var schema = new Schema([
            new Field("k", Date32Type.Default, true), new Field("i", Int64Type.Default, true),
            new Field("v", DoubleType.Default, true), new Field("o", Int32Type.Default, true),
            new Field("s", StringType.Default, true)
        ], null);
        int?[] groups = [
            .. Enumerable.Repeat<int?>(10, 49), 20, 30, null,
            .. Enumerable.Repeat<int?>(20, 15), .. Enumerable.Repeat<int?>(null, 31),
            .. Enumerable.Repeat<int?>(10, 18), .. Enumerable.Repeat<int?>(40, 11),
            .. Enumerable.Repeat<int?>(30, 19), 10, 20
        ];
        var values = new ArrowBuffer.Builder<int>();
        var validity = new ArrowBuffer.BitmapBuilder();
        var ints = new Int64Array.Builder();
        var floats = new DoubleArray.Builder();
        var orders = new Int32Array.Builder();
        var strings = new StringArray.Builder();
        for (int j = 0; j < groups.Length; j++)
        {
            values.Append(groups[j] ?? 0);
            validity.Append(groups[j].HasValue);
            if (j % 11 == 0) ints.AppendNull(); else ints.Append(j % 17 - 8);
            if (j % 7 == 0) floats.AppendNull();
            else floats.Append((j % 11) switch
            {
                0 => double.NaN, 1 => double.PositiveInfinity, 2 => double.NegativeInfinity,
                3 => -0.0, 4 => 0.0, _ => j % 13 * 0.125
            });
            if (j % 5 == 0 || groups[j] == 40) orders.AppendNull(); else orders.Append(j % 3);
            strings.Append(j % 13 == 0 ? null : $"v-{j:000}");
        }
        using (var file = File.Create(PathName))
        using (var writer = new ArrowStreamWriter(file, schema))
        {
            using var batch = new RecordBatch(schema, [
                new Date32Array(values.Build(), validity.Build(), groups.Length, groups.Count(k => k is null), 0),
                ints.Build(), floats.Build(), orders.Build(), strings.Build()
            ], groups.Length);
            writer.WriteStart();
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }

        const string sql = """
            SELECT k,count(*) AS n,count(i) AS ni,sum(i) AS total,avg(i) AS av,
                min(i) AS ilo,max(i) AS ihi,sum(v) AS fv,avg(v) AS fa,min(v) AS vlo,max(v) AS vhi,
                min_by(v,o) AS ffirst,max_by(v,o) AS flast,min_by(s,o) AS sfirst,max_by(s,o) AS slast
            FROM t GROUP BY k
            """;
        var scalar = ReadRows(Bind(sql, 3));
        QueryMetrics? metrics = null;
        var ranged = ReadRows(Bind(sql, 27, m => metrics = m));
        Assert.Equal(scalar.Count, ranged.Count);
        Assert.Equal(5, ranged.Count);
        foreach (var pair in scalar)
            Assert.Equal(pair.Value, ranged[pair.Key]);
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);

        static Dictionary<int, object?[]> ReadRows(Relation relation)
        {
            var rows = new Dictionary<int, object?[]>();
            foreach (var batch in relation.Read(default))
                using (batch)
                    for (int row = 0; row < batch.Length; row++)
                    {
                        int key = ((Date32Array)batch.Column(0)).GetValue(row) ?? -1;
                        var result = new object?[batch.ColumnCount - 1];
                        for (int c = 1; c < batch.ColumnCount; c++)
                            result[c - 1] = batch.Column(c) switch
                            {
                                Int64Array a => a.GetValue(row),
                                DoubleArray a => a.GetValue(row) is double v ? BitConverter.DoubleToInt64Bits(v) : null,
                                StringArray a => a.GetString(row),
                                _ => throw new InvalidOperationException()
                            };
                        rows.Add(key, result);
                    }
            return rows;
        }
    }

    [Theory]
    [InlineData(3)]
    [InlineData(32)]
    public void CheckedSumStillFailsAtIntermediateOverflow(int batchSize)
    {
        var schema = new Schema([new Field("k", Int32Type.Default, false), new Field("i", Int64Type.Default, false)], null);
        using (var file = File.Create(PathName))
        using (var writer = new ArrowStreamWriter(file, schema))
        {
            long[] terms = [long.MaxValue, 1, -1, .. Enumerable.Repeat(0L, 29)];
            using var batch = new RecordBatch(schema, [
                new Int32Array.Builder().AppendRange(Enumerable.Repeat(1, terms.Length)).Build(),
                new Int64Array.Builder().AppendRange(terms).Build()
            ], terms.Length);
            writer.WriteStart();
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        QueryMetrics? metrics = null;
        Assert.Throws<OverflowException>(() => Bind("SELECT k,sum(i) AS v FROM t GROUP BY k", batchSize,
            m => metrics = m).Read(default).ToList());
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    public void Dispose() => root.Delete(recursive: true);
}
