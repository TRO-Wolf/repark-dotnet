using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class SliceAndRowIndexTests
{
    private static string WriteBatches(Schema schema, params RecordBatch[] batches)
    {
        string path = Path.Combine(Path.GetTempPath(), $"repark-slice-{Guid.NewGuid():N}.arrows");
        using var fs = File.Create(path);
        using var writer = new ArrowStreamWriter(fs, schema);
        writer.WriteStart();
        foreach (var batch in batches)
        {
            writer.WriteRecordBatch(batch);
            batch.Dispose();
        }
        writer.WriteEnd();
        return path;
    }

    private static List<(long A, string B)> ReadRows(Relation rel)
    {
        var result = new List<(long, string)>();
        foreach (var batch in rel.Read(CancellationToken.None))
        {
            using (batch)
            {
                var a = (Int64Array)batch.Column(0);
                var b = (StringArray)batch.Column(1);
                for (int i = 0; i < batch.Length; i++)
                    result.Add((a.GetValue(i)!.Value, b.GetString(i)));
            }
        }
        return result;
    }

    [Fact]
    public void SliceStreamsAcrossBatchesAndHandlesBounds()
    {
        var schema = new Schema([
            new Field("a", Int64Type.Default, false),
            new Field("b", StringType.Default, false)
        ], null);
        string path = WriteBatches(
            schema,
            new RecordBatch(schema, [
                new Int64Array.Builder().AppendRange([1L, 2L, 3L]).Build(),
                new StringArray.Builder().Append("a").Append("b").Append("c").Build()
            ], 3),
            new RecordBatch(schema, [
                new Int64Array.Builder().AppendRange([4L, 5L]).Build(),
                new StringArray.Builder().Append("d").Append("e").Build()
            ], 2),
            new RecordBatch(schema, [
                new Int64Array.Builder().AppendRange([6L, 7L, 8L]).Build(),
                new StringArray.Builder().Append("f").Append("g").Append("h").Build()
            ], 3));
        try
        {
            var sources = new Dictionary<string, string> { ["t"] = path };
            var options = new EngineOptions(BatchSize: 3);

            var mid = QueryEngine.Bind(JsonSerializer.SerializeToElement(new
            {
                op = "slice", offset = 2, length = 4, input = new { op = "scan", name = "t" }
            }), sources, options);
            Assert.Equal([(3L, "c"), (4L, "d"), (5L, "e"), (6L, "f")], ReadRows(mid));

            var tail = QueryEngine.Bind(JsonSerializer.SerializeToElement(new
            {
                op = "slice", offset = 5, length = (long?)null, input = new { op = "scan", name = "t" }
            }), sources, options);
            Assert.Equal([(6L, "f"), (7L, "g"), (8L, "h")], ReadRows(tail));

            var pastEnd = QueryEngine.Bind(JsonSerializer.SerializeToElement(new
            {
                op = "slice", offset = 20, length = 5, input = new { op = "scan", name = "t" }
            }), sources, options);
            Assert.Empty(ReadRows(pastEnd));

            var zero = QueryEngine.Bind(JsonSerializer.SerializeToElement(new
            {
                op = "slice", offset = 2, length = 0, input = new { op = "scan", name = "t" }
            }), sources, options);
            Assert.Empty(ReadRows(zero));

            Assert.Throws<ArgumentOutOfRangeException>(() => QueryEngine.Bind(JsonSerializer.SerializeToElement(new
            {
                op = "slice", offset = -1, length = 2, input = new { op = "scan", name = "t" }
            }), sources, options));
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public void WithRowIndexStreamsAcrossBatchesAndGuardsOverflowAndDuplicates()
    {
        var schema = new Schema([
            new Field("v", Int64Type.Default, false)
        ], null);
        string path = WriteBatches(
            schema,
            new RecordBatch(schema, [new Int64Array.Builder().AppendRange([10L, 20L]).Build()], 2),
            new RecordBatch(schema, [new Int64Array.Builder().AppendRange([30L, 40L, 50L]).Build()], 3));
        try
        {
            var sources = new Dictionary<string, string> { ["t"] = path };
            var options = new EngineOptions(BatchSize: 2);

            var rel = QueryEngine.Bind(JsonSerializer.SerializeToElement(new
            {
                op = "withRowIndex", name = "idx", offset = 100L, input = new { op = "scan", name = "t" }
            }), sources, options);
            Assert.Equal(["idx", "v"], rel.Schema.FieldsList.Select(f => f.Name));
            Assert.False(rel.Schema[0].IsNullable);

            var rows = new List<(long Idx, long V)>();
            foreach (var batch in rel.Read(CancellationToken.None))
            {
                using (batch)
                {
                    var idx = (Int64Array)batch.Column(0);
                    var v = (Int64Array)batch.Column(1);
                    for (int i = 0; i < batch.Length; i++)
                        rows.Add((idx.GetValue(i)!.Value, v.GetValue(i)!.Value));
                }
            }
            Assert.Equal([(100L, 10L), (101L, 20L), (102L, 30L), (103L, 40L), (104L, 50L)], rows);

            Assert.Throws<ArgumentException>(() => QueryEngine.Bind(JsonSerializer.SerializeToElement(new
            {
                op = "withRowIndex", name = "v", offset = 0L, input = new { op = "scan", name = "t" }
            }), sources, options));

            var overflow = QueryEngine.Bind(JsonSerializer.SerializeToElement(new
            {
                op = "withRowIndex", name = "idx", offset = long.MaxValue - 1, input = new { op = "scan", name = "t" }
            }), sources, options);
            Assert.Throws<OverflowException>(() =>
            {
                foreach (var batch in overflow.Read(CancellationToken.None))
                    batch.Dispose();
            });
        }
        finally { File.Delete(path); }
    }
}
