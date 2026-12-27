using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class SingleBatchSortTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SlicedMixedKeysPreserveUtf8OrderAndStableTies(bool descending)
    {
        string[] words = ["", "a", "a\0", "aβ", "z", "\uE000", "😀"];
        const int rows = 391;
        var counts = new Int64Array.Builder();
        var names = new StringArray.Builder();
        var sizes = new Int32Array.Builder();
        var ids = new Int32Array.Builder();
        for (int i = 0; i <= rows; i++)
        {
            counts.Append(i % 3 == 0 ? long.MinValue : long.MaxValue);
            names.Append(words[i % words.Length]);
            sizes.Append(i % 4);
            ids.Append(i);
        }
        var schema = new Schema([new Field("count", Int64Type.Default, false),
            new Field("name", StringType.Default, false), new Field("size", Int32Type.Default, false),
            new Field("id", Int32Type.Default, false)], null);
        using var batch = new RecordBatch(schema, [counts.Build(), names.Build(), sizes.Build(), ids.Build()], rows + 1);
        var plan = JsonSerializer.SerializeToElement(new { keys = new[] {
            new { column = "count", descending = true },
            new { column = "name", descending },
            new { column = "size", descending = false } } });
        var options = new EngineOptions(BatchSize: 31);
        int[] Sort(int chunk)
        {
            IEnumerable<RecordBatch> Read(CancellationToken token)
            {
                for (int first = 1; first <= rows; first += chunk)
                {
                    int length = Math.Min(chunk, rows + 1 - first);
                    yield return new RecordBatch(schema, batch.Arrays.Select(
                        a => ArrowArrayFactory.SliceShared(a, first, length)).ToList(), length);
                }
            }
            var sort = RelationalOps.Sort(plan, new Relation(schema, Read), options);
            var result = new List<int>();
            QueryMetrics? metrics = null;
            foreach (var output in QueryResources.Execute(sort, options, default, x => metrics = x))
                using (output) result.AddRange(((Int32Array)output.Column(3)).Values);
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            return result.ToArray();
        }

        // The word list is already in UTF-8 byte order, including the two
        // code points whose UTF-16 order differs. LINQ keeps ties stable.
        var expected = Enumerable.Range(1, rows).OrderBy(i => i % 3 == 0)
            .ThenBy(i => (descending ? -1 : 1) * (i % words.Length)).ThenBy(i => i % 4).ToArray();
        Assert.Equal(expected, Sort(rows));
        Assert.Equal(expected, Sort(47));
    }
}
