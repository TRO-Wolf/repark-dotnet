using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class BinarySortTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qengine-binary-sort-").FullName;
    private const int Rows = 121;
    private const int Limit = 31;
    private static readonly Schema Schema = new([new Field("id", Int32Type.Default, false),
        new Field("key", BinaryType.Default, true), new Field("part", Int32Type.Default, false)], null);
    private string Input => Path.Combine(_root, "input.arrows");
    private string Spill => Path.Combine(_root, "spill");

    public BinarySortTests()
    {
        using var writer = new ArrowStreamWriter(File.Create(Input), Schema);
        writer.WriteStart();
        for (var first = 0; first < Rows; first += 7)
        {
            var count = Math.Min(7, Rows - first);
            // Padding and shared slices exercise nonzero Arrow offsets and valid empty bytes.
            var ids = new[] { -1 }.Concat(Enumerable.Range(first, count)).Append(-2).ToArray();
            using var batch = new RecordBatch(Schema,
                [ArrowValues.Build(Int32Type.Default, ids.Cast<object?>()),
                 ArrowValues.Build(BinaryType.Default, ids.Select(id => id < 0 ? new byte[] { 123 } : Key(id))),
                 ArrowValues.Build(Int32Type.Default, ids.Select(id => (object?)(id % 3)))], count + 2);
            using var slice = batch.Slice(1, count);
            writer.WriteRecordBatch(slice);
        }
        writer.WriteEnd();
    }

    private static byte[]? Key(int row) => (row % 12) switch
    {
        0 => null, 1 => [], 2 => [0], 3 => [0, 0], 4 => [0, 255], 5 => [127], 6 => [128],
        7 => [255], 8 => [255, 0], 9 => [255, 255], 10 => [192, 128],
        _ => Enumerable.Range(0, 256).Select(value => (byte)value).ToArray()
    };

    private static IEnumerable<int> Expected(bool descending, bool? nullsFirst, bool composite)
    {
        bool first = nullsFirst ?? !descending;
        var order = Enumerable.Range(0, Rows).OrderBy(id => Key(id) is null ? first ? 0 : 1 : first ? 1 : 0);
        // Hex ordinal ordering is an independent reference for unsigned bytes and prefixes.
        var values = descending
            ? order.ThenByDescending(id => Key(id) is { } bytes ? Convert.ToHexString(bytes) : "", StringComparer.Ordinal)
            : order.ThenBy(id => Key(id) is { } bytes ? Convert.ToHexString(bytes) : "", StringComparer.Ordinal);
        return composite ? values.ThenByDescending(id => id % 3) : values;
    }

    private Relation Bind(string path, bool descending, bool? nullsFirst, bool composite, Action<QueryMetrics> completed)
    {
        var keys = new List<Dictionary<string, object?>> { new() { ["column"] = "key", ["descending"] = descending } };
        if (nullsFirst.HasValue) keys[0]["nullsFirst"] = nullsFirst.Value;
        if (composite) keys.Add(new() { ["column"] = "part", ["descending"] = true });
        object plan = new { op = "sort", input = new { op = "scan", name = "t" }, keys };
        if (path.Contains("topk")) plan = new { op = "limit", input = plan, count = Limit };
        bool spill = path.Contains("spill");
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), new Dictionary<string, string> { ["t"] = Input },
            new(BatchSize: 3, MaxStateRows: spill ? 7 : Rows, MaxMemoryBytes: spill ? 48 << 10 : 1 << 20,
                SpillDirectory: spill ? Spill : null), completed);
    }

    private static int[] Read(Relation relation)
    {
        var ids = new List<int>();
        foreach (var batch in relation.Read(default))
            using (batch)
                ids.AddRange(((Int32Array)batch.Column(0)).Values.ToArray());
        return ids.ToArray();
    }

    [Theory]
    [InlineData(false, null)]
    [InlineData(true, null)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public void UnsignedBytesPrefixesNullsAndStableCompositeTiesAgreeAcrossSortPaths(bool descending, bool? nullsFirst)
    {
        foreach (bool composite in new[] { false, true })
            foreach (var path in new[] { "resident", "topk", "spill", "spill-topk" })
            {
                QueryMetrics? metrics = null;
                var expected = Expected(descending, nullsFirst, composite);
                if (path.Contains("topk")) expected = expected.Take(Limit);
                Assert.Equal(expected, Read(Bind(path, descending, nullsFirst, composite, m => metrics = m)));
                Assert.Equal(0, metrics!.CurrentMemoryBytes);
                Assert.Equal(0, metrics.CurrentSpillBytes);
                if (path.Contains("spill")) Assert.True(metrics.SpillRuns > 2);
                if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
            }
    }

    [Fact]
    public void BinaryKeysSupportGroupingAndWindowOperators()
    {
        foreach (var sql in new[] { "SELECT key, COUNT(*) FROM t GROUP BY key",
            "SELECT RANK() OVER (ORDER BY key) FROM t", "SELECT ROW_NUMBER() OVER (ORDER BY key) FROM t",
            "SELECT SUM(part) OVER (ORDER BY key) FROM t" })
        {
            var relation = QueryEngine.Bind(
                JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)),
                new Dictionary<string, string> { ["t"] = Input }, new());
            long totalRows = 0;
            foreach (var batch in relation.Read(default))
                using (batch) totalRows += batch.Length;
            Assert.True(totalRows > 0);
        }
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);
}
