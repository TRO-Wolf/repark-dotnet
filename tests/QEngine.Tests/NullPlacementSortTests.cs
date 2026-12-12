using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class NullPlacementSortTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-null-placement-");
    private const int Rows = 73;
    private const int Limit = 19;
    private static readonly Decimal128Type Amount = new(12, 2);
    private string Input => Path.Combine(root.FullName, "input.arrows");

    public NullPlacementSortTests()
    {
        var schema = new Schema([
            new Field("id", Int32Type.Default, false), new Field("k", Int32Type.Default, true),
            new Field("text", StringType.Default, true), new Field("score", DoubleType.Default, true),
            new Field("flag", BooleanType.Default, true), new Field("day", Date32Type.Default, true),
            new Field("amount", Amount, true)], null);
        var keys = new Int32Array.Builder();
        var text = new StringArray.Builder();
        var score = new DoubleArray.Builder();
        var flag = new BooleanArray.Builder();
        var day = new Date32Array.Builder();
        var amount = new Decimal128Array.Builder(Amount);
        for (int i = 0; i < Rows; i++)
        {
            if (Value("k", i) is int key) keys.Append(key); else keys.AppendNull();
            if (Value("text", i) is string word) text.Append(word); else text.AppendNull();
            if (Value("score", i) is double number) score.Append(number); else score.AppendNull();
            if (Value("flag", i) is bool bit) flag.Append(bit); else flag.AppendNull();
            if (Value("day", i) is DateTime date) day.Append(date); else day.AppendNull();
            if (Value("amount", i) is decimal money) amount.Append(money); else amount.AppendNull();
        }
        using var batch = new RecordBatch(schema, [
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, Rows)).Build(), keys.Build(), text.Build(),
            score.Build(), flag.Build(), day.Build(), amount.Build()], Rows);
        using var writer = new ArrowStreamWriter(File.Create(Input), schema);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private static object? Value(string field, int row) => field switch
    {
        "k" => row % 7 == 0 ? null : row % 5 - 2,
        "text" => row % 11 == 0 ? null : (row % 5) switch { 0 => "", 1 => "é", 2 => "😀", 3 => "a\0", _ => "\uE000" },
        "score" => (row % 9) switch { 0 => null, 1 => double.NaN, 2 => double.PositiveInfinity,
            3 => double.NegativeInfinity, 4 => -0.0, 5 => 0.0, _ => row % 5 - 2.5 },
        "flag" => row % 13 == 0 ? null : row % 2 == 0,
        "day" => row % 7 == 0 ? null : new DateTime(2024, 1, 1).AddDays(row % 5),
        "amount" => row % 7 == 0 ? null : (row % 5 - 2) * 1.25m,
        _ => throw new ArgumentException(field)
    };

    private static readonly IComparer<object?> Values = Comparer<object?>.Create((left, right) =>
    {
        if (left is null || right is null) return left is null ? right is null ? 0 : -1 : 1;
        if (left is string text)
            return Encoding.UTF8.GetBytes(text).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes((string)right));
        if (left is double x && right is double y)
            return double.IsNaN(x) ? double.IsNaN(y) ? 0 : 1 : double.IsNaN(y) ? -1 : x.CompareTo(y);
        return ((IComparable)left).CompareTo(right);
    });

    private static IEnumerable<int> Expected(string field, bool descending, bool? nullsFirst)
    {
        bool first = nullsFirst ?? !descending;
        var grouped = Enumerable.Range(0, Rows).OrderBy(i => Value(field, i) is null ? first ? 0 : 1 : first ? 1 : 0);
        return descending ? grouped.ThenByDescending(i => Value(field, i), Values) : grouped.ThenBy(i => Value(field, i), Values);
    }

    private Relation Bind(string field, bool descending, bool? nullsFirst, string path, Action<QueryMetrics> completed)
    {
        var key = new Dictionary<string, object?> { ["column"] = field, ["descending"] = descending };
        if (nullsFirst.HasValue) key["nullsFirst"] = nullsFirst.Value;
        return BindKeys([key], path, completed);
    }

    private Relation BindKeys(Dictionary<string, object?>[] keys, string path, Action<QueryMetrics> completed)
    {
        object plan = new { op = "sort", input = new { op = "scan", name = "t" }, keys };
        if (path.Contains("topk")) plan = new { op = "limit", input = plan, count = Limit };
        bool spill = path.Contains("spill");
        var options = new EngineOptions(BatchSize: 3, MaxStateRows: spill ? 7 : Rows,
            MaxMemoryBytes: spill ? 32 * 1024 : 1024 * 1024,
            SpillDirectory: spill ? Path.Combine(root.FullName, "spill") : null);
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), new Dictionary<string, string> { ["t"] = Input },
            options, completed);
    }

    private static int[] Read(Relation query)
    {
        var ids = new List<int>();
        foreach (var batch in query.Read(default))
            using (batch) ids.AddRange(((Int32Array)batch.Column(0)).Values.ToArray());
        return ids.ToArray();
    }

    [Theory]
    [InlineData(false, null)]
    [InlineData(true, null)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public void PlacementIsIndependentOfDirectionForResidentTopKAndMultiRunSpills(bool descending, bool? nullsFirst)
    {
        foreach (string field in new[] { "k", "text", "score", "flag", "day", "amount" })
            foreach (string path in new[] { "resident", "topk", "spill", "spill-topk" })
            {
                QueryMetrics? metrics = null;
                var expected = Expected(field, descending, nullsFirst);
                if (path.Contains("topk")) expected = expected.Take(Limit);
                Assert.Equal(expected, Read(Bind(field, descending, nullsFirst, path, m => metrics = m)));
                Assert.Equal(0, metrics!.CurrentMemoryBytes);
                Assert.Equal(0, metrics.CurrentSpillBytes);
                if (path.Contains("spill")) Assert.True(metrics.SpillRuns > 1);
                if (Directory.Exists(Path.Combine(root.FullName, "spill")))
                    Assert.Empty(Directory.EnumerateFileSystemEntries(Path.Combine(root.FullName, "spill")));
            }
    }

    [Fact]
    public void MultipleKeysRetainIndependentNullPlacementAndStableTies()
    {
        var expected = Enumerable.Range(0, Rows)
            .OrderBy(i => Value("k", i) is null).ThenBy(i => Value("k", i), Values)
            .ThenBy(i => Value("score", i) is not null).ThenByDescending(i => Value("score", i), Values);
        Dictionary<string, object?>[] keys = [
            new() { ["column"] = "k", ["descending"] = false, ["nullsFirst"] = false },
            new() { ["column"] = "score", ["descending"] = true, ["nullsFirst"] = true }];
        foreach (string path in new[] { "resident", "topk", "spill", "spill-topk" })
        {
            QueryMetrics? metrics = null;
            Assert.Equal(path.Contains("topk") ? expected.Take(Limit) : expected,
                Read(BindKeys(keys, path, m => metrics = m)));
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
        }
    }

    [Fact]
    public void IntegerPairSpecializationDeclinesNullsLast()
    {
        var ops = typeof(QueryEngine).Assembly.GetType("QEngine.RelationalOps", true)!;
        var keyType = ops.GetNestedType("SortKey", System.Reflection.BindingFlags.NonPublic)!;
        var keys = System.Array.CreateInstance(keyType, 2);
        keys.SetValue(Activator.CreateInstance(keyType, 0, false, false), 0);
        keys.SetValue(Activator.CreateInstance(keyType, 1, false, true), 1);
        var schema = new Schema([new Field("a", Int32Type.Default, true), new Field("b", Int64Type.Default, true)], null);
        var input = new Relation(schema, _ => []);
        var eligible = ops.GetMethod("CanSortIntegerPairs", System.Reflection.BindingFlags.Static | System.Reflection.BindingFlags.NonPublic)!;
        Assert.False((bool)eligible.Invoke(null, [input, keys, new EngineOptions()])!);
    }

    [Theory]
    [InlineData("true")]
    [InlineData(null)]
    [InlineData(1)]
    public void JsonNullPlacementRequiresABoolean(object? placement)
    {
        var plan = JsonSerializer.SerializeToElement(new
        {
            op = "sort", input = new { op = "scan", name = "t" },
            keys = new[] { new { column = "k", nullsFirst = placement } }
        });
        Assert.Contains("nullsFirst", Assert.Throws<ArgumentException>(() => QueryEngine.Bind(plan,
            new Dictionary<string, string> { ["t"] = Input }, new())).Message);
    }

    public void Dispose() => root.Delete(recursive: true);
}
