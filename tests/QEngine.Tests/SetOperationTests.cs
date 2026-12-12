using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class SetOperationTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-set-operations-");
    private static readonly TimestampType Time = new(TimeUnit.Nanosecond, "UTC");
    private static readonly Decimal128Type Amount = new(38, 7);
    private static readonly IArrowType[] Types = [Int64Type.Default, StringType.Default, Time, Amount,
        DoubleType.Default, BooleanType.Default, Date32Type.Default, NullType.Default];
    private static readonly int[] Left = Enumerable.Repeat(new[] { 0, 1, 2, 2, 3, 3, 3, 4, 5, 6, 7, 8, 9, 9 }, 5).SelectMany(x => x).ToArray();
    private static readonly int[] Right = Enumerable.Repeat(new[] { 0, 0, 1, 2, 3, 3, 4, 4, 6, 8, 10 }, 3).SelectMany(x => x).ToArray();

    private static object? Value(int column, int key, int occurrence) => column switch
    {
        0 => key == 0 ? null : key - 5L,
        1 => key % 5 == 0 ? null : key == 3 ? "" : key == 8 ? "a\0" : $"界𝄞{key}",
        2 => key % 3 == 0 ? null : key * 987_654_321L - 500_000_000_123L,
        3 => key % 4 == 0 ? null : (Int128.One << 100) + key,
        4 => (key % 5) switch { 0 => null, 1 => BitConverter.Int64BitsToDouble(0x7ff8_0000_0000_0000L + occurrence % 7),
            2 => occurrence % 2 == 0 ? 0.0 : -0.0, 3 => double.PositiveInfinity, _ => -2.5 },
        5 => key % 3 == 0 ? null : key % 2 == 0,
        6 => key % 4 == 0 ? null : key - 12,
        7 => null,
        _ => throw new ArgumentOutOfRangeException(nameof(column))
    };

    private string FileName(string name) => Path.Combine(root.FullName, name + ".arrows");
    private string Spill => Path.Combine(root.FullName, "spill");

    private void WriteRows(string side, int[] keys)
    {
        var schema = new Schema(Types.Select((type, column) => new Field(
            side == "left" ? column == 0 ? "__set_left" : "l" + column : "r" + column,
            type, true, new Dictionary<string, string> { ["origin"] = side })), null);
        Write(side, schema, Types.Select((type, column) => ArrowValues.Build(type,
            keys.Select((key, row) => Value(column, key, row)))).ToArray(), keys.Length);
    }

    private void Write(string name, Schema schema, IArrowArray[] arrays, int rows)
    {
        using var batch = new RecordBatch(schema, arrays, rows);
        using var writer = new ArrowStreamWriter(File.Create(FileName(name)), schema);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private EngineOptions Options(bool spill) => new(BatchSize: 3, MaxStateRows: spill ? 7 : 1000,
        MaxMemoryBytes: spill ? 32 * 1024 : 1024 * 1024, SpillDirectory: spill ? Spill : null);

    private Relation Bind(string op, bool all, EngineOptions options, Action<QueryMetrics>? completed = null) =>
        QueryEngine.Bind(JsonSerializer.SerializeToElement(new
        {
            op, all, left = new { op = "scan", name = "left" }, right = new { op = "scan", name = "right" }
        }), new Dictionary<string, string> { ["left"] = FileName("left"), ["right"] = FileName("right") }, options, completed);

    private void Clean(QueryMetrics? metrics, EngineOptions options)
    {
        Assert.NotNull(metrics);
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    [Theory]
    [InlineData("intersect", false, false)]
    [InlineData("intersect", true, false)]
    [InlineData("except", false, false)]
    [InlineData("except", true, false)]
    [InlineData("intersect", false, true)]
    [InlineData("intersect", true, true)]
    [InlineData("except", false, true)]
    [InlineData("except", true, true)]
    public void CompositeSetsUsePositionalTypesNullSafeEqualityAndCorrectMultiplicity(string op, bool all, bool spill)
    {
        WriteRows("left", Left);
        WriteRows("right", Right);
        QueryMetrics? metrics = null;
        var options = Options(spill);
        var query = Bind(op, all, options, m => metrics = m);
        Assert.Equal(new[] { "__set_left", "l1", "l2", "l3", "l4", "l5", "l6", "l7" },
            query.Schema.FieldsList.Select(field => field.Name));
        Assert.All(query.Schema.FieldsList, field => Assert.Equal("left", field.Metadata["origin"]));
        for (int column = 0; column < Types.Length; column++)
            Assert.True(ArrowValues.SameType(Types[column], query.Schema[column].DataType));
        var batches = query.Read(default).ToArray();
        Clean(metrics, options);
        if (spill) Assert.True(metrics!.SpillRuns > 2);
        try
        {
            var actual = new List<int>();
            foreach (var batch in batches)
                for (int row = 0; row < batch.Length; row++)
                {
                    int key = ((Int64Array)batch.Column(0)).GetValue(row) is { } number ? checked((int)number + 5) : 0;
                    actual.Add(key);
                    for (int column = 0; column < Types.Length; column++)
                        Assert.Equal(Value(column, key, 0), ArrowValues.Get(batch.Column(column), row));
                    if (ArrowValues.Get(batch.Column(4), row) is double value)
                        Assert.Contains(BitConverter.DoubleToInt64Bits(value), Left.Select((k, i) => (k, i))
                            .Where(pair => pair.k == key).Select(pair => Value(4, key, pair.i)).OfType<double>()
                            .Select(BitConverter.DoubleToInt64Bits));
                }
            var expected = new List<int>();
            for (int key = 0; key <= 10; key++)
            {
                int left = Left.Count(k => k == key), right = Right.Count(k => k == key);
                int count = op == "intersect" ? all ? Math.Min(left, right) : left > 0 && right > 0 ? 1 : 0 :
                    all ? Math.Max(left - right, 0) : left > 0 && right == 0 ? 1 : 0;
                expected.AddRange(Enumerable.Repeat(key, count));
            }
            Assert.Equal(expected.Order(), actual.Order());
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void SchemaNullabilityUsesIntersectionAndLeftDifference(bool leftNullable, bool rightNullable)
    {
        Write("left", new Schema([new Field("left_name", Int32Type.Default, leftNullable)], null),
            [new Int32Array.Builder().Append(1).Build()], 1);
        Write("right", new Schema([new Field("right_name", Int32Type.Default, rightNullable)], null),
            [new Int32Array.Builder().Append(1).Build()], 1);
        Assert.Equal(leftNullable && rightNullable, Bind("intersect", false, Options(false)).Schema[0].IsNullable);
        Assert.Equal(leftNullable, Bind("except", false, Options(false)).Schema[0].IsNullable);
    }

    [Theory]
    [InlineData("intersect", false)]
    [InlineData("intersect", true)]
    [InlineData("except", false)]
    [InlineData("except", true)]
    public void EmptyInputsAndZeroColumnTuplesPreserveSetCounts(string op, bool all)
    {
        var schema = new Schema([], null);
        foreach (var counts in new[] { (0, 0), (0, 5), (5, 0), (5, 3) })
        {
            Write("left", schema, [], counts.Item1);
            Write("right", schema, [], counts.Item2);
            var query = Bind(op, all, Options(true));
            int actual = 0;
            foreach (var batch in query.Read(default))
                using (batch) { Assert.Empty(batch.Arrays); actual += batch.Length; }
            int expected = op == "intersect" ? all ? Math.Min(counts.Item1, counts.Item2) : counts.Item1 > 0 && counts.Item2 > 0 ? 1 : 0 :
                all ? Math.Max(counts.Item1 - counts.Item2, 0) : counts.Item1 > 0 && counts.Item2 == 0 ? 1 : 0;
            Assert.Equal(expected, actual);
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void CancellationAndEarlyTerminationReleaseSpillsAndKeepReturnedOutputAlive(bool cancel)
    {
        WriteRows("left", Left);
        WriteRows("right", Right);
        var options = Options(true);
        QueryMetrics? metrics = null;
        using var source = new CancellationTokenSource();
        using var iterator = Bind("except", true, options, m => metrics = m).Read(source.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        long? first = ((Int64Array)output.Column(0)).GetValue(0);
        if (cancel)
        {
            source.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        iterator.Dispose();
        Clean(metrics, options);
        Assert.Equal(first, ((Int64Array)output.Column(0)).GetValue(0));
        Assert.True(metrics!.SpillRuns > 0);
    }

    [Fact]
    public void ResidentStateAndSpillQuotaFailuresReleaseAllAccounts()
    {
        WriteRows("left", Left);
        WriteRows("right", Right);
        foreach (var options in new[] { Options(false) with { MaxStateRows = 3 }, Options(true) with { MaxSpillBytes = 400 } })
        {
            QueryMetrics? metrics = null;
            Assert.Throws<StateLimitException>(() =>
            {
                foreach (var batch in Bind("intersect", true, options, m => metrics = m).Read(default)) batch.Dispose();
            });
            Clean(metrics, options);
        }
    }

    [Fact]
    public void BindingRejectsDifferentWidthsTypesAndNonbooleanAll()
    {
        Write("left", new Schema([new Field("k", Int32Type.Default, true)], null),
            [new Int32Array.Builder().AppendNull().Build()], 1);
        Write("right", new Schema([new Field("k", Int64Type.Default, true)], null),
            [new Int64Array.Builder().AppendNull().Build()], 1);
        Assert.Contains("column 1", Assert.Throws<ArgumentException>(() => Bind("intersect", false, Options(false))).Message);
        Write("right", new Schema([], null), [], 1);
        Assert.Contains("number of columns", Assert.Throws<ArgumentException>(() => Bind("except", false, Options(false))).Message);
        foreach (object? all in new object?[] { null, "true", 1 })
        {
            var plan = JsonSerializer.SerializeToElement(new
            {
                op = "except", all, left = new { op = "scan", name = "left" }, right = new { op = "scan", name = "left" }
            });
            Assert.Contains("boolean", Assert.Throws<ArgumentException>(() => QueryEngine.Bind(plan,
                new Dictionary<string, string> { ["left"] = FileName("left") }, Options(false))).Message);
        }
    }

    [Fact]
    public void ExactDecimalAndTimestampTypesMustMatch()
    {
        foreach (var pair in new (IArrowType Left, IArrowType Right)[] {
            (new Decimal128Type(12, 2), new Decimal128Type(12, 3)),
            (new TimestampType(TimeUnit.Nanosecond, "UTC"), new TimestampType(TimeUnit.Microsecond, "UTC")),
            (new TimestampType(TimeUnit.Nanosecond, "UTC"), new TimestampType(TimeUnit.Nanosecond, "")) })
        {
            Write("left", new Schema([new Field("k", pair.Left, true)], null), [ArrowValues.Build(pair.Left, [null])], 1);
            Write("right", new Schema([new Field("k", pair.Right, true)], null), [ArrowValues.Build(pair.Right, [null])], 1);
            Assert.Throws<ArgumentException>(() => Bind("intersect", false, Options(false)));
        }
    }

    public void Dispose() => root.Delete(recursive: true);
}
