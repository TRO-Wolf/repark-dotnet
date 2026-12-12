using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class FilterKernelTests : IDisposable
{
    private const int Rows = 1109;
    private static readonly TimestampType Timestamp = new(TimeUnit.Nanosecond, "UTC");
    private static readonly Decimal128Type Decimal = new(18, 2);
    private static readonly Schema InputSchema = new([
        new Field("id", Int32Type.Default, false),
        new Field("x", Int32Type.Default, true),
        new Field("y", Int64Type.Default, true),
        new Field("missing", Int64Type.Default, true),
        new Field("value", DoubleType.Default, true),
        new Field("day", Date32Type.Default, true),
        new Field("instant", Timestamp, true),
        new Field("amount", Decimal, true),
        new Field("flag", BooleanType.Default, true),
        new Field("text", StringType.Default, true)
    ], null);

    private readonly string path = Path.GetTempFileName();
    private static int X(int row) => (row % 11) switch { 0 => int.MinValue, 1 => int.MaxValue, _ => row % 7 - 3 };
    private static long Y(int row) => (row % 13) switch { 0 => long.MinValue, 1 => long.MaxValue, _ => row % 9 - 4 };
    private static bool Missing(int row) => row % 5 == 0;
    private static bool MissingY(int row) => row % 7 == 0;
    private static double Value(int row) => (row % 11) switch { 0 => -0.0, 1 => double.NaN, 2 => double.PositiveInfinity, _ => row / 7.0 };
    private static string Text(int row) => row % 3 == 0 ? "" : $"é😀row{row}";

    public FilterKernelTests()
    {
        var rows = Enumerable.Range(0, Rows);
        var xs = new Int32Array.Builder();
        var ys = new Int64Array.Builder();
        var missing = new Int64Array.Builder();
        var values = new DoubleArray.Builder();
        var dates = new Date32Array.Builder();
        var instants = new Int64Array.Builder();
        var amounts = new Decimal128Array.Builder(Decimal);
        var flags = new BooleanArray.Builder();
        var text = new StringArray.Builder();
        foreach (int row in rows)
        {
            if (Missing(row)) xs.AppendNull(); else xs.Append(X(row));
            if (MissingY(row)) ys.AppendNull(); else ys.Append(Y(row));
            missing.AppendNull();
            if (Missing(row))
            {
                values.AppendNull(); dates.AppendNull(); instants.AppendNull(); amounts.AppendNull();
                flags.AppendNull(); text.AppendNull();
            }
            else
            {
                values.Append(Value(row)); dates.Append(DateTime.UnixEpoch.AddDays(row - 500));
                // Store raw nanoseconds, including negative values and sub-microsecond instants.
                instants.Append(row * 987_654_321L - 500_000_000_123L);
                amounts.Append(row / 100m); flags.Append(row % 2 == 0); text.Append(Text(row));
            }
        }
        using var instantValues = instants.Build();
        using var batch = new RecordBatch(InputSchema, [
            new Int32Array.Builder().AppendRange(rows).Build(), xs.Build(), ys.Build(), missing.Build(),
            values.Build(), dates.Build(), new TimestampArray(Timestamp, instantValues.ValueBuffer,
                instantValues.NullBitmapBuffer, Rows, instantValues.NullCount, 0),
            amounts.Build(), flags.Build(), text.Build()
        ], Rows);
        using var writer = new ArrowStreamWriter(File.Create(path), InputSchema);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private Relation Bind(string sql, int batchSize) => QueryEngine.Bind(
        JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)), new Dictionary<string, string> { ["t"] = path },
        new(BatchSize: batchSize));

    [Theory]
    [InlineData(3)]
    [InlineData(31)]
    [InlineData(63)]
    [InlineData(64)]
    [InlineData(65)]
    [InlineData(79)]
    [InlineData(1025)]
    [InlineData(8192)]
    public void IntegerMaskSelectionMatchesScalarProjection(int batchSize)
    {
        // Projection uses the typed scalar expression compiler and is independent of the filter kernel.
        string[] predicates = [
            "x = 0", "x != 0", "x < 0", "x <= 0", "x > 0", "x >= 0",
            "y = 0", "y != 0", "y < 0", "y <= 0", "y > 0", "y >= 0",
            "0 < x", "0 <= y", "0 > x", "0 >= y", "0 = x", "0 != y",
            "x >= -2147483648", "x < 2147483648", "x = 2147483648", "x > -2147483649",
            "y = -9223372036854775808", "y <= 9223372036854775807",
            "x < CAST(0 AS BIGINT)", "x < 0.5", "x = y",
            "NOT (x < 0 OR y > 0)", "NOT (x < 0 AND y > 0)",
            "(x = 0 AND y = 0) OR (NOT (x >= 2) AND y <= 1)",
            "NOT (x = 1 OR NOT (y = 2 AND x > 0))",
            "missing = 0", "NOT (missing = 0)", "missing = 0 OR x = 1",
            "NOT (missing = 0 AND x = 1)", "missing = 0 AND x = 1",
            "id >= 0", "id < 0", "id < 2 OR id > 1103"
        ];
        foreach (string predicate in predicates)
        {
            var expected = new List<int>();
            foreach (var batch in Bind($"SELECT id, ({predicate}) AS selected FROM t", batchSize).Read(default))
            {
                using (batch)
                {
                    var ids = (Int32Array)batch.Column(0);
                    var selected = (BooleanArray)batch.Column(1);
                    for (int row = 0; row < batch.Length; row++)
                        if (selected.GetValue(row) == true) expected.Add(ids.GetValue(row)!.Value);
                }
            }
            var actual = new List<int>();
            foreach (var batch in Bind($"SELECT id FROM t WHERE {predicate}", batchSize).Read(default))
                using (batch) actual.AddRange(((Int32Array)batch.Column(0)).ToArray().Select(id => id!.Value));
            Assert.True(expected.SequenceEqual(actual), $"Selection disagreed with scalar projection: {predicate}");
        }
    }

    [Theory]
    [InlineData(65)]
    [InlineData(1031)]
    public void SparseGatherRetainsAllTypesAfterSourceDisposalAndIpcRoundTrip(int batchSize)
    {
        // Includes both sliced and noncontiguous gathers from offset input batches.
        var output = Bind("SELECT * FROM t WHERE x = 0 OR y > 3", batchSize).Read(default).ToList();
        using var memory = new MemoryStream();
        try
        {
            using var writer = new ArrowStreamWriter(memory, InputSchema, leaveOpen: true);
            writer.WriteStart();
            foreach (var batch in output) writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        finally
        {
            foreach (var batch in output) batch.Dispose();
        }
        memory.Position = 0;
        using var reader = new ArrowStreamReader(memory);
        var ids = new List<int>();
        while (reader.ReadNextRecordBatch() is { } batch)
        {
            using (batch)
            {
                for (int row = 0; row < batch.Length; row++)
                {
                    int id = ((Int32Array)batch.Column(0)).GetValue(row)!.Value;
                    ids.Add(id);
                    Assert.Equal(Missing(id) ? (int?)null : X(id), ((Int32Array)batch.Column(1)).GetValue(row));
                    Assert.Equal(MissingY(id) ? (long?)null : Y(id), ((Int64Array)batch.Column(2)).GetValue(row));
                    Assert.True(batch.Column(3).IsNull(row));
                    double? value = ((DoubleArray)batch.Column(4)).GetValue(row);
                    if (Missing(id)) Assert.Null(value);
                    else Assert.Equal(BitConverter.DoubleToInt64Bits(Value(id)), BitConverter.DoubleToInt64Bits(value!.Value));
                    Assert.Equal(Missing(id) ? (int?)null : id - 500, ((Date32Array)batch.Column(5)).GetValue(row));
                    Assert.Equal(Missing(id) ? (long?)null : id * 987_654_321L - 500_000_000_123L,
                        ((TimestampArray)batch.Column(6)).GetValue(row));
                    var timestamp = Assert.IsType<TimestampType>(batch.Column(6).Data.DataType);
                    Assert.Equal(Timestamp.Unit, timestamp.Unit);
                    Assert.Equal(Timestamp.Timezone, timestamp.Timezone);
                    Assert.Equal(Missing(id) ? (decimal?)null : id / 100m, ((Decimal128Array)batch.Column(7)).GetValue(row));
                    Assert.Equal(Missing(id) ? (bool?)null : id % 2 == 0, ((BooleanArray)batch.Column(8)).GetValue(row));
                    Assert.Equal(Missing(id) ? null : Text(id), ((StringArray)batch.Column(9)).GetString(row));
                }
            }
        }
        Assert.Equal(Enumerable.Range(0, Rows).Where(id => !Missing(id) && X(id) == 0 || !MissingY(id) && Y(id) > 3), ids);
    }

    [Fact]
    public void GatherPreservesEmptyStringsAndAllNullSelections()
    {
        var emptyStrings = Bind("SELECT text FROM t WHERE id = 3 OR id = 6 OR id = 9", 65);
        using var empty = Assert.Single(emptyStrings.Read(default));
        var text = Assert.IsType<StringArray>(empty.Column(0));
        Assert.Equal(0, text.NullCount);
        Assert.Equal(3, text.Length);
        Assert.All(Enumerable.Range(0, 3), i => Assert.Equal("", text.GetString(i)));

        var allNulls = Bind("SELECT text, x, value FROM t WHERE id = 0 OR id = 5 OR id = 10", 65);
        using var missing = Assert.Single(allNulls.Read(default));
        Assert.Equal(3, missing.Length);
        foreach (var array in missing.Arrays)
            Assert.Equal(3, array.NullCount);
    }

    [Fact]
    public void CheckedExpressionsAndCancellationRetainScalarSemantics()
    {
        var empty = Bind("SELECT id FROM t WHERE id < 0 AND (id + 2147483647) > 0", 65);
        Assert.Empty(empty.Read(default));
        var all = Bind("SELECT id FROM t WHERE id >= 0 OR (id + 2147483647) > 0", 65);
        int count = 0;
        foreach (var batch in all.Read(default))
            using (batch) count += batch.Length;
        Assert.Equal(Rows, count);

        var overflow = Bind("SELECT id FROM t WHERE id >= 0 AND (id + 2147483647) > 0", 65);
        Assert.Throws<OverflowException>(() => overflow.Read(default).ToList());

        using var cancellation = new CancellationTokenSource();
        using var batches = Bind("SELECT * FROM t WHERE x = 0 OR y > 3", 65).Read(cancellation.Token).GetEnumerator();
        Assert.True(batches.MoveNext());
        batches.Current.Dispose();
        cancellation.Cancel();
        Assert.Throws<OperationCanceledException>(() => batches.MoveNext());
    }

    public void Dispose() => File.Delete(path);
}
