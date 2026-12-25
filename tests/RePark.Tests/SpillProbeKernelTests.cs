using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class SpillProbeKernelTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("qengine-spill-probe-");
    private string Spill => Path.Combine(root.FullName, "spill");

    private void Write(string name, Field[] fields, params IArrowArray[] arrays)
    {
        var schema = new Schema(fields, null);
        using var stream = File.Create(Path.Combine(root.FullName, name + ".arrows"));
        using var writer = new ArrowStreamWriter(stream, schema);
        using var batch = new RecordBatch(schema, arrays, arrays[0].Length);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
    }

    private Relation Bind(string mode, Action<QueryMetrics> completed, EngineOptions? options = null,
        string[]? keys = null)
    {
        var plan = new
        {
            op = "join", how = mode, keys = keys ?? ["k"],
            left = new { op = "scan", name = "left" }, right = new { op = "scan", name = "right" }
        };
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), new Dictionary<string, string>
        {
            ["left"] = Path.Combine(root.FullName, "left.arrows"),
            ["right"] = Path.Combine(root.FullName, "right.arrows")
        }, (options ?? new(BatchSize: 3, SpillDirectory: Spill)) with { ReorderJoins = false }, completed);
    }

    private static IArrowArray Keys(string kind, long?[] keys)
    {
        if (kind is "i32" or "date")
        {
            var builder = new Int32Array.Builder();
            foreach (var key in keys)
                if (key is { } value) builder.Append((int)value);
                else builder.AppendNull();
            var values = builder.Build();
            return kind == "i32" ? values : new Date32Array(values.ValueBuffer, values.NullBitmapBuffer,
                values.Length, values.NullCount, 0);
        }
        if (kind is "i64" or "time")
        {
            var builder = new Int64Array.Builder();
            foreach (var key in keys)
                if (key is { } value) builder.Append(value);
                else builder.AppendNull();
            var values = builder.Build();
            return kind == "i64" ? values : new TimestampArray(new TimestampType(TimeUnit.Nanosecond, "UTC"),
                values.ValueBuffer, values.NullBitmapBuffer, values.Length, values.NullCount, 0);
        }
        if (kind == "decimal")
        {
            var builder = new Decimal128Array.Builder(new Decimal128Type(38, 7));
            byte[] bytes = new byte[16];
            foreach (var key in keys)
                if (key is { } value)
                {
                    BinaryPrimitives.WriteInt128LittleEndian(bytes, (Int128.One << 100) + value);
                    builder.Append(bytes);
                }
                else builder.AppendNull();
            return builder.Build();
        }
        return new StringArray.Builder().AppendRange(keys.Select(key => key?.ToString())).Build();
    }

    [Theory]
    [InlineData("i32", "inner")]
    [InlineData("i32", "left")]
    [InlineData("i32", "left_semi")]
    [InlineData("i32", "left_anti")]
    [InlineData("i64", "inner")]
    [InlineData("i64", "left")]
    [InlineData("i64", "left_semi")]
    [InlineData("i64", "left_anti")]
    [InlineData("date", "inner")]
    [InlineData("time", "left")]
    [InlineData("decimal", "left_semi")]
    [InlineData("text", "left_anti")]
    public void ResidentProbePreservesNullsDuplicatesOrderAndLogicalTypes(string kind, string mode)
    {
        long?[] left = [1, null, 2, 1, 3, 4, 2, null, 4, 8];
        long?[] right = [2, 1, 1, null, 4];
        var leftKeys = Keys(kind, left);
        var rightKeys = Keys(kind, right);
        Write("left", [new Field("id", Int32Type.Default, false), new Field("k", leftKeys.Data.DataType, true),
                new Field("text", StringType.Default, true)],
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, left.Length)).Build(), leftKeys,
            new StringArray.Builder().AppendRange(left.Select((_, i) => i % 3 == 0 ? null : $"界{i}")).Build());
        Write("right", [new Field("value", Int32Type.Default, false), new Field("k", rightKeys.Data.DataType, true)],
            new Int32Array.Builder().AppendRange(Enumerable.Range(10, right.Length)).Build(), rightKeys);
        QueryMetrics? metrics = null;
        var relation = Bind(mode, m => metrics = m);
        var batches = relation.Read(default).ToList();
        try
        {
            var actual = new List<(int Id, int? Right)>();
            foreach (var batch in batches)
            {
                Assert.InRange(batch.Length, 1, 3);
                int idColumn = batch.Schema.GetFieldIndex("id");
                int keyColumn = batch.Schema.GetFieldIndex("k");
                int textColumn = batch.Schema.GetFieldIndex("text");
                for (int row = 0; row < batch.Length; row++)
                {
                    int id = ((Int32Array)batch.Column(idColumn)).GetValue(row)!.Value;
                    actual.Add((id, mode is "left_semi" or "left_anti" ? null :
                        ((Int32Array)batch.Column(batch.Schema.GetFieldIndex("value"))).GetValue(row)));
                    Assert.Equal(id % 3 == 0 ? null : $"界{id}", ((StringArray)batch.Column(textColumn)).GetString(row));
                    Assert.Equal(!left[id].HasValue, batch.Column(keyColumn).IsNull(row));
                    if (left[id] is { } key && kind == "time")
                        Assert.Equal(key, ((TimestampArray)batch.Column(keyColumn)).GetValue(row));
                    if (left[id] is { } coefficient && kind == "decimal")
                        Assert.Equal((Int128.One << 100) + coefficient,
                            BinaryPrimitives.ReadInt128LittleEndian(((Decimal128Array)batch.Column(keyColumn)).GetBytes(row)));
                }
            }
            var expected = new List<(int, int?)>();
            for (int row = 0; row < left.Length; row++)
            {
                var matching = Enumerable.Range(0, right.Length).Where(i => left[row].HasValue && left[row] == right[i]).ToArray();
                if (mode is "left_semi" or "left_anti")
                {
                    if ((matching.Length != 0) == (mode == "left_semi")) expected.Add((row, null));
                }
                else
                {
                    foreach (int match in matching) expected.Add((row, match + 10));
                    if (matching.Length == 0 && mode == "left") expected.Add((row, null));
                }
            }
            Assert.Equal(expected, actual);
            Assert.NotNull(metrics);
            Assert.Equal(0, metrics.SpillRuns);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
            Assert.Equal(0, metrics.CurrentSpillBytes);
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    [Theory]
    [InlineData("inner")]
    [InlineData("left_semi")]
    public void RejectedWideProbeRowsAllocateNoScalarPayload(string mode)
    {
        const int count = 2048;
        Write("left", [new Field("k", Int64Type.Default, false), new Field("text", StringType.Default, false)],
            Keys("i64", Enumerable.Range(0, count).Select(i => (long?)i).ToArray()),
            new StringArray.Builder().AppendRange(Enumerable.Repeat(new string('界', 1024), count)).Build());
        Write("right", [new Field("k", Int64Type.Default, false)], Keys("i64", [-1]));
        QueryMetrics? metrics = null;
        var join = Bind(mode, m => metrics = m, new(BatchSize: 257, MaxMemoryBytes: 8192, SpillDirectory: Spill));
        var scan = QueryEngine.Bind(JsonSerializer.SerializeToElement(new { op = "scan", name = "left" }),
            new Dictionary<string, string> { ["left"] = Path.Combine(root.FullName, "left.arrows") }, new(BatchSize: 257));
        long Measure(Relation relation)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            foreach (var batch in relation.Read(default)) batch.Dispose();
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
        Measure(join);
        Measure(scan);
        long scanBytes = Measure(scan);
        long joinBytes = Measure(join);
        // The same IPC scan is the baseline. Capturing or decoding the rejected
        // probe payload would add more than four megabytes of managed strings.
        Assert.InRange(joinBytes - scanBytes, -128 * 1024, 128 * 1024);
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.SpillRuns);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData("left_semi", false, false)]
    [InlineData("left_semi", true, false)]
    [InlineData("left_semi", false, true)]
    [InlineData("left_semi", true, true)]
    [InlineData("left_anti", false, true)]
    [InlineData("left_anti", true, true)]
    public void CancellingOrDisposingResidentProbeReleasesAccountsAndKeepsReturnedView(
        string mode, bool cancel, bool compact)
    {
        Write("left", [new Field("k", Int32Type.Default, false), new Field("text", StringType.Default, false)],
            Keys("i32", Enumerable.Repeat<long?>(7, 20).ToArray()),
            new StringArray.Builder().AppendRange(Enumerable.Range(0, 20).Select(i => $"value{i}")).Build());
        Write("right", [new Field("k", Int32Type.Default, false)], Keys("i32", [mode == "left_semi" ? 7 : 8]));
        QueryMetrics? metrics = null;
        var relation = Bind(mode, m => metrics = m,
            new(BatchSize: 3, SpillDirectory: Spill) { CompactKeyJoin = compact });
        using var cancellation = new CancellationTokenSource();
        using var iterator = relation.Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        else iterator.Dispose();
        Assert.NotNull(metrics);
        Assert.Equal(compact ? 1 : 0, metrics.CompactKeyBuildRows);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal("value2", ((StringArray)output.Column(1)).GetString(2));
    }

    [Theory]
    [InlineData("left_semi", true)]
    [InlineData("left_semi", false)]
    [InlineData("left_anti", true)]
    [InlineData("left_anti", false)]
    public void ResidentOutputReservationFailsWithinBudgetAndReleasesAccounts(string mode, bool compact)
    {
        Write("left", [new Field("k", Int32Type.Default, false), new Field("text", StringType.Default, false)],
            Keys("i32", [7]), new StringArray.Builder().Append(new string('界', 4096)).Build());
        Write("right", [new Field("k", Int32Type.Default, false)], Keys("i32", [mode == "left_semi" ? 7 : 8]));
        QueryMetrics? metrics = null;
        var relation = Bind(mode, m => metrics = m,
            new(MaxMemoryBytes: 4096, SpillDirectory: Spill) { CompactKeyJoin = compact });
        var error = Assert.Throws<StateLimitException>(() => relation.Read(default).ToList());
        Assert.Contains("maxMemoryBytes", error.Message);
        Assert.NotNull(metrics);
        Assert.InRange(metrics.PeakMemoryBytes, 1, 4096);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void UniqueInnerProbeReleasesKeysAndPendingSelectionOnOutputRefusal(bool compact)
    {
        var key = new Field("k", Int32Type.Default, false);
        var probe = new Schema([key, new Field("text", StringType.Default, false)], null);
        var build = new Schema([key], null);
        var left = new Relation(probe, _ => [new RecordBatch(probe,
            [Keys("i32", [1, 7, 2]),
             new StringArray.Builder().Append("ok").Append("miss").Append(new string('界', 4096)).Build()], 3)]);
        var right = new Relation(build, _ => [new RecordBatch(build, [Keys("i32", [1, 2])], 2)]) { UniqueKey = 0 };
        var node = JsonSerializer.SerializeToElement(new { left = 0, right = 1, keys = new[] { "k" }, how = "inner" });
        var options = new EngineOptions(MaxMemoryBytes: 4096, SpillDirectory: Spill) { CompactKeyJoin = compact };
        var relation = RelationalOps.Join(node, input => input.GetInt32() == 0 ? left : right, options);
        QueryMetrics? metrics = null;
        using var reader = QueryResources.Execute(relation, options, default, m => metrics = m).GetEnumerator();
        var error = Assert.Throws<StateLimitException>(() => reader.MoveNext());
        Assert.Contains("Join output buffer exceeded maxMemoryBytes", error.Message);
        Assert.Equal(compact ? 2 : 0, metrics!.CompactKeyBuildRows);
        Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        if (Directory.Exists(Spill)) Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));
    }

    [Theory]
    [InlineData("left", 4)]
    [InlineData("left_anti", 4)]
    [InlineData("left_semi", 0)]
    [InlineData("inner", 0)]
    public void EmptyBuildRetainsProbeNullsOnlyForPreservingModes(string mode, int expected)
    {
        Write("left", [new Field("k", Int64Type.Default, true)], Keys("i64", [null, 0, long.MinValue, long.MaxValue]));
        Write("right", [new Field("k", Int64Type.Default, true)], Keys("i64", [null, null]));
        QueryMetrics? metrics = null;
        var batches = Bind(mode, m => metrics = m).Read(default).ToList();
        try
        {
            Assert.Equal(expected, batches.Sum(batch => batch.Length));
            if (expected != 0)
            {
                Assert.True(batches[0].Column(0).IsNull(0));
                Assert.Equal(long.MaxValue, ((Int64Array)batches[^1].Column(0)).GetValue(batches[^1].Length - 1));
            }
            Assert.NotNull(metrics);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    [Fact]
    public void DoubleKeyEqualityKeepsProbeSignedZeroAndNanPayload()
    {
        double nan = BitConverter.Int64BitsToDouble(unchecked((long)0x7ff8000000000042UL));
        double[] left = [0d, -0d, nan, double.NaN, 9d];
        Write("left", [new Field("k", DoubleType.Default, false)],
            new DoubleArray.Builder().AppendRange(left).Build());
        Write("right", [new Field("k", DoubleType.Default, false)],
            new DoubleArray.Builder().AppendRange([-0d, double.NaN, 0d]).Build());
        var batches = Bind("inner", _ => { }).Read(default).ToList();
        try
        {
            var bits = batches.SelectMany(batch => Enumerable.Range(0, batch.Length)
                .Select(row => BitConverter.DoubleToInt64Bits(((DoubleArray)batch.Column(0)).GetValue(row)!.Value))).ToArray();
            Assert.Equal(new[] { left[0], left[0], left[1], left[1], left[2], left[3] }
                .Select(BitConverter.DoubleToInt64Bits), bits);
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    [Fact]
    public void CompositeProbeKeysRequireEveryComponentAndRetainNullAntiRows()
    {
        Write("left", [new Field("id", Int32Type.Default, false), new Field("k", Int32Type.Default, true),
                new Field("tag", StringType.Default, true)],
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, 7)).Build(), Keys("i32", [1, 1, 2, 1, null, 2, 2]),
            new StringArray.Builder().AppendRange(["a", "b", "a", "a", "a", null, "b"]).Build());
        Write("right", [new Field("k", Int32Type.Default, true), new Field("tag", StringType.Default, true)],
            Keys("i32", [1, 2, 1, null]), new StringArray.Builder().AppendRange(["a", "b", "a", "a"]).Build());
        var batches = Bind("left_anti", _ => { }, keys: ["k", "tag"]).Read(default).ToList();
        try
        {
            Assert.Equal(new[] { 1, 2, 4, 5 }, batches.SelectMany(batch => Enumerable.Range(0, batch.Length)
                .Select(row => ((Int32Array)batch.Column(batch.Schema.GetFieldIndex("id"))).GetValue(row)!.Value)));
        }
        finally { foreach (var batch in batches) batch.Dispose(); }
    }

    public void Dispose() => root.Delete(recursive: true);
}
