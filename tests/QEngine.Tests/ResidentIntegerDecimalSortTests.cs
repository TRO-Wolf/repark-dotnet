using System.Buffers.Binary;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class ResidentIntegerDecimalSortTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("typed-resident-sort-");
    private static readonly Decimal128Type AmountType = new(38, 7);
    private static readonly Int128 Wide = Int128.Parse("90000000000000000000000000000000000000");
    private string Input => Path.Combine(root.FullName, "input.arrows");
    private static Int128? Amount(int i) => i % 7 == 0 ? null : (i % 5 - 2) * (Wide / 3);
    private static long? Integer(int i) => i % 11 == 0 ? null : i % 13;

    private void Write(bool wide, bool reverse)
    {
        var fields = new Field[] { new("id", wide ? Int64Type.Default : Int32Type.Default, true), new("amount", AmountType, true) };
        if (reverse) System.Array.Reverse(fields);
        var schema = new Schema(fields, null);
        using var writer = new ArrowStreamWriter(File.Create(Input), schema);
        writer.WriteStart();
        foreach (var chunk in Enumerable.Range(0, 97).Chunk(29))
        {
            var ints = new Int32Array.Builder();
            var longs = new Int64Array.Builder();
            var amounts = new Decimal128Array.Builder(AmountType);
            foreach (int i in chunk)
            {
                if (Integer(i) is long value) { ints.Append((int)value); longs.Append(value); }
                else { ints.AppendNull(); longs.AppendNull(); }
                if (Amount(i) is Int128 amount)
                {
                    byte[] bytes = new byte[16];
                    BinaryPrimitives.WriteInt128LittleEndian(bytes, amount);
                    amounts.Append(bytes);
                }
                else amounts.AppendNull();
            }
            IArrowArray[] columns = [wide ? longs.Build() : ints.Build(), amounts.Build()];
            if (reverse) System.Array.Reverse(columns);
            using var batch = new RecordBatch(schema, columns, chunk.Length);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
    }

    private Relation Bind(bool descending, bool? first, bool second, EngineOptions options, Action<QueryMetrics>? done = null)
    {
        var keys = new List<Dictionary<string, object?>> { new() { ["column"] = "amount", ["descending"] = descending } };
        if (first.HasValue) keys[0]["nullsFirst"] = first.Value;
        if (second) keys.Add(new() { ["column"] = "id", ["descending"] = true, ["nullsFirst"] = true });
        return QueryEngine.Bind(JsonSerializer.SerializeToElement(new { op = "sort", input = new { op = "scan", name = "t" }, keys }),
            new Dictionary<string, string> { ["t"] = Input }, options, done);
    }

    private static List<(long?, Int128?)> Read(Relation relation)
    {
        var rows = new List<(long?, Int128?)>();
        foreach (var batch in relation.Read(default))
            using (batch)
            {
                int integer = batch.Schema.GetFieldIndex("id");
                var amounts = (Decimal128Array)batch.Column(1 - integer);
                for (int i = 0; i < batch.Length; i++)
                    rows.Add((batch.Column(integer) is Int64Array longs ? longs.GetValue(i) : ((Int32Array)batch.Column(integer)).GetValue(i),
                        amounts.IsNull(i) ? null : BinaryPrimitives.ReadInt128LittleEndian(amounts.GetBytes(i))));
            }
        return rows;
    }

    [Theory]
    [InlineData(false, null)]
    [InlineData(true, null)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(true, false)]
    public void StableTypedRowsMatchNullPlacementAndWideCoefficientsAcrossSlicedBatches(bool descending, bool? first)
    {
        foreach (bool wide in new[] { false, true })
        foreach (bool reverse in new[] { false, true })
        foreach (bool second in new[] { false, true })
        {
            Write(wide, reverse);
            bool nullsFirst = first ?? !descending;
            var expected = Enumerable.Range(0, 97).OrderBy(i => Amount(i).HasValue ? nullsFirst ? 1 : 0 : nullsFirst ? 0 : 1);
            expected = descending ? expected.ThenByDescending(Amount) : expected.ThenBy(Amount);
            if (second) expected = expected.ThenBy(i => Integer(i).HasValue).ThenByDescending(Integer);
            foreach (bool spill in new[] { false, true })
            {
                QueryMetrics? metrics = null;
                var options = new EngineOptions(BatchSize: 3, MaxStateRows: spill ? 7 : 97, MaxMemoryBytes: 64 * 1024,
                    SpillDirectory: spill ? Path.Combine(root.FullName, "spill") : null);
                Assert.Equal(expected.Select(i => (Integer(i), Amount(i))), Read(Bind(descending, first, second, options, m => metrics = m)));
                Assert.Equal(0, metrics!.CurrentMemoryBytes);
                Assert.InRange(metrics.PeakMemoryBytes, 1, options.MaxMemoryBytes);
                Assert.Equal(0, metrics.CurrentSpillBytes);
            }
        }
    }

    [Fact]
    public void LimitsAndCancellationReleaseStateAndReturnedBatchStaysValid()
    {
        Write(true, false);
        QueryMetrics? metrics = null;
        var options = new EngineOptions(BatchSize: 3, MaxStateRows: 97, MaxMemoryBytes: 64 * 1024);
        foreach (var limited in new[] { options with { MaxStateRows = 96 }, options with { MaxMemoryBytes = 1024 } })
        {
            Assert.Throws<StateLimitException>(() => Read(Bind(true, false, false, limited, m => metrics = m)));
            Assert.Equal(0, metrics!.CurrentMemoryBytes);
        }
        using var cts = new CancellationTokenSource();
        using var iterator = Bind(true, false, false, options, m => metrics = m).Read(cts.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        cts.Cancel();
        Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(Wide / 3 * 2, BinaryPrimitives.ReadInt128LittleEndian(((Decimal128Array)output.Column(1)).GetBytes(0)));
    }

    public void Dispose() => root.Delete(recursive: true);
}
