using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed class ParquetPairReadTests : IDisposable
{
    private const int GroupRows = 4103;
    private const int Rows = 6 * GroupRows + 37;
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-pair-ranges-");
    private string PathName => Path.Combine(root.FullName, "pairs.parquet");
    private QueryMetrics? metrics;
    private static EngineOptions Options => new(BatchSize: 1537, MaxStateRows: 32768, MaxMemoryBytes: 32 << 20)
        { ParquetParallelism = 3, ProfileOperators = true };

    private static long? Key(int i) => i / GroupRows == 1 || i % 19 == 0 ? null :
        i % 2 == 0 ? long.MaxValue - i : long.MinValue + i;
    private static int? Value(int i) => i % 5 == 0 ? null : i % 13 - 7;

    private void Write(bool dates, bool required)
    {
        var fields = new List<Field> { new("a", Int64Type.Default, true), new("b", Int32Type.Default, !required) };
        var ids = Enumerable.Range(0, Rows);
        var columns = new List<IArrowArray>
        {
            ArrowValues.Build(Int64Type.Default, ids.Select(i => (object?)Key(i))),
            ArrowValues.Build(Int32Type.Default, ids.Select(i => (object?)(required ? i : Value(i))))
        };
        if (dates)
        {
            fields.Add(new("d", Date32Type.Default, true));
            fields.Add(new("e", Date32Type.Default, false));
            columns.Add(ArrowValues.Build(Date32Type.Default, ids.Select(i => (object?)Value(i))));
            columns.Add(ArrowValues.Build(Date32Type.Default, ids.Select(i => (object)(1000 - i))));
        }
        var schema = new Schema(fields, null);
        using var batch = new RecordBatch(schema, columns, Rows);
        using var writer = new FileWriter(PathName, schema);
        writer.WriteRecordBatch(batch, GroupRows);
    }

    private IEnumerable<RecordBatch> Read(EngineOptions options, CancellationToken token = default)
    {
        var input = ParquetScan.Bind(PathName, null, null, options.BatchSize, parallelism: options.ParquetParallelism);
        var plan = new Relation(input.Schema, ct => input.KeyRanges!(0, ct).SelectMany(range => range.Read(ct)));
        return QueryResources.Execute(plan, options, token, m => metrics = m);
    }

    private static void Check(RecordBatch batch, int row, int id, bool dates, bool required)
    {
        Assert.Equal(Key(id), ((Int64Array)batch.Column(0)).GetValue(row));
        Assert.Equal(required ? id : Value(id), ((Int32Array)batch.Column(1)).GetValue(row));
        if (dates)
        {
            Assert.Equal(Value(id), ((Date32Array)batch.Column(2)).GetValue(row));
            Assert.Equal(1000 - id, ((Date32Array)batch.Column(3)).GetValue(row));
        }
    }

    private void Released()
    {
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
    }

    private List<int> Drain(EngineOptions options, bool dates, bool required)
    {
        int id = 0;
        var lengths = new List<int>();
        foreach (var batch in Read(options))
            using (batch)
            {
                lengths.Add(batch.Length);
                for (int row = 0; row < batch.Length; row++, id++) Check(batch, row, id, dates, required);
            }
        Assert.Equal(Rows, id);
        Released();
        return lengths;
    }

    [Fact]
    public void SerialKeyAndTwoDatesUseOneLaneAndPreserveNullsAndBoundaries()
    {
        Write(dates: true, required: false);
        var options = Options with { ParquetParallelism = 1 };
        var ordinary = DrainDates(options with { MaxMemoryBytes = 65536 });
        Assert.Equal(0, metrics!.ParquetPairRows);
        Assert.Equal(ordinary, DrainDates(options));
        Assert.Equal(Rows, metrics.ParquetPairRows);
        Assert.Equal(0, metrics.ParquetQueuedBatches);
        Assert.Equal(1, metrics.MaxParquetReadersPerScan);

        List<int> DrainDates(EngineOptions limits)
        {
            var input = ParquetScan.Bind(PathName, ["a", "d", "e"], null, limits.BatchSize, parallelism: 1);
            var lengths = new List<int>();
            int id = 0;
            foreach (var batch in QueryResources.Execute(input, limits, default, m => metrics = m))
                using (batch)
                {
                    lengths.Add(batch.Length);
                    for (int i = 0; i < batch.Length; i++, id++)
                    {
                        Assert.Equal(Key(id), ((Int64Array)batch.Column(0)).GetValue(i));
                        Assert.Equal(Value(id), ((Date32Array)batch.Column(1)).GetValue(i));
                        Assert.Equal(1000 - id, ((Date32Array)batch.Column(2)).GetValue(i));
                    }
                }
            Assert.Equal(Rows, id);
            Released();
            return lengths;
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public void MatchesOrdinaryDecodingAcrossNullsAndPartialGroups(bool dates, bool required)
    {
        Write(dates, required);
        var ordinary = Drain(Options with { ParquetParallelism = 1 }, dates, required);
        Assert.Equal(0, metrics!.ParquetPairRows);
        long calls = metrics.ParquetDecoderCalls;
        Assert.Equal(ordinary, Drain(Options, dates, required));
        Assert.Equal(Rows, metrics!.ParquetPairRows);
        Assert.Equal(Rows, metrics.ParquetDecoderRows);
        Assert.Equal(calls, metrics.ParquetDecoderCalls);
        Assert.Equal(ordinary, Drain(Options with { MaxMemoryBytes = 65536 }, dates, required));
        Assert.Equal(0, metrics!.ParquetPairRows);
        Assert.Equal(ordinary, Drain(Options with { ProfileOperators = false }, dates, required));
        Assert.Equal(0, metrics!.ParquetPairRows);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void SharedSliceOutlivesReaderAndLaterPoolRentals(bool cancel)
    {
        Write(true, false);
        using var stop = new CancellationTokenSource();
        using var reader = Read(Options, stop.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var slice = reader.Current.SliceShared(3, 1455);
        reader.Current.Dispose();
        if (cancel)
        {
            stop.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        }
        reader.Dispose();
        Released();
        Assert.True(metrics!.ParquetPairRows > 0);
        Drain(Options, true, false);
        for (int i = 0; i < slice.Length; i++) Check(slice, i, i + 3, true, false);
    }

    [Fact]
    public void ShortColumnsLeaveOnlyZeroPaddingInSharedBuckets()
    {
        Write(false, true);
        foreach (var batch in Read(Options))
            using (batch)
            {
                var bytes = batch.Column(0).Data.Buffers[1].Span;
                Assert.False(bytes[(batch.Length * sizeof(long))..].ContainsAnyExcept((byte)0));
                bytes = batch.Column(1).Data.Buffers[1].Span;
                Assert.False(bytes[(batch.Length * sizeof(int))..].ContainsAnyExcept((byte)0));
            }
        Released();
        Assert.Equal(Rows, metrics!.ParquetPairRows);
    }

    public void Dispose() => root.Delete(recursive: true);
}
