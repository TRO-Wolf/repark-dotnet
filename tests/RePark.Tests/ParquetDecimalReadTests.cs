using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp;
using ParquetSharp.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed class ParquetDecimalReadTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-decimal-scan-");
    private string FileName => Path.Combine(root.FullName, "numbers.parquet");
    private const int BatchSize = 1537;
    private const int Groups = 8;
    private static EngineOptions Options => new(BatchSize: BatchSize, MaxMemoryBytes: 32 << 20)
        { ParquetParallelism = 3, ProfileOperators = true };
    private QueryMetrics? metrics;

    private static long Value(int row) => (row % 2 == 0 ? 1L : -1L) * (999_999_999_999_999_999L - row);
    private static bool Missing(int row) => row % 7 == 2 || row / BatchSize == 3;

    private void Write(int groupRows, bool integer = true, bool twoKeys = false)
    {
        var type = new Decimal128Type(18, 3);
        var fields = new List<Field> { new("id", Int32Type.Default, false), new("amount", type, true),
            new("required", type, false), new("date", Date32Type.Default, true) };
        if (twoKeys) fields.Add(new Field("other", Int64Type.Default, true));
        var schema = new Schema(fields, null);
        int rows = groupRows * Groups + 37;
        var ids = new Int32Array.Builder();
        var amounts = new Decimal128Array.Builder(type);
        var required = new Decimal128Array.Builder(type);
        var dates = new Date32Array.Builder();
        for (int i = 0; i < rows; i++)
        {
            ids.Append(i);
            if (Missing(i)) amounts.AppendNull();
            else DecimalMath.Append(amounts, Value(i));
            DecimalMath.Append(required, -Value(i));
            if (i % 3 == 0) dates.AppendNull();
            else dates.Append(DateTime.UnixEpoch.AddDays(i - 50));
        }
        var columns = new List<IArrowArray> { ids.Build(), amounts.Build(), required.Build(), dates.Build() };
        if (twoKeys) columns.Add(ArrowValues.Build(Int64Type.Default,
            Enumerable.Range(0, rows).Select(i => Missing(i) ? null : (object)(long.MinValue + i))));
        using var batch = new RecordBatch(schema, columns, rows);
        using var builder = new WriterPropertiesBuilder();
        if (integer) builder.EnableStoreDecimalAsInteger();
        using var properties = builder.Build();
        using var writer = new FileWriter(FileName, schema, properties);
        writer.WriteRecordBatch(batch, groupRows);
    }

    private IEnumerable<RecordBatch> Read(EngineOptions options, bool coalesce, CancellationToken ct = default)
    {
        var source = ParquetScan.Bind(FileName, null, null, options.BatchSize,
            parallelism: options.ParquetParallelism, coalesce: coalesce);
        return QueryResources.Execute(source, options, ct, m => metrics = m);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public void MixedTextAndDecimalPagesKeepOffsetsNullsAndOwners(int readers)
    {
        const int size = 8192;
        const int total = size * 5 + 37;
        var type = new Decimal128Type(18, 3);
        var schema = new Schema([new Field("first", StringType.Default, true),
            new Field("amount", type, true), new Field("id", Int32Type.Default, false),
            new Field("other", StringType.Default, true), new Field("credit", type, true)], null);
        var first = new StringArray.Builder();
        var second = new StringArray.Builder();
        var amount = new Decimal128Array.Builder(type);
        var credit = new Decimal128Array.Builder(type);
        for (int i = 0; i < total; i++)
        {
            if (i % 19 == 0) first.AppendNull(); else first.Append($"key-{i}");
            if (i % 4 == 1) second.AppendNull(); else second.Append(i % 4 == 0 ? "" : "ü");
            if (Missing(i)) amount.AppendNull(); else DecimalMath.Append(amount, Value(i));
            DecimalMath.Append(credit, -Value(i));
        }
        using (var page = new RecordBatch(schema, [first.Build(), amount.Build(),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, total)).Build(), second.Build(), credit.Build()], total))
        using (var builder = new WriterPropertiesBuilder())
        using (var properties = Properties(builder))
        using (var writer = new FileWriter(FileName, schema, properties))
            writer.WriteRecordBatch(page, size);

        static WriterProperties Properties(WriterPropertiesBuilder builder)
        {
            builder.EnableStoreDecimalAsInteger();
            return builder.Build();
        }

        var options = Options with { ParquetParallelism = readers };
        var pages = Read(options, false).ToList();
        try
        {
            Assert.Equal(total, metrics!.ParquetDecimalRows);
            Assert.Equal(total, metrics.ParquetDecoderRows);
            Assert.Equal(0, metrics.CurrentMemoryBytes);
            // Reuse the readers and scratch before inspecting retained output.
            foreach (var batch in Read(options, false)) batch.Dispose();
            int i = 0;
            foreach (var batch in pages)
                for (int row = 0; row < batch.Length; row++, i++)
                {
                    Assert.Equal(i, ((Int32Array)batch.Column(2)).GetValue(row));
                    Assert.Equal(i % 19 == 0 ? null : $"key-{i}", ((StringArray)batch.Column(0)).GetString(row));
                    Assert.Equal(i % 4 == 1 ? null : i % 4 == 0 ? "" : "ü", ((StringArray)batch.Column(3)).GetString(row));
                    Assert.Equal(Missing(i) ? null : (Int128?)Value(i), DecimalMath.Read((Decimal128Array)batch.Column(1), row));
                    Assert.Equal((Int128)(-Value(i)), DecimalMath.Read((Decimal128Array)batch.Column(4), row));
                }
            Assert.Equal(total, i);
        }
        finally { foreach (var page in pages) page.Dispose(); }
    }

    private static void Check(RecordBatch batch, int first)
    {
        var amounts = (Decimal128Array)batch.Column(1);
        var required = (Decimal128Array)batch.Column(2);
        Assert.Equal(3, ((Decimal128Type)amounts.Data.DataType).Scale);
        Assert.Equal(18, ((Decimal128Type)required.Data.DataType).Precision);
        for (int row = 0; row < batch.Length; row++)
        {
            int id = first + row;
            Assert.Equal(id, ((Int32Array)batch.Column(0)).GetValue(row));
            Assert.Equal(Missing(id) ? null : (Int128?)Value(id), DecimalMath.Read(amounts, row));
            Assert.Equal((Int128)(-Value(id)), DecimalMath.Read(required, row));
            Assert.Equal(id % 3 == 0 ? null : (int?)(id - 50), ((Date32Array)batch.Column(3)).GetValue(row));
            if (batch.ColumnCount == 5)
                Assert.Equal(Missing(id) ? null : (long?)(long.MinValue + id), ((Int64Array)batch.Column(4)).GetValue(row));
        }
    }

    private void Released()
    {
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(0, metrics.CurrentParquetQueuedBytes);
        Assert.Equal(0, metrics.ParquetPairRows);
    }

    private List<int> Drain(int groupRows, EngineOptions options, bool coalesce = false)
    {
        var lengths = new List<int>();
        int start = 0;
        foreach (var batch in Read(options, coalesce))
            using (batch)
            {
                Check(batch, start);
                lengths.Add(batch.Length);
                start += batch.Length;
            }
        Assert.Equal(Groups * groupRows + 37, start);
        Released();
        return lengths;
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void SerialDecimalJoinProjectionKeepsNativeBoundariesAndOwnsItsOutput(bool integer)
    {
        const int groupRows = BatchSize * 2 + 47;
        Write(groupRows, integer, twoKeys: true);
        var serial = Options with { ParquetParallelism = 1 };
        var expected = Drain(groupRows, serial with { MaxMemoryBytes = 65536 });
        Assert.Equal(0, metrics!.ParquetDecimalRows);
        using var stop = new CancellationTokenSource();
        using var reader = Read(serial, false, stop.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var slice = reader.Current.SliceShared(11, 1200);
        reader.Current.Dispose();
        stop.Cancel();
        Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        Released();
        Assert.Equal(expected, Drain(groupRows, serial));
        Assert.Equal(integer ? groupRows * Groups + 37 : 0, metrics.ParquetDecimalRows);
        Assert.Equal(1, metrics.MaxParquetReadersPerScan);
        Assert.Equal(0, metrics.ParquetQueuedBatches);
        Check(slice, 11);
    }

    [Fact]
    public void ExpansionPreservesEveryRemainderAndTheUnusedSuffix()
    {
        long[] values = [long.MinValue, long.MaxValue, 0, -1, 2, -3, -4, 5, 6, 7, -8, 9, -10, 11, 12, -13, 14];
        for (int count = 0; count <= values.Length; count++)
        {
            var bytes = new byte[values.Length * 16 + 3];
            bytes.AsSpan().Fill(0xAC);
            var span = bytes.AsSpan(1, count * 16);
            System.Runtime.InteropServices.MemoryMarshal.AsBytes(values.AsSpan(0, count)).CopyTo(span);
            ParquetFixedWidthRead.ExpandDecimals(span, count);
            var result = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, Int128>(span);
            for (int i = 0; i < count; i++) Assert.Equal((Int128)values[i], result[i]);
            Assert.Equal(0xAC, bytes[0]);
            Assert.False(bytes.AsSpan(1 + count * 16).ContainsAnyExcept((byte)0xAC));
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void SupportsSignedValuesAndNullsWithOrdinaryFallbacks(bool integer)
    {
        const int groupRows = BatchSize * 2 + 47;
        Write(groupRows, integer);
        var serial = Options with { ParquetParallelism = 1 };
        var ordinary = Drain(groupRows, serial with { MaxMemoryBytes = 65536 });
        Assert.Equal(0, metrics!.ParquetDecimalRows);
        Assert.Equal(ordinary, Drain(groupRows, serial));
        Assert.Equal(integer ? groupRows * Groups + 37 : 0, metrics.ParquetDecimalRows);
        Assert.Equal(ordinary, Drain(groupRows, Options));
        Assert.Equal(integer ? groupRows * Groups + 37 : 0, metrics.ParquetDecimalRows);
        Assert.Equal(ordinary, Drain(groupRows, Options with { MaxMemoryBytes = 65536 }));
        Assert.Equal(0, metrics.ParquetDecimalRows);
        Assert.Equal(ordinary, Drain(groupRows, Options with { ProfileOperators = false }));
        Assert.Equal(0, metrics.ParquetDecimalRows);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void RetainedSliceStaysValidAfterDisposalAndRerent(bool cancel)
    {
        Write(BatchSize * 2);
        using var stop = new CancellationTokenSource();
        using var reader = Read(Options, false, stop.Token).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var slice = reader.Current.SliceShared(3, 1400);
        reader.Current.Dispose();
        if (cancel)
        {
            stop.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        }
        reader.Dispose();
        Released();
        Assert.True(metrics!.ParquetDecimalRows > 0);
        Drain(BatchSize * 2, Options);
        Check(slice, 3);
    }

    [Fact]
    public void CoalescedStreamsKeepTheNativeReader()
    {
        const int groupRows = BatchSize * 2 + 13;
        Write(groupRows);
        var ordinary = Drain(groupRows, Options with { MaxMemoryBytes = 65536 }, coalesce: true);
        Assert.Equal(ordinary, Drain(groupRows, Options, coalesce: true));
        Assert.True(metrics!.ParquetDecodeRuns > 0);
        Assert.Equal(0, metrics.ParquetDecimalRows);
    }

    [Fact]
    public async Task FullDecimalBuildersCanBeReusedAfterConcurrentScans()
    {
        const int groupRows = 8192;
        Write(groupRows);
        var options = Options with { BatchSize = groupRows };
        using var reader = Read(options, false).GetEnumerator();
        Assert.True(reader.MoveNext());
        using var retained = reader.Current.SliceShared(4095, 4097);
        reader.Current.Dispose();
        reader.Dispose();
        Released();
        Assert.True(metrics!.ParquetDecimalRows > 0);

        await Task.WhenAll(Enumerable.Range(0, 3).Select(_ => Task.Run(() =>
        {
            var source = ParquetScan.Bind(FileName, null, null, groupRows,
                parallelism: options.ParquetParallelism);
            QueryMetrics? completed = null;
            int start = 0;
            foreach (var batch in QueryResources.Execute(source, options, default, m => completed = m))
                using (batch)
                {
                    Check(batch, start);
                    start += batch.Length;
                }
            Assert.Equal(groupRows * Groups + 37, start);
            Assert.Equal(start, completed!.ParquetDecimalRows);
            Assert.Equal(0, completed.CurrentParquetQueuedBytes);
            Assert.Equal(0, completed.CurrentMemoryBytes);
        })));
        Check(retained, 4095);
    }

    public void Dispose() => root.Delete(recursive: true);
}
