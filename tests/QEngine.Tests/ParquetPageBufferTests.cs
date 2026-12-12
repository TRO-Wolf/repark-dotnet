using System.Buffers;
using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetPageBufferTests
{
    private static readonly Decimal128Type Amount = new(38, 7);
    private static readonly Schema MixedSchema = new Schema.Builder()
        .Field(new Field("i", Int32Type.Default, true))
        .Field(new Field("l", Int64Type.Default, true))
        .Field(new Field("day", Date32Type.Default, true))
        .Field(new Field("amount", Amount, true))
        .Field(new Field("flag", BooleanType.Default, true)).Build();
    private static readonly Schema IntegerSchema = new Schema.Builder()
        .Field(new Field("i", Int32Type.Default, true)).Build();

    [Theory]
    [InlineData(0, 1)]
    [InlineData(1, 7)]
    [InlineData(7, 9)]
    [InlineData(8, 65)]
    [InlineData(65, 257)]
    public void CopiesSlicedValuesAndNullsWithoutKeepingProducerOwners(int offset, int length)
    {
        var resources = Resources();
        long initial = resources.AvailableMemoryBytes;
        using (var pages = Create(MixedSchema, resources))
        {
            using var source = Mixed(offset + length + 13);
            using var selected = Slice(source, offset, length);
            string[] expected = Snapshot(selected);
            Assert.True(pages.TryAppend(selected, default));
            selected.Dispose();
            source.Dispose(); // Explicitly poisons all original backing buffers.
            Assert.Equal(length, pages.Rows);
            using var output = Assert.Single(pages.Read(length, default));
            Assert.Equal(expected, Snapshot(output));
            foreach (var array in output.Arrays)
            {
                Assert.Equal(0, array.Offset);
                Assert.Equal(length, array.Length);
                Assert.Equal(Enumerable.Range(0, length).Count(array.IsNull), array.NullCount);
            }
            Assert.Equal(length * 4, output.Column(0).Data.Buffers[1].Length);
            Assert.Equal(length * 16, output.Column(3).Data.Buffers[1].Length);
            Assert.Equal((length + 7) / 8, output.Column(4).Data.Buffers[1].Length);
            Assert.Equal(pages.Bytes, initial - resources.AvailableMemoryBytes);
        }
        Assert.Equal(initial, resources.AvailableMemoryBytes);
    }

    [Fact]
    public void ReplaysSelectedPrefixesPreservingCapturedBatchBoundaries()
    {
        using var pages = Create(MixedSchema, Resources());
        using var source = Mixed(100);
        using var first = Slice(source, 7, 3);
        using var second = Slice(source, 40, 11);
        string[] expected = Snapshot(first).Concat(Snapshot(second)).ToArray();
        Assert.True(pages.TryAppend(first, default));
        Assert.True(pages.TryAppend(second, default));
        Assert.Equal(14, pages.Rows);
        Assert.Empty(pages.Read(0, default));
        for (int rows = 1; rows <= pages.Rows; rows++)
        {
            var batches = pages.Read(rows, default).ToArray();
            try
            {
                Assert.Equal(rows <= 3 ? [rows] : new[] { 3, rows - 3 }, batches.Select(x => x.Length));
                Assert.Equal(expected.Take(rows), batches.SelectMany(Snapshot));
                foreach (var array in batches[^1].Arrays)
                    Assert.Equal(Enumerable.Range(0, array.Length).Count(array.IsNull), array.NullCount);
            }
            finally { foreach (var batch in batches) batch.Dispose(); }
        }
    }

    [Fact]
    public void CacheAndReplayDisposalNeverInvalidatesOtherReplayBatches()
    {
        var resources = Resources();
        long initial = resources.AvailableMemoryBytes;
        var pages = Create(MixedSchema, resources);
        using var source = Mixed(19);
        string[] expected = Snapshot(source);
        Assert.True(pages.TryAppend(source, default));
        using var first = Assert.Single(pages.Read(19, default));
        var pending = pages.Read(19, default);
        using var second = Assert.Single(pages.Read(19, default));
        Assert.Equal(first.Column(3).Data.Buffers[1].Memory, second.Column(3).Data.Buffers[1].Memory);
        first.Dispose();
        Assert.Equal(expected, Snapshot(second));
        using var third = Assert.Single(pages.Read(19, default));
        pages.Dispose();
        pages.Dispose();
        source.Dispose();
        Assert.Equal(initial, resources.AvailableMemoryBytes);
        Assert.Equal(expected, Snapshot(second));
        Assert.Equal(expected, Snapshot(third));
        using var afterDisposal = Assert.Single(pending);
        Assert.Equal(expected, Snapshot(afterDisposal));
        Assert.Equal(0, pages.Bytes);
        Assert.Throws<ObjectDisposedException>(() => pages.TryAppend(second, default));
        Assert.Throws<ObjectDisposedException>(() => pages.Read(1, default));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AllValidAndAllNullSlicesRetainExactNullCounts(bool allNull)
    {
        using var pages = Create(MixedSchema, Resources());
        using var source = Mixed(30, allNull ? 1 : 2);
        using var selected = Slice(source, 3, 19);
        Assert.True(pages.TryAppend(selected, default));
        foreach (int length in new[] { 1, 7, 8, 9, 19 })
        {
            using var output = Assert.Single(pages.Read(length, default));
            foreach (var array in output.Arrays)
                Assert.Equal(allNull ? length : 0, array.NullCount);
            Assert.Equal(Snapshot(selected).Take(length), Snapshot(output));
        }
    }

    [Fact]
    public void OtherEligibleFixedPrimitivesPreserveRawBitsAndTypeParameters()
    {
        IArrowType[] types = [Int8Type.Default, UInt8Type.Default, Int16Type.Default, UInt16Type.Default,
            UInt32Type.Default, UInt64Type.Default, FloatType.Default, DoubleType.Default, Date64Type.Default,
            new TimestampType(TimeUnit.Nanosecond, "America/New_York"), new Time32Type(TimeUnit.Millisecond),
            new Time64Type(TimeUnit.Nanosecond), DurationType.FromTimeUnit(TimeUnit.Microsecond)];
        int[] widths = [1, 1, 2, 2, 4, 8, 4, 8, 8, 8, 4, 8, 8];
        var schema = new Schema(types.Select((type, i) => new Field($"c{i}", type, true)), null);
        var arrays = types.Select((type, i) =>
        {
            byte[] bytes = Enumerable.Range(0, 10 * widths[i]).Select(j => (byte)(j * 29 + i)).ToArray();
            return ArrowArrayFactory.BuildArray(new ArrayData(type, 10, 0, 0,
                [ArrowBuffer.Empty, new ArrowBuffer(bytes)]));
        }).ToArray();
        using var source = new RecordBatch(schema, arrays, 10);
        using var selected = Slice(source, 3, 5);
        using var pages = Create(schema, Resources());
        Assert.True(pages.TryAppend(selected, default));
        using var output = Assert.Single(pages.Read(5, default));
        for (int i = 0; i < types.Length; i++)
        {
            Assert.Same(types[i], output.Column(i).Data.DataType);
            Assert.Equal(0, output.Column(i).Offset);
            Assert.Equal(source.Column(i).Data.Buffers[1].Span.Slice(3 * widths[i], 5 * widths[i]).ToArray(),
                output.Column(i).Data.Buffers[1].Span.ToArray());
        }
    }

    [Fact]
    public void ACompactSliceChargesOnlySelectedBytesFromTheProducer()
    {
        var resources = Resources(64 * 1024);
        using var pages = Create(IntegerSchema, resources);
        using var source = Integers(100_000);
        using var selected = Slice(source, 90_000, 7);
        long before = pages.Bytes;
        Assert.True(pages.TryAppend(selected, default));
        Assert.InRange(pages.Bytes - before, 7 * 4 + 64, 7 * 4 + 256);
        using var output = Assert.Single(pages.Read(7, default));
        Assert.Equal(Enumerable.Range(90_000, 7).Select(i => (int?)i), ((Int32Array)output.Column(0)).ToList());
    }

    [Fact]
    public void RowLimitRejectsTheWholeNextBatchAndKeepsAcceptedPrefix()
    {
        var options = new EngineOptions(MaxStateRows: 10);
        using var pages = Create(IntegerSchema, new QueryResources(options), options);
        using var first = Integers(7);
        using var oversized = Integers(4);
        Assert.True(pages.TryAppend(first, default));
        long bytes = pages.Bytes;
        Assert.False(pages.TryAppend(oversized, default));
        Assert.Equal(7, pages.Rows);
        Assert.Equal(bytes, pages.Bytes);
        using var output = Assert.Single(pages.Read(7, default));
        Assert.Equal(Enumerable.Range(0, 7).Select(i => (int?)i), ((Int32Array)output.Column(0)).ToList());
        using var remaining = Integers(3);
        Assert.True(pages.TryAppend(remaining, default));
        Assert.Equal(10, pages.Rows);
        Assert.False(pages.TryAppend(remaining, default));
    }

    [Fact]
    public void BudgetChargesHeadersAndPayloadAndRechecksCurrentHeadroom()
    {
        var resources = Resources(64 * 1024);
        long initial = resources.AvailableMemoryBytes;
        using (var pages = Create(IntegerSchema, resources))
        {
            long overhead = pages.Bytes;
            Assert.InRange(overhead, 128, 512);
            using var batch = Integers(1024);
            Assert.True(pages.TryAppend(batch, default));
            long bytes = pages.Bytes;
            Assert.InRange(bytes - overhead, 4096 + 64, 4096 + 512);
            Assert.True(bytes <= initial / 12);
            Assert.Equal(bytes, initial - resources.AvailableMemoryBytes);
            Assert.False(pages.TryAppend(batch, default));
            Assert.Equal(bytes, pages.Bytes);
            using (var pressure = resources.MemoryAccount("page pressure"))
            {
                pressure.Reserve(resources.AvailableMemoryBytes - 1000);
                using var one = Integers(1);
                Assert.False(pages.TryAppend(one, default));
                using var preserved = Assert.Single(pages.Read(10, default));
                Assert.Equal(10, preserved.Length);
                Assert.Equal(bytes, pages.Bytes);
            }
            using var small = Integers(1);
            Assert.True(pages.TryAppend(small, default));
        }
        Assert.Equal(initial, resources.AvailableMemoryBytes);
    }

    [Fact]
    public void HardCapIncludesEverySmallPageDescriptor()
    {
        var options = new EngineOptions(MaxStateRows: 20_000_000, MaxMemoryBytes: 1L << 30);
        var resources = new QueryResources(options);
        long initial = resources.AvailableMemoryBytes;
        using (var pages = Create(IntegerSchema, resources, options))
        {
            using var batch = Integers(8192);
            int batches = 0;
            while (pages.TryAppend(batch, default)) batches++;
            Assert.InRange(batches, 900, 1024);
            Assert.Equal(8192L * batches, pages.Rows);
            Assert.InRange(pages.Bytes, (32L << 20) - 33000, 32L << 20);
            Assert.Equal(pages.Bytes, initial - resources.AvailableMemoryBytes);
            using var preserved = Assert.Single(pages.Read(1, default));
            Assert.Equal(0, ((Int32Array)preserved.Column(0)).GetValue(0));
        }
        Assert.Equal(initial, resources.AvailableMemoryBytes);
    }

    [Fact]
    public void EmptyAppendsDoNotGrowMetadataAndIneligibleSchemasDoNotReserve()
    {
        var resources = Resources();
        long initial = resources.AvailableMemoryBytes;
        var unsupported = new Schema.Builder().Field(new Field("s", StringType.Default, true)).Build();
        Assert.Null(ParquetPageBuffer.TryCreate(unsupported, new(), resources));
        Assert.Equal(initial, resources.AvailableMemoryBytes);
        Assert.Null(ParquetPageBuffer.TryCreate(IntegerSchema, new(), Resources(100)));
        using var pages = Create(IntegerSchema, resources);
        using var empty = Integers(0);
        long bytes = pages.Bytes;
        for (int i = 0; i < 10_000; i++) Assert.True(pages.TryAppend(empty, default));
        Assert.Equal(bytes, pages.Bytes);
        Assert.Equal(0, pages.Rows);
        Assert.Empty(pages.Read(0, default));
    }

    [Fact]
    public void WrongTypesAndCancelledAppendsLeavePreviousPagesIntact()
    {
        var resources = Resources();
        using var pages = Create(IntegerSchema, resources);
        using var first = Integers(10);
        Assert.True(pages.TryAppend(first, default));
        long bytes = pages.Bytes;
        using var wrong = Mixed(10);
        Assert.False(pages.TryAppend(wrong, default));
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        Assert.Throws<OperationCanceledException>(() => pages.TryAppend(first, cancelled.Token));
        Assert.Throws<OperationCanceledException>(() => pages.Read(0, cancelled.Token));
        Assert.Throws<OperationCanceledException>(() => pages.Read(10, cancelled.Token));
        Assert.Equal(bytes, pages.Bytes);
        Assert.Equal(10, pages.Rows);
        using var output = Assert.Single(pages.Read(10, default));
        Assert.Equal(10, output.Length);
        Assert.Throws<ArgumentOutOfRangeException>(() => pages.Read(-1, default));
        Assert.Throws<ArgumentOutOfRangeException>(() => pages.Read(11, default));
    }

    [Fact]
    public void CancellationDuringCopyRollsBackItsReservationWithoutLosingPrefix()
    {
        var resources = Resources();
        using var pages = Create(IntegerSchema, resources);
        using var first = Integers(3);
        Assert.True(pages.TryAppend(first, default));
        long bytes = pages.Bytes;
        using var cancellation = new CancellationTokenSource();
        using var storage = new CancellingMemory(1024 * 4, cancellation);
        using var input = new RecordBatch(IntegerSchema,
            [new Int32Array(new ArrowBuffer(storage.Memory), ArrowBuffer.Empty, 1024, 0, 0)], 1024);
        storage.Armed = true;
        Assert.Throws<OperationCanceledException>(() => pages.TryAppend(input, cancellation.Token));
        Assert.Equal(bytes, pages.Bytes);
        Assert.Equal(3, pages.Rows);
        using var output = Assert.Single(pages.Read(3, default));
        Assert.Equal(new int?[] { 0, 1, 2 }, ((Int32Array)output.Column(0)).ToList());
        Assert.True(pages.TryAppend(first, default));
    }

    [Fact]
    public void CancellationBetweenReplayPagesDoesNotPoisonFutureReads()
    {
        using var pages = Create(IntegerSchema, Resources());
        using var input = Integers(10);
        Assert.True(pages.TryAppend(input, default));
        Assert.True(pages.TryAppend(input, default));
        using var cancellation = new CancellationTokenSource();
        using var iterator = pages.Read(20, cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        cancellation.Cancel();
        Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        foreach (var batch in pages.Read(20, default))
            using (batch) Assert.Equal(10, batch.Length);
        Assert.Equal(9, ((Int32Array)output.Column(0)).GetValue(9));
    }

    private static QueryResources Resources(long memory = 256L << 20) => new(new(MaxMemoryBytes: memory));

    private static ParquetPageBuffer Create(Schema schema, QueryResources resources, EngineOptions? options = null) =>
        Assert.IsType<ParquetPageBuffer>(ParquetPageBuffer.TryCreate(schema, options ?? new(), resources));

    private static RecordBatch Integers(int rows) => new(IntegerSchema,
        [new Int32Array.Builder().AppendRange(Enumerable.Range(0, rows)).Build()], rows);

    private static RecordBatch Slice(RecordBatch source, int offset, int length) =>
        new(source.Schema, source.Arrays.Select(a => ArrowArrayFactory.SliceShared(a, offset, length)), length);

    // Clear the original allocations on disposal to expose accidental shared owners.
    private sealed class PoisonBatch(Schema schema, IArrowArray[] arrays, int rows, byte[][] storage)
        : RecordBatch(schema, arrays, rows)
    {
        private bool disposed;
        protected override void Dispose(bool disposing)
        {
            if (!disposing || disposed) return;
            disposed = true;
            foreach (var bytes in storage) bytes.AsSpan().Fill(0xcc);
            base.Dispose(true);
        }
    }

    private static RecordBatch Mixed(int rows, int nullMode = 0)
    {
        var arrays = new IArrowArray[5];
        var storage = new List<byte[]>();
        int[] widths = [4, 8, 4, 16, 0];
        for (int column = 0; column < arrays.Length; column++)
        {
            int width = widths[column];
            byte[] values = new byte[width == 0 ? (rows + 7) / 8 : width * rows];
            byte[] validity = new byte[(rows + 7) / 8];
            storage.Add(values);
            storage.Add(validity);
            int nulls = 0;
            for (int row = 0; row < rows; row++)
            {
                bool present = nullMode == 2 || nullMode == 0 && (row + column) % 7 != 0;
                if (present) validity[row >> 3] |= (byte)(1 << (row & 7));
                else nulls++;
                switch (column)
                {
                    case 0: BinaryPrimitives.WriteInt32LittleEndian(values.AsSpan(row * width), row * 17 - 999); break;
                    case 1: BinaryPrimitives.WriteInt64LittleEndian(values.AsSpan(row * width), long.MinValue + row * 12345L); break;
                    case 2: BinaryPrimitives.WriteInt32LittleEndian(values.AsSpan(row * width), row - 20000); break;
                    case 3: BinaryPrimitives.WriteInt128LittleEndian(values.AsSpan(row * width),
                        ((Int128)1 << 110) * (row % 2 == 0 ? -1 : 1) + row); break;
                    case 4: if (row % 3 != 0) values[row >> 3] |= (byte)(1 << (row & 7)); break;
                }
            }
            arrays[column] = ArrowArrayFactory.BuildArray(new ArrayData(MixedSchema.GetFieldByIndex(column).DataType,
                rows, nulls, 0, [new ArrowBuffer(validity), new ArrowBuffer(values)]));
        }
        return new PoisonBatch(MixedSchema, arrays, rows, storage.ToArray());
    }

    private static string[] Snapshot(RecordBatch batch) => Enumerable.Range(0, batch.Length).Select(row =>
        string.Join("|", batch.Arrays.Select(array => array.IsNull(row) ? "null" : array switch
        {
            Int32Array a => a.GetValue(row).ToString(),
            Int64Array a => a.GetValue(row).ToString(),
            Date32Array a => a.GetValue(row).ToString(),
            Decimal128Array a => Convert.ToHexString(a.GetBytes(row)),
            BooleanArray a => a.GetValue(row).ToString(),
            _ => throw new InvalidOperationException()
        }))).ToArray();

    private sealed class CancellingMemory(int length, CancellationTokenSource cancellation) : MemoryManager<byte>
    {
        private readonly byte[] bytes = new byte[length];
        internal bool Armed;
        public override Span<byte> GetSpan()
        {
            if (Armed) cancellation.Cancel();
            return bytes;
        }
        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();
        public override void Unpin() { }
        protected override void Dispose(bool disposing) { }
    }
}
