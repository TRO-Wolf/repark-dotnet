using System.Buffers;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class JoinRunReaderTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-join-reader-");
    private readonly Schema schema = new([new Field("k", Int32Type.Default, false)], null);
    private QueryMetrics? metrics;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RentalStaysLiveAcrossMultipleFramesAndReturnsClearedOnStop(bool stopEarly)
    {
        var run = WriteRun();
        var pool = new TestPool();
        using (var reader = Read(run, pool))
        {
            Assert.True(reader.MoveNext());
            using (var first = reader.Current)
            {
                Assert.Equal(0, ((Int32Array)first.Column(0)).GetValue(0));
                Assert.Equal(1, pool.Rents);
                Assert.Equal(0, pool.Returns);
            }
            if (!stopEarly)
            {
                Assert.True(reader.MoveNext());
                using (var second = reader.Current)
                {
                    Assert.Equal(10_000, ((Int32Array)second.Column(0)).GetValue(0));
                    Assert.Equal(0, pool.Returns);
                }
                Assert.False(reader.MoveNext());
            }
        }
        AssertReleased(run, pool);
    }

    [Fact]
    public void CancellationAfterRentReleasesFrameAndBuffer()
    {
        var run = WriteRun();
        using var stop = new CancellationTokenSource();
        var pool = new TestPool(onRent: stop.Cancel);
        using (var reader = Read(run, pool, stop.Token))
            Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
        AssertReleased(run, pool);
    }

    [Fact]
    public void LengthMismatchReleasesFrameAndBuffer()
    {
        var run = WriteRun();
        var pool = new TestPool();
        using (var reader = Read(run with { FileBytes = run.FileBytes + 1 }, pool))
            Assert.Throws<InvalidDataException>(() => reader.MoveNext());
        AssertReleased(run, pool);
    }

    [Theory]
    [InlineData(8192, 10_000, false)]
    [InlineData(2 << 20, 70_000, false)]
    [InlineData(1 << 20, 10_000, true)]
    public void StreamsWhenTheRunOrActualRentalDoesNotFit(int frame, int rows, bool oversized)
    {
        var run = WriteRun(rows) with { MaxFrameBytes = frame };
        var pool = new TestPool(extra: oversized ? frame : 0);
        using (var reader = Read(run, pool))
        {
            for (int i = 0; i < 2; i++)
            {
                Assert.True(reader.MoveNext());
                using var batch = reader.Current;
                Assert.Equal(i * rows, ((Int32Array)batch.Column(0)).GetValue(0));
                Assert.Equal(pool.Rents, pool.Returns);
            }
            Assert.False(reader.MoveNext());
        }
        Assert.Equal(oversized ? 1 : 0, pool.Rents);
        Assert.Equal(frame, metrics!.PeakMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(128, 1, 192)]
    [InlineData(192, 0, 192)]
    [InlineData(256, 1, 320)]
    [InlineData(320, 1, 384)]
    [InlineData(384, 1, 448)]
    public void IntermediateRentalsAreExclusiveAndCleared(int kib, int extra, int expectedKiB)
    {
        var pool = new RelationalOps.JoinPartitionPool();
        int bytes = 1024 * kib + extra;
        var a = pool.Rent(bytes);
        var b = pool.Rent(bytes);
        Assert.Equal(expectedKiB * 1024, a.Length);
        Assert.NotSame(a, b);
        a.AsSpan().Fill(42);
        b.AsSpan().Fill(99);
        pool.Return(a, clearArray: true);
        pool.Return(b, clearArray: true);
        var reused = pool.Rent(bytes);
        Assert.Same(a, reused);
        Assert.False(reused.AsSpan().ContainsAnyExcept((byte)0));
        Assert.False(b.AsSpan().ContainsAnyExcept((byte)0));
        pool.Return(reused, clearArray: true);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void IntermediateRentalMustFitWithReaderOverhead(int extra)
    {
        const int capacity = 448 * 1024;
        var run = WriteRun(53_000) with { MaxFrameBytes = capacity + 4096 + extra };
        var pool = new RelationalOps.JoinPartitionPool();
        int bytes = checked((int)run.FileBytes);
        var saved = pool.Rent(bytes);
        Assert.Equal(capacity, saved.Length);
        pool.Return(saved, clearArray: true);
        using (var reader = Read(run, pool))
        {
            Assert.True(reader.MoveNext());
            using var first = reader.Current;
            var other = pool.Rent(bytes);
            // At one byte under budget the stream path leaves the slot idle.
            Assert.Equal(extra < 0, ReferenceEquals(saved, other));
            Assert.Equal(52_999, ((Int32Array)first.Column(0)).GetValue(52_999));
            pool.Return(other, clearArray: true);
        }
        Assert.Equal(run.MaxFrameBytes, metrics!.PeakMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.False(saved.AsSpan().ContainsAnyExcept((byte)0));
    }

    [Fact]
    public void RefusedReservationNeverRents()
    {
        var run = WriteRun() with { MaxFrameBytes = (2 << 20) + 1 };
        var pool = new TestPool();
        using (var reader = Read(run, pool))
            Assert.Throws<StateLimitException>(() => reader.MoveNext());
        Assert.Equal(0, pool.Rents);
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
    }

    private SortRun WriteRun(int rows = 10_000)
    {
        string path = Path.Combine(root.FullName, "test.arrows");
        using var file = File.Create(path);
        using var writer = new ArrowStreamWriter(file, schema);
        writer.WriteStart();
        for (int i = 0; i < 2; i++)
        {
            var values = new Int32Array.Builder().AppendRange(Enumerable.Range(i * rows, rows)).Build();
            using var batch = new RecordBatch(schema, [values], rows);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
        return new SortRun(path, file.Length, 1 << 20);
    }

    private IEnumerator<RecordBatch> Read(SortRun run, ArrayPool<byte> pool, CancellationToken ct = default)
    {
        var plan = new Relation(schema, token => RelationalOps.JoinRunBatches(run, token, pool));
        return QueryResources.Execute(plan, new EngineOptions(MaxMemoryBytes: 2 << 20), ct, m => metrics = m)
            .GetEnumerator();
    }

    private void AssertReleased(SortRun run, TestPool pool)
    {
        Assert.Equal(1, pool.Rents);
        Assert.Equal(1, pool.Returns);
        Assert.True(pool.Clear);
        Assert.Equal(run.MaxFrameBytes, metrics!.PeakMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    private sealed class TestPool(int extra = 0, Action? onRent = null) : ArrayPool<byte>
    {
        internal int Rents, Returns;
        internal bool Clear;
        public override byte[] Rent(int minimumLength)
        {
            Rents++;
            onRent?.Invoke();
            return new byte[minimumLength + extra];
        }

        public override void Return(byte[] array, bool clearArray = false)
        {
            Returns++;
            Clear = clearArray;
            if (clearArray) array.AsSpan().Clear();
        }
    }

    public void Dispose() => root.Delete(true);
}
