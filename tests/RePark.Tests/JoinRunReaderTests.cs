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
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void StreamedFramesReturnEachRentalBeforeAdvancing(bool cancel, bool oversized)
    {
        const int rows = 20_000;
        var run = WriteRun(rows, batches: 8);
        var pool = new TestPool(extra: oversized ? (int)run.MaxFrameBytes : 0);
        using var stop = new CancellationTokenSource();
        using (var reader = Read(run, pool, stop.Token))
        {
            for (int i = 0; i < 8; i++)
            {
                Assert.True(reader.MoveNext());
                using (var batch = reader.Current)
                {
                    Assert.Equal(i * rows + rows - 1, ((Int32Array)batch.Column(0)).GetValue(rows - 1));
                    Assert.Equal(i + 1, pool.Rents);
                    Assert.Equal(oversized ? i + 1 : i, pool.Returns);
                }
                Assert.Equal(pool.Rents, pool.Returns);
                if (cancel)
                {
                    stop.Cancel();
                    Assert.ThrowsAny<OperationCanceledException>(() => reader.MoveNext());
                    break;
                }
            }
            if (!cancel) Assert.False(reader.MoveNext());
        }
        Assert.Equal(cancel ? 1 : 8, pool.Returns);
        Assert.Equal(!oversized, pool.Clear);
        Assert.Equal(run.MaxFrameBytes, metrics!.PeakMemoryBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
    }

    [Fact]
    public void TruncatedStreamReturnsTheUnfinishedFrame()
    {
        var run = WriteRun(20_000, batches: 8);
        using (var file = File.OpenWrite(run.Path)) file.SetLength(run.FileBytes - 16_384);
        var pool = new TestPool();
        using (var reader = Read(run, pool))
        {
            for (int i = 0; i < 7; i++)
            {
                Assert.True(reader.MoveNext());
                reader.Current.Dispose();
            }
            Assert.Throws<InvalidOperationException>(() => reader.MoveNext());
        }
        Assert.Equal(8, pool.Rents);
        Assert.Equal(pool.Rents, pool.Returns);
        Assert.True(pool.Clear);
        Assert.Equal(0, metrics!.CurrentMemoryBytes);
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

    private SortRun WriteRun(int rows = 10_000, int batches = 2)
    {
        string path = Path.Combine(root.FullName, "test.arrows");
        using var file = File.Create(path);
        using var writer = new ArrowStreamWriter(file, schema);
        writer.WriteStart();
        for (int i = 0; i < batches; i++)
        {
            var values = new Int32Array.Builder().AppendRange(Enumerable.Range(i * rows, rows)).Build();
            using var batch = new RecordBatch(schema, [values], rows);
            writer.WriteRecordBatch(batch);
        }
        writer.WriteEnd();
        return new SortRun(path, file.Length, 1 << 20);
    }

    private IEnumerator<RecordBatch> Read(SortRun run, TestPool pool, CancellationToken ct = default)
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
