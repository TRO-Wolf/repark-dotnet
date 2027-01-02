using Xunit;

namespace RePark.Tests;

public sealed class OrderedJoinBufferTests
{
    [Fact]
    public async Task ReusesClearedSecondaryKeysOnAnotherThread()
    {
        var pool = new RelationalOps.OrderedJoinBuffer<long>(4096, clear: true);
        var first = pool.Rent(3000);
        first.AsSpan().Fill(long.MinValue);
        pool.Return(first);

        var second = await Task.Factory.StartNew(() => pool.Rent(4096), CancellationToken.None,
            TaskCreationOptions.LongRunning, TaskScheduler.Default);
        Assert.Same(first, second);
        Assert.False(second.AsSpan().ContainsAnyExcept(0L));
        pool.Return(second);
    }

    [Fact]
    public void SmallerOrLargerRequestsLeaveTheCurrentBucketAvailable()
    {
        var pool = new RelationalOps.OrderedJoinBuffer<int>(8192);
        var saved = pool.Rent(8192);
        pool.Return(saved);
        var small = pool.Rent(4096);
        var large = pool.Rent(8193);
        Assert.Equal(4096, small.Length);
        Assert.True(large.Length >= 8193);
        pool.Return(large);
        var exact = pool.Rent(4097);
        Assert.Same(saved, exact);
        pool.Return(small);
        pool.Return(exact);
    }

    [Fact]
    public async Task SimultaneousReadersNeverShareALiveRental()
    {
        var pool = new RelationalOps.OrderedJoinBuffer<byte>(32768);
        pool.Return(pool.Rent(16384));
        var rentals = await Task.WhenAll(Enumerable.Range(0, 16).Select(_ => Task.Run(() => pool.Rent(16384))));
        Assert.Equal(rentals.Length, rentals.Distinct().Count());
        await Task.WhenAll(rentals.Select(a => Task.Run(() => pool.Return(a))));
        var next = pool.Rent(16384);
        Assert.Contains(rentals, a => ReferenceEquals(a, next));
        pool.Return(next);
    }
}
