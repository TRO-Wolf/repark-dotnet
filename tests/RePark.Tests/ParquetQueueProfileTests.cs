using System.Runtime.InteropServices;
using System.Threading.Channels;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class ParquetQueueProfileTests
{
    [Fact]
    public async Task SharedOccupancyIgnoresFailedPublicationsAndCancelledWaits()
    {
        var profile = new ParquetQueueProfile();
        var first = Queue();
        var second = Queue();
        using var small = FlatBatch(2);
        using var large = FlatBatch(5);
        Assert.True(profile.TryWrite(first.Writer, small, null));
        Assert.True(profile.TryWrite(second.Writer, large, null));
        Assert.Equal(2, profile.Batches);
        Assert.Equal(28, profile.Bytes);
        Assert.Equal(2, profile.PeakCount);
        Assert.Equal(28, profile.PeakBytes);
        Assert.Equal(2, profile.LiveCount);
        Assert.Equal(28, profile.LiveBytes);

        Assert.False(profile.TryWrite(first.Writer, large, null));
        using var stop = new CancellationTokenSource();
        var blocked = first.Writer.WaitToWriteAsync(stop.Token);
        Assert.False(blocked.IsCompleted);
        stop.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await blocked);
        first.Writer.TryComplete(new InvalidDataException("producer failed"));
        Assert.False(profile.TryWrite(first.Writer, large, null));
        Assert.Equal(2, profile.Batches);
        Assert.Equal(28, profile.Bytes);
        Assert.Equal(28, profile.LiveBytes);

        Assert.True(profile.TryRead(second.Reader, out var item));
        Assert.Same(large, item.Batch);
        Assert.Equal(1, profile.LiveCount);
        Assert.Equal(8, profile.LiveBytes);
        Assert.True(profile.TryRead(first.Reader, out item));
        Assert.Same(small, item.Batch);
        Assert.False(profile.TryRead(first.Reader, out _));
        Assert.Equal(0, profile.LiveCount);
        Assert.Equal(0, profile.LiveBytes);
        await Assert.ThrowsAsync<InvalidDataException>(async () => await first.Reader.Completion);

        // Another action's profile starts empty even if the prior channels
        // ended with cancellation or a producer error.
        var next = new ParquetQueueProfile();
        Assert.Equal(0, next.Batches);
        Assert.Equal(0, next.Bytes);
        Assert.Equal(0, next.PeakCount);
        Assert.Equal(0, next.PeakBytes);
    }

    [Fact]
    public void NestedAndDictionaryBuffersContributeTheirExposedLengths()
    {
        var dictionaryType = new DictionaryType(Int32Type.Default, StringType.Default, false);
        var indices = new Int32Array(new ArrowBuffer(new byte[8]), new ArrowBuffer(new byte[] { 1 }), 2, 1, 0);
        var values = new StringArray(2, Ints(0, 1, 3), new ArrowBuffer(new byte[] { 97, 98, 99 }),
            new ArrowBuffer(new byte[] { 3 }), 0);
        var dictionary = new DictionaryArray(dictionaryType, indices, values);
        var structure = new StructType([new Field("label", dictionaryType, true)]);
        var children = new StructArray(structure, 2, [dictionary], new ArrowBuffer(new byte[] { 3 }), 0);
        var list = new ListType(new Field("element", structure, true));
        var array = new ListArray(list, 1, Ints(0, 2), children, new ArrowBuffer(new byte[] { 1 }));
        var schema = new Schema([new Field("items", list, true)], null);
        using var batch = new RecordBatch(schema, [array], 1);
        var profile = new ParquetQueueProfile();
        var queue = Queue();

        Assert.True(profile.TryWrite(queue.Writer, batch, null));
        // List offsets/validity: 8 + 1; struct validity: 1;
        // indices/validity: 8 + 1; dictionary offsets/UTF-8/validity: 12 + 3 + 1.
        Assert.Equal(35, profile.Bytes);
        Assert.Equal(35, profile.PeakBytes);
        Assert.Equal(35, profile.LiveBytes);
        Assert.True(profile.TryRead(queue.Reader, out var item));
        Assert.Same(batch, item.Batch);
        Assert.Equal(0, profile.LiveBytes);
        Assert.Equal(0, profile.LiveCount);
    }

    [Fact]
    public async Task CrossThreadHandoffsKeepQueryWideCountAndBytesInStep()
    {
        const int readers = 4, batchesPerReader = 128, bytesPerBatch = 12;
        var profile = new ParquetQueueProfile();
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var transfers = Enumerable.Range(0, readers).Select(_ => Transfer()).ToArray();
        await Task.WhenAll(transfers);

        Assert.Equal(readers * batchesPerReader, profile.Batches);
        Assert.Equal(readers * batchesPerReader * bytesPerBatch, profile.Bytes);
        Assert.InRange(profile.PeakCount, 1, readers);
        Assert.Equal(profile.PeakCount * bytesPerBatch, profile.PeakBytes);
        Assert.Equal(0, profile.LiveCount);
        Assert.Equal(0, profile.LiveBytes);

        async Task Transfer()
        {
            var queue = Queue();
            var producer = Task.Run(async () =>
            {
                try
                {
                    for (int i = 0; i < batchesPerReader; i++)
                    {
                        Assert.True(await queue.Writer.WaitToWriteAsync(stop.Token));
                        var batch = FlatBatch(3);
                        if (!profile.TryWrite(queue.Writer, batch, null))
                        {
                            batch.Dispose();
                            Assert.Fail("A single producer lost its available slot.");
                        }
                    }
                }
                finally { queue.Writer.TryComplete(); }
            });
            var consumer = Task.Run(async () =>
            {
                while (await queue.Reader.WaitToReadAsync(stop.Token))
                    while (profile.TryRead(queue.Reader, out var item))
                    {
                        item.Batch.Dispose();
                        Assert.InRange(profile.LiveCount, 0, readers);
                        Assert.InRange(profile.LiveBytes, 0, readers * bytesPerBatch);
                    }
            });
            await Task.WhenAll(producer, consumer);
        }
    }

    private static Channel<(RecordBatch Batch, TaskCompletionSource? Consumed)> Queue() =>
        Channel.CreateBounded<(RecordBatch, TaskCompletionSource?)>(
            new BoundedChannelOptions(1) { SingleReader = true, SingleWriter = true });

    private static RecordBatch FlatBatch(int rows) => new(
        new Schema([new Field("id", Int32Type.Default, false)], null),
        [new Int32Array(new ArrowBuffer(new byte[rows * sizeof(int)]), ArrowBuffer.Empty, rows, 0, 0)], rows);

    private static ArrowBuffer Ints(params int[] values) => new(MemoryMarshal.AsBytes(values.AsSpan()).ToArray());
}
