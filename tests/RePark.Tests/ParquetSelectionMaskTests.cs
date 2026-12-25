using Xunit;

namespace QEngine.Tests;

public sealed class ParquetSelectionMaskTests
{
    public static IEnumerable<object[]> ReplayCases()
    {
        int[] sizes = [0, 1, 2, 7, 8, 9, 63, 64, 65, 127, 128, 129, 1023, 1024, 1025, 10003];
        foreach (int rows in sizes)
            for (int mode = 0; mode < 3; mode++)
            {
                yield return [rows, mode, 17, 65];
                yield return [rows, mode, 129, 31];
            }
    }

    [Theory]
    [MemberData(nameof(ReplayCases))]
    public void ReplayUsesAbsoluteRowsAcrossDifferentBatchBoundaries(int rows, int mode, int buildSize, int readSize)
    {
        var resources = Resources();
        long initial = resources.AvailableMemoryBytes;
        using (var mask = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(rows, resources)))
        {
            for (int start = 0; start < rows; start += buildSize)
            {
                int length = Math.Min(buildSize, rows - start);
                int[] selected = Enumerable.Range(0, length).Where(i => Passes(start + i, mode)).ToArray();
                Assert.True(mask.Append(length, selected, default));
            }
            Assert.True(mask.Complete());
            Assert.True(mask.Complete());
            // Replay out of order, with overlap and offsets inside bitmap words.
            for (int start = rows; start >= 0; start -= Math.Min(readSize, Math.Max(start, 1)))
                Check(mask, start, Math.Min(readSize, rows - start), mode);
            if (rows > 2) Check(mask, 1, rows - 2, mode);
            Check(mask, 0, rows, mode);
            Check(mask, rows, 0, mode);
        }
        Assert.Equal(initial, resources.AvailableMemoryBytes);
    }

    [Fact]
    public void IsEmptyRequiresAnIntactCompletedMaskWithNoPassingRows()
    {
        using (var empty = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(0, Resources())))
        {
            Assert.False(empty.IsEmpty);
            Assert.True(empty.Complete());
            Assert.True(empty.IsEmpty);
            empty.Dispose();
            Assert.False(empty.IsEmpty);
        }
        using (var noMatches = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(65, Resources())))
        {
            Assert.True(noMatches.Append(65, [], default));
            Assert.False(noMatches.IsEmpty);
            Assert.True(noMatches.Complete());
            Assert.True(noMatches.IsEmpty);
            Assert.False(noMatches.Append(0, [], default));
            Assert.False(noMatches.IsEmpty);
        }
        using var nonempty = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(65, Resources()));
        Assert.True(nonempty.Append(65, [64], default));
        Assert.True(nonempty.Complete());
        Assert.False(nonempty.IsEmpty);
    }

    [Fact]
    public void EmptyBatchesAndAdjacentAllAndNoneBatchesPreserveWordTails()
    {
        var resources = Resources();
        using var mask = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(259, resources));
        Assert.True(mask.Append(0, [], default));
        Assert.True(mask.Append(3, [0, 1, 2], default));
        Assert.True(mask.Append(63, [], default));
        Assert.True(mask.Append(65, Enumerable.Range(0, 65).ToArray(), default));
        Assert.True(mask.Append(0, [], default));
        Assert.True(mask.Append(127, [], default));
        Assert.True(mask.Append(1, [0], default));
        Assert.True(mask.Complete());
        int[] destination = new int[259];
        int count = mask.Select(0, 259, destination, default);
        Assert.Equal(Enumerable.Range(0, 3).Concat(Enumerable.Range(66, 65)).Append(258), destination.Take(count));
        count = mask.Select(2, 256, destination, default);
        Assert.Equal(new[] { 0 }.Concat(Enumerable.Range(64, 65)), destination.Take(count));
        Assert.Equal(0, mask.Select(131, 127, destination, default));
    }

    [Fact]
    public void StorageIsChargedUpfrontAndAppendAndReplayAllocateNoCopies()
    {
        const int rows = 1_300_003;
        var resources = Resources();
        int[] input = Enumerable.Range(0, 1024).Where(i => i % 3 == 0).ToArray();
        int[] output = new int[1024];

        // Exercise the same loops once before sampling thread allocations.
        // Each pass creates a fresh mask and must release its full reservation.
        long initial = resources.AvailableMemoryBytes;
        Measure();
        Assert.Equal(initial, resources.AvailableMemoryBytes);
        Assert.InRange(ThreadAllocation.Least(Measure), 0, 4096);
        Assert.Equal(initial, resources.AvailableMemoryBytes);

        long Measure()
        {
            using var mask = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(rows, resources));
            long held = initial - resources.AvailableMemoryBytes;
            long payload = ((rows + 63L) / 64) * sizeof(ulong);
            Assert.InRange(held, payload, payload + 256);
            Assert.True(held <= Math.Min(8 << 20, initial / 32));
            long allocated = GC.GetAllocatedBytesForCurrentThread();
            bool valid = true;
            int expected = 0, actual = 0;
            for (int start = 0; start < rows; start += 1024)
            {
                int length = Math.Min(1024, rows - start);
                int count = (length + 2) / 3;
                valid &= mask.Append(length, input.AsSpan(0, count), default);
                expected += count;
            }
            valid &= mask.Complete();
            for (int start = 0; start < rows; start += 997)
                actual += mask.Select(start, Math.Min(997, rows - start), output, default);
            allocated = GC.GetAllocatedBytesForCurrentThread() - allocated;
            Assert.True(valid);
            Assert.Equal(expected, actual);
            Assert.Equal(held, initial - resources.AvailableMemoryBytes);
            return allocated;
        }
    }

    [Fact]
    public void CreationUsesCurrentAvailableBudgetAndHonorsHardCapWithoutOverflow()
    {
        var resources = Resources(64 * 1024);
        long initial = resources.AvailableMemoryBytes;
        using (var pressure = resources.MemoryAccount("test pressure"))
        {
            pressure.Reserve(32 * 1024);
            long pressured = resources.AvailableMemoryBytes;
            Assert.Null(ParquetSelectionMask.TryCreate(8192, resources));
            Assert.Equal(pressured, resources.AvailableMemoryBytes);
        }
        using (var mask = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(8192, resources)))
        {
            long held = initial - resources.AvailableMemoryBytes;
            Assert.InRange(held, 1024, initial / 32);
            using var pressure = resources.MemoryAccount("test pressure");
            pressure.Reserve(resources.AvailableMemoryBytes);
            Assert.True(mask.Append(8192, [], default));
            Assert.True(mask.Complete());
            Assert.Equal(0, mask.Select(1, 8191, new int[8191], default));
        }
        Assert.Equal(initial, resources.AvailableMemoryBytes);

        var large = Resources(1L << 30);
        long largeInitial = large.AvailableMemoryBytes;
        Assert.Null(ParquetSelectionMask.TryCreate(64L * 1024 * 1024, large));
        Assert.Null(ParquetSelectionMask.TryCreate(long.MaxValue, large));
        Assert.Null(ParquetSelectionMask.TryCreate(long.MinValue, large));
        Assert.Null(ParquetSelectionMask.TryCreate(-1, large));
        Assert.Equal(largeInitial, large.AvailableMemoryBytes);
        using (var mask = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(63L * 1024 * 1024, large)))
            Assert.InRange(largeInitial - large.AvailableMemoryBytes, 1, 8 << 20);
        Assert.Equal(largeInitial, large.AvailableMemoryBytes);
        Assert.Null(ParquetSelectionMask.TryCreate(1, Resources(31)));
        Assert.Null(ParquetSelectionMask.TryCreate(0, Resources(31)));
        Assert.Throws<ArgumentNullException>(() => ParquetSelectionMask.TryCreate(1, null!));
    }

    public static IEnumerable<object[]> InvalidAppends()
    {
        yield return [-1, Array.Empty<int>()];
        yield return [2, new[] { 0, 1, 2 }];
        yield return [3, new[] { -1 }];
        yield return [3, new[] { 3 }];
        yield return [3, new[] { 1, 1 }];
        yield return [3, new[] { 2, 1 }];
        yield return [2, new[] { 1, 0 }];
        yield return [3, new[] { 0, int.MaxValue }];
        yield return [7, Array.Empty<int>()];
        yield return [int.MaxValue, Array.Empty<int>()];
    }

    [Theory]
    [MemberData(nameof(InvalidAppends))]
    public void InvalidAppendPoisonsPreviouslyRecordedRows(int length, int[] positions)
    {
        var resources = Resources();
        long initial = resources.AvailableMemoryBytes;
        using (var mask = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(8, resources)))
        {
            Assert.True(mask.Append(2, [1], default));
            Assert.False(mask.Append(length, positions, default));
            Assert.False(mask.Append(6, [], default));
            Assert.False(mask.Complete());
            Assert.Throws<InvalidOperationException>(() => mask.Select(0, 8, new int[8], default));
        }
        Assert.Equal(initial, resources.AvailableMemoryBytes);
    }

    [Fact]
    public void IncompleteAndMutatedSealedMasksCannotBeReplayed()
    {
        var resources = Resources();
        using (var incomplete = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(2, resources)))
        {
            Assert.True(incomplete.Append(1, [0], default));
            Assert.Throws<InvalidOperationException>(() => incomplete.Select(0, 1, new int[1], default));
            Assert.False(incomplete.Complete());
            Assert.False(incomplete.Append(1, [0], default));
        }
        using var complete = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(1, resources));
        Assert.True(complete.Append(1, [0], default));
        Assert.True(complete.Complete());
        Assert.False(complete.Append(0, [], default));
        Assert.False(complete.Complete());
        Assert.Throws<InvalidOperationException>(() => complete.Select(0, 1, new int[1], default));
    }

    [Fact]
    public void InvalidReplayBoundsAndDestinationsThrowWithoutChangingSealedMask()
    {
        using var mask = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(5, Resources()));
        Assert.True(mask.Append(5, [0, 2, 4], default));
        Assert.True(mask.Complete());
        Assert.Throws<ArgumentOutOfRangeException>(() => mask.Select(-1, 1, new int[1], default));
        Assert.Throws<ArgumentOutOfRangeException>(() => mask.Select(0, -1, [], default));
        Assert.Throws<ArgumentOutOfRangeException>(() => mask.Select(6, 0, [], default));
        Assert.Throws<ArgumentOutOfRangeException>(() => mask.Select(long.MaxValue, 1, new int[1], default));
        Assert.Throws<ArgumentOutOfRangeException>(() => mask.Select(4, 2, new int[2], default));
        Assert.Throws<ArgumentOutOfRangeException>(() => mask.Select(1, int.MaxValue, [], default));
        Assert.Throws<ArgumentException>(() => mask.Select(0, 5, new int[4], default));
        int[] positions = new int[5];
        Assert.Equal(3, mask.Select(0, 5, positions, default));
        Assert.Equal(new[] { 0, 2, 4 }, positions.Take(3));
    }

    [Fact]
    public void CancelledAppendPoisonsConstructionAndDisposalReleasesReservation()
    {
        var resources = Resources();
        long initial = resources.AvailableMemoryBytes;
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        using (var mask = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(1025, resources)))
        {
            Assert.True(mask.Append(1, [0], default));
            Assert.Throws<OperationCanceledException>(() => mask.Append(1024, [], cancellation.Token));
            Assert.False(mask.Append(1024, [], default));
            Assert.False(mask.Complete());
            Assert.Throws<InvalidOperationException>(() => mask.Select(0, 1, new int[1], default));
        }
        Assert.Equal(initial, resources.AvailableMemoryBytes);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void CancelledReplayIncludesAllAndNonePathsAndDoesNotPoisonMask(int mode)
    {
        const int rows = 1025;
        using var mask = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(rows, Resources()));
        Assert.True(mask.Append(rows, Enumerable.Range(0, rows).Where(i => Passes(i, mode)).ToArray(), default));
        Assert.True(mask.Complete());
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        Assert.Throws<OperationCanceledException>(() => mask.Select(0, rows, new int[rows], cancellation.Token));
        Assert.Throws<OperationCanceledException>(() => mask.Select(rows, 0, [], cancellation.Token));
        Check(mask, 0, rows, mode);
    }

    [Fact]
    public void DisposalIsIdempotentAndAllOperationsRejectDisposedMask()
    {
        var resources = Resources();
        long initial = resources.AvailableMemoryBytes;
        var mask = Assert.IsType<ParquetSelectionMask>(ParquetSelectionMask.TryCreate(65, resources));
        Assert.True(resources.AvailableMemoryBytes < initial);
        mask.Dispose();
        mask.Dispose();
        Assert.Equal(initial, resources.AvailableMemoryBytes);
        Assert.Throws<ObjectDisposedException>(() => mask.Append(0, [], default));
        Assert.Throws<ObjectDisposedException>(() => mask.Complete());
        Assert.Throws<ObjectDisposedException>(() => mask.Select(0, 0, [], default));
    }

    private static QueryResources Resources(long bytes = 64L << 20) => new(new EngineOptions(MaxMemoryBytes: bytes));

    private static bool Passes(int row, int mode) => mode switch
    {
        0 => false,
        1 => true,
        _ => row % 5 == 0 || row % 127 >= 64 && row % 127 < 80
    };

    private static void Check(ParquetSelectionMask mask, int offset, int length, int mode)
    {
        int[] output = Enumerable.Repeat(-99, length + 3).ToArray();
        int[] expected = Enumerable.Range(0, length).Where(i => Passes(offset + i, mode)).ToArray();
        int count = mask.Select(offset, length, output, default);
        Assert.Equal(expected.Length, count);
        Assert.Equal(expected, output.Take(count));
        Assert.All(output.Skip(count), i => Assert.Equal(-99, i));
    }
}
