using System.Reflection;
using Apache.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed class CompactJoinKeySetTests
{
    [Theory]
    [InlineData(long.MinValue, long.MaxValue)]
    [InlineData(long.MaxValue - 65_535, long.MinValue)]
    [InlineData(-8_192, -8_193)]
    [InlineData(1, 1_000_000)]
    public void DensePrefixAndLateOutlierKeepEverySignedKey(long start, long outlier)
    {
        var options = new EngineOptions(MaxStateRows: 50_000, MaxMemoryBytes: 4 << 20);
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options, allowBitmap: true))
        {
            var expected = new HashSet<long>();
            for (int i = 0; i < 32_770; i++)
            {
                if (i % 11 == 3) continue;
                Assert.True(set.TryAdd(start + i));
                expected.Add(start + i);
            }
            Assert.True(set.IsBitmap);
            Assert.InRange(set.HeldBytes, 8192, 8500);
            Assert.False(set.Contains(start + 3));
            Assert.True(set.Contains(start + 32_768));
            Assert.False(set.Contains(outlier));
            Assert.Throws<InvalidOperationException>(() => set.TryAdd(start + 63));
            if (expected.Add(0)) Assert.True(set.TryAdd(0));
            Assert.Throws<InvalidOperationException>(() => set.TryAdd(0));
            Assert.Equal(expected.Order(), set.Keys().Order());

            Assert.True(set.TryAdd(outlier));
            expected.Add(outlier);
            Assert.False(set.IsBitmap);
            Assert.Equal(expected.Count, set.Count);
            Assert.Equal(expected.Order(), set.Keys().Order());
            foreach (long key in expected) Assert.True(set.Contains(key));
            Assert.True(resources.Snapshot.PeakMemoryBytes > set.HeldBytes);
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(32_768)]
    [InlineData(long.MinValue)]
    public void RefusalLeavesBitmapAvailableForReplayAndRetry(long offset)
    {
        var options = new EngineOptions(MaxStateRows: 2049, MaxMemoryBytes: 1 << 20);
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options, allowBitmap: true))
        {
            var keys = Enumerable.Range(1, 2048).Select(i => (long)i).ToArray();
            foreach (long key in keys) Assert.True(set.TryAdd(key));
            Assert.True(set.IsBitmap);
            long bytes = set.HeldBytes;
            long next = offset + 1;
            using (resources.Reserve(options.MaxMemoryBytes - bytes - 1))
            {
                Assert.False(set.TryAdd(next));
                Assert.True(set.IsBitmap);
                Assert.Equal(bytes, set.HeldBytes);
                Assert.False(set.Contains(next));
                Assert.Equal(keys, set.Keys().Order());
            }
            using var stop = new CancellationTokenSource();
            using var reader = set.Keys(stop.Token).GetEnumerator();
            Assert.True(reader.MoveNext());
            stop.Cancel();
            Assert.Throws<OperationCanceledException>(() => { while (reader.MoveNext()) { } });
            Assert.Throws<OperationCanceledException>(() => set.TryAdd(next, stop.Token));
            Assert.True(set.TryAdd(next));
            Assert.Equal(offset > 0, set.IsBitmap);
            Assert.False(set.TryAdd(4096));
            Assert.Throws<InvalidOperationException>(() => set.TryAdd(next));
            Assert.Equal(keys.Append(next).Order(), set.Keys().Order());
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Fact]
    public void WideSampleAndHashOnlyBuildsKeepOrdinaryStorage()
    {
        var options = new EngineOptions(MaxStateRows: 4096, MaxMemoryBytes: 1 << 20);
        using var resources = new Resources(options);
        using var hash = new CompactJoinKeySet(options);
        using var wide = new CompactJoinKeySet(options, allowBitmap: true);
        for (long i = 1; i <= 4096; i++)
        {
            Assert.True(hash.TryAdd(i));
            Assert.True(wide.TryAdd(i == 1 ? long.MinValue : i));
        }
        Assert.False(hash.IsBitmap);
        Assert.False(wide.IsBitmap);
        Assert.True(wide.Contains(long.MinValue));
        Assert.Equal(hash.HeldBytes, wide.HeldBytes);
    }

    [Fact]
    public void ExactMembershipAndEnumerationCoverSignedDomainsAndGrowth()
    {
        var options = new EngineOptions(MaxStateRows: 100_000, MaxMemoryBytes: 8 << 20);
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options))
        {
            long[] boundaries = [long.MinValue, long.MaxValue, int.MinValue, int.MaxValue,
                (long)int.MinValue - 1, (long)int.MaxValue + 1, -1, 1, 0];
            var expected = new HashSet<long>(boundaries);
            foreach (long key in boundaries) Assert.True(set.TryAdd(key));
            for (int i = 1; i <= 35_000; i++)
            {
                long key = Mixed(i);
                if (expected.Add(key)) Assert.True(set.TryAdd(key));
                Assert.True(set.HeldBytes <= options.MaxMemoryBytes / 3);
            }
            Assert.Equal(expected.Count, set.Count);
            Assert.All(expected, key => Assert.True(set.Contains(key)));
            for (int i = 35_001; i < 36_000; i++) Assert.False(set.Contains(Mixed(i)));
            long[] replay = set.Keys().ToArray();
            Assert.Equal(set.Count, replay.Length);
            Assert.True(expected.SetEquals(replay));
            Assert.True(resources.Snapshot.PeakMemoryBytes > set.HeldBytes);
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ReplayHintKeepsZeroSeparateAndPreservesGrowthAtTheLoadBoundary(bool includeZero)
    {
        const int rows = 769;
        var options = new EngineOptions(MaxStateRows: rows, MaxMemoryBytes: 1 << 20);
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options))
        {
            using var first = new Int32Array.Builder().AppendRange(Enumerable.Range(1, rows - 1)).Build();
            Assert.True(set.TryAddReplay(first, rows, default));
            long initial = set.HeldBytes;
            Assert.Equal(initial, resources.Snapshot.PeakMemoryBytes);
            using var last = new Int64Array.Builder().AppendNull().Append(includeZero ? 0 : long.MinValue).Build();
            Assert.True(set.TryAddReplay(last, rows, default));
            Assert.Equal(includeZero, set.HeldBytes == initial);
            Assert.Equal(rows, set.Count);
            Assert.Equal(includeZero, set.Contains(0));
            Assert.Equal(!includeZero, set.Contains(long.MinValue));
            Assert.Throws<InvalidOperationException>(() => set.TryAddReplay(last, rows, default));
            Assert.False(set.TryAdd(long.MaxValue));
            for (int i = 1; i < rows; i++) Assert.True(set.Contains(i));
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void PrefixIncludesSkippedNullsAndDuplicatesButStopsBeforeTheRefusedRow(bool wide)
    {
        var options = new EngineOptions(MaxStateRows: 2, MaxMemoryBytes: 1 << 20);
        using var resources = new Resources(options);
        using var source = wide
            ? (IArrowArray)new Int64Array.Builder().Append(9).AppendNull().Append(long.MinValue).Append(0)
                .AppendNull().Append(0).Append(long.MaxValue).Append(3).Build()
            : new Int32Array.Builder().Append(9).AppendNull().Append(int.MinValue).Append(0)
                .AppendNull().Append(0).Append(int.MaxValue).Append(3).Build();
        using var column = ArrowArrayFactory.SliceShared(source, 1, 7);
        using (var set = new CompactJoinKeySet(options, allowDuplicates: true))
        {
            Assert.Throws<OperationCanceledException>(() => set.AddPrefix(column, new CancellationToken(true)));
            Assert.Equal(0, set.Count);
            Assert.Equal(5, set.AddPrefix(column, default));
            Assert.Equal(2, set.Count);
            Assert.True(set.Contains(wide ? long.MinValue : int.MinValue));
            Assert.True(set.Contains(0));
            Assert.False(set.Contains(wide ? long.MaxValue : int.MaxValue));
            Assert.False(set.Contains(3));
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(63L)]
    [InlineData(1048575L)]
    public void LargeReplayChecksBitmapBoundariesAndRehashesLateOutliers(long duplicate)
    {
        var options = new EngineOptions(MaxStateRows: 16384, MaxMemoryBytes: 4 << 20);
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options))
        {
            const int rows = 10000;
            using var source = new Int32Array.Builder().Append(-1).AppendRange(Enumerable.Range(0, 128)).Append(-2).Build();
            using var first = ArrowArrayFactory.SliceShared(source, 1, 128);
            Assert.True(set.TryAddReplay(first, rows, default));
            Assert.True(set.IsBitmap);
            long held = set.HeldBytes;
            using var edge = new Int64Array.Builder().Append(1048575).Build();
            Assert.True(set.TryAddReplay(edge, rows, default));
            Assert.Equal(held, set.HeldBytes);
            Assert.True(set.Contains(1048575));
            Assert.False(set.Contains(1048576));
            using var repeated = new Int64Array.Builder().Append(duplicate).Build();
            Assert.Throws<InvalidOperationException>(() => set.TryAddReplay(repeated, rows, default));
            Assert.Equal(129, set.Count);

            using var late = new Int64Array.Builder().Append(128).Append(1048576).Append(long.MinValue).Build();
            Assert.Throws<OperationCanceledException>(() => set.TryAddReplay(late, rows, new CancellationToken(true)));
            Assert.True(set.IsBitmap);
            Assert.True(set.TryAddReplay(late, rows, default));
            Assert.False(set.IsBitmap);
            Assert.Equal(Enumerable.Range(0, 129).Select(i => (long)i).Append(1048575).Append(1048576)
                .Append(long.MinValue).Order(), set.Keys().Order());
            Assert.Throws<InvalidOperationException>(() => set.TryAddReplay(repeated, rows, default));
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(4096, 0L)]
    [InlineData(10000, -1L)]
    [InlineData(10000, 1048576L)]
    public void SmallOrWideReplayKeepsItsOriginalHashTable(int rows, long last)
    {
        var options = new EngineOptions(MaxStateRows: rows, MaxMemoryBytes: 4 << 20);
        using var resources = new Resources(options);
        using var set = new CompactJoinKeySet(options);
        using var keys = new Int64Array.Builder().AppendRange(Enumerable.Range(1, 127).Select(i => (long)i))
            .Append(last).Build();
        Assert.True(set.TryAddReplay(keys, rows, default));
        Assert.False(set.IsBitmap);
        Assert.Equal(128, set.Count);
        Assert.True(set.Contains(last));
        Assert.Equal(set.HeldBytes, resources.Snapshot.PeakMemoryBytes);
    }

    [Theory]
    [InlineData(4096)]
    [InlineData(32768)]
    public void ReplayTablesStayIndependentAcrossReuseAndGrowth(int capacity)
    {
        var options = new EngineOptions(MaxStateRows: capacity, MaxMemoryBytes: 4 << 20);
        using var resources = new Resources(options);
        // A zero-free partition can exhaust the initial hint by one key.
        int prefix = capacity * 3 / 4;
        using var page = new Int64Array.Builder().AppendRange(Enumerable.Range(1, prefix).Select(i => (long)i)).Build();
        using var different = new Int64Array.Builder().Append(0).Append(-7).AppendNull().Build();
        using (var first = new CompactJoinKeySet(options))
        {
            Assert.True(first.TryAddReplay(page, prefix + 1, default));
            long charge = first.HeldBytes;
            Assert.Throws<InvalidOperationException>(() => first.TryAdd(1));
            Assert.True(first.TryAdd(long.MaxValue));
            Assert.True(first.HeldBytes > charge);
            using var second = new CompactJoinKeySet(options);
            Assert.True(second.TryAddReplay(different, prefix + 1, default));
            Assert.Equal(charge, second.HeldBytes);
            Assert.Equal([-7L, 0L], second.Keys().Order());
            Assert.False(second.Contains(1));
            second.Dispose();
            Assert.Equal(first.HeldBytes, resources.Snapshot.CurrentMemoryBytes);
            Assert.True(first.Contains(1));
            Assert.True(first.Contains(long.MaxValue));
            Assert.False(first.Contains(-7));
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(long.MinValue)]
    [InlineData(17)]
    public void PresizedReplayRejectsDuplicatesAcrossSlicesWithoutCorruptingPrefix(long duplicate)
    {
        var options = new EngineOptions(MaxStateRows: 128, MaxMemoryBytes: 1 << 20);
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options))
        {
            using var narrow = new Int32Array.Builder().Append(3).Append(17).Append(0).Append(3).Build();
            using var first = (Int32Array)narrow.Slice(1, 2);
            Assert.True(set.TryAddReplay(first, 128, default));
            long charge = set.HeldBytes;
            using var wide = new Int64Array.Builder().Append(17).Append(long.MinValue)
                .Append(long.MaxValue).Append(duplicate).Append(23).Build();
            using var second = (Int64Array)wide.Slice(1, 4);
            Assert.Throws<InvalidOperationException>(() => set.TryAddReplay(second, 128, default));
            Assert.Equal([long.MinValue, 0L, 17L, long.MaxValue], set.Keys().Order());
            Assert.Equal(4, set.Count);
            Assert.Equal(charge, set.HeldBytes);
            Assert.False(set.Contains(3));
            Assert.False(set.Contains(23));
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Fact]
    public void OversizedReplayFrameStopsAtTheRowLimitEvenWithSpareSlots()
    {
        var options = new EngineOptions(MaxStateRows: 25, MaxMemoryBytes: 1 << 20);
        using var resources = new Resources(options);
        using var set = new CompactJoinKeySet(options);
        using var input = new Int32Array.Builder().AppendRange(Enumerable.Range(1, 26)).Build();
        Assert.False(set.TryAddReplay(input, 25, default));
        Assert.Equal(25, set.Count);
        Assert.False(set.Contains(26));
        Assert.Throws<InvalidOperationException>(() => set.TryAddReplay(input, 25, default));
    }

    [Fact]
    public void ReplayHintCanBeRefusedWithoutLosingTheIncrementalPath()
    {
        var options = new EngineOptions(MaxStateRows: 4096, MaxMemoryBytes: 4096);
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options))
        {
            using var page = new Int64Array.Builder().Append(long.MaxValue).Append(0).Build();
            Assert.Throws<OperationCanceledException>(() => set.TryAddReplay(page, 4096, new CancellationToken(true)));
            Assert.Equal(0, set.HeldBytes);
            Assert.True(set.TryAddReplay(page, 4096, default));
            Assert.Equal([0L, long.MaxValue], set.Keys().Order());
            Assert.InRange(set.HeldBytes, 1, options.MaxMemoryBytes / 3);
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Fact]
    public void RowLimitRefusesWithoutInsertionButDuplicatesStillThrow()
    {
        var options = new EngineOptions(MaxStateRows: 3);
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options))
        {
            Assert.True(set.TryAdd(0));
            Assert.True(set.TryAdd(long.MinValue));
            Assert.True(set.TryAdd(long.MaxValue));
            long bytes = set.HeldBytes;
            Assert.False(set.TryAdd(42));
            Assert.False(set.Contains(42));
            Assert.Equal(3, set.Count);
            Assert.Equal(bytes, set.HeldBytes);
            Assert.Throws<InvalidOperationException>(() => set.TryAdd(0));
            Assert.Throws<InvalidOperationException>(() => set.TryAdd(long.MinValue));
            Assert.Equal(new[] { long.MinValue, 0, long.MaxValue }, set.Keys().Order());
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(long.MinValue)]
    public void TinyBudgetRefusesFirstKeyAndHoldsNothing(long key)
    {
        var options = new EngineOptions(MaxMemoryBytes: 64);
        using var resources = new Resources(options);
        using var set = new CompactJoinKeySet(options);
        Assert.False(set.TryAdd(key));
        Assert.Equal(0, set.Count);
        Assert.Equal(0, set.HeldBytes);
        Assert.False(set.Contains(key));
        Assert.Empty(set.Keys());
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Fact]
    public void ExistenceBuildAcceptsRepeatedKeysAtCapacityButRejectsNewKeys()
    {
        var options = new EngineOptions(MaxStateRows: 3);
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options, allowDuplicates: true))
        {
            long[] keys = [0, long.MinValue, long.MaxValue];
            foreach (var key in keys) Assert.True(set.TryAdd(key));
            long held = set.HeldBytes;
            foreach (var key in keys) Assert.True(set.TryAdd(key));
            Assert.False(set.TryAdd(1));
            Assert.Equal(held, set.HeldBytes);
            Assert.Equal(keys.Length, set.Count);
            Assert.Equal(keys.Order(), set.Keys().Order());
            Assert.Throws<OperationCanceledException>(() => set.TryAdd(0, new CancellationToken(true)));
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Fact]
    public void GrowthUsesCurrentSharedBudgetAndRefusalKeepsReplayComplete()
    {
        var options = new EngineOptions(MaxMemoryBytes: 8192);
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options))
        {
            Assert.True(set.TryAdd(1));
            using var pressure = resources.Reserve(options.MaxMemoryBytes - set.HeldBytes - 1);
            long failedKey = 2;
            while (failedKey < 256 && set.TryAdd(failedKey)) failedKey++;
            Assert.InRange(failedKey, 2, 255);
            long bytes = set.HeldBytes;
            Assert.Equal(failedKey - 1, set.Count);
            Assert.False(set.Contains(failedKey));
            Assert.Equal(Enumerable.Range(1, set.Count).Select(i => (long)i), set.Keys().Order());
            Assert.Throws<InvalidOperationException>(() => set.TryAdd(1));
            Assert.Equal(bytes, set.HeldBytes);

            pressure.Dispose();
            Assert.True(set.TryAdd(failedKey));
            Assert.True(set.HeldBytes > bytes);
            Assert.True(set.HeldBytes <= options.MaxMemoryBytes / 3);
            Assert.True(set.Contains(failedKey));
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
        Assert.InRange(resources.Snapshot.PeakMemoryBytes, 1, options.MaxMemoryBytes);
    }

    [Fact]
    public void OnePointThreeMillionWideKeysFitSmallFractionOf128MiBBudget()
    {
        const int rows = 1_300_000;
        var options = new EngineOptions(MaxStateRows: rows, MaxMemoryBytes: 128 << 20);
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options))
        {
            long allocated = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < rows; i++) Assert.True(set.TryAdd(Mixed(i)));
            allocated = GC.GetAllocatedBytesForCurrentThread() - allocated;
            Assert.Equal(rows, set.Count);
            Assert.InRange(set.HeldBytes, 1, 20 << 20);
            // Only replacement arrays grow with row count, rather than one
            // boxed value or node allocation for every inserted key.
            Assert.True(allocated < set.HeldBytes * 3);
            for (int i = 0; i < rows; i += 127) Assert.True(set.Contains(Mixed(i)));
            for (int i = rows; i < rows + 10_000; i++) Assert.False(set.Contains(Mixed(i)));
            Assert.False(set.TryAdd(Mixed(rows)));
            Assert.Equal(rows, set.Keys().Count());
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
        Assert.InRange(resources.Snapshot.PeakMemoryBytes, 1, options.MaxMemoryBytes);
    }

    [Fact]
    public void CancellationDoesNotInsertAndInterruptsReplay()
    {
        var options = new EngineOptions();
        using var resources = new Resources(options);
        using (var set = new CompactJoinKeySet(options))
        using (var cancellation = new CancellationTokenSource())
        {
            Assert.True(set.TryAdd(0));
            for (int i = 1; i < 12; i++) Assert.True(set.TryAdd(i));
            long bytes = set.HeldBytes;
            using var keys = set.Keys(cancellation.Token).GetEnumerator();
            Assert.True(keys.MoveNext());
            Assert.Equal(0, keys.Current);
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => set.TryAdd(12, cancellation.Token));
            Assert.Throws<OperationCanceledException>(() => keys.MoveNext());
            Assert.Equal(12, set.Count);
            Assert.Equal(bytes, set.HeldBytes);
            Assert.False(set.Contains(12));
            Assert.Equal(12, set.Keys().Count());
        }
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Fact]
    public void DisposalReleasesAccountAndIsIdempotent()
    {
        var options = new EngineOptions();
        using var resources = new Resources(options);
        var set = new CompactJoinKeySet(options);
        Assert.True(set.TryAdd(long.MaxValue));
        Assert.True(set.HeldBytes > 0);
        set.Dispose();
        set.Dispose();
        Assert.Equal(0, set.Count);
        Assert.Equal(0, set.HeldBytes);
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
        Assert.Throws<ObjectDisposedException>(() => set.TryAdd(1));
        Assert.Throws<ObjectDisposedException>(() => set.Contains(1));
        Assert.Throws<ObjectDisposedException>(() => set.Keys().ToArray());
    }

    private static long Mixed(int value) => unchecked((long)((ulong)value * 0x9e3779b97f4a7c15UL));

    private sealed class Resources : IDisposable
    {
        private static readonly Type Type = typeof(QueryEngine).Assembly.GetType("RePark.QueryResources", true)!;
        private static readonly FieldInfo Active = Type.GetField("active", BindingFlags.Static | BindingFlags.NonPublic)!;
        private readonly object? previous = Active.GetValue(null);
        private readonly object instance;

        internal Resources(EngineOptions options)
        {
            instance = Activator.CreateInstance(Type, BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic,
                null, [options], null)!;
            Active.SetValue(null, instance);
        }

        internal QueryMetrics Snapshot => (QueryMetrics)Type.GetMethod("Snapshot", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(instance, null)!;

        internal IDisposable Reserve(long bytes)
        {
            var account = (IDisposable)Type.GetMethod("MemoryAccount", BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(instance, ["Compact key test pressure"])!;
            account.GetType().GetMethod("Reserve", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(account, [bytes]);
            return account;
        }

        public void Dispose() => Active.SetValue(null, previous);
    }
}
