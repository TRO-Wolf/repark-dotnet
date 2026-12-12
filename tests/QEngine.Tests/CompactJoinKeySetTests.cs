using System.Linq.Expressions;
using System.Reflection;
using Xunit;

namespace QEngine.Tests;

public sealed class CompactJoinKeySetTests
{
    [Fact]
    public void ExactMembershipAndEnumerationCoverSignedDomainsAndGrowth()
    {
        var options = new EngineOptions(MaxStateRows: 100_000, MaxMemoryBytes: 8 << 20);
        using var resources = new Resources(options);
        using (var set = new Set(options))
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

    [Fact]
    public void RowLimitRefusesWithoutInsertionButDuplicatesStillThrow()
    {
        var options = new EngineOptions(MaxStateRows: 3);
        using var resources = new Resources(options);
        using (var set = new Set(options))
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
        using var set = new Set(options);
        Assert.False(set.TryAdd(key));
        Assert.Equal(0, set.Count);
        Assert.Equal(0, set.HeldBytes);
        Assert.False(set.Contains(key));
        Assert.Empty(set.Keys());
        Assert.Equal(0, resources.Snapshot.CurrentMemoryBytes);
    }

    [Fact]
    public void GrowthUsesCurrentSharedBudgetAndRefusalKeepsReplayComplete()
    {
        var options = new EngineOptions(MaxMemoryBytes: 8192);
        using var resources = new Resources(options);
        using (var set = new Set(options))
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
        using (var set = new Set(options))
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
        using (var set = new Set(options))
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
        var set = new Set(options);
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

    // Bind once so scale tests exercise the internal API without reflection
    // allocations on each insertion. Keep production visibility unchanged.
    private sealed class Set(EngineOptions options) : IDisposable
    {
        private static readonly Type Type = typeof(QueryEngine).Assembly.GetType("QEngine.CompactJoinKeySet", true)!;
        private static readonly Func<object, long, CancellationToken, bool> Add = Bind<Func<object, long, CancellationToken, bool>>("TryAdd");
        private static readonly Func<object, long, bool> Has = Bind<Func<object, long, bool>>("Contains");
        private static readonly Func<object, CancellationToken, IEnumerable<long>> Enumerate = Bind<Func<object, CancellationToken, IEnumerable<long>>>("Keys");
        private static readonly Func<object, int> GetCount = Bind<Func<object, int>>("get_Count");
        private static readonly Func<object, long> GetBytes = Bind<Func<object, long>>("get_HeldBytes");
        private readonly object instance = Activator.CreateInstance(Type,
            BindingFlags.Instance | BindingFlags.NonPublic, null, [options], null)!;
        internal bool TryAdd(long key, CancellationToken token = default) => Add(instance, key, token);
        internal bool Contains(long key) => Has(instance, key);
        internal IEnumerable<long> Keys(CancellationToken token = default) => Enumerate(instance, token);
        internal int Count => GetCount(instance);
        internal long HeldBytes => GetBytes(instance);
        public void Dispose() => ((IDisposable)instance).Dispose();

        private static T Bind<T>(string name) where T : Delegate
        {
            var parameters = typeof(T).GetMethod("Invoke")!.GetParameters()
                .Select(parameter => Expression.Parameter(parameter.ParameterType)).ToArray();
            var call = Expression.Call(Expression.Convert(parameters[0], Type),
                Type.GetMethod(name, BindingFlags.Instance | BindingFlags.NonPublic)!, parameters.Skip(1));
            return Expression.Lambda<T>(call, parameters).Compile();
        }
    }

    private sealed class Resources : IDisposable
    {
        private static readonly Type Type = typeof(QueryEngine).Assembly.GetType("QEngine.QueryResources", true)!;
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
