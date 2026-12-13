using System.Reflection;
using Apache.Arrow;
using Xunit;

namespace QEngine.Tests;

public sealed partial class DirectPairReductionTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ConsecutiveRangesRetainOneChargedBufferAndDropItWhenSpilling(bool direct)
    {
        int[] sizes = [3077, 4501, 3077];
        var schema = PairSchema(false, true);
        var held = new List<long>();
        var options = Options with { DirectPairReduction = direct, BatchSize = 31 };
        var input = new Relation(schema, _ => throw new InvalidOperationException("Expected range reads."))
        {
            KeyRanges = Ranges
        };
        QueryMetrics? metrics = null;
        Assert.Equal(["0|3077|3077", "1|4501|4501", "2|3077|3077"],
            Read(Bind(input, [0], options, done => metrics = done)));
        Assert.Equal(0, held[0]);
        Assert.Equal(128 + 32 + 4096 * 24, held[1]);
        Assert.Equal(128, held[2]);
        Assert.Equal(sizes.Sum(), metrics!.DistinctCountInputRows);
        Assert.Equal(sizes.Sum(), metrics.TypedDistinctCountRows);
        Assert.Equal(direct ? sizes[0] + sizes[2] : 0, metrics.DirectPairReductionRows);
        Assert.Equal(3, metrics.RangeDistinctSegments);
        Assert.True(metrics.SpillRuns > 0);
        AssertClean(metrics, options);

        IEnumerable<Relation> Ranges(int first, CancellationToken ct)
        {
            Assert.Equal(0, first);
            for (int range = 0; range < sizes.Length; range++)
            {
                held.Add(options.MaxMemoryBytes - QueryResources.Current.AvailableMemoryBytes);
                int key = range, count = sizes[range];
                yield return new Relation(schema, token => Rows(key, count, token));
            }
        }

        IEnumerable<RecordBatch> Rows(int key, int count, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            yield return new RecordBatch(schema, [Column(Enumerable.Repeat<long?>(key, count), false, 0),
                Column(Enumerable.Range(0, count).Reverse().Select(value => (long?)value), true, 0)], count);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RetainedRangeBufferIsReleasedOnEarlyDisposalAndCancellation(bool cancel)
    {
        var schema = PairSchema(false, true);
        var input = new Relation(schema, _ => throw new InvalidOperationException("Expected range reads."))
        {
            KeyRanges = (_, _) => Enumerable.Range(0, 3).Select(key => new Relation(schema, ct => Rows(key, ct)))
        };
        QueryMetrics? metrics = null;
        using var cancellation = new CancellationTokenSource();
        using var iterator = Bind(input, [0], Options, done => metrics = done).Read(cancellation.Token).GetEnumerator();
        Assert.True(iterator.MoveNext());
        using var output = iterator.Current;
        Assert.Equal(["0|3077|3077"], Values(output));
        if (cancel)
        {
            cancellation.Cancel();
            Assert.Throws<OperationCanceledException>(() => iterator.MoveNext());
        }
        iterator.Dispose();
        Assert.Equal(["0|3077|3077"], Values(output));
        Assert.Equal(3077, metrics!.DirectPairReductionRows);
        Assert.Equal(3077, metrics.DistinctCountInputRows);
        AssertClean(metrics, Options);

        IEnumerable<RecordBatch> Rows(int key, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            yield return new RecordBatch(schema, [Column(Enumerable.Repeat<long?>(key, 3077), false, 0),
                Column(Enumerable.Range(0, 3077).Select(value => (long?)value), true, 0)], 3077);
        }
    }

    [Fact]
    public void ResidentBufferTransfersTheSameArrayAndYieldsToMemoryPressure()
    {
        var schema = PairSchema(false, true);
        QueryMetrics? metrics = null;
        var relation = new Relation(schema, Check);
        Assert.Empty(QueryResources.Execute(relation, Options, default, done => metrics = done));
        AssertClean(metrics!, Options);

        IEnumerable<RecordBatch> Check(CancellationToken ct)
        {
            var sort = Ops.GetNestedType("IntegerPairSort", BindingFlags.NonPublic)!;
            var pair = sort.GetNestedType("Pair", BindingFlags.NonPublic)!;
            var residentType = sort.GetNestedType("ResidentBuffer", BindingFlags.NonPublic)!;
            using var resident = (IDisposable)Activator.CreateInstance(residentType,
                BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic, null,
                [QueryResources.Current], null)!;
            using var source = QueryResources.Current.MemoryAccount("Resident buffer test");
            using var pressure = QueryResources.Current.MemoryAccount("Resident buffer pressure");
            var values = System.Array.CreateInstance(pair, 4096);
            const long bytes = 32 + 4096 * 24;
            source.Reserve(bytes);
            Invoke("Keep", [values, source, Options]);
            Assert.Equal(0, source.HeldBytes);
            Assert.Same(values, Invoke("Take", [source, Options]));
            Assert.Equal(bytes, source.HeldBytes);
            Invoke("Keep", [values, source, Options]);
            pressure.Reserve(Options.MaxMemoryBytes - bytes - 512 * 1024);
            Invoke("Prepare", [Options]);
            Assert.Empty((System.Array)Invoke("Take", [source, Options])!);
            Assert.Equal(0, source.HeldBytes);
            Assert.Equal(pressure.HeldBytes, Options.MaxMemoryBytes - QueryResources.Current.AvailableMemoryBytes);
            yield break;

            object? Invoke(string name, object[] arguments) => residentType.GetMethod(name,
                BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(resident, arguments);
        }
    }
}
