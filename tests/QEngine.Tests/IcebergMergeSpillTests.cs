using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed partial class IcebergMergeSpillTests : IDisposable
{
    private readonly string root = Directory.CreateTempSubdirectory("qengine-merge-spill-test-").FullName;
    private static readonly Schema Schema = new([
        new Field("id", Int32Type.Default, true), new Field("key", StringType.Default, true),
        new Field("integer", Int32Type.Default, true), new Field("long", Int64Type.Default, true),
        new Field("float", FloatType.Default, true), new Field("double", DoubleType.Default, true),
        new Field("boolean", BooleanType.Default, true), new Field("text", StringType.Default, true),
        new Field("binary", BinaryType.Default, true), new Field("date", Date32Type.Default, true),
        new Field("time", new TimestampType(TimeUnit.Nanosecond, "UTC"), true),
        new Field("decimal", new Decimal128Type(38, 7), true), new Field("null", NullType.Default, true)
    ], null);

    [Fact]
    public void AllPrimitiveRepresentationsRoundTripAndUnmatchedRowsKeepSourceOrder()
    {
        var first = Values(1, "a\0β");
        var second = Values(2, "b");
        var duplicate = Values(1, "a\0β");
        duplicate[7] = "second duplicate";
        var nullKey = Values(null, "a\0β");
        var nullPayloads = new object?[Schema.FieldsList.Count];
        nullPayloads[0] = 3;
        nullPayloads[1] = "c";
        Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1]);
            foreach (var row in new[] { first, second, duplicate, nullKey, nullPayloads }) spill.Add(new(row));
            Assert.True(spill.Bytes > 0);
            Assert.True(spill.DiskBytes > 0);
            using var memory = QueryResources.Current.MemoryAccount("test primitive cache window");
            spill.BeginProbeWindow(memory);
            try
            {
                var match = Assert.IsType<object?[]>(spill.Match([1, "a\0β"], false)?.Values);
                AssertValues(first, match);
                AssertValues(first, spill.Match([1, "a\0β"], false)!.Values);
                Assert.Equal(1, spill.DiskProbes);
            }
            finally { spill.EndProbeWindow(); }
            Assert.Null(spill.Match([1, "a\0βx"], false));
            Assert.Null(spill.Match([null, "a\0β"], true));
            var unmatched = spill.Unmatched(default).Select(row => row.Values).ToArray();
            Assert.Equal(3, unmatched.Length);
            AssertValues(second, unmatched[0]);
            AssertValues(nullKey, unmatched[1]);
            AssertValues(nullPayloads, unmatched[2]);
            if (OperatingSystem.IsLinux()) Assert.Empty(Directory.GetFileSystemEntries(root));
        });
        Assert.Empty(Directory.GetFileSystemEntries(root));
    }

    [Fact]
    public void DuplicateKeysFailOnlyWhenAnActualMatchedActionProbesThem()
    {
        Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1]);
            spill.Add(new(Values(1, "same")));
            spill.Add(new(Values(1, "same")));
            spill.Add(new(Values(2, "different")));
            Assert.Null(spill.Match([9, "missing"], true));
            Assert.Equal(3, spill.Unmatched(default).Count());
            Assert.NotNull(spill.Match([2, "different"], true));
            Assert.Throws<InvalidOperationException>(() => spill.Match([1, "same"], true));
            Assert.Equal(2, spill.Unmatched(default).Count());
        });
        Assert.Empty(Directory.GetFileSystemEntries(root));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4096)]
    [InlineData(8192)]
    public void DatabaseDdlCannotWriteBeyondTinySpillCaps(long cap)
    {
        var options = Options(cap);
        var metrics = Execute(options, () =>
            Assert.Throws<StateLimitException>(() => new IcebergRowMutation.MergeSpill(options, Schema, [0, 1])));
        Assert.True(metrics.PeakSpillBytes <= cap);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Empty(Directory.GetFileSystemEntries(root));
    }

    [Fact]
    public void InsertsShareTheExistingQuerySpillBudgetAndReleaseFailedWrites()
    {
        var options = Options(64 << 10);
        var metrics = Execute(options, () =>
        {
            using var other = QueryResources.Current.SpillAccount("other operator");
            other.Reserve(40 << 10);
            using var spill = new IcebergRowMutation.MergeSpill(options, Schema, [0, 1]);
            var row = Values(1, "key");
            row[8] = new byte[32 << 10];
            Assert.Throws<StateLimitException>(() => spill.Add(new(row)));
            Assert.True(spill.DiskBytes <= 24 << 10);
        });
        Assert.True(metrics.PeakSpillBytes <= options.MaxSpillBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Empty(Directory.GetFileSystemEntries(root));
    }

    [Fact]
    public void CancelledOrAbandonedUnmatchedEnumerationReleasesItsReader()
    {
        Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1]);
            for (int i = 0; i < 100; i++) spill.Add(new(Values(i, "same")));
            using var stop = new CancellationTokenSource();
            stop.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => spill.Unmatched(stop.Token).ToArray());
            using (var reader = spill.Unmatched(default).GetEnumerator()) Assert.True(reader.MoveNext());
            Assert.NotNull(spill.Match([99, "same"], true));
            Assert.Equal(99, spill.Unmatched(default).Count());
        });
        Assert.Empty(Directory.GetFileSystemEntries(root));
    }

    [Fact]
    public void WindowCacheReusesHitsAndMissesAndReplaysOnlyUnmatchedRows()
    {
        var metrics = Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1]);
            for (int i = 0; i < 32; i++) spill.Add(new(Values(i, "same")));
            for (int window = 1; window <= 2; window++)
            {
                using var memory = QueryResources.Current.MemoryAccount("test probe window");
                spill.BeginProbeWindow(memory);
                try
                {
                    for (int i = 0; i < 512; i++)
                    {
                        int key = i % 12;
                        var match = spill.Match([key < 8 ? key : key + 32, "same"], true);
                        if (key < 8) Assert.Equal(key, match!.Values[0]);
                        else Assert.Null(match);
                    }
                    Assert.Null(spill.Match([null, "same"], true));
                    Assert.Equal(12 * window, spill.DiskProbes);
                    Assert.Equal(8, spill.MatchedWrites);
                    Assert.InRange(spill.CachedProbeBytes, 1, 64 << 10);
                }
                finally { spill.EndProbeWindow(); }
                Assert.Equal(0, memory.HeldBytes);
                Assert.Equal(0, spill.CachedProbeBytes);
            }
            Assert.Equal(Enumerable.Range(8, 24), spill.Unmatched(default).Select(row => (int)row.Values[0]!));
        });
        AssertReleased(metrics);
    }

    [Fact]
    public void DistinctProbesStayBoundedAndMarkEachMatchingKeyOnce()
    {
        var metrics = Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1]);
            for (int i = 0; i < 256; i++) spill.Add(new(Values(i, "same")));
            using var memory = QueryResources.Current.MemoryAccount("test distinct probe window");
            spill.BeginProbeWindow(memory);
            try
            {
                for (int i = 0; i < 512; i++)
                {
                    Assert.Equal(i < 256, spill.Match([i, "same"], true) is not null);
                    Assert.InRange(spill.CachedProbeBytes, 0, 64 << 10);
                }
                Assert.Equal(512, spill.DiskProbes);
                Assert.Equal(256, spill.MatchedWrites);
                Assert.Equal(0, spill.MatchedCommits);
                Assert.Equal(0, spill.CachedProbeBytes);
            }
            finally { spill.EndProbeWindow(); }
            Assert.Equal(1, spill.MatchedCommits);
            Assert.Empty(spill.Unmatched(default));
        });
        AssertReleased(metrics);
    }

    [Fact]
    public void CachedDuplicatesStillRejectMatchedActionsAndMarkEveryDuplicateForInsertOnly()
    {
        var metrics = Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1]);
            spill.Add(new(Values(1, "same")));
            spill.Add(new(Values(1, "same")));
            spill.Add(new(Values(null, "same")));
            using var memory = QueryResources.Current.MemoryAccount("test duplicate probe window");
            spill.BeginProbeWindow(memory);
            try
            {
                Assert.True(spill.Match([1, "same"], false)!.Duplicate);
                Assert.True(spill.Match([1, "same"], false)!.Duplicate);
                Assert.Throws<InvalidOperationException>(() => spill.Match([1, "same"], true));
                Assert.Equal(1, spill.DiskProbes);
                Assert.Equal(1, spill.MatchedWrites);
            }
            finally { spill.EndProbeWindow(); }
            Assert.Null(Assert.Single(spill.Unmatched(default)).Values[0]);
        });
        AssertReleased(metrics);
    }

    [Fact]
    public void MandatoryReservationsCanEvictTheOptionalWindowCache()
    {
        var metrics = Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1]);
            spill.Add(new(Values(1, "same")));
            using var memory = QueryResources.Current.MemoryAccount("test probe window");
            using var other = QueryResources.Current.MemoryAccount("other mandatory state");
            spill.BeginProbeWindow(memory);
            try
            {
                Assert.NotNull(spill.Match([1, "same"], true));
                Assert.True(spill.CachedProbeBytes > 0);
                long availableAfterEviction = other.AvailableBytes + spill.CachedProbeBytes;
                spill.ReserveProbe(other, availableAfterEviction);
                Assert.Equal(0, spill.CachedProbeBytes);
                Assert.Equal(0, memory.HeldBytes);
                Assert.Equal(availableAfterEviction, other.HeldBytes);
                other.Release(other.HeldBytes);
                Assert.NotNull(spill.Match([1, "same"], true));
                Assert.Equal(2, spill.DiskProbes);
            }
            finally { spill.EndProbeWindow(); }
        });
        AssertReleased(metrics);
    }

    [Fact]
    public void WidePayloadsBypassTheCacheAndMemoryFailuresReleaseAllState()
    {
        var metrics = Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1]);
            var row = Values(1, "same");
            row[8] = new byte[128 << 10];
            spill.Add(new(row));
            using var memory = QueryResources.Current.MemoryAccount("test wide probe window");
            spill.BeginProbeWindow(memory);
            try
            {
                Assert.NotNull(spill.Match([1, "same"], true));
                Assert.NotNull(spill.Match([1, "same"], true));
                Assert.Equal(0, spill.CachedProbeBytes);
                Assert.Equal(2, spill.DiskProbes);
                using var other = QueryResources.Current.MemoryAccount("other mandatory state");
                other.Reserve(other.AvailableBytes - 1024);
                Assert.Throws<StateLimitException>(() => spill.Match([1, "same"], true));
            }
            finally { spill.EndProbeWindow(); }
        });
        AssertReleased(metrics);
    }

    [Fact]
    public void MatchedMarksDoNotGrowDiskEvenWhenAnotherOperatorUsesTheRemainingBudget()
    {
        var options = Options(64 << 10);
        var metrics = Execute(options, () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(options, Schema, [0, 1]);
            for (int i = 0; i < 32; i++) spill.Add(new(Values(i, "same")));
            Assert.Null(spill.Match([-1, "seal"], true));
            long bytes = spill.DiskBytes;
            using var other = QueryResources.Current.SpillAccount("other operator");
            other.Reserve(other.AvailableBytes);
            using var memory = QueryResources.Current.MemoryAccount("test matched transaction window");
            spill.BeginProbeWindow(memory);
            try
            {
                for (int i = 0; i < 32; i++)
                {
                    Assert.NotNull(spill.Match([i, "same"], true));
                    Assert.Equal(bytes, spill.DiskBytes);
                }
            }
            finally { spill.EndProbeWindow(); }
            Assert.Equal(1, spill.MatchedCommits);
            Assert.Equal(bytes, spill.DiskBytes);
            Assert.Empty(spill.Unmatched(default));
        });
        AssertReleased(metrics);
    }

    [Fact]
    public void InterruptedProbeWindowCommitsEarlierMarksAndKeepsOrderedDuplicateReplay()
    {
        var metrics = Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1]);
            for (int i = 0; i < 128; i++) spill.Add(new(Values(i, "same")));
            spill.Add(new(Values(127, "same")));
            spill.Add(new(Values(null, "same")));
            using var memory = QueryResources.Current.MemoryAccount("test interrupted probe window");
            spill.BeginProbeWindow(memory);
            try
            {
                for (int i = 0; i < 96; i++) Assert.NotNull(spill.Match([i, "same"], true));
                Assert.Throws<InvalidOperationException>(() => spill.Match([127, "same"], true));
            }
            finally { spill.EndProbeWindow(); }
            Assert.Equal(1, spill.MatchedCommits);
            Assert.Equal(Enumerable.Range(96, 32).Select(i => (object?)i).Append(127).Append(null),
                spill.Unmatched(default).Select(row => row.Values[0]));
            spill.BeginProbeWindow(memory);
            try
            {
                Assert.True(spill.Match([127, "same"], false)!.Duplicate);
                using var stop = new CancellationTokenSource();
                stop.Cancel();
                Assert.ThrowsAny<OperationCanceledException>(() => spill.Unmatched(stop.Token).ToArray());
            }
            finally { spill.EndProbeWindow(); }
            Assert.Equal(2, spill.MatchedCommits);
            Assert.Equal(Enumerable.Range(96, 31).Select(i => (object?)i).Append(null),
                spill.Unmatched(default).Select(row => row.Values[0]));
            Assert.Equal(0, memory.HeldBytes);
        });
        AssertReleased(metrics);
    }

    [Fact]
    public void DisposingAnOpenProbeWindowDiscardsPendingMarksAndReleasesAllState()
    {
        var metrics = Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1]);
            spill.Add(new(Values(1, "same")));
            using var memory = QueryResources.Current.MemoryAccount("test abandoned probe window");
            spill.BeginProbeWindow(memory);
            Assert.NotNull(spill.Match([1, "same"], true));
            Assert.Equal(1, spill.MatchedWrites);
            Assert.Equal(0, spill.MatchedCommits);
            spill.Dispose();
            spill.Dispose();
            Assert.Equal(0, spill.MatchedCommits);
            Assert.Equal(0, memory.HeldBytes);
            Assert.Equal(0, spill.Bytes);
            Assert.Equal(0, spill.DiskBytes);
        });
        AssertReleased(metrics);
    }

    [Fact]
    public void FailedWindowCommitReleasesCachedRowsAndDisposalClosesAllAccounts()
    {
        var metrics = Execute(Options(), () =>
        {
            using var spill = new IcebergRowMutation.MergeSpill(Options(), Schema, [0, 1]);
            spill.Add(new(Values(1, "same")));
            using var memory = QueryResources.Current.MemoryAccount("test failed probe commit");
            spill.BeginProbeWindow(memory);
            Assert.NotNull(spill.Match([1, "same"], true));
            Assert.True(spill.CachedProbeBytes > 0);
            // Disconnect after the write to fault the commit without writing outside
            // the disposable database or depending on a platform's filesystem errors.
            var field = typeof(IcebergRowMutation.MergeSpill).GetField("db",
                System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            Assert.IsType<Microsoft.Data.Sqlite.SqliteConnection>(field.GetValue(spill)).Close();
            Assert.Throws<InvalidOperationException>(() => spill.EndProbeWindow());
            Assert.Equal(0, spill.CachedProbeBytes);
            Assert.Equal(0, memory.HeldBytes);
            spill.Dispose();
            Assert.Equal(0, spill.Bytes);
            Assert.Equal(0, spill.DiskBytes);
        });
        AssertReleased(metrics);
    }

    private void AssertReleased(QueryMetrics metrics)
    {
        Assert.Equal(0, metrics.CurrentSpillBytes);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Empty(Directory.GetFileSystemEntries(root));
    }

    private EngineOptions Options(long maxSpillBytes = 8 << 20) =>
        new(MaxMemoryBytes: 4 << 20, SpillDirectory: root, MaxSpillBytes: maxSpillBytes);

    private static object?[] Values(int? id, string key) =>
    [
        id, key, int.MinValue, long.MinValue, BitConverter.Int32BitsToSingle(unchecked((int)0xffc01234)),
        BitConverter.Int64BitsToDouble(long.MinValue), true, "text\0β\ud800", new byte[] { 0, 128, 255 },
        -1_234_567, long.MinValue + 123, Int128.Parse("-12345678901234567890123456789012345678"), null
    ];

    private static void AssertValues(object?[] expected, object?[] actual)
    {
        Assert.Equal(expected.Length, actual.Length);
        for (int i = 0; i < expected.Length; i++)
        {
            if (expected[i] is byte[] bytes) Assert.Equal(bytes, Assert.IsType<byte[]>(actual[i]));
            else if (expected[i] is float single)
                Assert.Equal(BitConverter.SingleToInt32Bits(single), BitConverter.SingleToInt32Bits(Assert.IsType<float>(actual[i])));
            else if (expected[i] is double number)
                Assert.Equal(BitConverter.DoubleToInt64Bits(number), BitConverter.DoubleToInt64Bits(Assert.IsType<double>(actual[i])));
            else Assert.Equal(expected[i], actual[i]);
        }
    }

    private static QueryMetrics Execute(EngineOptions options, Action action)
    {
        QueryMetrics? metrics = null;
        var relation = new Relation(Schema, _ => Run());
        foreach (var batch in QueryResources.Execute(relation, options, default, value => metrics = value)) batch.Dispose();
        return metrics!;

        IEnumerable<RecordBatch> Run() { action(); yield break; }
    }

    public void Dispose() => Directory.Delete(root, recursive: true);
}
