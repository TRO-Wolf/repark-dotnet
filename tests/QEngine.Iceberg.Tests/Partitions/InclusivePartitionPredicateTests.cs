using Xunit;

namespace QEngine.Iceberg.Tests.Partitions;

public sealed class InclusivePartitionPredicateTests
{
    [Fact]
    public void NeverDropsMatchingDatesAcrossTemporalAndBucketTransforms()
    {
        var values = new[] { -730, -31, -1, 0, 1, 31, 19782, 19783 };
        foreach (var transform in new[] { "identity", "year", "month", "day", "bucket[4]" })
        foreach (var input in values)
        foreach (var bound in values)
        foreach (var op in Enum.GetValues<IcebergComparison>())
            if (Matches(input, bound, op))
            {
                var spec = Spec(transform);
                var file = File(IcebergTransforms.Apply(transform, "date", input));
                Assert.True(new IcebergIntegralPredicate(1, op, bound, "date").MayMatchPartition(file, spec), $"{input} {op} {bound} via {transform}");
            }
    }

    [Fact]
    public void NeverDropsWrappedNegativeTruncationOrExtremeTimestampHours()
    {
        foreach (var type in new[] { "int", "long" })
        {
            var values = type == "int" ? new long[] { int.MinValue, int.MinValue + 1L, -11, -1, 0, 1, 11, int.MaxValue }
                : [long.MinValue, long.MinValue + 1, -11, -1, 0, 1, 11, long.MaxValue];
            foreach (var input in values)
            foreach (var bound in values)
            foreach (var op in Enum.GetValues<IcebergComparison>())
                if (Matches(input, bound, op))
                {
                    object value = type == "int" ? (object)(int)input : input;
                    var file = File(IcebergTransforms.Truncate(type, value, 10));
                    Assert.True(new IcebergIntegralPredicate(1, op, bound, type).MayMatchPartition(file, Spec("truncate[10]")), $"{type}: {input} {op} {bound}");
                }
        }
        foreach (var input in new[] { long.MinValue, -1L, 0L, 1L, long.MaxValue })
        foreach (var bound in new[] { -1L, 0L, 1L })
        foreach (var op in Enum.GetValues<IcebergComparison>())
            if (Matches(input, bound, op))
                Assert.True(new IcebergIntegralPredicate(1, op, bound, "timestamp").MayMatchPartition(File(IcebergTransforms.Hour("timestamp", input)), Spec("hour")));
    }

    [Fact]
    public void UnknownVoidMissingAndIncompleteEvidenceRemainConservative()
    {
        var predicate = new IcebergIntegralPredicate(1, IcebergComparison.Equal, 10, "long");
        Assert.True(predicate.MayMatchPartition(File(null), Spec("void")));
        Assert.True(predicate.MayMatchPartition(File(null), Spec("future[4]")));
        Assert.True(predicate.MayMatchPartition(File(9) with { Partition = new Dictionary<int, object?>() }, Spec("identity")));
        Assert.False(predicate.MayMatchPartition(File(null), Spec("bucket[4]")));
        Assert.True(new IcebergIntegralPredicate(1, IcebergComparison.Equal, 10).MayMatchPartition(File(99), Spec("month")));
        var partial = File(10) with { LowerBounds = new Dictionary<int, byte[]> { [1] = IcebergSingleValue.Encode("long", 100L) } };
        Assert.True(predicate.MayMatch(partial, Spec("identity")));
        var invalid = File(10) with { LowerBounds = new Dictionary<int, byte[]> { [1] = IcebergSingleValue.Encode("long", 100L) },
            UpperBounds = new Dictionary<int, byte[]> { [1] = IcebergSingleValue.Encode("long", -100L) } };
        Assert.True(predicate.MayMatch(invalid, Spec("identity")));
    }

    private static IcebergPartitionSpec Spec(string transform) => new(0, [new(1, 1000, "part", transform)]);
    private static IcebergDataFile File(object? value) => new() { Content = IcebergFileContent.Data, FileFormat = "PARQUET", FilePath = "file:///data.parquet",
        RecordCount = 1, FileSizeInBytes = 1, Partition = new Dictionary<int, object?> { [1000] = value } };
    private static bool Matches(long input, long value, IcebergComparison op) => op switch
    {
        IcebergComparison.Equal => input == value, IcebergComparison.NotEqual => input != value,
        IcebergComparison.Less => input < value, IcebergComparison.LessOrEqual => input <= value,
        IcebergComparison.Greater => input > value, _ => input >= value
    };
}
