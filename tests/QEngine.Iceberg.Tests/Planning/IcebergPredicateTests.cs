using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed class IcebergPredicateTests
{
    [Fact]
    public void UnknownInvalidOrMissingBoundsDoNotPrune()
    {
        var spec = new IcebergPartitionSpec(0, []);
        var file = new IcebergDataFile
        {
            Content = IcebergFileContent.Data, FileFormat = "PARQUET", FilePath = "a",
            Partition = new Dictionary<int, object?>(), RecordCount = 3, FileSizeInBytes = 10,
            LowerBounds = new Dictionary<int, byte[]> { [1] = [1, 0, 0, 0] },
            UpperBounds = new Dictionary<int, byte[]> { [1] = [5, 0, 0, 0] }
        };
        var query = new IcebergIntegralPredicate(1, IcebergComparison.Greater, 5);
        Assert.False(query.MayMatch(file, spec));
        Assert.True(query.MayMatch(file with { UpperBounds = null }, spec));
        Assert.True(query.MayMatch(file with { LowerBounds = new Dictionary<int, byte[]> { [1] = [0] } }, spec));
        Assert.True(query.MayMatch(file with { LowerBounds = file.UpperBounds, UpperBounds = file.LowerBounds }, spec));
        Assert.True((query with { FieldId = 2 }).MayMatch(file, spec));
        Assert.True((query with { Comparison = IcebergComparison.GreaterOrEqual }).MayMatch(file, spec));
    }
}
