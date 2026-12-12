using System.Text.Json.Nodes;
using Xunit;

namespace QEngine.Iceberg.Tests.Partitions;

public sealed class PartitionEvolutionTests
{
    [Theory]
    [InlineData(2, 3)]
    [InlineData(4, 5)]
    [InlineData(6, 7)]
    [InlineData(8, 9)]
    public async Task PureEvolutionMatchesIndependentlyGeneratedJavaSpecs(int before, int after)
    {
        var original = (await JavaPartitionFixtureTests.Table(before)).Metadata;
        var expected = (await JavaPartitionFixtureTests.Table(after)).Metadata;
        IcebergPartitionChange[] changes = before switch
        {
            2 => [new("add", "event_day", "event", "day")],
            4 => [new("remove", "event_day"), new("add", "event_month", "event", "month")],
            6 => [new("remove", "event_month"), new("add", "id_bucket", "id", "bucket[4]")],
            _ => [new("rename", "id_bucket", To: "bucket_renamed")]
        };
        var actual = IcebergPartitionEvolution.Apply(original, changes);
        Assert.Equal(expected.DefaultSpecId, actual.DefaultSpecId);
        Assert.Equal(expected.LastPartitionId, actual.LastPartitionId);
        Assert.Equal(expected.PartitionSpecs.SelectMany(spec => spec.Fields.Select(field => (spec.SpecId, field))),
            actual.PartitionSpecs.SelectMany(spec => spec.Fields.Select(field => (spec.SpecId, field))));
        Assert.Equal(original.CurrentSnapshotId, actual.CurrentSnapshotId);
        Assert.Equal(original.CurrentSchemaId, actual.CurrentSchemaId);
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(original.RawJson.GetProperty("snapshots").GetRawText()),
            JsonNode.Parse(actual.RawJson.GetProperty("snapshots").GetRawText())));
    }

    [Fact]
    public async Task ReusesHistoricalSpecsAndIdsAndRecognizesNoops()
    {
        var original = (await JavaPartitionFixtureTests.Table(8)).Metadata;
        Assert.Same(original, IcebergPartitionEvolution.Apply(original, [new("rename", "id_bucket", To: "id_bucket")]));
        Assert.Same(original, IcebergPartitionEvolution.Apply(original, [new("add", "id_bucket", "id", "bucket[04]")]));
        var day = IcebergPartitionEvolution.Apply(original, [new("remove", "id_bucket"), new("add", "event_day", "event", "day")]);
        Assert.Equal(1, day.DefaultSpecId);
        Assert.Equal(original.PartitionSpecs.Count, day.PartitionSpecs.Count);
        Assert.Equal(1000, day.PartitionSpecs.Single(spec => spec.SpecId == day.DefaultSpecId).Fields[0].FieldId);
        Assert.Equal(original.LastPartitionId, day.LastPartitionId);
        var empty = IcebergPartitionEvolution.Apply(original, [new("remove", "id_bucket")]);
        Assert.Equal(0, empty.DefaultSpecId);
        Assert.Equal(original.LastPartitionId, empty.LastPartitionId);
    }

    [Fact]
    public async Task RejectsInvalidTransformsArgumentsSourcesAndNamesAtomically()
    {
        var original = (await JavaPartitionFixtureTests.Table(8)).Metadata;
        var before = original.RawJson.GetRawText();
        IcebergPartitionChange[][] invalid = [[], [new("unknown", "x")], [new("remove", "missing")],
            [new("add", "x")], [new("add", "x", "missing", "day")], [new("add", "x", "id", "day")],
            [new("add", "x", "id", "bucket[0]")], [new("add", "x", "event", "future")],
            [new("add", "other_bucket", "id", "bucket[4]")], [new("rename", "id_bucket", To: "id")],
            [new("remove", "id_bucket", Transform: "void")]];
        foreach (var changes in invalid)
        {
            var error = Assert.ThrowsAny<Exception>(() => IcebergPartitionEvolution.Apply(original, changes));
            Assert.True(error is ArgumentException or NotSupportedException);
        }
        Assert.Equal(before, original.RawJson.GetRawText());
    }
}
