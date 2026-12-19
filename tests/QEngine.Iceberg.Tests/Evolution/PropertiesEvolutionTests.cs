using System.Text.Json.Nodes;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests;

public sealed class PropertiesEvolutionTests
{
    private static IcebergTableMetadata SampleMetadata(int formatVersion = 2)
    {
        var schema = """{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}""";
        return IcebergGlueCatalog.CreateInitialMetadata("s3://bucket/table", schema, null, formatVersion);
    }

    [Fact]
    public void Apply_SetsUnsetsAndUpgradesFormatVersion()
    {
        var initial = SampleMetadata(2);
        var updated = IcebergPropertiesEvolution.Apply(
            initial,
            new Dictionary<string, string> { ["owner"] = "analytics", ["format-version"] = "3" },
            null);

        Assert.Equal(3, updated.FormatVersion);
        Assert.Equal("analytics", updated.Properties["owner"]);
        Assert.False(updated.Properties.ContainsKey("format-version"));

        // Reapplying the exact same state is a reference-equal no-op.
        var unchanged = IcebergPropertiesEvolution.Apply(
            updated,
            new Dictionary<string, string> { ["owner"] = "analytics", ["format-version"] = "3" },
            null);
        Assert.Same(updated, unchanged);

        var removed = IcebergPropertiesEvolution.Apply(updated, null, ["owner"]);
        Assert.False(removed.Properties.ContainsKey("owner"));
        Assert.Equal(3, removed.FormatVersion);
    }

    [Fact]
    public void Apply_RejectsDowngradesAndReservedProperties()
    {
        var v3 = SampleMetadata(3);
        Assert.Throws<InvalidOperationException>(() =>
            IcebergPropertiesEvolution.Apply(v3, new Dictionary<string, string> { ["format-version"] = "2" }, null));
        Assert.Throws<ArgumentException>(() =>
            IcebergPropertiesEvolution.Apply(v3, null, ["format-version"]));
        Assert.Throws<UnauthorizedAccessException>(() =>
            IcebergPropertiesEvolution.Apply(v3, new Dictionary<string, string> { ["write.data.path"] = "s3://evil/x" }, null));
        Assert.Throws<UnauthorizedAccessException>(() =>
            IcebergPropertiesEvolution.Apply(v3, new Dictionary<string, string> { ["encryption.key-id"] = "k" }, null));
        Assert.Throws<UnauthorizedAccessException>(() =>
            IcebergPropertiesEvolution.Apply(v3, new Dictionary<string, string> { ["schema.name-mapping.default"] = "[]" }, null));
    }

    [Fact]
    public void BuildRestUpdates_EmitsUpgradeAndPropertyActions()
    {
        var v2 = SampleMetadata(2);
        var (reqs, updates) = IcebergPropertiesEvolution.BuildRestUpdates(
            v2,
            new Dictionary<string, string> { ["format-version"] = "3", ["tier"] = "gold" },
            null);

        Assert.Equal(2, reqs.Count);
        Assert.Equal("assert-table-uuid", reqs[0]!["type"]!.GetValue<string>());
        Assert.Equal("assert-ref-snapshot-id", reqs[1]!["type"]!.GetValue<string>());
        Assert.Equal(2, updates.Count);
        Assert.Equal("upgrade-format-version", updates[0]!["action"]!.GetValue<string>());
        Assert.Equal(3, updates[0]!["format-version"]!.GetValue<int>());
        Assert.Equal("set-properties", updates[1]!["action"]!.GetValue<string>());
        Assert.Equal("gold", updates[1]!["updates"]!["tier"]!.GetValue<string>());

        var (_, removeUpdates) = IcebergPropertiesEvolution.BuildRestUpdates(v2, null, ["tier"]);
        Assert.Single(removeUpdates);
        Assert.Equal("remove-properties", removeUpdates[0]!["action"]!.GetValue<string>());
        Assert.Equal("tier", removeUpdates[0]!["removals"]!.AsArray()[0]!.GetValue<string>());
    }
}
