using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Iceberg.Tests.Fixtures;

/// <summary>N0 contracts run from checked-in bytes with no Java or Python process.</summary>
public sealed class IcebergFixtureContractTests
{
    private const string Prefix = "iceberg-fixture://v2-deletes/";
    private static string Root => Path.Combine(AppContext.BaseDirectory, "fixtures", "iceberg", "v2-deletes");

    [Theory]
    [InlineData("v2-deletes")]
    [InlineData("transforms")]
    public void EveryFixtureObjectHasTheCheckedDigest(string fixture)
    {
        string root = Path.Combine(Path.GetDirectoryName(Root)!, fixture);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var line in File.ReadAllLines(Path.Combine(root, "SHA256SUMS")))
        {
            Assert.True(line.Length > 66 && line[64..66] == "  ");
            string relative = line[66..];
            Assert.False(Path.IsPathRooted(relative));
            Assert.DoesNotContain("..", relative.Split('/'));
            Assert.True(seen.Add(relative), $"Duplicate fixture checksum: {relative}");
            byte[] bytes = File.ReadAllBytes(Path.Combine(root, relative));
            Assert.Equal(line[..64], Convert.ToHexStringLower(SHA256.HashData(bytes)));
            if (relative.EndsWith(".avro", StringComparison.Ordinal))
                Assert.Equal(new byte[] { (byte)'O', (byte)'b', (byte)'j', 1 }, bytes[..4]);
            if (relative.EndsWith(".parquet", StringComparison.Ordinal))
            {
                Assert.Equal("PAR1", Encoding.ASCII.GetString(bytes[..4]));
                Assert.Equal("PAR1", Encoding.ASCII.GetString(bytes[^4..]));
            }
        }
        var actual = Directory.EnumerateFiles(root, "*", SearchOption.AllDirectories)
            .Select(path => Path.GetRelativePath(root, path).Replace('\\', '/'))
            .Where(path => path != "SHA256SUMS").ToHashSet(StringComparer.Ordinal);
        Assert.True(seen.SetEquals(actual), "The digest list must cover every fixture object exactly once.");
        Assert.Contains("expected.json", seen);
        if (fixture == "v2-deletes") Assert.Contains("contracts/expected.json", seen);
    }

    [Fact]
    public void JavaMetadataPreservesSchemaAndHistoricalSnapshotIdentity()
    {
        using var expected = ReadExpected();
        var oracle = expected.RootElement;
        Assert.Equal(Prefix, oracle.GetProperty("uriPrefix").GetString());
        Assert.Equal(2, oracle.GetProperty("formatVersion").GetInt32());
        foreach (string name in new[] { "emptyMetadata", "historicalMetadata", "currentMetadata" })
        {
            var metadata = IcebergTableMetadata.Parse(File.ReadAllBytes(Local(oracle.GetProperty(name).GetString()!)));
            Assert.Equal(2, metadata.FormatVersion);
            Assert.Equal(oracle.GetProperty("tableUuid").GetString(), metadata.TableUuid);
            Assert.Equal(Prefix[..^1], metadata.Location);
            Assert.Equal(0, metadata.CurrentSchemaId);
            Assert.Collection(metadata.CurrentSchema.Fields,
                field => { Assert.Equal(1, field.Id); Assert.Equal("id", field.Name); Assert.True(field.Required); Assert.Equal("int", field.Type.Name); },
                field => { Assert.Equal(2, field.Id); Assert.Equal("value", field.Name); Assert.False(field.Required); Assert.Equal("string", field.Type.Name); });
            Assert.Empty(Assert.Single(metadata.PartitionSpecs).Fields);
            Assert.Equal(0, metadata.DefaultSpecId);
            if (name == "emptyMetadata")
            {
                Assert.Null(metadata.CurrentSnapshotId);
                Assert.Null(metadata.SelectSnapshot());
            }
            else
            {
                var snapshot = oracle.GetProperty(name == "historicalMetadata" ? "historical" : "current");
                Assert.Equal(snapshot.GetProperty("snapshotId").GetInt64(), metadata.CurrentSnapshotId);
                Assert.Equal(snapshot.GetProperty("sequenceNumber").GetInt64(), metadata.SelectSnapshot()!.SequenceNumber);
                Assert.Equal(snapshot.GetProperty("manifestList").GetString(), metadata.SelectSnapshot()!.ManifestList);
            }
        }
    }

    [Fact]
    public void JavaOracleRetainsDuplicatesNullAndSameCommitInsert()
    {
        using var expected = ReadExpected();
        var historical = expected.RootElement.GetProperty("historical");
        var current = expected.RootElement.GetProperty("current");
        Assert.Equal(1001, historical.GetProperty("snapshotId").GetInt64());
        Assert.Equal(1002, current.GetProperty("snapshotId").GetInt64());
        Assert.Equal(1001, current.GetProperty("parentSnapshotId").GetInt64());
        Assert.Equal(new (int, string?)[] { (1,"one"), (2,"two"), (3,null), (4,"four"), (5,"five"), (6,"six"), (7,"seven"), (7,"seven") }, Rows(historical));
        Assert.Equal(new (int, string?)[] { (1,"one"), (3,"reinserted"), (4,"four"), (5,"five"), (7,"seven"), (8,"eight") }, Rows(current));
        Assert.Equal(2, historical.GetProperty("tasks").GetArrayLength());
        Assert.Equal(3, current.GetProperty("tasks").GetArrayLength());
        foreach (var task in historical.GetProperty("tasks").EnumerateArray()) Assert.Empty(task.GetProperty("deletes").EnumerateArray());

        foreach (var task in current.GetProperty("tasks").EnumerateArray())
        {
            var file = task.GetProperty("file");
            CheckFile(file);
            Assert.Equal(file.GetProperty("fileSizeInBytes").GetInt64(), task.GetProperty("length").GetInt64());
            Assert.Equal(0, task.GetProperty("start").GetInt64());
            var deletes = task.GetProperty("deletes").EnumerateArray().ToArray();
            var position = Assert.Single(deletes, delete => delete.GetProperty("content").GetInt32() == 1);
            Assert.Equal(2, position.GetProperty("recordCount").GetInt64());
            foreach (var delete in deletes) CheckFile(delete);
            if (file.GetProperty("path").GetString()!.EndsWith("/c.parquet", StringComparison.Ordinal))
            {
                Assert.Equal(2, file.GetProperty("dataSequenceNumber").GetInt64());
                Assert.Single(deletes); // Equality deletes apply only to older data sequences.
            }
            else
            {
                Assert.Equal(1, file.GetProperty("dataSequenceNumber").GetInt64());
                var equality = Assert.Single(deletes, delete => delete.GetProperty("content").GetInt32() == 2);
                Assert.Equal(new[] { 1 }, equality.GetProperty("equalityFieldIds").EnumerateArray().Select(id => id.GetInt32()).ToArray());
                Assert.Equal(2, equality.GetProperty("dataSequenceNumber").GetInt64());
            }
        }
    }

    private static JsonDocument ReadExpected() => JsonDocument.Parse(File.ReadAllBytes(Path.Combine(Root, "expected.json")));
    private static (int, string?)[] Rows(JsonElement snapshot) => snapshot.GetProperty("orderedRows").EnumerateArray()
        .Select(row => (row[0].GetInt32(), row[1].ValueKind == JsonValueKind.Null ? null : row[1].GetString())).ToArray();
    private static string Local(string uri)
    {
        Assert.StartsWith(Prefix, uri, StringComparison.Ordinal);
        string relative = uri[Prefix.Length..];
        Assert.DoesNotContain("..", relative.Split('/'));
        return Path.Combine(Root, relative);
    }
    private static void CheckFile(JsonElement file)
    {
        Assert.Equal("PARQUET", file.GetProperty("format").GetString());
        Assert.Equal(0, file.GetProperty("specId").GetInt32());
        Assert.True(file.GetProperty("recordCount").GetInt64() > 0);
        Assert.Equal(file.GetProperty("fileSizeInBytes").GetInt64(), new FileInfo(Local(file.GetProperty("path").GetString()!)).Length);
    }
}
