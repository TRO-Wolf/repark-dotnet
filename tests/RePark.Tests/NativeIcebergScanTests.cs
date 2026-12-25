using System.Text.Json;
using Apache.Arrow;
using QEngine.Iceberg;
using Xunit;

namespace QEngine.Tests;

public sealed class NativeIcebergScanTests
{
    private const string Prefix = "iceberg-fixture://v2-deletes/";
    private static readonly string Root = Path.Combine(AppContext.BaseDirectory, "fixtures/iceberg/v2-deletes");

    [Theory]
    [InlineData(null, "current")]
    [InlineData(1001L, "historical")]
    public async Task EmbeddedReaderMatchesIndependentJavaRows(long? id, string section)
    {
        var files = new IcebergLocalFileIO(Root, Prefix);
        var table = await IcebergTable.LoadAsync(files, Prefix + "metadata/v3.metadata.json");
        var scan = QueryEngine.BindIceberg(table, new(BatchSize: 2), snapshotId: id);
        Assert.Equal(["id", "value"], scan.Schema.FieldsList.Select(f => f.Name));
        Assert.Equal(["1", "2"], scan.Schema.FieldsList.Select(f => f.Metadata["PARQUET:field_id"]));
        using var expected = JsonDocument.Parse(File.ReadAllBytes(Path.Combine(Root, "expected.json")));
        var rows = expected.RootElement.GetProperty(section).GetProperty("orderedRows").EnumerateArray()
            .Select(row => (row[0].GetInt32(), row[1].GetString())).ToArray();
        for (int action = 0; action < 2; action++)
        {
            var actual = new List<(int, string?)>();
            foreach (var batch in scan.Read(default))
            {
                using (batch)
                {
                    var ids = (Int32Array)batch.Column(0);
                    var values = (StringArray)batch.Column(1);
                    for (int i = 0; i < batch.Length; i++) actual.Add((ids.GetValue(i)!.Value, values.GetString(i)));
                }
            }
            Assert.Equal(rows, actual.OrderBy(row => row.Item1));
        }
    }

    [Fact]
    public async Task EmptyAndCanceledScansKeepTheContract()
    {
        var files = new IcebergLocalFileIO(Root, Prefix);
        var empty = await IcebergTable.LoadAsync(files, Prefix + "metadata/v1.metadata.json");
        var query = QueryEngine.BindIceberg(empty);
        Assert.Equal(2, query.Schema.FieldsList.Count);
        Assert.Empty(query.Read(default));
        var table = await IcebergTable.LoadAsync(files, Prefix + "metadata/v3.metadata.json");
        var scan = QueryEngine.BindIceberg(table);
        Assert.ThrowsAny<OperationCanceledException>(() => scan.Read(new(true)).ToArray());
        var bounded = QueryEngine.BindIceberg(table, new(MaxMemoryBytes: 1));
        Assert.Throws<StateLimitException>(() => bounded.Read(default).ToArray());
    }
}
