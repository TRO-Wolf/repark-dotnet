using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace QEngine.Tests;

public sealed class PartitionPlanTests
{
    private static readonly Schema InputSchema = new([
        new Field("id", Int64Type.Default, false),
        new Field("label", StringType.Default, false),
        new Field("predicate", BooleanType.Default, true),
        new Field("unused", StringType.Default, false)], null);

    [Fact]
    public void AnalysisIdentifiesProjectionAndPredicateColumnsWithoutReadingData()
    {
        var analysis = QueryEngine.AnalyzePartition(
            "SELECT label AS name, id + 1 AS next FROM input WHERE predicate", InputSchema, new());
        Assert.True(analysis.IsPartitionLocal);
        Assert.Equal("partitionLocal", analysis.Mode);
        Assert.Equal([0, 1, 2], analysis.RequiredColumns.Select(column => column.Index));
        Assert.Equal(["id", "label", "predicate"], analysis.RequiredColumns.Select(column => column.Field.Name));
        Assert.Equal(["name", "next"], analysis.OutputSchema.FieldsList.Select(field => field.Name));
        Assert.All(analysis.OutputSchema.FieldsList, field => Assert.False(field.IsNullable));
        Assert.Equal(ArrowTypeId.Int64, analysis.OutputSchema[1].DataType.TypeId);
    }

    [Theory]
    [InlineData("SELECT * FROM input WHERE predicate", 4)]
    [InlineData("SELECT *, id AS extra FROM input", 4)]
    [InlineData("SELECT 1 AS constant FROM input", 0)]
    public void RequiredColumnsIncludeStarExpansion(string sql, int columns) =>
        Assert.Equal(columns, QueryEngine.AnalyzePartition(sql, InputSchema, new()).RequiredColumns.Count);

    [Theory]
    [InlineData("SELECT * FROM external", "FROM input")]
    [InlineData("SELECT * FROM input LIMIT 1", "limit")]
    [InlineData("SELECT DISTINCT id FROM input", "distinct")]
    [InlineData("SELECT COUNT(*) FROM input", "aggregate")]
    [InlineData("SELECT * FROM input ORDER BY id", "sort")]
    [InlineData("SELECT * FROM input JOIN input USING (id)", "join")]
    [InlineData("SELECT * FROM input UNION ALL SELECT * FROM input", "union")]
    [InlineData("SELECT ROW_NUMBER() OVER (ORDER BY id) AS rank FROM input", "deterministic")]
    public void BothEntryPointsRejectNonRowLocalSqlBeforeReadingTheSource(string sql, string message)
    {
        Assert.Contains(message, Assert.Throws<ArgumentException>(() =>
            QueryEngine.AnalyzePartition(sql, InputSchema, new())).Message);
        Assert.Contains(message, Assert.Throws<ArgumentException>(() =>
            QueryEngine.BindPartition(sql, "a-missing-source.arrow", new())).Message);
    }

    [Fact]
    public void AnalysisRejectsAmbiguousNamesAndUnsupportedTimestampPrecision()
    {
        var ambiguous = new Schema([InputSchema[0], InputSchema[0]], null);
        var nanos = new Schema([new Field("ns", new TimestampType(TimeUnit.Nanosecond, "UTC"), false)], null);
        Assert.Contains("Duplicate column", Assert.Throws<ArgumentException>(() =>
            QueryEngine.AnalyzePartition("SELECT * FROM input", ambiguous, new())).Message);
        Assert.Contains("nanosecond", Assert.Throws<NotSupportedException>(() =>
            QueryEngine.AnalyzePartition("SELECT * FROM input", nanos, new())).Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnalysisMatchesExecutionSchemaEvenWhenInputIsEmpty(bool empty)
    {
        const string sql = "SELECT label AS name, id + 1 AS next FROM input WHERE predicate";
        var path = Path.GetTempFileName();
        try
        {
            using (var writer = new ArrowStreamWriter(File.Create(path), InputSchema))
            {
                writer.WriteStart();
                if (!empty)
                {
                    using var batch = new RecordBatch(InputSchema, [
                        new Int64Array.Builder().AppendRange([1L, 2L]).Build(),
                        new StringArray.Builder().Append("one").Append("two").Build(),
                        new BooleanArray.Builder().Append(true).AppendNull().Build(),
                        new StringArray.Builder().Append("a").Append("b").Build()
                    ], 2);
                    writer.WriteRecordBatch(batch);
                }
                writer.WriteEnd();
            }
            var analysis = QueryEngine.AnalyzePartition(sql, InputSchema, new());
            var execution = QueryEngine.BindPartition(sql, path, new());
            Assert.Equal(analysis.OutputSchema.FieldsList.Select(field => (field.Name, field.DataType.TypeId, field.IsNullable)),
                execution.Schema.FieldsList.Select(field => (field.Name, field.DataType.TypeId, field.IsNullable)));
            var batches = execution.Read(CancellationToken.None);
            if (empty)
            {
                Assert.Empty(batches);
                return;
            }
            using var result = Assert.Single(batches);
            Assert.Equal(1, result.Length);
            Assert.Equal("one", ((StringArray)result.Column(0)).GetString(0));
            Assert.Equal(2, ((Int64Array)result.Column(1)).GetValue(0));
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Fact]
    public void BoundArrowReaderIsSinglePassAndKeepsBatchesReadableAfterClosing()
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false)], null);
        using var pipe = new MemoryStream();
        using (var writer = new ArrowStreamWriter(pipe, schema, leaveOpen: true))
        using (var batch = new RecordBatch(schema, [new Int64Array.Builder().AppendRange([1L, 2L]).Build()], 2))
        {
            writer.WriteStart();
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        pipe.Position = 0;
        using var reader = new ArrowStreamReader(pipe, leaveOpen: true);
        var bound = QueryEngine.BindPartition("SELECT * FROM input", reader, new(BatchSize: 1));
        using var scan = bound.Read(CancellationToken.None).GetEnumerator();
        Assert.True(scan.MoveNext());
        using var result = scan.Current;
        Assert.Throws<InvalidOperationException>(() => bound.Read(CancellationToken.None).ToList());
        scan.Dispose();
        reader.Dispose();
        Assert.Equal(1, ((Int64Array)result.Column(0)).GetValue(0));
    }
}
