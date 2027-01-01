using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class DateGroupRunTests : IDisposable
{
    private readonly DirectoryInfo spill = Directory.CreateTempSubdirectory("repark-date-runs-");
    private static readonly Decimal128Type Money = new(38, 2);
    private static readonly Schema Schema = new([
        new Field("id", Int64Type.Default, true), new Field("day", Date32Type.Default, true),
        new Field("flag", Int32Type.Default, true), new Field("amount", Money, true)], null);
    private readonly record struct Row(long? Id, int? Day, int? Flag, Int128? Amount);

    [Theory]
    [InlineData(32, 23)]
    [InlineData(32, 2048)]
    [InlineData(4096, 2048)]
    public void SlicedRunsKeepAllFieldsAndOrderedOverflow(int limit, int batchSize)
    {
        const long key = 1L << 40;
        Row[] rows = [
            .. Enumerable.Repeat(new Row(key, -9, 0, 3), 1026),
            new(key, -8, 0, 4), new(key, -8, 1, 9), new(key, null, 1, null),
            new(key, null, 1, -5), new(key, -8, null, null), new(null, -8, 1, 11),
            .. Enumerable.Range(0, 140).SelectMany(i => Enumerable.Repeat(new Row(-i, i, i % 7, i), 5)),
            new(key, -9, 0, -1), new(-139, 139, 6, 13)
        ];
        var expected = rows.GroupBy(r => (r.Id, r.Day, r.Flag)).Select(g => g.First() with
        {
            Amount = g.Any(r => r.Amount.HasValue) ? g.Aggregate((Int128)0, (s, r) => s + r.Amount.GetValueOrDefault()) : null
        });
        var actual = Read(rows, limit, batchSize, true);
        var scalar = Read(rows, limit, batchSize, false);
        Assert.Equal(expected.OrderBy(r => (r.Id, r.Day, r.Flag)), actual.Rows.OrderBy(r => (r.Id, r.Day, r.Flag)));
        Assert.Equal(scalar.Rows, actual.Rows);
        Assert.Equal(scalar.Profile.AggregateResidentGroups, actual.Profile.AggregateResidentGroups);
        Assert.Equal(scalar.Profile.AggregateOverflowRows, actual.Profile.AggregateOverflowRows);
        Assert.Equal(scalar.Profile.SpillBytesWritten, actual.Profile.SpillBytesWritten);
        Assert.Equal(limit == 32, actual.Profile.SpillRuns > 0);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void OverflowInAnEqualRunReleasesState(bool resident)
    {
        var big = Int128.Parse("90000000000000000000000000000000000000");
        var prefix = resident ? 0 : 80;
        Row[] rows = [
            .. Enumerable.Range(0, prefix).Select(i => new Row(i, i, 1, 2)),
            .. Enumerable.Repeat(new Row(-1, 1, 1, big), 9)
        ];
        foreach (bool enabled in new[] { true, false })
            Assert.Throws<OverflowException>(() => Read(rows, 32, 64, enabled));
    }

    [Theory]
    [InlineData(12)]
    [InlineData(64)]
    public void EqualDatesCanWidenAndNarrowTheSumAcrossBatches(int batchSize)
    {
        var big = Int128.Parse("90000000000000000000000000000000000000");
        Row[] rows = [
            .. Enumerable.Repeat(new Row(1, -1, 1, big), 11),
            new(1, -1, 1, null),
            .. Enumerable.Repeat(new Row(1, -1, 1, -big), 11),
            new(1, -1, 1, -13)
        ];
        var actual = Read(rows, 4096, batchSize, true);
        Assert.Equal(new Row(1, -1, 1, -13), Assert.Single(actual.Rows));
        Assert.Equal(Read(rows, 4096, batchSize, false).Rows, actual.Rows);
    }

    private (List<Row> Rows, QueryMetrics Profile) Read(Row[] rows, int limit, int batchSize, bool enabled)
    {
        var options = new EngineOptions(BatchSize: batchSize, MaxStateRows: limit, MaxMemoryBytes: 64L << 20,
            SpillDirectory: spill.FullName) { BatchDecimalExpressions = enabled };
        var plan = JsonSerializer.SerializeToElement(new
        {
            keys = new[] { "id", "day", "flag" },
            metrics = new[] { new { fn = "sum", column = "amount", name = "total" } }
        });
        var aggregate = RelationalOps.Aggregate(plan, new Relation(Schema, Source), options);
        QueryMetrics? profile = null;
        var result = new List<Row>();
        try
        {
            foreach (var batch in QueryResources.Execute(aggregate, options, default, m => profile = m))
                using (batch)
                {
                    var ids = Assert.IsType<Int64Array>(batch.Column(0));
                    var days = Assert.IsType<Date32Array>(batch.Column(1));
                    var flags = Assert.IsType<Int32Array>(batch.Column(2));
                    var sums = Assert.IsType<Decimal128Array>(batch.Column(3));
                    Assert.Equal(2, ((Decimal128Type)sums.Data.DataType).Scale);
                    for (int i = 0; i < batch.Length; i++)
                        result.Add(new(ids.GetValue(i), days.GetValue(i), flags.GetValue(i), DecimalMath.Read(sums, i)));
                }
            return (result, profile!);
        }
        finally
        {
            Assert.Equal(0, profile!.CurrentMemoryBytes);
            Assert.Equal(0, profile.CurrentSpillBytes);
            Assert.Empty(spill.EnumerateFileSystemInfos());
        }

        IEnumerable<RecordBatch> Source(CancellationToken token)
        {
            foreach (var chunk in rows.Chunk(batchSize))
            {
                token.ThrowIfCancellationRequested();
                using var ids = ArrowValues.Build(Int64Type.Default, chunk.Select(r => (object?)r.Id).Prepend(0L));
                using var days = ArrowValues.Build(Date32Type.Default, chunk.Select(r => (object?)r.Day).Prepend(1).Prepend(2));
                using var flags = ArrowValues.Build(Int32Type.Default, chunk.Select(r => (object?)r.Flag));
                var values = new Decimal128Array.Builder(Money);
                foreach (var r in chunk)
                    if (r.Amount is { } v) DecimalMath.Append(values, v); else values.AppendNull();
                yield return new RecordBatch(Schema, [
                    ArrowArrayFactory.SliceShared(ids, 1, chunk.Length), ArrowArrayFactory.SliceShared(days, 2, chunk.Length),
                    ArrowArrayFactory.SliceShared(flags, 0, chunk.Length), values.Build()], chunk.Length);
            }
        }
    }

    public void Dispose() => spill.Delete(recursive: true);
}
