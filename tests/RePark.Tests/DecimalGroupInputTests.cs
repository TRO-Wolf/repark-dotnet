using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed partial class PairDecimalGroupTests
{
    [Theory]
    [InlineData(false, false, false)]
    [InlineData(false, false, true)]
    [InlineData(false, true, false)]
    [InlineData(false, true, true)]
    [InlineData(true, false, false)]
    [InlineData(true, true, false)]
    public void SlicedInputSpansAlternateWithNullableAndEmptyBatchesAcrossCarries(
        bool withCount, bool wideLeft, bool wideRight)
    {
        const int batches = 12, batchRows = 131;
        var type = new Decimal128Type(38, 2);
        var schema = new Schema(withCount
            ? [new Field("a", wideLeft ? Int64Type.Default : Int32Type.Default, true),
                new Field("v", type, true)]
            : [new Field("a", wideLeft ? Int64Type.Default : Int32Type.Default, true),
                new Field("b", wideRight ? Int64Type.Default : Int32Type.Default, true),
                new Field("v", type, true)], null);
        long minimum = wideLeft ? long.MinValue : int.MinValue;
        long maximum = wideRight ? long.MaxValue : int.MaxValue;
        int eligibleBatches = 0, fallbackBatches = 0, emptyBatches = 0;
        var source = new Relation(schema, Input);
        string sql = withCount ? "SELECT a, COUNT(v) AS n, SUM(v) AS s FROM t GROUP BY a" : Sql;
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql));
        while (plan.GetProperty("op").GetString() != "aggregate") plan = plan.GetProperty("input");
        var options = SpillOptions with { BatchSize = 17 };
        Relation BindInput(EngineOptions settings, Action<QueryMetrics> completed)
        {
            var aggregate = RelationalOps.Aggregate(plan, source, settings);
            return new Relation(aggregate.Schema, ct => QueryResources.Execute(aggregate, settings, ct, completed));
        }

        var reference = BindInput(options with { BatchDecimalExpressions = false }, _ => { });
        QueryMetrics? metrics = null;
        var candidate = BindInput(options, m => metrics = m);
        Assert.True(QueryEngine.SchemaMatches(reference.Schema, candidate.Schema));
        var expected = Read(reference);
        eligibleBatches = fallbackBatches = emptyBatches = 0;
        var actual = Read(candidate);
        Assert.Equal(expected, actual);
        Assert.Contains(withCount ? $"{minimum}|12|0" : $"{minimum}|{maximum}|0", actual);
        Assert.Equal(batches, emptyBatches);
        Assert.Equal(BitConverter.IsLittleEndian ? batches / 2 : 0, eligibleBatches);
        Assert.Equal(BitConverter.IsLittleEndian ? batches / 2 : batches, fallbackBatches);
        Assert.Equal(withCount ? 0 : batches * batchRows, metrics!.OrderedPairDecimalRows);
        Assert.True(metrics.SpillRuns > 8);
        AssertCleanSpill(metrics);

        IEnumerable<RecordBatch> Input(CancellationToken ct)
        {
            for (int batchIndex = 0; batchIndex < batches; batchIndex++)
                foreach (int length in new[] { 0, batchRows })
                {
                    ct.ThrowIfCancellationRequested();
                    var rows = new (long? A, long? B, Int128? Value)[length];
                    for (int row = 0; row < length; row++)
                    {
                        rows[row] = row == 0
                            ? (minimum, maximum, batchIndex < batches / 2 ? Wide : -Wide)
                            : (minimum + 1 + (row * 37 + batchIndex * 11) % 137,
                                maximum - 1 - (row * 53 + batchIndex) % 29, row - 65);
                    }
                    // Each fallback batch changes only one input's validity.
                    if (length > 0)
                        rows[1] = (batchIndex % 6) switch
                        {
                            1 => (null, rows[1].B, rows[1].Value),
                            3 when !withCount => (rows[1].A, null, rows[1].Value),
                            3 or 5 => (rows[1].A, rows[1].B, null),
                            _ => rows[1]
                        };
                    using var first = InputKeys(rows.Select(r => r.A), wideLeft, 3);
                    using var second = InputKeys(rows.Select(r => r.B), wideRight, 11);
                    var builder = new Decimal128Array.Builder(type);
                    for (int i = 0; i < 5; i++) DecimalMath.Append(builder, Wide);
                    foreach (var row in rows)
                        if (row.Value is { } value) DecimalMath.Append(builder, value);
                        else builder.AppendNull();
                    DecimalMath.Append(builder, Wide);
                    using var values = builder.Build();
                    var input = new RecordBatch(schema, withCount
                        ? [ArrowArrayFactory.SliceShared(first, 3, length),
                            ArrowArrayFactory.SliceShared(values, 5, length)]
                        : [ArrowArrayFactory.SliceShared(first, 3, length),
                            ArrowArrayFactory.SliceShared(second, 11, length),
                            ArrowArrayFactory.SliceShared(values, 5, length)], length);
                    Assert.Equal(3, input.Column(0).Data.Offset);
                    Assert.Equal(5, input.Column(withCount ? 1 : 2).Data.Offset);
                    if (!withCount) Assert.Equal(11, input.Column(1).Data.Offset);
                    if (length == 0) emptyBatches++;
                    else if (BitConverter.IsLittleEndian && input.Arrays.All(column => column.NullCount == 0))
                        eligibleBatches++;
                    else fallbackBatches++;
                    yield return input;
                }
        }
    }

    private static IArrowArray InputKeys(IEnumerable<long?> values, bool wide, int offset)
    {
        var padded = Enumerable.Repeat<long?>(123, offset).Concat(values).Append(123);
        if (wide)
        {
            var builder = new Int64Array.Builder();
            foreach (var value in padded) builder.Append(value);
            return builder.Build();
        }
        var narrow = new Int32Array.Builder();
        foreach (var value in padded) narrow.Append(checked((int?)value));
        return narrow.Build();
    }
}
