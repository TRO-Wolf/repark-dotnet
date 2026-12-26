using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class TimeWindowTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"repark-tw-{Guid.NewGuid():N}");

    public TimeWindowTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        if (Directory.Exists(_dir)) Directory.Delete(_dir, recursive: true);
    }

    private string WriteArrow(string name, Schema schema, RecordBatch batch)
    {
        string path = Path.Combine(_dir, name);
        using var stream = File.Create(path);
        using var writer = new ArrowStreamWriter(stream, schema);
        writer.WriteStart();
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
        return path;
    }

    private static (Schema Schema, List<object?[]> Rows) ExecutePlan(object plan, IReadOnlyDictionary<string, string> sources)
    {
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(plan), sources, new EngineOptions());
        var rows = new List<object?[]>();
        foreach (var batch in relation.Read(default))
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    var row = new object?[batch.ColumnCount];
                    for (int c = 0; c < batch.ColumnCount; c++)
                        row[c] = StructColumns.ReadPayload(batch.Column(c), r);
                    rows.Add(row);
                }
            }
        }
        return (relation.Schema, rows);
    }

    [Fact]
    public void TumblingWindowHandlesUtcNtzPreEpochStartOffsetAndNulls()
    {
        var utc = new TimestampType(TimeUnit.Microsecond, "UTC");
        var ntz = new TimestampType(TimeUnit.Microsecond, (string?)null);
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("ts", utc, true),
            new Field("ts_ntz", ntz, true)
        ], null);
        // 10-second windows (10_000_000 us), startTime = 2s (2_000_000 us).
        // ts = 15s -> [12s, 22s); ts = -1s -> [-8s, 2s); ts = null -> null.
        using var batch = new RecordBatch(schema, [
            ArrowValues.Build(Int32Type.Default, [1, 2, 3]),
            ArrowValues.Build(utc, [15_000_000L, -1_000_000L, null]),
            ArrowValues.Build(ntz, [15_000_000L, -1_000_000L, null])
        ], 3);
        string path = WriteArrow("tw.arrows", schema, batch);
        var sources = new Dictionary<string, string> { ["t"] = path };

        var plan = new
        {
            op = "project",
            input = new { op = "scan", name = "t" },
            columns = new object[]
            {
                new { name = "id", expr = new { col = "id" } },
                new { name = "w", expr = new { op = "timeWindow", arg = new { col = "ts" }, windowUs = 10_000_000L, startTimeUs = 2_000_000L } },
                new { name = "w_start", expr = new { op = "getField", arg = new { op = "timeWindow", arg = new { col = "ts_ntz" }, windowUs = 10_000_000L, startTimeUs = 2_000_000L }, field = "start" } }
            }
        };

        var (outSchema, rows) = ExecutePlan(plan, sources);
        var structType = Assert.IsType<StructType>(outSchema["w"].DataType);
        Assert.Equal("UTC", Assert.IsType<TimestampType>(structType.Fields[0].DataType).Timezone);
        Assert.False(Assert.IsType<TimestampType>(outSchema["w_start"].DataType).IsTimeZoneAware);

        Assert.Equal([12_000_000L, 22_000_000L], Assert.IsType<object?[]>(rows[0][1]));
        Assert.Equal([-8_000_000L, 2_000_000L], Assert.IsType<object?[]>(rows[1][1]));
        Assert.Null(rows[2][1]);
        Assert.Equal(12_000_000L, rows[0][2]);
        Assert.Equal(-8_000_000L, rows[1][2]);
        Assert.Null(rows[2][2]);
    }

    [Fact]
    public void SlidingWindowsExpandViaExplodeAndGroupCleanly()
    {
        var utc = new TimestampType(TimeUnit.Microsecond, "UTC");
        var schema = new Schema([
            new Field("ts", utc, true),
            new Field("v", Int64Type.Default, false)
        ], null);
        // window = 10s, slide = 5s:
        // ts=10s -> [5s,15s) and [10s,20s); ts=12s -> [5s,15s) and [10s,20s); ts=null -> dropped by explode.
        using var batch = new RecordBatch(schema, [
            ArrowValues.Build(utc, [10_000_000L, 12_000_000L, null]),
            ArrowValues.Build(Int64Type.Default, [10L, 20L, 99L])
        ], 3);
        string path = WriteArrow("sliding.arrows", schema, batch);
        var sources = new Dictionary<string, string> { ["t"] = path };

        var plan = new
        {
            op = "sort",
            keys = new[] { new { column = "w", descending = false } },
            input = new
            {
                op = "aggregate",
                keys = new[] { "w" },
                metrics = new[] { new { fn = "sum", column = "v", name = "total" } },
                input = new
                {
                    op = "withColumn",
                    name = "w",
                    expr = new
                    {
                        op = "explode",
                        arg = new { op = "timeWindows", arg = new { col = "ts" }, windowUs = 10_000_000L, slideUs = 5_000_000L, startTimeUs = 0L },
                        aliases = new[] { "w" }
                    },
                    input = new
                    {
                        op = "withWatermark",
                        eventTime = "ts",
                        delayThresholdUs = 5_000_000L,
                        input = new { op = "scan", name = "t" }
                    }
                }
            }
        };

        var (_, rows) = ExecutePlan(plan, sources);
        Assert.Equal(2, rows.Count);
        Assert.Equal([5_000_000L, 15_000_000L], Assert.IsType<object?[]>(rows[0][0]));
        Assert.Equal(30L, rows[0][1]);
        Assert.Equal([10_000_000L, 20_000_000L], Assert.IsType<object?[]>(rows[1][0]));
        Assert.Equal(30L, rows[1][1]);
    }

    [Fact]
    public void SlidingWindowExpansionCapAndWatermarkValidationFailClosed()
    {
        var utc = new TimestampType(TimeUnit.Microsecond, "UTC");
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("ts", utc, true)
        ], null);
        using var batch = new RecordBatch(schema, [
            ArrowValues.Build(Int32Type.Default, [1]),
            ArrowValues.Build(utc, [1_000_000L])
        ], 1);
        string path = WriteArrow("guard.arrows", schema, batch);
        var sources = new Dictionary<string, string> { ["t"] = path };

        var hugeSliding = new
        {
            op = "project",
            input = new { op = "scan", name = "t" },
            columns = new[] { new { name = "w", expr = new { op = "timeWindows", arg = new { col = "ts" }, windowUs = 10_000_000L, slideUs = 1_000L } } }
        };
        Assert.Throws<ArgumentException>(() => ExecutePlan(hugeSliding, sources));

        var badWatermark = new
        {
            op = "withWatermark",
            eventTime = "id",
            delayThresholdUs = 1_000_000L,
            input = new { op = "scan", name = "t" }
        };
        Assert.Throws<ArgumentException>(() => ExecutePlan(badWatermark, sources));
    }

    [Fact]
    public void NegativeStartTimeNormalizesModSlideAndLargeWindowDoesNotOverflow()
    {
        var utc = new TimestampType(TimeUnit.Microsecond, "UTC");
        var schema = new Schema([
            new Field("ts", utc, false)
        ], null);
        // Tumbling 10s window with startTime = -2s -> normalized to +8s -> ts=5s falls in [-2s, 8s), ts=10s in [8s, 18s).
        using var batch = new RecordBatch(schema, [
            ArrowValues.Build(utc, [5_000_000L, 10_000_000L])
        ], 2);
        string path = WriteArrow("negstart.arrows", schema, batch);
        var sources = new Dictionary<string, string> { ["t"] = path };

        var negStartPlan = new
        {
            op = "project",
            input = new { op = "scan", name = "t" },
            columns = new[]
            {
                new { name = "w", expr = new { op = "timeWindow", arg = new { col = "ts" }, windowUs = 10_000_000L, startTimeUs = -2_000_000L } }
            }
        };
        var (_, rows) = ExecutePlan(negStartPlan, sources);
        Assert.Equal([-2_000_000L, 8_000_000L], Assert.IsType<object?[]>(rows[0][0]));
        Assert.Equal([8_000_000L, 18_000_000L], Assert.IsType<object?[]>(rows[1][0]));

        // |startTime| >= slideDuration (including long.MinValue) must fail closed.
        foreach (long badStart in new[] { -10_000_000L, 10_000_000L, long.MinValue })
        {
            var badPlan = new
            {
                op = "project",
                input = new { op = "scan", name = "t" },
                columns = new[]
                {
                    new { name = "w", expr = new { op = "timeWindow", arg = new { col = "ts" }, windowUs = 10_000_000L, startTimeUs = badStart } }
                }
            };
            Assert.Throws<ArgumentException>(() => ExecutePlan(badPlan, sources));
        }

        // Large windowUs/slideUs near long.MaxValue/2 + 10: windowUs + slideUs - 1 would overflow,
        // but (windowUs - 1) / slideUs + 1 computes 1 cleanly without overflow.
        long hugeSlide = (long.MaxValue / 2) + 100L;
        long hugeWin = hugeSlide + 10L;
        var hugePlan = new
        {
            op = "project",
            input = new { op = "scan", name = "t" },
            columns = new[]
            {
                new { name = "w", expr = new { op = "timeWindows", arg = new { col = "ts" }, windowUs = hugeWin, slideUs = hugeSlide, startTimeUs = 0L } }
            }
        };
        var (_, hugeRows) = ExecutePlan(hugePlan, sources);
        Assert.Equal(2, hugeRows.Count);
    }
}
