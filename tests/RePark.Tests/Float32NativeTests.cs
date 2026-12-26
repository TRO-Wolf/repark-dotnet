using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class Float32NativeTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"repark-f32-{Guid.NewGuid():N}");

    public Float32NativeTests() => Directory.CreateDirectory(_dir);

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

    private static (Schema Schema, List<object?[]> Rows) RunSql(string sql, IReadOnlyDictionary<string, string> sources)
    {
        var relation = QueryEngine.Bind(JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql)), sources, new EngineOptions());
        var rows = new List<object?[]>();
        foreach (var batch in relation.Read(default))
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    var row = new object?[batch.ColumnCount];
                    for (int c = 0; c < batch.ColumnCount; c++)
                        row[c] = ArrowValues.Get(batch.Column(c), r);
                    rows.Add(row);
                }
            }
        }
        return (relation.Schema, rows);
    }

    [Fact]
    public void SqlArithmeticCastsLiteralsAndFormattingMatchSparkSemantics()
    {
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("f", FloatType.Default, true),
            new Field("f2", FloatType.Default, true),
            new Field("d", DoubleType.Default, true),
            new Field("dec", new Decimal128Type(10, 2), true)
        ], null);
        using var batch = new RecordBatch(schema, [
            ArrowValues.Build(Int32Type.Default, [1, 2, 3]),
            ArrowValues.Build(FloatType.Default, [1.5f, -2.25f, null]),
            ArrowValues.Build(FloatType.Default, [2.5f, 2.0f, 3.0f]),
            ArrowValues.Build(DoubleType.Default, [1.0, 2.0, 3.0]),
            ArrowValues.Build(new Decimal128Type(10, 2), [(Int128)100, (Int128)200, (Int128)300])
        ], 3);
        string path = WriteArrow("arith.arrows", schema, batch);
        var sources = new Dictionary<string, string> { ["t"] = path };

        var (outSchema, rows) = RunSql("""
            SELECT
                id,
                1.5F AS lit_f,
                CAST(1.25 AS REAL) AS cast_real,
                f + f2 AS f_plus_f,
                f + id AS f_plus_i,
                f + d AS f_plus_d,
                f + dec AS f_plus_dec,
                f / f2 AS f_div_f,
                f % f2 AS f_mod_f,
                ABS(f) AS abs_f,
                CEIL(f) AS ceil_f,
                FLOOR(f) AS floor_f,
                ROUND(f, 1) AS round_f,
                COALESCE(f, f2) AS coal_ff,
                COALESCE(f, id) AS coal_fi,
                GREATEST(f, f2) AS grt_ff,
                LEAST(f, f2) AS lst_ff,
                CAST(f AS STRING) AS f_str
            FROM t ORDER BY id
            """, sources);

        Assert.IsType<FloatType>(outSchema["lit_f"].DataType);
        Assert.IsType<FloatType>(outSchema["cast_real"].DataType);
        Assert.IsType<FloatType>(outSchema["f_plus_f"].DataType);
        Assert.IsType<DoubleType>(outSchema["f_plus_i"].DataType);
        Assert.IsType<DoubleType>(outSchema["f_plus_d"].DataType);
        Assert.IsType<DoubleType>(outSchema["f_plus_dec"].DataType);
        Assert.IsType<DoubleType>(outSchema["f_div_f"].DataType);
        Assert.IsType<FloatType>(outSchema["f_mod_f"].DataType);
        Assert.IsType<FloatType>(outSchema["abs_f"].DataType);
        Assert.IsType<FloatType>(outSchema["ceil_f"].DataType);
        Assert.IsType<FloatType>(outSchema["floor_f"].DataType);
        Assert.IsType<FloatType>(outSchema["round_f"].DataType);
        Assert.IsType<FloatType>(outSchema["coal_ff"].DataType);
        Assert.IsType<DoubleType>(outSchema["coal_fi"].DataType);
        Assert.IsType<FloatType>(outSchema["grt_ff"].DataType);
        Assert.IsType<FloatType>(outSchema["lst_ff"].DataType);

        Assert.Equal(1.5f, rows[0][1]);
        Assert.Equal(1.25f, rows[0][2]);
        Assert.Equal(4.0f, rows[0][3]);
        Assert.Equal(2.5d, rows[0][4]);
        Assert.Equal(2.5d, rows[0][5]);
        Assert.Equal(2.5d, rows[0][6]);
        Assert.Equal(0.6d, rows[0][7]);
        Assert.Equal(1.5f, rows[0][8]);
        Assert.Equal(2.25f, rows[1][9]);
        Assert.Equal(-2.0f, rows[1][10]);
        Assert.Equal(-3.0f, rows[1][11]);
        Assert.Equal(-2.3f, rows[1][12]);
        Assert.Equal(3.0f, rows[2][13]);
        Assert.Equal(3.0d, rows[2][14]);
        Assert.Equal(2.5f, rows[0][15]);
        Assert.Equal(1.5f, rows[0][16]);
        Assert.Equal("1.5", rows[0][17]);
    }

    [Fact]
    public void TotalOrderNaNAndNegativeZeroAcrossSortJoinAggregateAndWindows()
    {
        var schema = new Schema([
            new Field("g", StringType.Default, false),
            new Field("seq", Int32Type.Default, false),
            new Field("v", FloatType.Default, true)
        ], null);
        using var batch = new RecordBatch(schema, [
            ArrowValues.Build(StringType.Default, ["a", "a", "a", "a", "a", "b", "b"]),
            ArrowValues.Build(Int32Type.Default, [1, 2, 3, 4, 5, 1, 2]),
            ArrowValues.Build(FloatType.Default, [float.NaN, -0.0f, 1.5f, 0.0f, null, 0.25f, 0.75f])
        ], 7);
        string path = WriteArrow("special.arrows", schema, batch);
        var sources = new Dictionary<string, string> { ["t"] = path };

        // Aggregates: SUM(float)->double, AVG->double, MIN/MAX->float, NaN > finite, -0.0 == 0.0.
        var (aggSchema, aggRows) = RunSql("""
            SELECT g, SUM(v) AS s, AVG(v) AS a, MIN(v) AS mn, MAX(v) AS mx, COUNT(v) AS cnt
            FROM t GROUP BY g ORDER BY g
            """, sources);
        Assert.IsType<DoubleType>(aggSchema["s"].DataType);
        Assert.IsType<DoubleType>(aggSchema["a"].DataType);
        Assert.IsType<FloatType>(aggSchema["mn"].DataType);
        Assert.IsType<FloatType>(aggSchema["mx"].DataType);
        Assert.True(double.IsNaN((double)aggRows[0][1]!));
        Assert.Equal(0.0f, (float)aggRows[0][3]!);
        Assert.True(float.IsNaN((float)aggRows[0][4]!));
        Assert.Equal(4L, aggRows[0][5]);
        Assert.Equal(1.0d, (double)aggRows[1][1]!, 6);
        Assert.Equal(0.5d, (double)aggRows[1][2]!, 6);
        Assert.Equal(0.25f, aggRows[1][3]);
        Assert.Equal(0.75f, aggRows[1][4]);

        // Window frame summation must preserve float fractional values (never truncate to Int64)
        // and offset window defaults must support FloatType.
        var (winSchema, winRows) = RunSql("""
            SELECT seq,
                   SUM(v) OVER (PARTITION BY g ORDER BY seq ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS roll_sum,
                   LAG(v, 1, 9.5F) OVER (PARTITION BY g ORDER BY seq) AS prev_v
            FROM t WHERE g = 'b' ORDER BY seq
            """, sources);
        Assert.IsType<DoubleType>(winSchema["roll_sum"].DataType);
        Assert.IsType<FloatType>(winSchema["prev_v"].DataType);
        Assert.Equal(0.25d, (double)winRows[0][1]!, 6);
        Assert.Equal(9.5f, winRows[0][2]);
        Assert.Equal(1.0d, (double)winRows[1][1]!, 6);
        Assert.Equal(0.25f, winRows[1][2]);

        // Group by float key treats -0.0f and +0.0f as equal, NaN == NaN.
        var (_, grouped) = RunSql("""
            SELECT v, COUNT(*) AS c FROM t WHERE g = 'a' GROUP BY v ORDER BY v ASC NULLS FIRST
            """, sources);
        Assert.Equal(4, grouped.Count);
        Assert.Null(grouped[0][0]);
        Assert.Equal(1L, grouped[0][1]);
        Assert.Equal(0.0f, (float)grouped[1][0]!);
        Assert.Equal(2L, grouped[1][1]);
        Assert.Equal(1.5f, grouped[2][0]);
        Assert.True(float.IsNaN((float)grouped[3][0]!));
        Assert.Equal(1L, grouped[3][1]);
    }

    [Fact]
    public void ShuffleHashCanonicalizesNegativeZeroAndNaNForFloat32()
    {
        var schema = new Schema([new Field("f", FloatType.Default, true)], null);
        using var batch = new RecordBatch(schema, [
            ArrowValues.Build(FloatType.Default, [0.0f, -0.0f, float.NaN, BitConverter.Int32BitsToSingle(0x7fc01234), 1.5f, null])
        ], 6);
        var hasher = new ShuffleHash(schema, ["f"]);
        var hashes = new ulong[6];
        hasher.Compute(batch, 0, hashes, default);
        Assert.Equal(hashes[0], hashes[1]);
        Assert.Equal(hashes[2], hashes[3]);
        Assert.NotEqual(hashes[0], hashes[4]);
        Assert.NotEqual(hashes[0], hashes[5]);
    }
}
