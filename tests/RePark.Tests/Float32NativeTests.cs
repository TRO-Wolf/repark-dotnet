using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using RePark.Iceberg;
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

    [Fact]
    public async Task IcebergAndParquetFloat32PruningAvoidsSilentDataLossAndSupportsTypedLiterals()
    {
        string root = Path.Combine(_dir, "iceberg-f32-prune");
        Directory.CreateDirectory(root);
        var catalog = IcebergLocalCatalog.OpenWritable(root, ["db"]);
        catalog.CreateNamespace("db");
        string schemaJson = """
        {"type":"struct","schema-id":0,"fields":[
          {"id":1,"name":"id","required":true,"type":"long"},
          {"id":2,"name":"f","required":false,"type":"float"}
        ]}
        """;
        var arrowSchema = new Schema([
            new Field("id", Int64Type.Default, false),
            new Field("f", FloatType.Default, true),
        ], null);

        RecordBatch MakeRow(long id, float f) => new(arrowSchema, [
            ArrowValues.Build(Int64Type.Default, [id]),
            ArrowValues.Build(FloatType.Default, [f]),
        ], 1);

        var r1 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "f32_tbl"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson),
            (schema, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeRow(1, 0.7f)]), schema, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });
        var r2 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "f32_tbl"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: r1.TableUuid, ExpectedSnapshotId: r1.SnapshotId),
            (schema, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeRow(2, 16777216.0f)]), schema, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });
        var r3 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "f32_tbl"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: r2.TableUuid, ExpectedSnapshotId: r2.SnapshotId),
            (schema, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeRow(3, 0.1f)]), schema, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });
        await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "f32_tbl"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: r3.TableUuid, ExpectedSnapshotId: r3.SnapshotId),
            (schema, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeRow(4, float.NaN)]), schema, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });

        var table = await catalog.LoadTableAsync(["db", "f32_tbl"]);
        var pin = IcebergScanPin.Create(table);
        var whSources = new Dictionary<string, string>(StringComparer.Ordinal) { ["wh"] = root };
        var pinElem = JsonSerializer.SerializeToElement(pin, JsonSerializerOptions.Web);

        async Task<(int Files, List<long> Ids)> QueryIceberg(string predicateJson)
        {
            using var doc = JsonDocument.Parse(predicateJson);
            var est = await NativeIcebergScan.EstimateAsync(table, pin, ["id", "f"], doc.RootElement, 64L << 20, CancellationToken.None);
            var plan = JsonSerializer.SerializeToElement(new
            {
                op = "filter",
                predicate = doc.RootElement,
                input = new { op = "iceberg", name = "wh", pin = pinElem }
            });
            var rel = QueryEngine.Bind(plan, whSources, new EngineOptions());
            var ids = new List<long>();
            foreach (var b in rel.Read(CancellationToken.None))
            {
                using (b)
                {
                    var idCol = (Int64Array)b.Column("id");
                    for (int i = 0; i < b.Length; i++) ids.Add(idCol.GetValue(i)!.Value);
                }
            }
            ids.Sort();
            return (est.DataFiles, ids);
        }

        // Bare double 0.7: (double)0.7f = 0.699999988... < 0.7 -> MUST retain 0.7f (id=1) and 0.1f (id=3)!
        var lt07 = await QueryIceberg("""{"op":"lt","left":{"col":"f"},"right":{"lit":0.7}}""");
        Assert.Equal(3, lt07.Files); // prunes 16777216.0f; retains 0.7f, 0.1f, and all-NaN (no min/max bounds)
        Assert.Equal([1L, 3L], lt07.Ids);

        // Bare int 16777217: 16777216.0f < 16777217 -> MUST retain id=1,2,3!
        var ltBig = await QueryIceberg("""{"op":"lt","left":{"col":"f"},"right":{"lit":16777217}}""");
        Assert.Equal([1L, 2L, 3L], ltBig.Ids);

        // Bare double 0.1: (double)0.1f = 0.10000000149... > 0.1 -> MUST retain all 4 rows (including id=3 and NaN id=4)!
        var gt01 = await QueryIceberg("""{"op":"gt","left":{"col":"f"},"right":{"lit":0.1}}""");
        Assert.Equal([1L, 2L, 3L, 4L], gt01.Ids);

        // Typed float32 0.7F: f < 0.7F prunes 0.7f and 16777216.0f, returning only 0.1f (id=3).
        var lt07F = await QueryIceberg("""{"op":"lt","left":{"col":"f"},"right":{"lit":{"type":"float32","value":"0.7"}}}""");
        Assert.Equal(2, lt07F.Files); // prunes 0.7f and 16777216.0f
        Assert.Equal([3L], lt07F.Ids);

        // Typed float32 JSON-number 0.7: f = 0.7F prunes 0.1f and 16777216.0f, returning only 0.7f (id=1).
        var eq07F = await QueryIceberg("""{"op":"eq","left":{"col":"f"},"right":{"lit":{"type":"float32","value":0.7}}}""");
        Assert.Equal(2, eq07F.Files); // prunes 0.1f and 16777216.0f
        Assert.Equal([1L], eq07F.Ids);

        // Typed NaN literal must never falsely prune NaN row (id=4).
        var eqNan = await QueryIceberg("""{"op":"eq","left":{"col":"f"},"right":{"lit":{"type":"float32","value":"nan"}}}""");
        Assert.Equal([4L], eqNan.Ids);

        // Typed float64 -inf prunes all 3 finite files and returns empty.
        var leNegInf = await QueryIceberg("""{"op":"le","left":{"col":"f"},"right":{"lit":{"type":"float64","value":"-inf"}}}""");
        Assert.Equal(1, leNegInf.Files); // all 3 finite files pruned; only all-NaN lacks bounds
        Assert.Empty(leNegInf.Ids);

        // Parquet row-group pruning with typed float32 / float64 literals.
        string pqPath = Path.Combine(_dir, "f32-rg.parquet");
        using (var writer = new FileWriter(pqPath, arrowSchema))
        {
            using var rg1 = MakeRow(1, 0.1f);
            using var rg2 = MakeRow(2, 0.7f);
            using var rg3 = MakeRow(3, float.NaN);
            writer.WriteRecordBatch(rg1);
            writer.WriteRecordBatch(rg2);
            writer.WriteRecordBatch(rg3);
            writer.Close();
        }
        var pqSources = new Dictionary<string, string> { ["p"] = pqPath };
        var pqPlanEq = JsonSerializer.SerializeToElement(new
        {
            op = "filter",
            predicate = new { op = "eq", left = new { col = "f" }, right = new { lit = new { type = "float32", value = 0.7 } } },
            input = new { op = "parquet", name = "p" }
        });
        QueryMetrics? pqMetrics = null;
        var pqRel = QueryEngine.Bind(pqPlanEq, pqSources, new EngineOptions(), m => pqMetrics = m);
        var pqIds = new List<long>();
        foreach (var b in pqRel.Read(default))
            using (b)
                for (int i = 0; i < b.Length; i++) pqIds.Add(((Int64Array)b.Column("id")).GetValue(i)!.Value);
        Assert.Equal([2L], pqIds);
        Assert.NotNull(pqMetrics);
        Assert.True(pqMetrics.ParquetRowGroupsSkipped >= 1);

        var pqPlanNan = JsonSerializer.SerializeToElement(new
        {
            op = "filter",
            predicate = new { op = "eq", left = new { col = "f" }, right = new { lit = new { type = "float64", value = "nan" } } },
            input = new { op = "parquet", name = "p" }
        });
        var pqNanIds = new List<long>();
        foreach (var b in QueryEngine.Bind(pqPlanNan, pqSources, new EngineOptions()).Read(default))
            using (b)
                for (int i = 0; i < b.Length; i++) pqNanIds.Add(((Int64Array)b.Column("id")).GetValue(i)!.Value);
        Assert.Equal([3L], pqNanIds);

        // Identity-partitioned Iceberg table on float column: tests manifest partition summary + partition value pruning.
        var pr1 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "f32_part"], IcebergWriteMode.Create, Guid.NewGuid(), schemaJson,
                InitialPartition: [new IcebergPartitionChange("add", "f_part", SourceColumn: "f", Transform: "identity")]),
            (schema, spec, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeRow(1, 0.7f)]), schema, spec, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });
        var pr2 = await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "f32_part"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: pr1.TableUuid, ExpectedSnapshotId: pr1.SnapshotId),
            (schema, spec, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeRow(2, 16777216.0f)]), schema, spec, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });
        await catalog.WriteAsync(
            new IcebergWriteRequest(["db", "f32_part"], IcebergWriteMode.Append, Guid.NewGuid(), schemaJson,
                ExpectedTableUuid: pr2.TableUuid, ExpectedSnapshotId: pr2.SnapshotId),
            (schema, spec, dataDir, ct) =>
            {
                var w = IcebergDataWriter.WriteWithDigest(new Relation(arrowSchema, _ => [MakeRow(3, 0.1f)]), schema, spec, dataDir, ct);
                return new IcebergStagedData(w.Files, w.InputSha256);
            });
        var partTable = await catalog.LoadTableAsync(["db", "f32_part"]);
        var partPin = IcebergScanPin.Create(partTable);
        using (var doc = JsonDocument.Parse("""{"op":"lt","left":{"col":"f"},"right":{"lit":0.7}}"""))
        {
            var est = await NativeIcebergScan.EstimateAsync(partTable, partPin, ["id"], doc.RootElement, 64L << 20, CancellationToken.None);
            Assert.Equal(2, est.DataFiles); // retains 0.7f and 0.1f
        }
        using (var doc = JsonDocument.Parse("""{"op":"lt","left":{"col":"f"},"right":{"lit":16777217}}"""))
        {
            var est = await NativeIcebergScan.EstimateAsync(partTable, partPin, ["id"], doc.RootElement, 64L << 20, CancellationToken.None);
            Assert.Equal(3, est.DataFiles); // retains 0.7f, 16777216.0f, 0.1f
        }
        using (var doc = JsonDocument.Parse("""{"op":"gt","left":{"col":"f"},"right":{"lit":0.1}}"""))
        {
            var est = await NativeIcebergScan.EstimateAsync(partTable, partPin, ["id"], doc.RootElement, 64L << 20, CancellationToken.None);
            Assert.Equal(3, est.DataFiles); // retains 0.1f (> 0.1d), 0.7f, 16777216.0f
        }
        using (var doc = JsonDocument.Parse("""{"op":"lt","left":{"col":"f"},"right":{"lit":{"type":"float32","value":"0.7"}}}"""))
        {
            var est = await NativeIcebergScan.EstimateAsync(partTable, partPin, ["id"], doc.RootElement, 64L << 20, CancellationToken.None);
            Assert.Equal(1, est.DataFiles); // prunes 0.7f and 16777216.0f, retains only 0.1f
        }
    }

    [Fact]
    public void SimdAndScalarDoubleFiltersAgreeOnJsonNumberFloat32Literals()
    {
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("d", DoubleType.Default, true),
        ], null);
        // 0.1d != (double)0.1f (0.10000000149011612). Include enough rows to exercise SIMD vector lanes.
        var idB = new Int32Array.Builder();
        var dB = new DoubleArray.Builder();
        double?[] sample = [0.1d, (double)0.1f, 0.7d, (double)0.7f, double.NaN, null, 0.0d, -0.0d];
        for (int rep = 0; rep < 4; rep++)
        {
            for (int i = 0; i < sample.Length; i++)
            {
                idB.Append(rep * sample.Length + i);
                if (sample[i] is double dv) dB.Append(dv); else dB.AppendNull();
            }
        }
        using var batch = new RecordBatch(schema, [idB.Build(), dB.Build()], sample.Length * 4);
        string path = WriteArrow("f32_lit_simd.arrows", schema, batch);
        var sources = new Dictionary<string, string> { ["t"] = path };

        foreach (var op in new[] { "eq", "ne", "lt", "le", "gt", "ge" })
        {
            foreach (object lit in new object[]
            {
                new { type = "float32", value = 0.1 },
                new { type = "float32", value = "0.1" },
                new { type = "float32", value = 0.7 },
            })
            {
                var plan = JsonSerializer.SerializeToElement(new
                {
                    op = "filter",
                    predicate = new { op, left = new { col = "d" }, right = new { lit } },
                    input = new { op = "scan", name = "t" }
                });
                var simdIds = ReadIds(QueryEngine.Bind(plan, sources, new EngineOptions { BatchPredicates = true }));
                var scalarIds = ReadIds(QueryEngine.Bind(plan, sources, new EngineOptions { BatchPredicates = false }));
                Assert.Equal(scalarIds, simdIds);
                if (op == "eq" && lit.ToString()!.Contains("0.1"))
                {
                    // Must match only (double)0.1f (index 1 mod 8), NEVER 0.1d (index 0 mod 8).
                    Assert.Equal([1, 9, 17, 25], simdIds);
                }
            }
        }

        static List<int> ReadIds(Relation rel)
        {
            var ids = new List<int>();
            foreach (var b in rel.Read(default))
                using (b)
                    for (int i = 0; i < b.Length; i++) ids.Add(((Int32Array)b.Column(0)).GetValue(i)!.Value);
            return ids;
        }
    }
}
