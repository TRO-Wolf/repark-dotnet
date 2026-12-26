using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed class Wave3PerformanceTests
{
    private static string WriteParquet(RecordBatch batch)
    {
        string path = Path.Combine(Path.GetTempPath(), $"repark-wave3-{Guid.NewGuid():N}.parquet");
        using var writer = new FileWriter(path, batch.Schema);
        writer.WriteRecordBatch(batch);
        writer.Close();
        return path;
    }

    private static List<RecordBatch> ReadAll(Relation relation)
    {
        var result = new List<RecordBatch>();
        foreach (var b in relation.Read(CancellationToken.None)) result.Add(b);
        return result;
    }

    [Fact]
    public void ComputedScanPipelinePrunesUnusedParquetColumnsBeneathWithColumn()
    {
        var schema = new Schema([
            new Field("ticker", StringType.Default, true),
            new Field("close", DoubleType.Default, true),
            new Field("vol", Int64Type.Default, true),
            new Field("low", DoubleType.Default, true),
            new Field("high", DoubleType.Default, true),
            new Field("unused1", StringType.Default, true),
            new Field("unused2", DoubleType.Default, true),
            new Field("unused3", Int64Type.Default, true),
        ], null);

        var tB = new StringArray.Builder();
        var cB = new DoubleArray.Builder();
        var vB = new Int64Array.Builder();
        var lB = new DoubleArray.Builder();
        var hB = new DoubleArray.Builder();
        var u1B = new StringArray.Builder();
        var u2B = new DoubleArray.Builder();
        var u3B = new Int64Array.Builder();

        string?[] syms = ["ES", "NQ", "ES", null, "NQ", ""];
        for (int i = 0; i < 60; i++)
        {
            var s = syms[i % syms.Length];
            if (s is null) tB.AppendNull(); else tB.Append(s);
            cB.Append(100.0 + i);
            vB.Append(10L + i);
            lB.Append(95.0 + i);
            hB.Append(105.0 + i);
            u1B.Append($"pad-{i}");
            u2B.Append(i * 0.5);
            u3B.Append(i * 3L);
        }

        using var batch = new RecordBatch(schema,
            [tB.Build(), cB.Build(), vB.Build(), lB.Build(), hB.Build(), u1B.Build(), u2B.Build(), u3B.Build()], 60);
        string path = WriteParquet(batch);
        try
        {
            var plan = JsonSerializer.SerializeToElement(new
            {
                op = "aggregate",
                keys = new[] { "ticker" },
                metrics = new object[]
                {
                    new { name = "cnt", fn = "count" },
                    new { name = "sum_pv", fn = "sum", column = "pv" },
                    new { name = "sum_vol", fn = "sum", column = "vol" },
                    new { name = "min_low", fn = "min", column = "low" },
                    new { name = "max_high", fn = "max", column = "high" },
                },
                input = new
                {
                    op = "withColumn",
                    name = "pv",
                    expr = new { op = "mul", left = new { col = "close" }, right = new { col = "vol" } },
                    input = new { op = "parquet", name = "p" }
                }
            });

            QueryMetrics? metrics = null;
            var rel = QueryEngine.Bind(plan, new Dictionary<string, string> { ["p"] = path },
                new EngineOptions(BatchSize: 16), m => metrics = m);
            var batches = ReadAll(rel);
            try
            {
                var rows = new Dictionary<string, (long Cnt, double SumPv, long SumVol, double MinLow, double MaxHigh)>();
                foreach (var b in batches)
                {
                    var kt = (StringArray)b.Column(0);
                    var cnt = (Int64Array)b.Column(1);
                    var pv = (DoubleArray)b.Column(2);
                    var vol = (Int64Array)b.Column(3);
                    var mn = (DoubleArray)b.Column(4);
                    var mx = (DoubleArray)b.Column(5);
                    for (int r = 0; r < b.Length; r++)
                    {
                        string key = kt.IsNull(r) ? "<NULL>" : kt.GetString(r);
                        rows[key] = (cnt.GetValue(r)!.Value, pv.GetValue(r)!.Value, vol.GetValue(r)!.Value,
                            mn.GetValue(r)!.Value, mx.GetValue(r)!.Value);
                    }
                }
                Assert.Equal(4, rows.Count); // ES, NQ, <NULL>, ""
                Assert.Equal(20, rows["ES"].Cnt);
                Assert.Equal(20, rows["NQ"].Cnt);
                Assert.Equal(10, rows["<NULL>"].Cnt);
                Assert.Equal(10, rows[""].Cnt);
                Assert.NotNull(metrics);
                // Only 5 columns out of 8 decoded (1 row group -> 5 column chunks, not 8)
                Assert.Equal(5, metrics.ParquetColumnChunksRead);
            }
            finally { foreach (var b in batches) b.Dispose(); }
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public void SimdFloatingFiltersMatchSparkNaNAndNullSemantics()
    {
        var schema = new Schema([
            new Field("d", DoubleType.Default, true),
            new Field("d2", DoubleType.Default, true),
            new Field("f", FloatType.Default, true),
            new Field("f2", FloatType.Default, true),
        ], null);

        double?[] ds = [double.NegativeInfinity, -1.0, -0.0, 0.0, 1.5, double.PositiveInfinity, double.NaN, null, 2.0, 2.0];
        double?[] d2s = [0.0, -1.0, 0.0, -0.0, 1.0, double.NaN, double.NaN, 1.0, double.NaN, 3.0];
        float?[] fs = [float.NegativeInfinity, -1f, -0f, 0f, 1.5f, float.PositiveInfinity, float.NaN, null, 2f, 2f];
        float?[] f2s = [0f, -1f, 0f, -0f, 1f, float.NaN, float.NaN, 1f, float.NaN, 3f];

        var dB = new DoubleArray.Builder();
        var d2B = new DoubleArray.Builder();
        var fB = new FloatArray.Builder();
        var f2B = new FloatArray.Builder();
        for (int rep = 0; rep < 8; rep++)
        {
            for (int i = 0; i < ds.Length; i++)
            {
                if (ds[i] is double dv) dB.Append(dv); else dB.AppendNull();
                if (d2s[i] is double d2v) d2B.Append(d2v); else d2B.AppendNull();
                if (fs[i] is float fv) fB.Append(fv); else fB.AppendNull();
                if (f2s[i] is float f2v) f2B.Append(f2v); else f2B.AppendNull();
            }
        }
        using var batch = new RecordBatch(schema, [dB.Build(), d2B.Build(), fB.Build(), f2B.Build()], 80);
        string path = WriteParquet(batch);
        try
        {
            var ops = new[] { "eq", "ne", "lt", "le", "gt", "ge" };
            object[] litTargets = [0.0, 1.5, new { type = "float64", value = "nan" }, new { type = "float64", value = "inf" }, new { type = "float64", value = "-inf" }];
            foreach (var op in ops)
            {
                foreach (var lit in litTargets)
                {
                    AssertFilterEquivalence(path, new { op, left = new { col = "d" }, right = new { lit } });
                }
                AssertFilterEquivalence(path, new { op, left = new { col = "d" }, right = new { col = "d2" } });
                AssertFilterEquivalence(path, new { op, left = new { col = "f" }, right = new { col = "f2" } });
            }
        }
        finally { File.Delete(path); }

        static void AssertFilterEquivalence(string path, object predicate)
        {
            var plan = JsonSerializer.SerializeToElement(new
            {
                op = "filter",
                predicate,
                input = new { op = "parquet", name = "p" }
            });
            var sources = new Dictionary<string, string> { ["p"] = path };
            var simd = ReadAll(QueryEngine.Bind(plan, sources, new EngineOptions { BatchPredicates = true }));
            var scalar = ReadAll(QueryEngine.Bind(plan, sources, new EngineOptions { BatchPredicates = false }));
            try
            {
                int simdRows = simd.Sum(b => b.Length);
                int scalarRows = scalar.Sum(b => b.Length);
                Assert.Equal(scalarRows, simdRows);
            }
            finally
            {
                foreach (var b in simd) b.Dispose();
                foreach (var b in scalar) b.Dispose();
            }
        }
    }

    [Fact]
    public void VectorizedNumericArithmeticPreservesNullsDivisionAndOverflow()
    {
        var schema = new Schema([
            new Field("a", DoubleType.Default, true),
            new Field("b", Int64Type.Default, true),
            new Field("c", Int64Type.Default, true),
        ], null);
        using var batch = new RecordBatch(schema, [
            new DoubleArray.Builder().Append(10.0).AppendNull().Append(6.0).Build(),
            new Int64Array.Builder().Append(2L).Append(0L).Append(0L).Build(),
            new Int64Array.Builder().Append(long.MaxValue).Append(1L).Append(1L).Build(),
        ], 3);
        string path = WriteParquet(batch);
        try
        {
            var sources = new Dictionary<string, string> { ["p"] = path };
            // try_divide handles null and zero cleanly
            var tryDivPlan = JsonSerializer.SerializeToElement(new
            {
                op = "project",
                columns = new object[]
                {
                    new { name = "q", expr = new { op = "tryDivide", left = new { col = "a" }, right = new { col = "b" } } },
                    new { name = "m", expr = new { op = "mul", left = new { col = "a" }, right = new { col = "b" } } },
                },
                input = new { op = "parquet", name = "p" }
            });
            var outBatches = ReadAll(QueryEngine.Bind(tryDivPlan, sources, new EngineOptions()));
            try
            {
                var q = (DoubleArray)outBatches[0].Column(0);
                var m = (DoubleArray)outBatches[0].Column(1);
                Assert.Equal(5.0, q.GetValue(0));
                Assert.True(q.IsNull(1));
                Assert.True(q.IsNull(2));
                Assert.Equal(20.0, m.GetValue(0));
                Assert.True(m.IsNull(1));
                Assert.Equal(0.0, m.GetValue(2));
            }
            finally { foreach (var b in outBatches) b.Dispose(); }

            // ANSI div throws DivideByZeroException on row 2 (6.0 / 0)
            var divPlan = JsonSerializer.SerializeToElement(new
            {
                op = "project",
                columns = new object[]
                {
                    new { name = "q", expr = new { op = "div", left = new { col = "a" }, right = new { col = "b" } } },
                },
                input = new { op = "parquet", name = "p" }
            });
            Assert.Throws<DivideByZeroException>(() => ReadAll(QueryEngine.Bind(divPlan, sources, new EngineOptions())));

            // Int64 checked overflow preserved
            var ovfPlan = JsonSerializer.SerializeToElement(new
            {
                op = "project",
                columns = new object[]
                {
                    new { name = "s", expr = new { op = "add", left = new { col = "c" }, right = new { col = "b" } } },
                },
                input = new { op = "parquet", name = "p" }
            });
            Assert.Throws<OverflowException>(() => ReadAll(QueryEngine.Bind(ovfPlan, sources, new EngineOptions())));
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public void AdaptiveStringGroupAggregateSpillsCleanlyWithMinAndMax()
    {
        var schema = new Schema([
            new Field("k1", StringType.Default, true),
            new Field("k2", StringType.Default, true),
            new Field("v", DoubleType.Default, true),
            new Field("n", Int64Type.Default, true),
        ], null);

        var k1 = new StringArray.Builder();
        var k2 = new StringArray.Builder();
        var v = new DoubleArray.Builder();
        var n = new Int64Array.Builder();
        for (int i = 0; i < 400; i++)
        {
            if (i % 41 == 0) k1.AppendNull(); else k1.Append($"g{i % 40}");
            k2.Append(i % 2 == 0 ? "A" : "B");
            if (i % 17 == 0) v.AppendNull();
            else if (i % 53 == 0) v.Append(double.NaN);
            else v.Append((i % 13) - 6.0);
            n.Append(i % 7);
        }
        using var batch = new RecordBatch(schema, [k1.Build(), k2.Build(), v.Build(), n.Build()], 400);
        string path = WriteParquet(batch);
        var spillDir = Directory.CreateTempSubdirectory("repark-stragg-test-");
        try
        {
            var plan = JsonSerializer.SerializeToElement(new
            {
                op = "aggregate",
                keys = new[] { "k1", "k2" },
                metrics = new object[]
                {
                    new { name = "cnt", fn = "count" },
                    new { name = "sum_n", fn = "sum", column = "n" },
                    new { name = "avg_v", fn = "avg", column = "v" },
                    new { name = "min_v", fn = "min", column = "v" },
                    new { name = "max_v", fn = "max", column = "v" },
                },
                input = new { op = "parquet", name = "p" }
            });
            var sources = new Dictionary<string, string> { ["p"] = path };
            var memBatches = ReadAll(QueryEngine.Bind(plan, sources, new EngineOptions(BatchSize: 32)));
            // Tight MaxStateRows forces adaptive spill overflow to ExternalSort
            var spillBatches = ReadAll(QueryEngine.Bind(plan, sources,
                new EngineOptions(BatchSize: 32, MaxStateRows: 128, MaxMemoryBytes: 512 * 1024, SpillDirectory: spillDir.FullName)));
            try
            {
                var memMap = Collect(memBatches);
                var spillMap = Collect(spillBatches);
                Assert.Equal(memMap.Count, spillMap.Count);
                foreach (var (key, expected) in memMap)
                {
                    Assert.True(spillMap.TryGetValue(key, out var actual));
                    Assert.Equal(expected.Cnt, actual.Cnt);
                    Assert.Equal(expected.SumN, actual.SumN);
                    Assert.Equal(expected.MinV, actual.MinV);
                    Assert.Equal(expected.MaxV, actual.MaxV);
                }
            }
            finally
            {
                foreach (var b in memBatches) b.Dispose();
                foreach (var b in spillBatches) b.Dispose();
            }
        }
        finally
        {
            File.Delete(path);
            spillDir.Delete(recursive: true);
        }

        static Dictionary<(string, string), (long Cnt, long SumN, double? MinV, double? MaxV)> Collect(List<RecordBatch> batches)
        {
            var map = new Dictionary<(string, string), (long, long, double?, double?)>();
            foreach (var b in batches)
            {
                var s0 = (StringArray)b.Column(0);
                var s1 = (StringArray)b.Column(1);
                var cnt = (Int64Array)b.Column(2);
                var sumN = (Int64Array)b.Column(3);
                var minV = (DoubleArray)b.Column(5);
                var maxV = (DoubleArray)b.Column(6);
                for (int r = 0; r < b.Length; r++)
                {
                    var key = (s0.IsNull(r) ? "<NULL>" : s0.GetString(r), s1.IsNull(r) ? "<NULL>" : s1.GetString(r));
                    map[key] = (cnt.GetValue(r)!.Value, sumN.GetValue(r)!.Value, minV.GetValue(r), maxV.GetValue(r));
                }
            }
            return map;
        }
    }
}
