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

    [Fact]
    public void ComputedScanPipelinePreservesBottomFilterOrderAndPruning()
    {
        var schema = new Schema([
            new Field("x", Int64Type.Default, false),
            new Field("pad1", StringType.Default, true),
            new Field("pad2", DoubleType.Default, true),
        ], null);
        using var batch = new RecordBatch(schema, [
            new Int64Array.Builder().Append(0L).Append(2L).Append(5L).Append(20L).Build(),
            new StringArray.Builder().Append("a").Append("b").Append("c").Append("d").Build(),
            new DoubleArray.Builder().Append(1.0).Append(2.0).Append(3.0).Append(4.0).Build(),
        ], 4);
        string path = WriteParquet(batch);
        try
        {
            var sources = new Dictionary<string, string> { ["p"] = path };
            // Earliest filter x != 0 guards later filter 10 / x > 1 beneath withColumn + select.
            var safePlan = JsonSerializer.SerializeToElement(new
            {
                op = "project",
                columns = new object[] { new { name = "z", expr = new { col = "z" } } },
                input = new
                {
                    op = "withColumn",
                    name = "z",
                    expr = new { op = "add", left = new { col = "x" }, right = new { lit = 1L } },
                    input = new
                    {
                        op = "filter",
                        predicate = new
                        {
                            op = "gt",
                            left = new { op = "div", left = new { lit = 10.0 }, right = new { col = "x" } },
                            right = new { lit = 1.0 }
                        },
                        input = new
                        {
                            op = "filter",
                            predicate = new { op = "ne", left = new { col = "x" }, right = new { lit = 0L } },
                            input = new { op = "parquet", name = "p" }
                        }
                    }
                }
            });

            QueryMetrics? metrics = null;
            var batches = ReadAll(QueryEngine.Bind(safePlan, sources, new EngineOptions(), m => metrics = m));
            try
            {
                var zs = new List<long>();
                foreach (var b in batches)
                {
                    var col = (Int64Array)b.Column(0);
                    for (int r = 0; r < b.Length; r++) zs.Add(col.GetValue(r)!.Value);
                }
                Assert.Equal([3L, 6L], zs);
                Assert.NotNull(metrics);
                Assert.Equal(1, metrics.ParquetColumnChunksRead);
            }
            finally { foreach (var b in batches) b.Dispose(); }

            // Reversed order (dividing before x != 0) must still throw DivideByZeroException.
            var throwingPlan = JsonSerializer.SerializeToElement(new
            {
                op = "project",
                columns = new object[] { new { name = "z", expr = new { col = "z" } } },
                input = new
                {
                    op = "withColumn",
                    name = "z",
                    expr = new { op = "add", left = new { col = "x" }, right = new { lit = 1L } },
                    input = new
                    {
                        op = "filter",
                        predicate = new { op = "ne", left = new { col = "x" }, right = new { lit = 0L } },
                        input = new
                        {
                            op = "filter",
                            predicate = new
                            {
                                op = "gt",
                                left = new { op = "div", left = new { lit = 10.0 }, right = new { col = "x" } },
                                right = new { lit = 1.0 }
                            },
                            input = new { op = "parquet", name = "p" }
                        }
                    }
                }
            });
            Assert.Throws<DivideByZeroException>(() => ReadAll(QueryEngine.Bind(throwingPlan, sources, new EngineOptions())));
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public void ComputedScanPipelineDoesNotDropEarlierThrowingWithColumnOnDuplicateTarget()
    {
        var schema = new Schema([
            new Field("x", Int64Type.Default, false),
            new Field("unused", StringType.Default, true),
        ], null);
        using var batch = new RecordBatch(schema, [
            new Int64Array.Builder().Append(2L).Append(0L).Build(),
            new StringArray.Builder().Append("a").Append("b").Build(),
        ], 2);
        string path = WriteParquet(batch);
        try
        {
            var sources = new Dictionary<string, string> { ["p"] = path };
            var plan = JsonSerializer.SerializeToElement(new
            {
                op = "project",
                columns = new object[] { new { name = "a", expr = new { col = "a" } } },
                input = new
                {
                    op = "withColumn",
                    name = "a",
                    expr = new { lit = 2L },
                    input = new
                    {
                        op = "withColumn",
                        name = "a",
                        expr = new { op = "div", left = new { lit = 10.0 }, right = new { col = "x" } },
                        input = new { op = "parquet", name = "p" }
                    }
                }
            });
            Assert.Throws<DivideByZeroException>(() => ReadAll(QueryEngine.Bind(plan, sources, new EngineOptions())));
        }
        finally { File.Delete(path); }
    }

    [Fact]
    public void AdaptiveStringGroupAggregateTightAllowanceFallbackAndMaxGroupsClamping()
    {
        var schema = new Schema([
            new Field("k", StringType.Default, true),
            new Field("v", DoubleType.Default, true),
            new Field("n", Int64Type.Default, true),
        ], null);

        const int rowCount = 5000;
        var kB = new StringArray.Builder();
        var vB = new DoubleArray.Builder();
        var nB = new Int64Array.Builder();
        for (int i = 0; i < rowCount; i++)
        {
            kB.Append($"key_{i % 120}");
            if (i % 11 == 0) { vB.AppendNull(); nB.AppendNull(); }
            else { vB.Append(i * 0.5); nB.Append(i % 19); }
        }
        using var batch = new RecordBatch(schema, [kB.Build(), vB.Build(), nB.Build()], rowCount);
        string path = WriteParquet(batch);
        var spillDir = Directory.CreateTempSubdirectory("repark-stragg-tight-");
        try
        {
            var sources = new Dictionary<string, string> { ["p"] = path };
            // 1. Many metrics with tight memory allowance forces TryCreate to return null and fall back to ordered.
            var manyMetrics = new List<object>();
            for (int m = 0; m < 60; m++)
                manyMetrics.Add(new { name = $"s{m}", fn = "sum", column = "v" });
            manyMetrics.Add(new { name = "cnt_n", fn = "count", column = "n" });
            var widePlan = JsonSerializer.SerializeToElement(new
            {
                op = "aggregate",
                keys = new[] { "k" },
                metrics = manyMetrics,
                input = new { op = "parquet", name = "p" }
            });
            var expectedWide = ReadAll(QueryEngine.Bind(widePlan, sources, new EngineOptions(BatchSize: 256)));
            var tightWide = ReadAll(QueryEngine.Bind(widePlan, sources,
                new EngineOptions(BatchSize: 256, MaxStateRows: 4096, MaxMemoryBytes: 512 * 1024, SpillDirectory: spillDir.FullName)));
            try
            {
                Assert.Equal(120, expectedWide.Sum(b => b.Length));
                Assert.Equal(120, tightWide.Sum(b => b.Length));
                var expCnt = expectedWide.SelectMany(b => Enumerable.Range(0, b.Length).Select(r => ((Int64Array)b.Column(61)).GetValue(r)!.Value)).Sum();
                var actCnt = tightWide.SelectMany(b => Enumerable.Range(0, b.Length).Select(r => ((Int64Array)b.Column(61)).GetValue(r)!.Value)).Sum();
                Assert.Equal(expCnt, actCnt);
            }
            finally
            {
                foreach (var b in expectedWide) b.Dispose();
                foreach (var b in tightWide) b.Dispose();
            }

            // 2. Non-power-of-two capacity (MaxStateRows = 1200 -> capacity = 75) exercises maxGroups clamping during TryGrow
            //    and chunked processing (>4096 rows) with nullable COUNT(n).
            var clampPlan = JsonSerializer.SerializeToElement(new
            {
                op = "aggregate",
                keys = new[] { "k" },
                metrics = new object[]
                {
                    new { name = "cnt_n", fn = "count", column = "n" },
                    new { name = "sum_n", fn = "sum", column = "n" },
                    new { name = "min_v", fn = "min", column = "v" },
                    new { name = "max_v", fn = "max", column = "v" },
                },
                input = new { op = "parquet", name = "p" }
            });
            var memClamp = ReadAll(QueryEngine.Bind(clampPlan, sources, new EngineOptions(BatchSize: 5000)));
            var adaptClamp = ReadAll(QueryEngine.Bind(clampPlan, sources,
                new EngineOptions(BatchSize: 5000, MaxStateRows: 1200, MaxMemoryBytes: 2 * 1024 * 1024, SpillDirectory: spillDir.FullName)));
            try
            {
                var expMap = ToMap(memClamp);
                var actMap = ToMap(adaptClamp);
                Assert.Equal(120, expMap.Count);
                Assert.Equal(expMap, actMap);
            }
            finally
            {
                foreach (var b in memClamp) b.Dispose();
                foreach (var b in adaptClamp) b.Dispose();
            }
        }
        finally
        {
            File.Delete(path);
            spillDir.Delete(recursive: true);
        }

        static Dictionary<string, (long Cnt, long Sum, double Min, double Max)> ToMap(List<RecordBatch> batches)
        {
            var dict = new Dictionary<string, (long, long, double, double)>();
            foreach (var b in batches)
            {
                var k = (StringArray)b.Column(0);
                var c = (Int64Array)b.Column(1);
                var s = (Int64Array)b.Column(2);
                var mn = (DoubleArray)b.Column(3);
                var mx = (DoubleArray)b.Column(4);
                for (int r = 0; r < b.Length; r++)
                    dict[k.GetString(r)] = (c.GetValue(r)!.Value, s.GetValue(r)!.Value, mn.GetValue(r)!.Value, mx.GetValue(r)!.Value);
            }
            return dict;
        }
    }

    [Fact]
    public void StatefulSortMultiBatchAndCancellationWithFallbackColumn()
    {
        var structType = new StructType([new Field("a", Int32Type.Default, false)]);
        var schema = new Schema([
            new Field("k", Int32Type.Default, false),
            new Field("seq", Int32Type.Default, false),
            new Field("meta", structType, true),
        ], null);

        RecordBatch MakeBatch(int start, int count)
        {
            var kB = new Int32Array.Builder();
            var seqB = new Int32Array.Builder();
            var aB = new Int32Array.Builder();
            for (int i = 0; i < count; i++)
            {
                int v = start + i;
                kB.Append((count * 10 - v) % 50);
                seqB.Append(v);
                aB.Append(v * 2);
            }
            var sArr = new StructArray(structType, count, [aB.Build()], ArrowBuffer.Empty, 0, 0);
            return new RecordBatch(schema, [kB.Build(), seqB.Build(), sArr], count);
        }

        // Write 3 separate batches to Parquet so StatefulSort runs multi-batch gather + fallback struct gather.
        string path = Path.Combine(Path.GetTempPath(), $"repark-sort-{Guid.NewGuid():N}.parquet");
        using (var writer = new FileWriter(path, schema))
        {
            using var b1 = MakeBatch(0, 120);
            using var b2 = MakeBatch(120, 120);
            using var b3 = MakeBatch(240, 120);
            writer.WriteRecordBatch(b1);
            writer.WriteRecordBatch(b2);
            writer.WriteRecordBatch(b3);
            writer.Close();
        }
        try
        {
            var sources = new Dictionary<string, string> { ["p"] = path };
            var plan = JsonSerializer.SerializeToElement(new
            {
                op = "sort",
                keys = new object[] { new { column = "k", descending = false } },
                input = new { op = "parquet", name = "p" }
            });
            var batches = ReadAll(QueryEngine.Bind(plan, sources, new EngineOptions(BatchSize: 64)));
            try
            {
                int prevK = int.MinValue;
                int prevSeq = int.MinValue;
                int total = 0;
                foreach (var b in batches)
                {
                    var ks = (Int32Array)b.Column(0);
                    var seqs = (Int32Array)b.Column(1);
                    var metas = (StructArray)b.Column(2);
                    var metaA = (Int32Array)metas.Fields[0];
                    for (int r = 0; r < b.Length; r++)
                    {
                        int k = ks.GetValue(r)!.Value;
                        int seq = seqs.GetValue(r)!.Value;
                        Assert.True(k > prevK || (k == prevK && seq > prevSeq));
                        Assert.Equal(seq * 2, metaA.GetValue(r)!.Value);
                        prevK = k;
                        prevSeq = seq;
                        total++;
                    }
                }
                Assert.Equal(360, total);
            }
            finally { foreach (var b in batches) b.Dispose(); }

            // Pre-canceled token must throw OperationCanceledException cleanly.
            using var cts = new CancellationTokenSource();
            cts.Cancel();
            var rel = QueryEngine.Bind(plan, sources, new EngineOptions(BatchSize: 64));
            Assert.Throws<OperationCanceledException>(() =>
            {
                foreach (var b in rel.Read(cts.Token)) b.Dispose();
            });
        }
        finally { File.Delete(path); }
    }
}
