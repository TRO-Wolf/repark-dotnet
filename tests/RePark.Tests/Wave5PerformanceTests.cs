using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using Xunit;

namespace RePark.Tests;

public sealed class Wave5PerformanceTests : IDisposable
{
    private readonly DirectoryInfo root = Directory.CreateTempSubdirectory("repark-wave5-");

    private string WriteBatch(string name, Schema schema, params RecordBatch[] batches)
    {
        string path = Path.Combine(root.FullName, name + ".arrows");
        using var stream = File.Create(path);
        using var writer = new ArrowStreamWriter(stream, schema);
        writer.WriteStart();
        foreach (var batch in batches) writer.WriteRecordBatch(batch);
        writer.WriteEnd();
        return path;
    }

    private string WriteParquet(string name, Schema schema, RecordBatch batch, int rowGroupSize)
    {
        string path = Path.Combine(root.FullName, name + ".parquet");
        using var writer = new FileWriter(path, schema);
        writer.WriteRecordBatch(batch, rowGroupSize);
        return path;
    }

    private static List<string> ReadRows(Relation relation)
    {
        var rows = new List<string>();
        foreach (var batch in relation.Read(default))
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    var parts = new string[batch.ColumnCount];
                    for (int c = 0; c < batch.ColumnCount; c++)
                        parts[c] = FormatCell(batch.Column(c), r);
                    rows.Add(string.Join("|", parts));
                }
            }
        }
        return rows;
    }

    private static string FormatCell(IArrowArray arr, int row)
    {
        if (arr.IsNull(row)) return "NULL";
        return arr switch
        {
            Int32Array a => a.Values[row].ToString(),
            Int64Array a => a.Values[row].ToString(),
            Date32Array a => a.Values[row].ToString(),
            TimestampArray a => a.Values[row].ToString(),
            DoubleArray a => a.Values[row].ToString("R"),
            FloatArray a => a.Values[row].ToString("R"),
            StringArray a => a.GetString(row),
            Decimal128Array a => DecimalMath.Read(a, row)?.ToString() ?? "NULL",
            StructArray s => "{" + string.Join(",", s.Fields.Select(f => FormatCell(f, row))) + "}",
            _ => ArrowValues.Get(arr, row)?.ToString() ?? "NULL"
        };
    }

    private static string[] SchemaSig(Schema schema) =>
        schema.FieldsList.Select(f => $"{f.Name}:{f.DataType.Name}:{f.IsNullable}").ToArray();

    private static void AssertClean(QueryMetrics? metrics)
    {
        Assert.NotNull(metrics);
        Assert.Equal(0, metrics.CurrentMemoryBytes);
        Assert.Equal(0, metrics.CurrentSpillBytes);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DirectOrderedIntJoinAndBitsetFilterMatchGeneralHashJoin(bool wide)
    {
        IArrowType keyType = wide ? Int64Type.Default : Int32Type.Default;
        var buildSchema = new Schema([new Field("k", keyType, true), new Field("bval", Int32Type.Default, false)], null);
        var probeSchema = new Schema([new Field("k", keyType, true), new Field("pval", Int32Type.Default, false)], null);

        // 1. Strictly ordered dense build (>= 512 rows -> DirectIntJoinProbe)
        const int denseCount = 700;
        long baseKey = wide ? long.MinValue + 100 : int.MinValue + 100;
        IArrowArray MakeKeys(IEnumerable<long?> vals)
        {
            if (wide)
            {
                var b = new Int64Array.Builder();
                foreach (var v in vals) if (v.HasValue) b.Append(v.Value); else b.AppendNull();
                return b.Build();
            }
            var b32 = new Int32Array.Builder();
            foreach (var v in vals) if (v.HasValue) b32.Append(checked((int)v.Value)); else b32.AppendNull();
            return b32.Build();
        }

        using var denseBuildBatch = new RecordBatch(buildSchema, [
            MakeKeys(Enumerable.Range(0, denseCount).Select(i => (long?)(baseKey + i * 2))),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, denseCount)).Build()
        ], denseCount);
        using var denseProbeBatch = new RecordBatch(probeSchema, [
            MakeKeys(Enumerable.Range(0, 1200).Select(i =>
                i % 13 == 0 ? (long?)null :
                i % 5 == 0 ? baseKey + (i % denseCount) * 2 :
                i < 400 ? baseKey - 10 : baseKey + 1 + (i % denseCount) * 2)),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, 1200)).Build()
        ], 1200);

        string bPath = WriteBatch($"dense_b_{wide}", buildSchema, denseBuildBatch);
        string pPath = WriteBatch($"dense_p_{wide}", probeSchema, denseProbeBatch);

        var plan = JsonSerializer.SerializeToElement(new
        {
            op = "join",
            how = "inner",
            keys = new[] { "k" },
            left = new { op = "scan", name = "p" },
            right = new { op = "scan", name = "b" }
        });
        var sources = new Dictionary<string, string> { ["p"] = pPath, ["b"] = bPath };
        var optFast = new EngineOptions(BatchSize: 256) { JoinStrategy = JoinStrategy.BuildRight, RuntimeJoinFilters = false };
        var optCtrl = optFast with { BatchJoinProbe = false };

        QueryMetrics? mFast = null, mCtrl = null;
        var rFast = QueryEngine.Bind(plan, sources, optFast, m => mFast = m);
        var rCtrl = QueryEngine.Bind(plan, sources, optCtrl, m => mCtrl = m);
        Assert.Equal(SchemaSig(rCtrl.Schema), SchemaSig(rFast.Schema));
        var expected = ReadRows(rCtrl);
        var actual = ReadRows(rFast);
        Assert.NotEmpty(expected);
        Assert.Equal(expected, actual);
        Assert.Equal(denseCount, Assert.Single(mFast!.JoinDecisions).DistinctKeys);
        AssertClean(mFast);
        AssertClean(mCtrl);

        // 2. Wide-sparse build (200 keys across 400,000 range -> KeyBitsetFilter) + duplicates FIFO order
        var sparseKeys = new List<long?>();
        var sparseVals = new List<int>();
        for (int i = 0; i < 200; i++)
        {
            long k = 10 + i * 2000L;
            sparseKeys.Add(k);
            sparseVals.Add(i * 10 + 1);
            if (i % 7 == 0)
            {
                sparseKeys.Add(k);
                sparseVals.Add(i * 10 + 2);
                sparseKeys.Add(k);
                sparseVals.Add(i * 10 + 3);
            }
        }
        using var sparseBuild = new RecordBatch(buildSchema, [
            MakeKeys(sparseKeys),
            new Int32Array.Builder().AppendRange(sparseVals).Build()
        ], sparseKeys.Count);
        using var sparseProbe = new RecordBatch(probeSchema, [
            MakeKeys(Enumerable.Range(0, 1500).Select(i =>
                i % 19 == 0 ? (long?)null :
                i % 9 == 0 ? (long?)(10 + (i % 200) * 2000L) : (long?)(11 + i * 200))),
            new Int32Array.Builder().AppendRange(Enumerable.Range(0, 1500)).Build()
        ], 1500);

        string sbPath = WriteBatch($"sparse_b_{wide}", buildSchema, sparseBuild);
        string spPath = WriteBatch($"sparse_p_{wide}", probeSchema, sparseProbe);
        var sparseSources = new Dictionary<string, string> { ["p"] = spPath, ["b"] = sbPath };

        var rsFast = QueryEngine.Bind(plan, sparseSources, optFast, m => mFast = m);
        var rsCtrl = QueryEngine.Bind(plan, sparseSources, optCtrl, m => mCtrl = m);
        Assert.Equal(ReadRows(rsCtrl), ReadRows(rsFast));
        Assert.Equal(200, Assert.Single(mFast!.JoinDecisions).DistinctKeys);
        AssertClean(mFast);
        AssertClean(mCtrl);
    }

    [Fact]
    public void PooledClusteredDistinctCountMatchesGeneralAcrossDisorderLargeSetsNullsAndConditions()
    {
        var schema = new Schema([
            new Field("a", Int64Type.Default, true),
            new Field("b", Int64Type.Default, true)
        ], null);

        // Ordered prefix + >16 distinct group + cross-batch split + late disorder + nulls
        var aList = new List<long?>();
        var bList = new List<long?>();
        void Add(long? a, long? b) { aList.Add(a); bList.Add(b); }

        // Group 1: 1 distinct value (repeated 3x)
        Add(1, 100); Add(1, 100); Add(1, 100);
        // Group 2: 2 distinct values
        Add(2, 10); Add(2, 20); Add(2, 10);
        // Group 3: 22 distinct values (promotes inline -> largeSets)
        for (int v = 0; v < 22; v++) { Add(3, v); Add(3, v); }
        // Group 4: 3 distinct values including null
        Add(4, 1); Add(4, null); Add(4, 2); Add(4, null);
        // Late disorder revisiting Group 1 (migrates inline -> links) and adding a null key!
        Add(1, 200);
        Add(null, 5); Add(null, 6); Add(null, null);

        var batches = new List<RecordBatch>();
        for (int off = 0; off < aList.Count; off += 7)
        {
            int len = Math.Min(7, aList.Count - off);
            var ba = new Int64Array.Builder();
            var bb = new Int64Array.Builder();
            for (int i = 0; i < len; i++)
            {
                if (aList[off + i] is long av) ba.Append(av); else ba.AppendNull();
                if (bList[off + i] is long bv) bb.Append(bv); else bb.AppendNull();
            }
            batches.Add(new RecordBatch(schema, [ba.Build(), bb.Build()], len));
        }
        string path = WriteBatch("distinct_disorder", schema, [.. batches]);
        foreach (var b in batches) b.Dispose();

        var sources = new Dictionary<string, string> { ["t"] = path };
        foreach (string where in new[] { "c = 1", "c > 1", "c >= 2", "c < 3", "c <= 2", "c != 2", "c > 1 AND c < 20" })
        {
            string sql = $"SELECT a FROM (SELECT a, COUNT(*) AS c FROM (SELECT DISTINCT a, b FROM t) d GROUP BY a) g WHERE {where}";
            var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql));
            var optFast = new EngineOptions(BatchSize: 3);
            var optCtrl = optFast with { ClusteredDistinctCount = false, FilterDistinctCount = false };

            QueryMetrics? mFast = null, mCtrl = null;
            var actual = ReadRows(QueryEngine.Bind(plan, sources, optFast, m => mFast = m)).OrderBy(x => x).ToList();
            var expected = ReadRows(QueryEngine.Bind(plan, sources, optCtrl, m => mCtrl = m)).OrderBy(x => x).ToList();
            Assert.Equal(expected, actual);
            Assert.Equal(mCtrl!.DistinctCountUniqueRows, mFast!.DistinctCountUniqueRows);
            AssertClean(mFast);
            AssertClean(mCtrl);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DecimalGroupsAvgAndSumMatchGeneralAcrossDisorderNullsAndWideCancellation(bool ordered)
    {
        var decType = new Decimal128Type(18, 2);
        var schema = new Schema([new Field("k", Int64Type.Default, true), new Field("v", decType, true)], null);
        Int128 big = DecimalMath.PowerOfTen(17) * 9;
        var rows = new (long? K, Int128? V)[]
        {
            (1, 100), (1, 200), (1, 301),
            (2, big), (2, big), (2, -big),
            (3, null), (3, null),
            (null, 50), (null, 75),
            (4, -15), (4, 15)
        };
        if (!ordered) rows = rows.Reverse().ToArray();

        var kb = new Int64Array.Builder();
        var vb = new Decimal128Array.Builder(decType);
        foreach (var (k, v) in rows)
        {
            if (k.HasValue) kb.Append(k.Value); else kb.AppendNull();
            if (v.HasValue) DecimalMath.Append(vb, v.Value); else vb.AppendNull();
        }
        using var batch = new RecordBatch(schema, [kb.Build(), vb.Build()], rows.Length);
        string path = WriteBatch($"dec_groups_{ordered}", schema, batch);
        var sources = new Dictionary<string, string> { ["t"] = path };

        foreach (string agg in new[] { "SUM(v)", "AVG(v)" })
        {
            var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse($"SELECT k, {agg} AS res FROM t GROUP BY k"));
            var optFast = new EngineOptions(BatchSize: 2);
            var optCtrl = optFast with { BatchDecimalExpressions = false };

            QueryMetrics? mFast = null, mCtrl = null;
            var rFast = QueryEngine.Bind(plan, sources, optFast, m => mFast = m);
            var rCtrl = QueryEngine.Bind(plan, sources, optCtrl, m => mCtrl = m);
            Assert.Equal(SchemaSig(rCtrl.Schema), SchemaSig(rFast.Schema));
            Assert.Equal(ReadRows(rCtrl).OrderBy(x => x).ToList(), ReadRows(rFast).OrderBy(x => x).ToList());
            AssertClean(mFast);
            AssertClean(mCtrl);
        }

        // Exercise scattered dense-index cache activation (>= 4096 lookups),
        // late keys inside and outside the cached window, and exact equivalence.
        const int scatteredN = 6000;
        var skb = new Int64Array.Builder();
        var svb = new Decimal128Array.Builder(decType);
        for (int i = 0; i < scatteredN; i++)
        {
            long k = i == scatteredN - 1 ? 10_000_000L : (i * 37) % 250 + 10;
            skb.Append(k);
            DecimalMath.Append(svb, (i % 97) - 40);
        }
        using var scatteredBatch = new RecordBatch(schema, [skb.Build(), svb.Build()], scatteredN);
        string scatteredPath = WriteBatch($"dec_groups_dense_{ordered}", schema, scatteredBatch);
        var scatteredSources = new Dictionary<string, string> { ["t"] = scatteredPath };
        var avgPlan = JsonSerializer.SerializeToElement(SqlPlanner.Parse("SELECT k, AVG(v) AS res FROM t GROUP BY k"));
        var optS = new EngineOptions(BatchSize: 256);
        QueryMetrics? msFast = null, msCtrl = null;
        Assert.Equal(
            ReadRows(QueryEngine.Bind(avgPlan, scatteredSources, optS with { BatchDecimalExpressions = false }, m => msCtrl = m)).OrderBy(x => x).ToList(),
            ReadRows(QueryEngine.Bind(avgPlan, scatteredSources, optS, m => msFast = m)).OrderBy(x => x).ToList());
        AssertClean(msFast);
        AssertClean(msCtrl);
    }

    [Fact]
    public void CompositeGroupAggregateMatchesGeneralAcrossMixedTypesNullsUtf8AndEmpty()
    {
        var decType = new Decimal128Type(15, 2);
        var schema = new Schema([
            new Field("k_int", Int64Type.Default, true),
            new Field("k_str", StringType.Default, true),
            new Field("k_dec", decType, true),
            new Field("k_date", Date32Type.Default, true),
            new Field("v_dec", decType, true),
            new Field("v_int", Int64Type.Default, true),
            new Field("v_dbl", DoubleType.Default, true)
        ], null);

        var rows = new (long? Ki, string? Ks, Int128? Kd, int? Kdt, Int128? Vd, long? Vi, double? Vdb)[]
        {
            (1, "alpha", 100, 19000, 1250, 10, 1.5),
            (1, "alpha", 100, 19000, 750, 20, 2.5), // adjacent repeat
            (2, "café-🚀", -500, 19001, 333, null, null),
            (null, "", null, null, null, 5, 0.25),
            (null, "", null, null, 999, null, 0.75),
            (1, "alpha", 100, 19000, -500, 30, -1.0), // non-adjacent repeat
            (2, null, -500, 19001, null, null, null)
        };

        var bKi = new Int64Array.Builder();
        var bKs = new StringArray.Builder();
        var bKd = new Decimal128Array.Builder(decType);
        var bKdt = new Date32Array.Builder();
        var bVd = new Decimal128Array.Builder(decType);
        var bVi = new Int64Array.Builder();
        var bVdb = new DoubleArray.Builder();
        foreach (var r in rows)
        {
            if (r.Ki.HasValue) bKi.Append(r.Ki.Value); else bKi.AppendNull();
            if (r.Ks is not null) bKs.Append(r.Ks); else bKs.AppendNull();
            if (r.Kd.HasValue) DecimalMath.Append(bKd, r.Kd.Value); else bKd.AppendNull();
            if (r.Kdt.HasValue) bKdt.Append(DateTimeOffset.UnixEpoch.AddDays(r.Kdt.Value).UtcDateTime); else bKdt.AppendNull();
            if (r.Vd.HasValue) DecimalMath.Append(bVd, r.Vd.Value); else bVd.AppendNull();
            if (r.Vi.HasValue) bVi.Append(r.Vi.Value); else bVi.AppendNull();
            if (r.Vdb.HasValue) bVdb.Append(r.Vdb.Value); else bVdb.AppendNull();
        }
        using var batch = new RecordBatch(schema, [
            bKi.Build(), bKs.Build(), bKd.Build(), bKdt.Build(), bVd.Build(), bVi.Build(), bVdb.Build()
        ], rows.Length);
        string path = WriteBatch("composite_agg", schema, batch);
        var sources = new Dictionary<string, string> { ["t"] = path };

        string sql = @"SELECT k_int, k_str, k_dec, k_date,
                              SUM(v_dec) AS sd, AVG(v_dec) AS ad,
                              SUM(v_int) AS si, AVG(v_dbl) AS adb,
                              COUNT(*) AS c_all, COUNT(v_dec) AS c_dec
                       FROM t
                       GROUP BY k_int, k_str, k_dec, k_date";
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql));
        var optFast = new EngineOptions(BatchSize: 2);
        var optCtrl = optFast with { CompactStringGroups = false };

        QueryMetrics? mFast = null, mCtrl = null;
        var rFast = QueryEngine.Bind(plan, sources, optFast, m => mFast = m);
        var rCtrl = QueryEngine.Bind(plan, sources, optCtrl, m => mCtrl = m);
        Assert.Equal(SchemaSig(rCtrl.Schema), SchemaSig(rFast.Schema));
        Assert.Equal(ReadRows(rCtrl).OrderBy(x => x).ToList(), ReadRows(rFast).OrderBy(x => x).ToList());
        AssertClean(mFast);
        AssertClean(mCtrl);

        // Verify empty input and MaxStateRows limit enforcement
        using var emptyBatch = new RecordBatch(schema, [
            new Int64Array.Builder().Build(), new StringArray.Builder().Build(),
            new Decimal128Array.Builder(decType).Build(), new Date32Array.Builder().Build(),
            new Decimal128Array.Builder(decType).Build(), new Int64Array.Builder().Build(),
            new DoubleArray.Builder().Build()
        ], 0);
        string emptyPath = WriteBatch("composite_empty", schema, emptyBatch);
        Assert.Empty(ReadRows(QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = emptyPath }, optFast)));
        Assert.Throws<StateLimitException>(() =>
            ReadRows(QueryEngine.Bind(plan, sources, optFast with { MaxStateRows = 2 })));
    }

    [Fact]
    public void IndicatorWindowZeroCopyInputAndSimdNanOutputMatchMultiBatchReference()
    {
        var schema = new Schema([
            new Field("sym", StringType.Default, false),
            new Field("ts", Int32Type.Default, false),
            new Field("close", DoubleType.Default, true)
        ], null);

        const int n = 200;
        var syms = Enumerable.Range(0, n).Select(i => i < 100 ? "A" : "B").ToArray();
        var ts = Enumerable.Range(0, n).Select(i => i % 100).ToArray();
        // Partition A: pure non-null doubles (hits zero-copy + SIMD zero-NaN path).
        // Partition B: contains interior NaN and null (hits NaN fallback validity path).
        var closes = new double?[n];
        for (int i = 0; i < n; i++)
            closes[i] = i == 145 ? null : i == 160 ? double.NaN : 100.0 + Math.Sin(i * 0.1) * 10.0;

        RecordBatch MakeSlice(int start, int count)
        {
            var bs = new StringArray.Builder();
            var bt = new Int32Array.Builder();
            var bc = new DoubleArray.Builder();
            for (int i = start; i < start + count; i++)
            {
                bs.Append(syms[i]);
                bt.Append(ts[i]);
                if (closes[i] is double d) bc.Append(d); else bc.AppendNull();
            }
            return new RecordBatch(schema, [bs.Build(), bt.Build(), bc.Build()], count);
        }

        // Single batch vs split multi-batch (forces ExtractDoubleColumn instead of zero-copy)
        using var single = MakeSlice(0, n);
        string singlePath = WriteBatch("ta_single", schema, single);
        var chunks = new List<RecordBatch>();
        for (int off = 0; off < n; off += 17) chunks.Add(MakeSlice(off, Math.Min(17, n - off)));
        string multiPath = WriteBatch("ta_multi", schema, [.. chunks]);
        foreach (var c in chunks) c.Dispose();

        string sql = @"SELECT sym, ts,
                              TA_SMA(close, 5) OVER (PARTITION BY sym ORDER BY ts) AS sma5,
                              TA_EMA(close, 10) OVER (PARTITION BY sym ORDER BY ts) AS ema10,
                              TA_RSI(close, 14) OVER (PARTITION BY sym ORDER BY ts) AS rsi14,
                              TA_MACD(close, 12, 26, 9) OVER (PARTITION BY sym ORDER BY ts) AS macd
                       FROM t
                       ORDER BY sym, ts";
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql));
        var options = new EngineOptions(BatchSize: 256);

        QueryMetrics? mSingle = null, mMulti = null;
        var rSingle = ReadRows(QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = singlePath }, options, m => mSingle = m));
        var rMulti = ReadRows(QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = multiPath }, options, m => mMulti = m));
        Assert.Equal(n, rSingle.Count);
        Assert.Equal(rMulti, rSingle);
        AssertClean(mSingle);
        AssertClean(mMulti);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void DirectOrderedPairJoinMatchesGeneralAcrossHitsMissesNullsAndBatchSplits(bool wide64)
    {
        IArrowType keyType = wide64 ? Int64Type.Default : Int32Type.Default;
        var buildSchema = new Schema([
            new Field("k1", keyType, false),
            new Field("k2", keyType, false),
            new Field("cost", new Decimal128Type(15, 2), true),
            new Field("label", StringType.Default, true)
        ], null);
        var probeSchema = new Schema([
            new Field("k1", keyType, true),
            new Field("k2", keyType, true),
            new Field("pid", Int32Type.Default, false)
        ], null);

        // Build > 512 ordered distinct (k1, k2) pairs with gaps in k1, negative keys, and 1..5 k2s per k1.
        var buildRows = new List<(long K1, long K2, Int128? Cost, string? Label)>();
        for (int g = -50; g < 220; g++)
        {
            if (g % 7 == 0) continue; // interior gap
            int subCount = (Math.Abs(g) % 5) + 1;
            for (int s = 0; s < subCount; s++)
            {
                long k2 = 1000L + s * 13 + (g & 3);
                buildRows.Add((g, k2, (g + s) % 9 == 0 ? null : (Int128)(g * 100 + s),
                    (g + s) % 11 == 0 ? null : $"lbl-{g}-{s}"));
            }
        }
        Assert.True(buildRows.Count >= 600);

        IArrowArray BuildKeyCol(IEnumerable<long?> vals)
        {
            if (wide64)
            {
                var b = new Int64Array.Builder();
                foreach (var v in vals) if (v.HasValue) b.Append(v.Value); else b.AppendNull();
                return b.Build();
            }
            var bi = new Int32Array.Builder();
            foreach (var v in vals) if (v.HasValue) bi.Append((int)v.Value); else bi.AppendNull();
            return bi.Build();
        }

        var bCost = new Decimal128Array.Builder(new Decimal128Type(15, 2));
        var bLbl = new StringArray.Builder();
        foreach (var r in buildRows)
        {
            if (r.Cost.HasValue) DecimalMath.Append(bCost, r.Cost.Value); else bCost.AppendNull();
            if (r.Label is not null) bLbl.Append(r.Label); else bLbl.AppendNull();
        }
        using var buildBatch = new RecordBatch(buildSchema, [
            BuildKeyCol(buildRows.Select(r => (long?)r.K1)),
            BuildKeyCol(buildRows.Select(r => (long?)r.K2)),
            bCost.Build(), bLbl.Build()
        ], buildRows.Count);
        string buildPath = WriteBatch($"pair_build_{wide64}", buildSchema, buildBatch);

        var probeRows = new List<(long? K1, long? K2, int Pid)>();
        for (int i = 0; i < 450; i++)
        {
            if (i % 19 == 0) probeRows.Add((null, 1000, i));
            else if (i % 23 == 0) probeRows.Add((10, null, i));
            else if (i % 5 == 0) probeRows.Add((999999, 1000, i)); // out-of-range miss
            else if (i % 7 == 0) probeRows.Add((0, 1000, i));      // gap miss
            else
            {
                var hit = buildRows[(i * 17) % buildRows.Count];
                probeRows.Add((hit.K1, i % 13 == 0 ? hit.K2 + 999 : hit.K2, i));
            }
        }
        using var probeBatch = new RecordBatch(probeSchema, [
            BuildKeyCol(probeRows.Select(r => r.K1)),
            BuildKeyCol(probeRows.Select(r => r.K2)),
            new Int32Array.Builder().AppendRange(probeRows.Select(r => r.Pid)).Build()
        ], probeRows.Count);
        string probePath = WriteBatch($"pair_probe_{wide64}", probeSchema, probeBatch);

        var sources = new Dictionary<string, string> { ["p"] = probePath, ["b"] = buildPath };
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(
            "SELECT pid, k1, k2, cost, label FROM p JOIN b USING (k1, k2)"));
        // Use small batch size to force mid-batch Emit splits and resumes.
        var optFast = new EngineOptions(BatchSize: 37) { JoinStrategy = JoinStrategy.BuildRight, ReorderJoins = false };
        var optCtrl = optFast with { BatchJoinProbe = false };

        QueryMetrics? mFast = null, mCtrl = null;
        var rFast = QueryEngine.Bind(plan, sources, optFast, m => mFast = m);
        var rCtrl = QueryEngine.Bind(plan, sources, optCtrl, m => mCtrl = m);
        Assert.Equal(SchemaSig(rCtrl.Schema), SchemaSig(rFast.Schema));
        Assert.Equal(ReadRows(rCtrl).OrderBy(x => x).ToList(), ReadRows(rFast).OrderBy(x => x).ToList());
        Assert.Equal(probeRows.Count, mFast!.BatchJoinProbeRows);
        Assert.Equal(0, mCtrl!.BatchJoinProbeRows);
        AssertClean(mFast);
        AssertClean(mCtrl);
    }

    [Fact]
    public void UnmanagedJoinMatchIdsPreserveLeftOuterNullsDuplicatesAndClusteredBitsetProbes()
    {
        var decType = new Decimal128Type(15, 2);
        var buildSchema = new Schema([
            new Field("k", Int32Type.Default, true),
            new Field("val", decType, true),
            new Field("txt", StringType.Default, true),
            new Field("flag", BooleanType.Default, true)
        ], null);
        var probeSchema = new Schema([
            new Field("k", Int32Type.Default, true),
            new Field("pid", Int32Type.Default, false)
        ], null);

        // Multi-batch sparse build across wide domain [0..100000] to exercise KeyBitsetFilter + multi-batch GatherJoinBuildIds.
        var buildBatches = new List<RecordBatch>();
        for (int b = 0; b < 3; b++)
        {
            var bk = new Int32Array.Builder();
            var bv = new Decimal128Array.Builder(decType);
            var bt = new StringArray.Builder();
            var bf = new BooleanArray.Builder();
            for (int i = 0; i < 40; i++)
            {
                int key = (b * 40 + i) * 700 + 5;
                bk.Append(key);
                if (i % 5 == 0) bv.AppendNull(); else DecimalMath.Append(bv, key * 10);
                if (i % 7 == 0) bt.AppendNull(); else bt.Append($"b{b}-i{i}-π");
                if (i % 3 == 0) bf.AppendNull(); else bf.Append((i & 1) == 0);
            }
            buildBatches.Add(new RecordBatch(buildSchema, [bk.Build(), bv.Build(), bt.Build(), bf.Build()], 40));
        }
        // Add a 4th batch with duplicate keys + null key for Left Outer + duplicate chain coverage.
        var dk = new Int32Array.Builder().Append(5).Append(705).AppendNull();
        var dv = new Decimal128Array.Builder(decType);
        DecimalMath.Append(dv, 999); DecimalMath.Append(dv, -123); dv.AppendNull();
        var dt = new StringArray.Builder().Append("dup-0").Append("dup-1").AppendNull();
        var df = new BooleanArray.Builder().Append(true).Append(false).AppendNull();
        buildBatches.Add(new RecordBatch(buildSchema, [dk.Build(), dv.Build(), dt.Build(), df.Build()], 3));

        string buildPath = WriteBatch("bitset_build", buildSchema, [.. buildBatches]);
        foreach (var bb in buildBatches) bb.Dispose();

        // Probe with clustered runs of identical hits, identical misses, and nulls.
        var pk = new Int32Array.Builder();
        var pp = new Int32Array.Builder();
        int pid = 0;
        for (int g = 0; g < 160; g++)
        {
            int? key = g % 11 == 0 ? null : g % 3 == 0 ? (g % 120) * 700 + 5 : g * 700 + 3;
            for (int rep = 0; rep < 4; rep++)
            {
                if (key.HasValue) pk.Append(key.Value); else pk.AppendNull();
                pp.Append(pid++);
            }
        }
        using var probeBatch = new RecordBatch(probeSchema, [pk.Build(), pp.Build()], pid);
        string probePath = WriteBatch("bitset_probe", probeSchema, probeBatch);

        var sources = new Dictionary<string, string> { ["p"] = probePath, ["b"] = buildPath };
        foreach (string how in new[] { "INNER JOIN", "LEFT OUTER JOIN" })
        {
            var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(
                $"SELECT pid, k, val, txt, flag FROM p {how} b USING (k)"));
            var optFast = new EngineOptions(BatchSize: 53) { JoinStrategy = JoinStrategy.BuildRight, ReorderJoins = false };
            var optCtrl = optFast with { BatchJoinProbe = false };
            QueryMetrics? mFast = null, mCtrl = null;
            var rFast = QueryEngine.Bind(plan, sources, optFast, m => mFast = m);
            var rCtrl = QueryEngine.Bind(plan, sources, optCtrl, m => mCtrl = m);
            Assert.Equal(SchemaSig(rCtrl.Schema), SchemaSig(rFast.Schema));
            Assert.Equal(ReadRows(rCtrl).OrderBy(x => x).ToList(), ReadRows(rFast).OrderBy(x => x).ToList());
            AssertClean(mFast);
            AssertClean(mCtrl);
        }
    }

    [Fact]
    public void ParquetSelectedColumnDirectBuffersMatchOrdinaryAcrossLargeRowGroupGapsAndNulls()
    {
        const int rows = 5000;
        var decType = new Decimal128Type(15, 2);
        var tsType = new TimestampType(TimeUnit.Microsecond, "UTC");
        var schema = new Schema([
            new Field("id", Int32Type.Default, false),
            new Field("req_i32", Int32Type.Default, false),
            new Field("req_dec", decType, false),
            new Field("i32", Int32Type.Default, true),
            new Field("i64", Int64Type.Default, true),
            new Field("f64", DoubleType.Default, true),
            new Field("dt", Date32Type.Default, true),
            new Field("ts", tsType, true),
            new Field("dec", decType, true),
            new Field("txt", StringType.Default, true)
        ], null);

        var bId = new Int32Array.Builder();
        var bReqI32 = new Int32Array.Builder();
        var bReqDec = new Decimal128Array.Builder(decType);
        var bI32 = new Int32Array.Builder();
        var bI64 = new Int64Array.Builder();
        var bF64 = new DoubleArray.Builder();
        var bDt = new Date32Array.Builder();
        var bTs = new TimestampArray.Builder(tsType);
        var bDec = new Decimal128Array.Builder(decType);
        var bTxt = new StringArray.Builder();
        for (int i = 0; i < rows; i++)
        {
            // Place matches (~0.2%) with gaps of 1, 50, 200 (<= 256 coalesced) and 400+ (> 256 skipped).
            bool hit = i is 0 or 1 or 51 or 251 or 651 or 1200 or 1250 or 2000 or 2200 or 2700 or 4999;
            bId.Append(hit ? 1 : 1000 + i);
            bReqI32.Append(i * 11 - 7);
            DecimalMath.Append(bReqDec, (Int128)i * 777 - 10000);
            bool isNull = i % 3 == 0;
            if (isNull) bI32.AppendNull(); else bI32.Append(i * 3 - 5000);
            if (isNull) bI64.AppendNull(); else bI64.Append(1_000_000_000_000L - i * 7L);
            if (isNull) bF64.AppendNull(); else bF64.Append(i * 0.125 - 10.5);
            if (isNull) bDt.AppendNull(); else bDt.Append(DateTimeOffset.UnixEpoch.AddDays(i - 2500).UtcDateTime);
            if (isNull) bTs.AppendNull(); else bTs.Append(DateTimeOffset.UnixEpoch.AddSeconds(i * 37L - 100_000L));
            if (isNull) bDec.AppendNull(); else DecimalMath.Append(bDec, (Int128)i * 12345 - 500000);
            if (isNull) bTxt.AppendNull(); else bTxt.Append($"row-{i}-λ");
        }
        using var batch = new RecordBatch(schema, [
            bId.Build(), bReqI32.Build(), bReqDec.Build(),
            bI32.Build(), bI64.Build(), bF64.Build(), bDt.Build(), bTs.Build(), bDec.Build(), bTxt.Build()
        ], rows);
        string path = WriteParquet("late_large_rg", schema, batch, rows);
        var sources = new Dictionary<string, string> { ["t"] = path };
        using var planDoc = JsonDocument.Parse("""
            {"op":"project","columns":[
              {"name":"id","expr":{"col":"id"}},
              {"name":"req_i32","expr":{"col":"req_i32"}},
              {"name":"req_dec","expr":{"col":"req_dec"}},
              {"name":"i32","expr":{"col":"i32"}},
              {"name":"i64","expr":{"col":"i64"}},
              {"name":"f64","expr":{"col":"f64"}},
              {"name":"dt","expr":{"col":"dt"}},
              {"name":"ts","expr":{"col":"ts"}},
              {"name":"dec","expr":{"col":"dec"}},
              {"name":"txt","expr":{"col":"txt"}}],
             "input":{"op":"filter","predicate":{"op":"lt","left":{"col":"id"},"right":{"lit":5}},
                      "input":{"op":"parquet","name":"t"}}}
            """);
        var plan = planDoc.RootElement.Clone();

        foreach (int bs in new[] { 257, 4096 })
        {
            var optFast = new EngineOptions(BatchSize: bs) { LateParquetMaterialization = true };
            var optCtrl = optFast with { LateParquetMaterialization = false };
            QueryMetrics? mFast = null, mCtrl = null;
            var rFast = QueryEngine.Bind(plan, sources, optFast, m => mFast = m);
            var rCtrl = QueryEngine.Bind(plan, sources, optCtrl, m => mCtrl = m);
            Assert.Equal(SchemaSig(rCtrl.Schema), SchemaSig(rFast.Schema));
            Assert.Equal(ReadRows(rCtrl), ReadRows(rFast));
            Assert.Equal(rows, mFast!.ParquetLatePredicateRows);
            Assert.True(mFast.ParquetLateSkippedValues > 0);
            AssertClean(mFast);
            AssertClean(mCtrl);
        }
    }

    [Fact]
    public void CalendarBatchProjectionMatchesScalarAcrossPreEpochLeapYearsNullsAndTimestamps()
    {
        var tsType = new TimestampType(TimeUnit.Microsecond, "UTC");
        var schema = new Schema([
            new Field("d", Date32Type.Default, true),
            new Field("ts", tsType, true)
        ], null);

        int?[] days = [
            null,
            -719162, // 0001-01-01
            -719469, // 0000-02-29 (proleptic leap day)
            -25567,  // 1900-01-01 (non-leap century)
            -25509,  // 1900-02-28
            -25508,  // 1900-03-01
            -366,    // 1968-12-31
            -1,      // 1969-12-31
            0,       // 1970-01-01
            10957,   // 2000-01-01
            11016,   // 2000-02-29 (leap century)
            19782,   // 2024-02-29
            2932896  // 9999-12-31
        ];
        long?[] tsUs = [
            null,
            -86_400_000_000L - 1L, // 1969-12-30 23:59:59.999999
            -1L,                   // 1969-12-31 23:59:59.999999
            0L,                    // 1970-01-01 00:00:00.000000
            86_400_000_000L - 1L,  // 1970-01-01 23:59:59.999999
            86_400_000_000L,       // 1970-01-02 00:00:00.000000
            951_782_400_000_000L,  // 2000-02-29 00:00:00
            1_709_251_199_999_999L,// 2024-02-29 23:59:59.999999
            null, 0L, -1000L, 1234567890123L, 86400000000L * 10000L
        ];

        var bd = new ArrowValues.RawDateBuilder();
        foreach (var v in days) if (v.HasValue) bd.Append(v.Value); else bd.AppendNull();
        var bts = new TimestampArray.Builder(tsType);
        foreach (var v in tsUs) if (v.HasValue) bts.Append(DateTimeOffset.UnixEpoch.AddTicks(v.Value * 10L)); else bts.AppendNull();

        using var batch = new RecordBatch(schema, [bd.Build(), bts.Build()], days.Length);
        string path = WriteBatch("cal_batch", schema, batch);
        var sources = new Dictionary<string, string> { ["t"] = path };

        // Direct column argument hits CustomProjection; DATE_ADD(d, 0) / COALESCE(ts, ts) forces scalar CalendarField.
        var planFast = JsonSerializer.SerializeToElement(SqlPlanner.Parse(
            "SELECT YEAR(d) AS yd, MONTH(d) AS md, DAYOFMONTH(d) AS dd, YEAR(ts) AS yt, MONTH(ts) AS mt, DAYOFMONTH(ts) AS dt FROM t"));
        var planRef = JsonSerializer.SerializeToElement(SqlPlanner.Parse(
            "SELECT YEAR(DATE_ADD(d, 0)) AS yd, MONTH(DATE_ADD(d, 0)) AS md, DAYOFMONTH(DATE_ADD(d, 0)) AS dd, " +
            "YEAR(COALESCE(ts, ts)) AS yt, MONTH(COALESCE(ts, ts)) AS mt, DAYOFMONTH(COALESCE(ts, ts)) AS dt FROM t"));

        var options = new EngineOptions(BatchSize: 5);
        Assert.Equal(ReadRows(QueryEngine.Bind(planRef, sources, options)),
            ReadRows(QueryEngine.Bind(planFast, sources, options)));
    }

    [Fact]
    public void CompositeCountDistinctMatchesGeneralAcrossMultiKeyNullsDuplicatesAndLimits()
    {
        var schema = new Schema([
            new Field("brand", StringType.Default, true),
            new Field("ptype", StringType.Default, true),
            new Field("psize", Int32Type.Default, true),
            new Field("suppkey", Int32Type.Default, true),
            new Field("qty", Int64Type.Default, true)
        ], null);

        var rows = new (string? B, string? T, int? S, int? Sup, long? Q)[]
        {
            ("Brand#1", "SMALL ANODIZED", 10, 100, 5),
            ("Brand#1", "SMALL ANODIZED", 10, 100, 7),  // duplicate distinct val, adjacent key
            ("Brand#1", "SMALL ANODIZED", 10, 200, 3),  // second distinct val
            ("Brand#1", "SMALL ANODIZED", 10, null, 2), // null distinct val ignored
            ("Brand#2", "MEDIUM BRUSHED-π", 20, null, 4), // group with ONLY null distinct vals -> 0
            (null, "LARGE", null, 300, 1),
            (null, "LARGE", null, 300, 1),
            (null, "LARGE", null, 400, null),
            ("Brand#1", "SMALL ANODIZED", 10, 300, 9),  // non-adjacent repeat group
        };

        var bb = new StringArray.Builder();
        var bt = new StringArray.Builder();
        var bs = new Int32Array.Builder();
        var bsup = new Int32Array.Builder();
        var bq = new Int64Array.Builder();
        foreach (var r in rows)
        {
            if (r.B is not null) bb.Append(r.B); else bb.AppendNull();
            if (r.T is not null) bt.Append(r.T); else bt.AppendNull();
            if (r.S.HasValue) bs.Append(r.S.Value); else bs.AppendNull();
            if (r.Sup.HasValue) bsup.Append(r.Sup.Value); else bsup.AppendNull();
            if (r.Q.HasValue) bq.Append(r.Q.Value); else bq.AppendNull();
        }
        using var batch = new RecordBatch(schema, [bb.Build(), bt.Build(), bs.Build(), bsup.Build(), bq.Build()], rows.Length);
        string path = WriteBatch("comp_cd", schema, batch);
        var sources = new Dictionary<string, string> { ["t"] = path };

        string sql = @"SELECT brand, ptype, psize,
                              COUNT(DISTINCT suppkey) AS d1,
                              COUNT(DISTINCT suppkey) AS d2,
                              SUM(qty) AS sq,
                              COUNT(*) AS cnt
                       FROM t
                       GROUP BY brand, ptype, psize";
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(sql));
        var optFast = new EngineOptions(BatchSize: 3);
        var optCtrl = optFast with { CompactStringGroups = false };

        QueryMetrics? mFast = null, mCtrl = null;
        var rFast = QueryEngine.Bind(plan, sources, optFast, m => mFast = m);
        var rCtrl = QueryEngine.Bind(plan, sources, optCtrl, m => mCtrl = m);
        Assert.Equal(SchemaSig(rCtrl.Schema), SchemaSig(rFast.Schema));
        Assert.Equal(ReadRows(rCtrl).OrderBy(x => x).ToList(), ReadRows(rFast).OrderBy(x => x).ToList());
        AssertClean(mFast);
        AssertClean(mCtrl);

        // MaxStateRows guards combined groups + distinct entries.
        Assert.Throws<StateLimitException>(() =>
            ReadRows(QueryEngine.Bind(plan, sources, optFast with { MaxStateRows = 5 })));
    }

    [Fact]
    public void KeyBitsetFilterDirectInnerJoinMatchesGeneralAcrossNullsRunsAndSmallBatches()
    {
        var buildSchema = new Schema([
            new Field("k", Int32Type.Default, false),
            new Field("label", StringType.Default, true)
        ], null);
        var probeSchema = new Schema([
            new Field("pk", Int32Type.Default, true),
            new Field("payload", Int64Type.Default, false)
        ], null);

        // 200 distinct sparse keys spaced by 500 -> range = 99_500 (too sparse for dense/sparse probe, ideal for KeyBitsetFilter!).
        var bk = new Int32Array.Builder();
        var bl = new StringArray.Builder();
        for (int i = 0; i < 200; i++)
        {
            bk.Append(1_000 + i * 500);
            if (i % 7 == 0) bl.AppendNull(); else bl.Append($"b-{i}");
        }
        using var buildBatch = new RecordBatch(buildSchema, [bk.Build(), bl.Build()], 200);
        string buildPath = WriteBatch("bitset_build", buildSchema, buildBatch);

        var pk = new Int32Array.Builder();
        var pp = new Int64Array.Builder();
        for (int i = 0; i < 600; i++)
        {
            if (i % 13 == 0) pk.AppendNull();
            else if (i % 5 == 0) pk.Append(1_000 + ((i / 5) % 200) * 500); // hit
            else if (i % 5 == 1) pk.Append(1_000 + ((i / 5) % 200) * 500); // consecutive duplicate hit
            else if (i % 11 == 0) pk.Append(-99_999); // below min
            else if (i % 17 == 0) pk.Append(999_999); // above max
            else pk.Append(1_001 + (i % 200) * 500); // miss in range
            pp.Append(i);
        }
        using var probeBatch = new RecordBatch(probeSchema, [pk.Build(), pp.Build()], 600);
        string probePath = WriteBatch("bitset_probe", probeSchema, probeBatch);

        var sources = new Dictionary<string, string> { ["b"] = buildPath, ["p"] = probePath };
        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(
            "SELECT p.pk, p.payload, b.label FROM p INNER JOIN b ON p.pk = b.k"));

        var optFast = new EngineOptions(BatchSize: 17) with { BatchJoinProbe = true };
        var optCtrl = new EngineOptions(BatchSize: 17) with { BatchJoinProbe = false };
        QueryMetrics? mFast = null, mCtrl = null;
        var rFast = QueryEngine.Bind(plan, sources, optFast, m => mFast = m);
        var rCtrl = QueryEngine.Bind(plan, sources, optCtrl, m => mCtrl = m);
        Assert.Equal(ReadRows(rCtrl).OrderBy(x => x).ToList(), ReadRows(rFast).OrderBy(x => x).ToList());
        AssertClean(mFast);
        AssertClean(mCtrl);
    }

    [Fact]
    public void SlicedOffsetNonZeroBatchesMatchGeneralAcrossWave5Operators()
    {
        var decType = new Decimal128Type(15, 2);
        var schema = new Schema([
            new Field("k", Int32Type.Default, true),
            new Field("s", StringType.Default, true),
            new Field("d", Date32Type.Default, true),
            new Field("ts", new TimestampType(TimeUnit.Microsecond, "UTC"), true),
            new Field("v", decType, true),
            new Field("sup", Int32Type.Default, true)
        ], null);

        const int total = 24;
        var bk = new Int32Array.Builder();
        var bs = new StringArray.Builder();
        var bd = new Date32Array.Builder();
        var bts = new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC"));
        var bv = new Decimal128Array.Builder(decType);
        var bsup = new Int32Array.Builder();
        for (int i = 0; i < total; i++)
        {
            if (i == 9) bk.AppendNull(); else bk.Append(100 + (i % 4));
            if (i == 11) bs.AppendNull(); else bs.Append($"grp-{i % 3}");
            if (i == 12) bd.AppendNull(); else bd.Append(DateTimeOffset.UnixEpoch.AddDays(19_000 + i).UtcDateTime);
            if (i == 13) bts.AppendNull(); else bts.Append(DateTimeOffset.UnixEpoch.AddDays(19_000 + i).AddHours(5));
            DecimalMath.Append(bv, (i - 10) * 125);
            if (i == 14) bsup.AppendNull(); else bsup.Append(i % 5);
        }

        // Build a Relation whose RecordBatch has non-zero Offset=5 on every column array via BatchOwner.
        using var fullOwner = new BatchOwner(new RecordBatch(schema, [bk.Build(), bs.Build(), bd.Build(), bts.Build(), bv.Build(), bsup.Build()], total));
        Relation MakeSlicedRelation() => new(schema, _ => [fullOwner.Slice(5, 14)]);

        // 1. CompositeGroupAggregate + COUNT(DISTINCT) on Offset != 0 arrays.
        var aggPlan = JsonSerializer.SerializeToElement(new
        {
            op = "aggregate",
            input = new { op = "partitionInput" },
            keys = new[] { "k", "s", "d" },
            metrics = new object[]
            {
                new { fn = "sum", column = "v", name = "sv" },
                new { fn = "count_distinct", column = "sup", name = "cd" },
                new { fn = "count", name = "cnt" }
            }
        });
        var empty = new Dictionary<string, string>();
        var optFast = new EngineOptions(BatchSize: 4);
        var optCtrl = optFast with { CompactStringGroups = false };
        Assert.Equal(
            ReadRows(QueryEngine.Bind(aggPlan, empty, optCtrl, null, MakeSlicedRelation())).OrderBy(x => x).ToList(),
            ReadRows(QueryEngine.Bind(aggPlan, empty, optFast, null, MakeSlicedRelation())).OrderBy(x => x).ToList());

        // 2. CompileCalendarProjection on Offset != 0 Date32 & Timestamp arrays.
        var calFast = JsonSerializer.SerializeToElement(new
        {
            op = "project",
            input = new { op = "partitionInput" },
            columns = new object[]
            {
                new { name = "yd", expr = new { op = "year", arg = new { col = "d" } } },
                new { name = "md", expr = new { op = "month", arg = new { col = "d" } } },
                new { name = "dd", expr = new { op = "dayofmonth", arg = new { col = "d" } } },
                new { name = "yt", expr = new { op = "year", arg = new { col = "ts" } } }
            }
        });
        var calRef = JsonSerializer.SerializeToElement(new
        {
            op = "project",
            input = new { op = "partitionInput" },
            columns = new object[]
            {
                new { name = "yd", expr = new { op = "year", arg = new { op = "coalesce", args = new object[] { new { col = "d" }, new { col = "d" } } } } },
                new { name = "md", expr = new { op = "month", arg = new { op = "coalesce", args = new object[] { new { col = "d" }, new { col = "d" } } } } },
                new { name = "dd", expr = new { op = "dayofmonth", arg = new { op = "coalesce", args = new object[] { new { col = "d" }, new { col = "d" } } } } },
                new { name = "yt", expr = new { op = "year", arg = new { op = "coalesce", args = new object[] { new { col = "ts" }, new { col = "ts" } } } } }
            }
        });
        Assert.Equal(
            ReadRows(QueryEngine.Bind(calRef, empty, optFast, null, MakeSlicedRelation())),
            ReadRows(QueryEngine.Bind(calFast, empty, optFast, null, MakeSlicedRelation())));

        // 3. DirectIntJoinProbe + GatherJoinFixedIds/Strings on Offset != 0 probe arrays.
        var dimSchema = new Schema([
            new Field("k", Int32Type.Default, false),
            new Field("dname", StringType.Default, false)
        ], null);
        var dkb = new Int32Array.Builder();
        var dnb = new StringArray.Builder();
        for (int i = 0; i < 4; i++) { dkb.Append(100 + i); dnb.Append($"dim-{i}"); }
        using var dimBatch = new RecordBatch(dimSchema, [dkb.Build(), dnb.Build()], 4);
        string dimPath = WriteBatch("sliced_dim", dimSchema, dimBatch);
        var joinPlan = JsonSerializer.SerializeToElement(new
        {
            op = "join",
            how = "inner",
            left = new { op = "partitionInput" },
            right = new { op = "scan", name = "dim" },
            keys = new[] { "k" }
        });
        var joinSources = new Dictionary<string, string> { ["dim"] = dimPath };
        Assert.Equal(
            ReadRows(QueryEngine.Bind(joinPlan, joinSources, optFast with { BatchJoinProbe = false }, null, MakeSlicedRelation())).OrderBy(x => x).ToList(),
            ReadRows(QueryEngine.Bind(joinPlan, joinSources, optFast with { BatchJoinProbe = true }, null, MakeSlicedRelation())).OrderBy(x => x).ToList());
    }

    [Fact]
    public void CompositeGroupAggregateTightMemoryBudgetMatchesGeneralOnEmptyAndSingleRow()
    {
        var schema = new Schema([
            new Field("k1", Int64Type.Default, false),
            new Field("k2", StringType.Default, false),
            new Field("v", Int64Type.Default, false)
        ], null);
        using var emptyBatch = new RecordBatch(schema, [
            new Int64Array.Builder().Build(), new StringArray.Builder().Build(), new Int64Array.Builder().Build()
        ], 0);
        string emptyPath = WriteBatch("comp_tight_empty", schema, emptyBatch);

        var k1b = new Int64Array.Builder(); k1b.Append(42);
        var k2b = new StringArray.Builder(); k2b.Append("ok");
        var vb = new Int64Array.Builder(); vb.Append(7);
        using var oneBatch = new RecordBatch(schema, [k1b.Build(), k2b.Build(), vb.Build()], 1);
        string onePath = WriteBatch("comp_tight_one", schema, oneBatch);

        var plan = JsonSerializer.SerializeToElement(SqlPlanner.Parse(
            "SELECT k1, k2, SUM(v) AS sv, COUNT(*) AS cnt FROM t GROUP BY k1, k2"));

        // Empty input reserves 0 bytes in CompositeGroupAggregate, succeeding even under 512-byte budget.
        var emptyOpt = new EngineOptions(MaxMemoryBytes: 512);
        Assert.Empty(ReadRows(QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = emptyPath }, emptyOpt)));

        // Single-row input scales initial capacity down to fit tight budget (2048 bytes) matching general path.
        var tightOpt = new EngineOptions(MaxMemoryBytes: 2048);
        var generalRows = ReadRows(QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = onePath }, tightOpt with { CompactStringGroups = false }));
        var fastRows = ReadRows(QueryEngine.Bind(plan, new Dictionary<string, string> { ["t"] = onePath }, tightOpt));
        Assert.Equal(generalRows, fastRows);
        Assert.Single(fastRows);
    }

    public void Dispose() => root.Delete(recursive: true);
}
