using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class Wave4PerformanceTests : IDisposable
{
    private readonly string root = Path.Combine(Path.GetTempPath(), $"repark-wave4-{Guid.NewGuid():N}");
    private string Spill => Path.Combine(root, "spill");

    public Wave4PerformanceTests()
    {
        Directory.CreateDirectory(root);
        Directory.CreateDirectory(Spill);
    }

    public void Dispose()
    {
        if (Directory.Exists(root)) Directory.Delete(root, recursive: true);
    }

    [Theory]
    [InlineData("left_semi", false)]
    [InlineData("left_anti", false)]
    [InlineData("left_semi", true)]
    [InlineData("left_anti", true)]
    public void LeftBuiltExistenceJoinMatchesGeneralPathAcrossNullsZeroDuplicatesAndBounds(string joinType, bool int64Keys)
    {
        var leftKeys = new long?[] { null, 0, 5, 5, -1, long.MinValue, 42, 42, 99, null, 7 };
        var rightKeys = new long?[] { 42, null, 0, 42, 7, 1000, long.MinValue, -99 };
        if (!int64Keys)
        {
            leftKeys[5] = int.MinValue;
            rightKeys[6] = int.MinValue;
        }

        var leftBatches = MakeBatches(leftKeys, int64Keys, includePayload: true, chunkSize: 4);
        var rightBatches = MakeBatches(rightKeys, int64Keys, includePayload: false, chunkSize: 3);

        var fastOpts = new EngineOptions(BatchSize: 512, MaxMemoryBytes: 64L << 20, MaxStateRows: 100_000, SpillDirectory: Spill)
        {
            CompactKeyJoin = true,
            ArrowJoinSpill = true
        };
        var generalOpts = fastOpts with { CompactKeyJoin = false };

        var fast = RunJoin(leftBatches, rightBatches, joinType, fastOpts, rightUnique: false);
        var general = RunJoin(leftBatches, rightBatches, joinType, generalOpts, rightUnique: false);

        Assert.Equal(general, fast);
    }

    [Theory]
    [InlineData("left_semi", true)]
    [InlineData("left_anti", false)]
    [InlineData("inner", true)]
    public void LeftBuildNarrowsOnlyTheSelectedRightKeysAndAcceptsAnOrdinaryTail(string mode, bool wide)
    {
        long min = wide ? long.MinValue : int.MinValue;
        using var leftBatch = BuildBatch([null, 0, 7, min, 7, 42], wide, includePayload: true);
        using var rightBatch = BuildBatch([99, null, min, 7, 0, 13], wide, includePayload: false);
        var left = new Relation(leftBatch.Schema, _ => [CloneBatch(leftBatch)])
        {
            Estimate = _ => new RelationEstimate(6, 1024, ExactRows: true, Source: "test")
        };
        int reads = 0;
        var right = new Relation(rightBatch.Schema, _ => throw new InvalidOperationException("Expected a filtered scan."))
        {
            UniqueKey = mode == "inner" ? 0 : null,
            Estimate = _ => new RelationEstimate(100_000, 800_000, ExactRows: false, Source: "test"),
            ReadProbe = ReadSelected
        };
        var opts = new EngineOptions(BatchSize: 512, MaxMemoryBytes: 64L << 20, MaxStateRows: 8192,
            SpillDirectory: Spill) { RuntimeJoinFilters = true };
        var actual = CollectAll(Join(mode, left, right, opts), opts);
        Assert.Equal(1, reads);
        Assert.Equal(mode == "left_anti" ? new long[] { 0, 5 } : [1, 2, 3, 4],
            actual.Select(row => row.Payload));
        Assert.Empty(Directory.EnumerateFileSystemEntries(Spill));

        IEnumerable<RecordBatch> ReadSelected(ProbeSelection probe, CancellationToken ct)
        {
            reads++;
            // Predicate excluded row 3. Drop misses, preserve order and
            // respect both the Arrow offset and the active selection length.
            using var sliced = ArrowArrayFactory.SliceShared(rightBatch.Column(0), 1, 5);
            int[] indices = [0, 1, 3, 4, 2];
            int count = probe.Select(sliced, indices, 4, ct);
            Assert.Equal(new[] { 1, 3 }, indices[..count]);
            yield return new RecordBatch(rightBatch.Schema, [ArrowValues.Gather(sliced, indices.AsSpan(0, count), ct)], count);
            yield return BuildBatch([7], wide, includePayload: false);
        }
    }

    [Fact]
    public void LeftBuiltExistenceJoinHandlesEmptyInputsAndAllNullLeftWithoutReadingRight()
    {
        var opts = new EngineOptions(MaxMemoryBytes: 64L << 20, MaxStateRows: 100_000, SpillDirectory: Spill)
        {
            CompactKeyJoin = true,
            ArrowJoinSpill = true
        };

        int rightReads = 0;
        var rightSchema = new Schema([new Field("k", Int64Type.Default, true)], null);
        Relation TrackingRight() => new(rightSchema, _ =>
        {
            rightReads++;
            return [BuildBatch([1L, 2L], int64: true, includePayload: false)];
        })
        {
            Estimate = _ => new RelationEstimate(1_000_000, 8_000_000, ExactRows: false, Source: "test")
        };

        var emptyLeftSchema = new Schema([new Field("k", Int64Type.Default, true), new Field("p", Int64Type.Default, false)], null);
        var emptyLeft = new Relation(emptyLeftSchema, _ => []);

        var emptySemi = CollectAll(Join("left_semi", emptyLeft, TrackingRight(), opts), opts);
        Assert.Empty(emptySemi);
        Assert.Equal(0, rightReads);

        var nullLeft = new Relation(emptyLeftSchema, _ => [BuildBatch([null, null, null], int64: true, includePayload: true)]);
        var nullSemi = CollectAll(Join("left_semi", nullLeft, TrackingRight(), opts), opts);
        Assert.Empty(nullSemi);
        Assert.Equal(0, rightReads);

        var nullAnti = CollectAll(Join("left_anti", nullLeft, TrackingRight(), opts), opts);
        Assert.Equal(3, nullAnti.Count);
        Assert.Equal(0, rightReads);
    }

    [Fact]
    public void LeftBuiltExistenceJoinFallsBackCleanlyOnLeftBudgetOverflow()
    {
        // MaxStateRows = 4096 -> maxLeftRows = 1024; feed 1,500 left rows so left overflows into right-build fallback.
        var leftKeys = Enumerable.Range(0, 1500).Select(i => (long?)(i % 300)).ToArray();
        var rightKeys = Enumerable.Range(0, 400).Select(i => (long?)(i * 2)).ToArray();

        var leftBatches = MakeBatches(leftKeys, int64: true, includePayload: true, chunkSize: 128);
        var rightBatches = MakeBatches(rightKeys, int64: true, includePayload: false, chunkSize: 128);

        var opts = new EngineOptions(BatchSize: 512, MaxMemoryBytes: 64L << 20, MaxStateRows: 4096, SpillDirectory: Spill)
        {
            CompactKeyJoin = true,
            ArrowJoinSpill = true
        };

        var fast = RunJoin(leftBatches, rightBatches, "left_semi", opts, rightUnique: false);
        var general = RunJoin(leftBatches, rightBatches, "left_semi", opts with { CompactKeyJoin = false }, rightUnique: false);
        Assert.Equal(general, fast);

        var fastAnti = RunJoin(leftBatches, rightBatches, "left_anti", opts, rightUnique: false);
        var generalAnti = RunJoin(leftBatches, rightBatches, "left_anti", opts with { CompactKeyJoin = false }, rightUnique: false);
        Assert.Equal(generalAnti, fastAnti);
    }

    [Fact]
    public void LeftBuiltExistenceJoinMatchesGeneralPathForCompactUniqueKeyInnerJoin()
    {
        var leftKeys = new long?[] { 10, 20, 10, null, 0, 30, 50 };
        var rightKeys = new long?[] { 0, 10, 30, 99 };

        var leftBatches = MakeBatches(leftKeys, int64: true, includePayload: true, chunkSize: 3);
        var rightBatches = MakeBatches(rightKeys, int64: true, includePayload: false, chunkSize: 2);

        var opts = new EngineOptions(BatchSize: 512, MaxMemoryBytes: 64L << 20, MaxStateRows: 100_000, SpillDirectory: Spill)
        {
            CompactKeyJoin = true,
            ArrowJoinSpill = true
        };

        var fast = RunJoin(leftBatches, rightBatches, "inner", opts, rightUnique: true);
        var general = RunJoin(leftBatches, rightBatches, "inner", opts with { CompactKeyJoin = false }, rightUnique: true);
        Assert.Equal(general, fast);
    }

    [Fact]
    public void ParallelIndicatorWindowMatchesSerialBitExactly()
    {
        const int rowsPerSym = 2500;
        var syms = new[] { "ES", "NQ" };
        var symB = new StringArray.Builder();
        var tsB = new Int64Array.Builder();
        var oB = new DoubleArray.Builder();
        var hB = new DoubleArray.Builder();
        var lB = new DoubleArray.Builder();
        var cB = new DoubleArray.Builder();
        var vB = new DoubleArray.Builder();

        foreach (string sym in syms)
        {
            double px = sym == "ES" ? 4000.0 : 15000.0;
            for (int i = 0; i < rowsPerSym; i++)
            {
                symB.Append(sym);
                tsB.Append(i);
                if (i == 500)
                {
                    oB.AppendNull(); hB.AppendNull(); lB.AppendNull(); cB.AppendNull(); vB.AppendNull();
                    continue;
                }
                double d = Math.Sin(i * 0.07) * 5.0 + 0.1;
                double o = px;
                double c = px + d;
                oB.Append(o);
                hB.Append(Math.Max(o, c) + 1.5);
                lB.Append(Math.Min(o, c) - 1.5);
                cB.Append(c);
                vB.Append(1000.0 + (i % 97));
                px = c;
            }
        }

        var schema = new Schema([
            new Field("sym", StringType.Default, false),
            new Field("ts", Int64Type.Default, false),
            new Field("open", DoubleType.Default, true),
            new Field("high", DoubleType.Default, true),
            new Field("low", DoubleType.Default, true),
            new Field("close", DoubleType.Default, true),
            new Field("vol", DoubleType.Default, true),
        ], null);

        string ipcPath = Path.Combine(root, "bars.arrows");
        using (var input = new RecordBatch(schema, [symB.Build(), tsB.Build(), oB.Build(), hB.Build(), lB.Build(), cB.Build(), vB.Build()], rowsPerSym * syms.Length))
        using (var stream = File.Create(ipcPath))
        using (var writer = new ArrowStreamWriter(stream, schema))
        {
            writer.WriteRecordBatch(input);
            writer.WriteEnd();
        }

        const string sql = """
            SELECT
                sym, ts,
                TA_SMA(close, 20) OVER (PARTITION BY sym ORDER BY ts) AS sma20,
                TA_EMA(close, 20) OVER (PARTITION BY sym ORDER BY ts) AS ema20,
                TA_RSI(close, 14) OVER (PARTITION BY sym ORDER BY ts) AS rsi14,
                (MACD(close, 12, 26, 9) OVER (PARTITION BY sym ORDER BY ts)).macd AS macd,
                (BBANDS(close, 20, 2.0, 2.0) OVER (PARTITION BY sym ORDER BY ts)).upperband AS bb_up,
                ATR(high, low, close, 14) OVER (PARTITION BY sym ORDER BY ts) AS atr14,
                OBV(close, vol) OVER (PARTITION BY sym ORDER BY ts) AS obv,
                MAXINDEX(close, 10) OVER (PARTITION BY sym ORDER BY ts) AS maxidx,
                CDLDOJI(open, high, low, close) OVER (PARTITION BY sym ORDER BY ts) AS doji,
                CDLENGULFING(open, high, low, close) OVER (PARTITION BY sym ORDER BY ts) AS eng
            FROM bars
            ORDER BY sym, ts
            """;

        var sources = new Dictionary<string, string> { ["bars"] = ipcPath };
        var serialRows = RunSql(sources, sql, new EngineOptions() { ExecutionParallelism = 1 });
        var parallelRows = RunSql(sources, sql, new EngineOptions() { ExecutionParallelism = 4 });

        Assert.Equal(serialRows.Count, parallelRows.Count);
        for (int r = 0; r < serialRows.Count; r++)
            Assert.Equal(serialRows[r], parallelRows[r]);
    }

    private static List<string[]> RunSql(IReadOnlyDictionary<string, string> sources, string sql, EngineOptions opts)
    {
        var plan = SqlPlanner.Parse(sql);
        using var doc = JsonDocument.Parse(plan.ToJsonString());
        var rel = QueryEngine.Bind(doc.RootElement, sources, opts);
        var rows = new List<string[]>();
        foreach (var batch in rel.Read(CancellationToken.None))
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    var row = new string[batch.ColumnCount];
                    for (int c = 0; c < batch.ColumnCount; c++)
                    {
                        var col = batch.Column(c);
                        if (col.IsNull(r)) row[c] = "<NULL>";
                        else if (col is DoubleArray d) row[c] = BitConverter.DoubleToInt64Bits(d.GetValue(r)!.Value).ToString();
                        else if (col is Int32Array i32) row[c] = i32.GetValue(r)!.Value.ToString();
                        else if (col is Int64Array i64) row[c] = i64.GetValue(r)!.Value.ToString();
                        else if (col is StringArray s) row[c] = s.GetString(r);
                        else row[c] = col.GetType().Name;
                    }
                    rows.Add(row);
                }
            }
        }
        return rows;
    }

    private static List<(long? Key, long Payload)> RunJoin(
        List<RecordBatch> leftBatches, List<RecordBatch> rightBatches,
        string joinType, EngineOptions opts, bool rightUnique)
    {
        var left = new Relation(leftBatches[0].Schema, _ => leftBatches.Select(CloneBatch))
        {
            Estimate = _ => new RelationEstimate(leftBatches.Sum(b => b.Length), 1024, ExactRows: false, Source: "test")
        };
        var right = new Relation(rightBatches[0].Schema, _ => rightBatches.Select(CloneBatch))
        {
            UniqueKey = rightUnique ? 0 : null,
            Estimate = _ => new RelationEstimate(1_000_000, 8_000_000, ExactRows: false, Source: "test")
        };

        var rows = CollectAll(Join(joinType, left, right, opts), opts);
        return rows.OrderBy(r => r.Payload).ToList();
    }

    private static Relation Join(string joinType, Relation left, Relation right, EngineOptions opts)
    {
        string planJson = $$"""
            {
              "op": "join",
              "how": "{{joinType}}",
              "left": { "op": "source", "name": "l" },
              "right": { "op": "source", "name": "r" },
              "keys": ["k"]
            }
            """;
        using var doc = JsonDocument.Parse(planJson);
        return RelationalOps.Join(doc.RootElement, node =>
            node.TryGetProperty("name", out var n) && n.GetString() == "l" ? left : right, opts);
    }

    private static List<(long? Key, long Payload)> CollectAll(Relation rel, EngineOptions opts)
    {
        var rows = new List<(long?, long)>();
        foreach (var batch in QueryResources.Execute(rel, opts, CancellationToken.None, _ => { }))
        {
            using (batch)
            {
                var kCol = batch.Column(0);
                var pCol = (Int64Array)batch.Column(1);
                for (int i = 0; i < batch.Length; i++)
                {
                    long? k = kCol is Int64Array l64 ? l64.GetValue(i) : ((Int32Array)kCol).GetValue(i);
                    rows.Add((k, pCol.GetValue(i)!.Value));
                }
            }
        }
        return rows;
    }

    private static List<RecordBatch> MakeBatches(long?[] keys, bool int64, bool includePayload, int chunkSize)
    {
        var list = new List<RecordBatch>();
        for (int offset = 0; offset < keys.Length; offset += chunkSize)
        {
            int len = Math.Min(chunkSize, keys.Length - offset);
            list.Add(BuildBatch(keys[offset..(offset + len)], int64, includePayload, payloadStart: offset));
        }
        return list;
    }

    private static RecordBatch BuildBatch(long?[] keys, bool int64, bool includePayload, int payloadStart = 0)
    {
        var fields = new List<Field> { new("k", int64 ? Int64Type.Default : Int32Type.Default, true) };
        var cols = new List<IArrowArray>();
        if (int64)
        {
            var kb = new Int64Array.Builder();
            foreach (var k in keys) { if (k.HasValue) kb.Append(k.Value); else kb.AppendNull(); }
            cols.Add(kb.Build());
        }
        else
        {
            var kb = new Int32Array.Builder();
            foreach (var k in keys) { if (k.HasValue) kb.Append(checked((int)k.Value)); else kb.AppendNull(); }
            cols.Add(kb.Build());
        }
        if (includePayload)
        {
            fields.Add(new Field("p", Int64Type.Default, false));
            var pb = new Int64Array.Builder();
            for (int i = 0; i < keys.Length; i++) pb.Append(payloadStart + i);
            cols.Add(pb.Build());
        }
        return new RecordBatch(new Schema(fields, null), cols, keys.Length);
    }

    private static RecordBatch CloneBatch(RecordBatch batch)
    {
        var arrays = new IArrowArray[batch.ColumnCount];
        for (int i = 0; i < batch.ColumnCount; i++)
            arrays[i] = ArrowArrayFactory.SliceShared(batch.Column(i), 0, batch.Length);
        return new RecordBatch(batch.Schema, arrays, batch.Length);
    }
}
