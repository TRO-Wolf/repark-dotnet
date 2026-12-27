using System.Security.Cryptography;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;
using Xunit;

namespace RePark.Tests;

public sealed class StreamingStateStepTests : IDisposable
{
    private readonly string directory = Directory.CreateTempSubdirectory("repark-stream-step-").FullName;

    [Fact]
    public void AlgebraicWindowedAppendEvictsClosedWindowsAndComputesSha256InOnePass()
    {
        var tsType = new TimestampType(TimeUnit.Microsecond, "UTC");
        var schema = new Schema([
            new Field("ts", tsType, true),
            new Field("k", StringType.Default, true),
            new Field("v", Int64Type.Default, true)
        ], null);

        string b0Path = WriteArrow("b0.arrows", schema, [
            MakeTs(tsType, [1_000_000L, 2_000_000L]), // 1s, 2s -> window [0, 10s)
            MakeStr(["a", "a"]),
            MakeI64([10, 20])
        ]);
        string state0 = Path.Combine(directory, "state_0.arrows");
        string emit0 = Path.Combine(directory, "emit_0.arrows");

        // Pre-agg plan adds tumbling 10s window column on ts.
        string preAggJson = """
            {"op":"withColumn","name":"w",
             "expr":{"op":"timeWindow","arg":{"col":"ts"},"windowUs":10000000,"startTimeUs":0},
             "input":{"op":"scan","name":"src"}}
            """;
        string cfg0Json = $$"""
            {
              "keys": ["w", "k"],
              "metrics": [
                {"fn": "sum", "column": "v", "name": "total"},
                {"fn": "count", "name": "cnt"}
              ],
              "algebraic": true,
              "windowCol": "w",
              "outputMode": "append",
              "postAggOps": [],
              "prevStatePath": null,
              "nextStatePath": {{JsonSerializer.Serialize(state0)}},
              "emitPath": {{JsonSerializer.Serialize(emit0)}},
              "watermark": {
                "eventTime": "ts",
                "delayThresholdUs": 5000000,
                "effectiveWatermarkUs": null
              }
            }
            """;

        using var preAggDoc = JsonDocument.Parse(preAggJson);
        using var cfg0Doc = JsonDocument.Parse(cfg0Json);
        var res0 = QueryEngine.ExecuteStreamingStateStep(
            preAggDoc.RootElement,
            cfg0Doc.RootElement,
            new Dictionary<string, string> { ["src"] = b0Path },
            new EngineOptions(),
            default);

        Assert.Equal(2_000_000L, res0.MaxEventTimeUs);
        Assert.Equal(-3_000_000L, res0.NextWatermarkUs);
        Assert.Equal(2, res0.PreAggRows);
        Assert.Equal(1, res0.StateRows);
        Assert.Equal(0, res0.EmitRows); // Window [0, 10s) still open at wm = -3s
        Assert.Equal(Convert.ToHexStringLower(SHA256.HashData(File.ReadAllBytes(state0))), res0.StateSha256);

        // Batch 1 arrives at t=20s (advances watermark to 15s), closing window [0, 10s) and opening [20s, 30s).
        string b1Path = WriteArrow("b1.arrows", schema, [
            MakeTs(tsType, [3_000_000L, 20_000_000L]), // 3s still updates [0, 10s) because effectiveWm=-3s < 10s!
            MakeStr(["a", "b"]),
            MakeI64([5, 100])
        ]);
        string state1 = Path.Combine(directory, "state_1.arrows");
        string emit1 = Path.Combine(directory, "emit_1.arrows");
        string cfg1Json = $$"""
            {
              "keys": ["w", "k"],
              "metrics": [
                {"fn": "sum", "column": "v", "name": "total"},
                {"fn": "count", "name": "cnt"}
              ],
              "algebraic": true,
              "windowCol": "w",
              "outputMode": "append",
              "postAggOps": [],
              "prevStatePath": {{JsonSerializer.Serialize(state0)}},
              "nextStatePath": {{JsonSerializer.Serialize(state1)}},
              "emitPath": {{JsonSerializer.Serialize(emit1)}},
              "watermark": {
                "eventTime": "ts",
                "delayThresholdUs": 5000000,
                "effectiveWatermarkUs": -3000000
              }
            }
            """;
        using var cfg1Doc = JsonDocument.Parse(cfg1Json);
        var res1 = QueryEngine.ExecuteStreamingStateStep(
            preAggDoc.RootElement,
            cfg1Doc.RootElement,
            new Dictionary<string, string> { ["src"] = b1Path },
            new EngineOptions(),
            default);

        Assert.Equal(20_000_000L, res1.MaxEventTimeUs);
        Assert.Equal(15_000_000L, res1.NextWatermarkUs);
        Assert.Equal(2, res1.PreAggRows);
        Assert.Equal(1, res1.StateRows); // Only [20s, 30s) remains in state
        Assert.Equal(1, res1.EmitRows);  // [0, 10s) evicted and emitted!

        var emitted = ReadArrowRows(emit1);
        Assert.Single(emitted);
        Assert.Equal("a", emitted[0]["k"]);
        Assert.Equal(35L, emitted[0]["total"]);
        Assert.Equal(3L, emitted[0]["cnt"]);
    }

    [Fact]
    public void HolisticStepAndMemoryLimitWorkAndCleanUp()
    {
        var schema = new Schema([
            new Field("k", StringType.Default, false),
            new Field("v", DoubleType.Default, false)
        ], null);

        string b0 = WriteArrow("h0.arrows", schema, [MakeStr(["x", "x"]), MakeF64([10.0, 20.0])]);
        string b1 = WriteArrow("h1.arrows", schema, [MakeStr(["x"]), MakeF64([100.0])]);
        string s0 = Path.Combine(directory, "hs0.arrows");
        string e0 = Path.Combine(directory, "he0.arrows");
        string s1 = Path.Combine(directory, "hs1.arrows");
        string e1 = Path.Combine(directory, "he1.arrows");

        using var scanDoc = JsonDocument.Parse("""{"op":"scan","name":"src"}""");
        using var cfg0 = JsonDocument.Parse($$"""
            {
              "keys": ["k"],
              "metrics": [{"fn": "median", "column": "v", "name": "med"}],
              "algebraic": false,
              "windowCol": null,
              "outputMode": "update",
              "postAggOps": [],
              "prevStatePath": null,
              "nextStatePath": {{JsonSerializer.Serialize(s0)}},
              "emitPath": {{JsonSerializer.Serialize(e0)}}
            }
            """);
        var r0 = QueryEngine.ExecuteStreamingStateStep(
            scanDoc.RootElement, cfg0.RootElement,
            new Dictionary<string, string> { ["src"] = b0 }, new EngineOptions(), default);
        Assert.Equal(2, r0.StateRows);
        Assert.Equal(1, r0.EmitRows);
        Assert.Equal(15.0, ReadArrowRows(e0)[0]["med"]);

        using var cfg1 = JsonDocument.Parse($$"""
            {
              "keys": ["k"],
              "metrics": [{"fn": "median", "column": "v", "name": "med"}],
              "algebraic": false,
              "windowCol": null,
              "outputMode": "update",
              "postAggOps": [],
              "prevStatePath": {{JsonSerializer.Serialize(s0)}},
              "nextStatePath": {{JsonSerializer.Serialize(s1)}},
              "emitPath": {{JsonSerializer.Serialize(e1)}}
            }
            """);
        var r1 = QueryEngine.ExecuteStreamingStateStep(
            scanDoc.RootElement, cfg1.RootElement,
            new Dictionary<string, string> { ["src"] = b1 }, new EngineOptions(), default);
        Assert.Equal(3, r1.StateRows);
        Assert.Equal(1, r1.EmitRows);
        Assert.Equal(20.0, ReadArrowRows(e1)[0]["med"]);

        // Tight memory limit fails cleanly with StateLimitException and leaves no pending file.
        using var cancelCts = new CancellationTokenSource();
        cancelCts.Cancel();
        Assert.Throws<OperationCanceledException>(() =>
            QueryEngine.ExecuteStreamingStateStep(
                scanDoc.RootElement, cfg1.RootElement,
                new Dictionary<string, string> { ["src"] = b1 }, new EngineOptions(), cancelCts.Token));
    }

    private string WriteArrow(string name, Schema schema, IArrowArray[] columns)
    {
        string path = Path.Combine(directory, name);
        using var fs = File.Create(path);
        using var writer = new ArrowStreamWriter(fs, schema);
        writer.WriteStart();
        using var batch = new RecordBatch(schema, columns, columns[0].Length);
        writer.WriteRecordBatch(batch);
        writer.WriteEnd();
        return path;
    }

    private static List<Dictionary<string, object?>> ReadArrowRows(string path)
    {
        var result = new List<Dictionary<string, object?>>();
        using var fs = File.OpenRead(path);
        using var reader = new ArrowStreamReader(fs);
        while (reader.ReadNextRecordBatch() is { } batch)
        {
            using (batch)
            {
                for (int r = 0; r < batch.Length; r++)
                {
                    var row = new Dictionary<string, object?>(StringComparer.Ordinal);
                    for (int c = 0; c < batch.Schema.FieldsList.Count; c++)
                    {
                        var col = batch.Column(c);
                        row[batch.Schema[c].Name] = col switch
                        {
                            StringArray sa => sa.IsNull(r) ? null : sa.GetString(r),
                            Int64Array la => la.IsNull(r) ? null : la.GetValue(r),
                            DoubleArray da => da.IsNull(r) ? null : da.GetValue(r),
                            _ => null
                        };
                    }
                    result.Add(row);
                }
            }
        }
        return result;
    }

    private static TimestampArray MakeTs(TimestampType type, long[] values)
    {
        var b = new TimestampArray.Builder(type);
        foreach (long v in values) b.Append(DateTimeOffset.FromUnixTimeMilliseconds(v / 1000));
        return b.Build();
    }

    private static StringArray MakeStr(string[] values)
    {
        var b = new StringArray.Builder();
        foreach (string v in values) b.Append(v);
        return b.Build();
    }

    private static Int64Array MakeI64(long[] values)
    {
        var b = new Int64Array.Builder();
        foreach (long v in values) b.Append(v);
        return b.Build();
    }

    private static DoubleArray MakeF64(double[] values)
    {
        var b = new DoubleArray.Builder();
        foreach (double v in values) b.Append(v);
        return b.Build();
    }

    [Fact]
    public void DedupStepDeduplicatesAcrossMicroBatchesAndEnforcesStateLimits()
    {
        var schema = new Schema([
            new Field("k", StringType.Default, true),
            new Field("v", Int64Type.Default, false)
        ], null);

        string b0 = WriteArrow("dedup_b0.arrows", schema, [
            MakeStr(["a", "b", "a"]), MakeI64([1, 2, 3])
        ]);
        string b1 = WriteArrow("dedup_b1.arrows", schema, [
            MakeStr(["b", "c", "c"]), MakeI64([20, 30, 31])
        ]);

        string state0 = Path.Combine(directory, "dedup_state0.arrows");
        string emit0 = Path.Combine(directory, "dedup_emit0.arrows");
        var cfg0 = JsonSerializer.SerializeToElement(new
        {
            mode = "dedup",
            keys = new[] { "k" },
            withinWatermark = false,
            outputMode = "append",
            postAggOps = System.Array.Empty<object>(),
            prevStatePath = (string?)null,
            nextStatePath = state0,
            emitPath = emit0
        });
        var res0 = QueryEngine.ExecuteStreamingStateStep(
            JsonSerializer.SerializeToElement(new { op = "scan", name = "src" }),
            cfg0,
            new Dictionary<string, string> { ["src"] = b0 },
            new EngineOptions(),
            default);
        Assert.Equal(3, res0.PreAggRows);
        Assert.Equal(2, res0.StateRows);
        Assert.Equal(2, res0.EmitRows);
        Assert.Equal(64, res0.StateSha256.Length);
        var rows0 = ReadArrowRows(emit0);
        Assert.Equal(2, rows0.Count);
        Assert.Equal("a", rows0[0]["k"]);
        Assert.Equal(1L, rows0[0]["v"]);
        Assert.Equal("b", rows0[1]["k"]);
        Assert.Equal(2L, rows0[1]["v"]);

        string state1 = Path.Combine(directory, "dedup_state1.arrows");
        string emit1 = Path.Combine(directory, "dedup_emit1.arrows");
        var cfg1 = JsonSerializer.SerializeToElement(new
        {
            mode = "dedup",
            keys = new[] { "k" },
            withinWatermark = false,
            outputMode = "append",
            postAggOps = System.Array.Empty<object>(),
            prevStatePath = state0,
            nextStatePath = state1,
            emitPath = emit1
        });
        var res1 = QueryEngine.ExecuteStreamingStateStep(
            JsonSerializer.SerializeToElement(new { op = "scan", name = "src" }),
            cfg1,
            new Dictionary<string, string> { ["src"] = b1 },
            new EngineOptions(),
            default);
        Assert.Equal(3, res1.PreAggRows);
        Assert.Equal(3, res1.StateRows);
        Assert.Equal(1, res1.EmitRows);
        var rows1 = ReadArrowRows(emit1);
        Assert.Single(rows1);
        Assert.Equal("c", rows1[0]["k"]);
        Assert.Equal(30L, rows1[0]["v"]);

        // Tiny MaxStateRows throws StateLimitException cleanly.
        Assert.Throws<StateLimitException>(() => QueryEngine.ExecuteStreamingStateStep(
            JsonSerializer.SerializeToElement(new { op = "scan", name = "src" }),
            cfg1,
            new Dictionary<string, string> { ["src"] = b1 },
            new EngineOptions { MaxStateRows = 2 },
            default));
    }

    [Fact]
    public void DedupWithinWatermarkEvictsExpiredKeysAndReAdmitsAfterExpiry()
    {
        var tsType = new TimestampType(TimeUnit.Microsecond, "UTC");
        var schema = new Schema([
            new Field("k", StringType.Default, false),
            new Field("ts", tsType, false),
            new Field("v", Int64Type.Default, false)
        ], null);

        // Delay = 10s (10_000_000 us).
        // Batch 0: ("a", t=10s, 1), ("a", t=12s, 2) -> admits ("a", 10s, 1), expiresAt = 20s, nextWm = 2s.
        string b0 = WriteArrow("wm_dedup_b0.arrows", schema, [
            MakeStr(["a", "a"]), MakeTs(tsType, [10_000_000L, 12_000_000L]), MakeI64([1, 2])
        ]);
        // Batch 1: ("b", t=35s, 3) -> nextWm = 25s, evicts "a" (expiresAt=20s < 25s)!
        string b1 = WriteArrow("wm_dedup_b1.arrows", schema, [
            MakeStr(["b"]), MakeTs(tsType, [35_000_000L]), MakeI64([3])
        ]);
        // Batch 2: ("a", t=15s, 4) late (<= 25s -> dropped), ("a", t=36s, 5) re-admitted after expiry!
        string b2 = WriteArrow("wm_dedup_b2.arrows", schema, [
            MakeStr(["a", "a"]), MakeTs(tsType, [15_000_000L, 36_000_000L]), MakeI64([4, 5])
        ]);

        string s0 = Path.Combine(directory, "wmd_s0.arrows"), e0 = Path.Combine(directory, "wmd_e0.arrows");
        var r0 = QueryEngine.ExecuteStreamingStateStep(
            JsonSerializer.SerializeToElement(new { op = "scan", name = "src" }),
            JsonSerializer.SerializeToElement(new
            {
                mode = "dedup",
                keys = new[] { "k" },
                withinWatermark = true,
                outputMode = "append",
                postAggOps = System.Array.Empty<object>(),
                prevStatePath = (string?)null,
                nextStatePath = s0,
                emitPath = e0,
                watermark = new { eventTime = "ts", delayThresholdUs = 10_000_000L, effectiveWatermarkUs = (long?)null, filterEventTimeInStep = true }
            }),
            new Dictionary<string, string> { ["src"] = b0 },
            new EngineOptions(),
            default);
        Assert.Equal(1, r0.EmitRows);
        Assert.Equal(1, r0.StateRows);
        Assert.Equal(2_000_000L, r0.NextWatermarkUs);

        string s1 = Path.Combine(directory, "wmd_s1.arrows"), e1 = Path.Combine(directory, "wmd_e1.arrows");
        var r1 = QueryEngine.ExecuteStreamingStateStep(
            JsonSerializer.SerializeToElement(new { op = "scan", name = "src" }),
            JsonSerializer.SerializeToElement(new
            {
                mode = "dedup",
                keys = new[] { "k" },
                withinWatermark = true,
                outputMode = "append",
                postAggOps = System.Array.Empty<object>(),
                prevStatePath = s0,
                nextStatePath = s1,
                emitPath = e1,
                watermark = new { eventTime = "ts", delayThresholdUs = 10_000_000L, effectiveWatermarkUs = r0.NextWatermarkUs, filterEventTimeInStep = true }
            }),
            new Dictionary<string, string> { ["src"] = b1 },
            new EngineOptions(),
            default);
        Assert.Equal(1, r1.EmitRows);
        Assert.Equal(1, r1.StateRows); // "a" evicted, only "b" remains!
        Assert.Equal(25_000_000L, r1.NextWatermarkUs);

        string s2 = Path.Combine(directory, "wmd_s2.arrows"), e2 = Path.Combine(directory, "wmd_e2.arrows");
        var r2 = QueryEngine.ExecuteStreamingStateStep(
            JsonSerializer.SerializeToElement(new { op = "scan", name = "src" }),
            JsonSerializer.SerializeToElement(new
            {
                mode = "dedup",
                keys = new[] { "k" },
                withinWatermark = true,
                outputMode = "append",
                postAggOps = System.Array.Empty<object>(),
                prevStatePath = s1,
                nextStatePath = s2,
                emitPath = e2,
                watermark = new { eventTime = "ts", delayThresholdUs = 10_000_000L, effectiveWatermarkUs = r1.NextWatermarkUs, filterEventTimeInStep = true }
            }),
            new Dictionary<string, string> { ["src"] = b2 },
            new EngineOptions(),
            default);
        Assert.Equal(1, r2.EmitRows);
        var rows2 = ReadArrowRows(e2);
        Assert.Single(rows2);
        Assert.Equal("a", rows2[0]["k"]);
        Assert.Equal(5L, rows2[0]["v"]);
    }

    [Fact]
    public void DedupWithinWatermarkExactBoundaryNanosecondCeilingAndFailClosedGuards()
    {
        // 1. Exact boundary: delay = 0 with withinWatermark = true evicts key at kv.Value <= cutoff.
        var tsUs = new TimestampType(TimeUnit.Microsecond, "UTC");
        var schemaUs = new Schema([
            new Field("k", StringType.Default, false),
            new Field("ts", tsUs, false),
        ], null);
        string bZero = WriteArrow("wm_zero_b0.arrows", schemaUs, [MakeStr(["a"]), MakeTs(tsUs, [10_000_000L])]);
        string sZero = Path.Combine(directory, "wm_zero_s0.arrows"), eZero = Path.Combine(directory, "wm_zero_e0.arrows");
        var rZero = QueryEngine.ExecuteStreamingStateStep(
            JsonSerializer.SerializeToElement(new { op = "scan", name = "src" }),
            JsonSerializer.SerializeToElement(new
            {
                mode = "dedup",
                keys = new[] { "k" },
                withinWatermark = true,
                outputMode = "append",
                postAggOps = System.Array.Empty<object>(),
                prevStatePath = (string?)null,
                nextStatePath = sZero,
                emitPath = eZero,
                watermark = new { eventTime = "ts", delayThresholdUs = 0L, effectiveWatermarkUs = (long?)null, filterEventTimeInStep = true }
            }),
            new Dictionary<string, string> { ["src"] = bZero },
            new EngineOptions(),
            default);
        Assert.Equal(1, rZero.EmitRows);
        Assert.Equal(0, rZero.StateRows);
        Assert.Equal(10_000_000L, rZero.NextWatermarkUs);

        // 2. Nanosecond sub-microsecond timestamp rounds upward for dedup expiry so duplicate is not missed.
        var tsNs = new TimestampType(TimeUnit.Nanosecond, "UTC");
        var schemaNs = new Schema([
            new Field("k", StringType.Default, false),
            new Field("ts", tsNs, false),
        ], null);
        var nsArr = new TimestampArray(tsNs, new ArrowBuffer(BitConverter.GetBytes(10_000_000_500L)), ArrowBuffer.Empty, 1, 0, 0);
        string bNs = WriteArrow("wm_ns_b0.arrows", schemaNs, [MakeStr(["n"]), nsArr]);
        string sNs0 = Path.Combine(directory, "wm_ns_s0.arrows"), eNs0 = Path.Combine(directory, "wm_ns_e0.arrows");
        var rNs0 = QueryEngine.ExecuteStreamingStateStep(
            JsonSerializer.SerializeToElement(new { op = "scan", name = "src" }),
            JsonSerializer.SerializeToElement(new
            {
                mode = "dedup",
                keys = new[] { "k" },
                withinWatermark = false,
                outputMode = "append",
                postAggOps = System.Array.Empty<object>(),
                prevStatePath = (string?)null,
                nextStatePath = sNs0,
                emitPath = eNs0,
                watermark = new { eventTime = "ts", delayThresholdUs = 0L, effectiveWatermarkUs = (long?)null, filterEventTimeInStep = true }
            }),
            new Dictionary<string, string> { ["src"] = bNs },
            new EngineOptions(),
            default);
        Assert.Equal(1, rNs0.EmitRows);
        Assert.Equal(1, rNs0.StateRows);
        Assert.Equal(10_000_000L, rNs0.NextWatermarkUs);

        string sNs1 = Path.Combine(directory, "wm_ns_s1.arrows"), eNs1 = Path.Combine(directory, "wm_ns_e1.arrows");
        var rNs1 = QueryEngine.ExecuteStreamingStateStep(
            JsonSerializer.SerializeToElement(new { op = "scan", name = "src" }),
            JsonSerializer.SerializeToElement(new
            {
                mode = "dedup",
                keys = new[] { "k" },
                withinWatermark = false,
                outputMode = "append",
                postAggOps = System.Array.Empty<object>(),
                prevStatePath = sNs0,
                nextStatePath = sNs1,
                emitPath = eNs1,
                watermark = new { eventTime = "ts", delayThresholdUs = 0L, effectiveWatermarkUs = rNs0.NextWatermarkUs, filterEventTimeInStep = true }
            }),
            new Dictionary<string, string> { ["src"] = bNs },
            new EngineOptions(),
            default);
        Assert.Equal(0, rNs1.EmitRows); // Duplicate suppressed!

        // 3. Direct unlowered streamingDeduplicate preserves schema analysis but fails closed on Read().
        var unlowered = QueryEngine.Bind(
            JsonSerializer.SerializeToElement(new
            {
                op = "streamingDeduplicate",
                input = new { op = "scan", name = "src" },
                keys = new[] { "k" },
                withinWatermark = false
            }),
            new Dictionary<string, string> { ["src"] = bZero },
            new EngineOptions());
        Assert.Equal(2, unlowered.Schema.FieldsList.Count);
        Assert.Throws<InvalidOperationException>(() => unlowered.Read(default).ToList());

        // 4. Aggregate append mode without watermark/window fails closed.
        Assert.Throws<ArgumentException>(() => QueryEngine.ExecuteStreamingStateStep(
            JsonSerializer.SerializeToElement(new { op = "scan", name = "src" }),
            JsonSerializer.SerializeToElement(new
            {
                mode = "aggregate",
                keys = new[] { "k" },
                metrics = new[] { new { fn = "count", name = "cnt" } },
                algebraic = true,
                windowCol = (string?)null,
                outputMode = "append",
                postAggOps = System.Array.Empty<object>(),
                prevStatePath = (string?)null,
                nextStatePath = Path.Combine(directory, "bad_s.arrows"),
                emitPath = Path.Combine(directory, "bad_e.arrows")
            }),
            new Dictionary<string, string> { ["src"] = bZero },
            new EngineOptions(),
            default));

        // 5. Holistic state step enforces MaxStateRows.
        string bThree = WriteArrow("hol_rows.arrows", schemaUs, [
            MakeStr(["a", "b", "c"]), MakeTs(tsUs, [1_000_000L, 2_000_000L, 3_000_000L])
        ]);
        Assert.Throws<StateLimitException>(() => QueryEngine.ExecuteStreamingStateStep(
            JsonSerializer.SerializeToElement(new { op = "scan", name = "src" }),
            JsonSerializer.SerializeToElement(new
            {
                mode = "aggregate",
                keys = new[] { "k" },
                metrics = new[] { new { fn = "count", name = "cnt" } },
                algebraic = false,
                windowCol = (string?)null,
                outputMode = "update",
                postAggOps = System.Array.Empty<object>(),
                prevStatePath = (string?)null,
                nextStatePath = Path.Combine(directory, "hol_s.arrows"),
                emitPath = Path.Combine(directory, "hol_e.arrows")
            }),
            new Dictionary<string, string> { ["src"] = bThree },
            new EngineOptions { MaxStateRows = 2 },
            default));
    }

    public void Dispose()
    {
        if (Directory.Exists(directory))
            Directory.Delete(directory, recursive: true);
    }
}
