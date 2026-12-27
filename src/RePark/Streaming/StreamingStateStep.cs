using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Ipc;
using Apache.Arrow.Types;

namespace RePark;

public sealed record StreamingStateStepResult(
    long? MaxEventTimeUs,
    long? NextWatermarkUs,
    long PreAggRows,
    long StateRows,
    string StateSha256,
    long EmitRows);

public static partial class QueryEngine
{
    private const long MicrosecondsPerDay = 86_400_000_000L;

    public static StreamingStateStepResult ExecuteStreamingStateStep(
        JsonElement preAggPlan,
        JsonElement streamingConfig,
        IReadOnlyDictionary<string, string> sources,
        EngineOptions options,
        CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(sources);
        ArgumentNullException.ThrowIfNull(options);
        token.ThrowIfCancellationRequested();

        string mode = streamingConfig.TryGetProperty("mode", out var modeEl) && modeEl.ValueKind == JsonValueKind.String
            ? modeEl.GetString()! : "aggregate";
        if (mode is not ("aggregate" or "dedup"))
            throw new ArgumentException($"Unsupported streamingStateStep mode '{mode}'.");

        string[] keys = streamingConfig.GetProperty("keys").EnumerateArray()
            .Select(e => e.GetString() ?? throw new ArgumentException("Streaming key name cannot be null."))
            .ToArray();
        JsonElement[] metrics = mode == "aggregate"
            ? streamingConfig.GetProperty("metrics").EnumerateArray().Select(e => e.Clone()).ToArray()
            : [];
        bool algebraic = mode == "aggregate" && streamingConfig.GetProperty("algebraic").GetBoolean();
        bool withinWatermark = mode == "dedup" &&
            streamingConfig.TryGetProperty("withinWatermark", out var wwEl) &&
            wwEl.ValueKind is JsonValueKind.True or JsonValueKind.False && wwEl.GetBoolean();
        string? windowCol = streamingConfig.TryGetProperty("windowCol", out var wcEl) && wcEl.ValueKind == JsonValueKind.String
            ? wcEl.GetString() : null;
        string outputMode = streamingConfig.GetProperty("outputMode").GetString()
            ?? throw new ArgumentException("Missing streaming outputMode.");
        if (outputMode is not ("update" or "append"))
            throw new ArgumentException($"Unsupported streamingStateStep outputMode '{outputMode}'.");
        JsonElement[] postAggOps = streamingConfig.TryGetProperty("postAggOps", out var postEl) && postEl.ValueKind == JsonValueKind.Array
            ? postEl.EnumerateArray().Select(e => e.Clone()).ToArray()
            : [];
        string? prevStatePath = streamingConfig.TryGetProperty("prevStatePath", out var prevEl) && prevEl.ValueKind == JsonValueKind.String
            ? prevEl.GetString() : null;
        string nextStatePath = streamingConfig.GetProperty("nextStatePath").GetString()
            ?? throw new ArgumentException("Missing streaming nextStatePath.");
        string emitPath = streamingConfig.GetProperty("emitPath").GetString()
            ?? throw new ArgumentException("Missing streaming emitPath.");

        bool hasWatermark = false;
        string? wmEventTime = null;
        long wmDelayUs = 0;
        long? effectiveWmUs = null;
        JsonElement? preWatermarkPlan = null;
        bool filterEventTimeInStep = false;
        if (streamingConfig.TryGetProperty("watermark", out var wmEl) && wmEl.ValueKind == JsonValueKind.Object)
        {
            hasWatermark = true;
            wmEventTime = wmEl.GetProperty("eventTime").GetString()
                ?? throw new ArgumentException("Missing watermark eventTime.");
            wmDelayUs = wmEl.GetProperty("delayThresholdUs").GetInt64();
            if (wmEl.TryGetProperty("effectiveWatermarkUs", out var effEl) && effEl.ValueKind == JsonValueKind.Number)
                effectiveWmUs = effEl.GetInt64();
            if (wmEl.TryGetProperty("preWatermarkPlan", out var preWmEl) && preWmEl.ValueKind == JsonValueKind.Object)
                preWatermarkPlan = preWmEl;
            if (wmEl.TryGetProperty("filterEventTimeInStep", out var fEl) && fEl.ValueKind is JsonValueKind.True or JsonValueKind.False)
                filterEventTimeInStep = fEl.GetBoolean();
        }
        if (mode == "aggregate" && outputMode == "append" && (!hasWatermark || windowCol is null))
            throw new ArgumentException("Append mode streaming aggregation requires both a watermark and a window grouping column.");

        // Step 1: Optional separate max(event_time) pass when watermark precedes a row-dropping/projecting operator.
        var maxEventTimeBox = new ValueBox<long?>(null);
        if (hasWatermark && preWatermarkPlan is { } wmPlan)
        {
            var wmRel = Bind(wmPlan, sources, options);
            maxEventTimeBox.Value = ComputeMaxEventTimeUs(wmRel, wmEventTime!, token);
        }

        // Bind incoming pre-agg relation and optionally observe max(event_time) inline in one scan.
        var rawPreAgg = Bind(preAggPlan, sources, options);
        bool observeWmInline = hasWatermark && preWatermarkPlan is null;
        int inlineWmCol = -1;
        if (observeWmInline)
        {
            inlineWmCol = rawPreAgg.Schema.GetFieldIndex(wmEventTime!, StringComparer.Ordinal);
            if (inlineWmCol < 0)
                throw new ArgumentException($"Watermark event-time column '{wmEventTime}' not found in pre-agg schema.");
        }

        Relation observedPreAgg = observeWmInline
            ? new Relation(rawPreAgg.Schema, ct => ObserveEventTime(rawPreAgg.Read(ct), inlineWmCol, rawPreAgg.Schema[inlineWmCol].DataType, maxEventTimeBox))
            : rawPreAgg;

        // Apply late-row filter (window.end > effectiveWmUs or eventTime > effectiveWmUs).
        Relation lateFilteredPreAgg = ApplyLateFilter(
            observedPreAgg, hasWatermark, windowCol, wmEventTime, effectiveWmUs, filterEventTimeInStep, options);

        // Count rows passing late-row filter as they stream into aggregation/buffering.
        var preAggRowsBox = new ValueBox<long>(0);
        var countedPreAgg = new Relation(lateFilteredPreAgg.Schema, ct => CountRows(lateFilteredPreAgg.Read(ct), preAggRowsBox));

        var emptySources = new Dictionary<string, string>(StringComparer.Ordinal);
        var stateOwners = new List<BatchOwner>();
        try
        {
            if (mode == "dedup")
            {
                return ExecuteDeduplicateStep(
                    countedPreAgg, rawPreAgg.Schema, keys, withinWatermark, postAggOps,
                    prevStatePath, nextStatePath, emitPath, hasWatermark, wmEventTime, wmDelayUs, effectiveWmUs,
                    () => maxEventTimeBox.Value, () => preAggRowsBox.Value, emptySources, options, stateOwners, token);
            }
            if (algebraic)
            {
                return ExecuteAlgebraicStep(
                    countedPreAgg, rawPreAgg.Schema, keys, metrics, windowCol, outputMode, postAggOps,
                    prevStatePath, nextStatePath, emitPath, hasWatermark, wmDelayUs, effectiveWmUs,
                    () => maxEventTimeBox.Value, () => preAggRowsBox.Value, emptySources, options, stateOwners, token);
            }
            return ExecuteHolisticStep(
                countedPreAgg, keys, metrics, windowCol, outputMode, postAggOps,
                prevStatePath, nextStatePath, emitPath, hasWatermark, wmDelayUs, effectiveWmUs,
                () => maxEventTimeBox.Value, () => preAggRowsBox.Value, emptySources, options, stateOwners, token);
        }
        finally
        {
            foreach (var owner in stateOwners) owner.Dispose();
        }
    }

    private sealed class ValueBox<T>(T initial)
    {
        public T Value = initial;
    }

    private readonly struct DedupKey : IEquatable<DedupKey>
    {
        private readonly object? first;
        private readonly object?[]? rest;

        private DedupKey(object? first, object?[]? rest)
        {
            this.first = first;
            this.rest = rest;
        }

        internal object? this[int index] => index == 0 ? first : rest![index - 1];

        internal long PayloadBytes
        {
            get
            {
                long bytes = RetainedSize.Scalar(first) + 32L;
                if (rest is null) return bytes;
                return bytes + RetainedSize.Row(rest);
            }
        }

        internal static DedupKey Read(RecordBatch batch, int row, int[] columns)
        {
            var first = StructColumns.ReadPayload(batch.Column(columns[0]), row);
            if (columns.Length == 1) return new DedupKey(first, null);
            var rest = new object?[columns.Length - 1];
            for (int i = 1; i < columns.Length; i++)
                rest[i - 1] = StructColumns.ReadPayload(batch.Column(columns[i]), row);
            return new DedupKey(first, rest);
        }

        public bool Equals(DedupKey other)
        {
            if (!ArrowValues.ValueEquals(first, other.first)) return false;
            if (rest is null) return other.rest is null;
            if (other.rest is null || rest.Length != other.rest.Length) return false;
            for (int i = 0; i < rest.Length; i++)
                if (!ArrowValues.ValueEquals(rest[i], other.rest[i])) return false;
            return true;
        }

        public override bool Equals(object? obj) => obj is DedupKey key && Equals(key);

        public override int GetHashCode()
        {
            if (rest is null) return ArrowValues.ValueHashCode(first);
            var hash = new HashCode();
            hash.Add(ArrowValues.ValueHashCode(first));
            foreach (object? value in rest) hash.Add(ArrowValues.ValueHashCode(value));
            return hash.ToHashCode();
        }
    }

    private static StreamingStateStepResult ExecuteDeduplicateStep(
        Relation countedPreAgg,
        Schema preDedupSchema,
        string[] keys,
        bool withinWatermark,
        JsonElement[] postAggOps,
        string? prevStatePath,
        string nextStatePath,
        string emitPath,
        bool hasWatermark,
        string? wmEventTime,
        long wmDelayUs,
        long? effectiveWmUs,
        Func<long?> getMaxEventTimeUs,
        Func<long> getPreAggRows,
        IReadOnlyDictionary<string, string> emptySources,
        EngineOptions options,
        List<BatchOwner> retainedOwners,
        CancellationToken token)
    {
        if (withinWatermark && !hasWatermark)
            throw new ArgumentException("dropDuplicatesWithinWatermark requires a watermark.");

        string[] effectiveKeys = keys.Length == 0
            ? preDedupSchema.FieldsList.Select(f => f.Name).ToArray()
            : keys;
        if (effectiveKeys.Length == 0)
            throw new ArgumentException("Streaming deduplication requires at least one column.");

        int[] keyIndices = new int[effectiveKeys.Length];
        Field[] keyFields = new Field[effectiveKeys.Length];
        for (int i = 0; i < effectiveKeys.Length; i++)
        {
            int idx = preDedupSchema.GetFieldIndex(effectiveKeys[i], StringComparer.Ordinal);
            if (idx < 0) throw new ArgumentException($"Unknown deduplication column '{effectiveKeys[i]}'.");
            var field = preDedupSchema[idx];
            if (!ArrowValues.IsKeySupported(field.DataType))
                throw new NotSupportedException($"Unsupported deduplication key type '{field.DataType.Name}' on column '{field.Name}'.");
            keyIndices[i] = idx;
            keyFields[i] = field;
        }

        bool trackExpiry = hasWatermark && (withinWatermark ||
            (wmEventTime is not null && effectiveKeys.Contains(wmEventTime, StringComparer.Ordinal)));
        int evColIdx = -1;
        IArrowType? evColType = null;
        if (trackExpiry)
        {
            evColIdx = preDedupSchema.GetFieldIndex(wmEventTime!, StringComparer.Ordinal);
            if (evColIdx < 0)
                throw new ArgumentException($"Watermark event-time column '{wmEventTime}' not found in pre-dedup schema.");
            evColType = preDedupSchema[evColIdx].DataType;
        }

        var seen = new Dictionary<DedupKey, long>();
        long trackedBytes = 0;
        long maxMemory = options.MaxMemoryBytes;
        long maxRows = options.MaxStateRows;

        void ChargeBytes(long delta)
        {
            trackedBytes = checked(trackedBytes + delta);
            if (trackedBytes > maxMemory)
                throw new StateLimitException($"Streaming deduplication exceeded memory limit ({maxMemory} bytes).");
        }

        // Load previous deduplication key state from Arrow IPC.
        if (prevStatePath is not null)
        {
            var prevSources = new Dictionary<string, string>(StringComparer.Ordinal) { ["__prev"] = prevStatePath };
            var prevScan = JsonSerializer.SerializeToElement(new JsonObject { ["op"] = "scan", ["name"] = "__prev" });
            var prevRel = Bind(prevScan, prevSources, options);
            int[] prevKeyCols = Enumerable.Range(0, keyFields.Length).ToArray();
            int tsCol = trackExpiry ? keyFields.Length : -1;
            if (prevRel.Schema.FieldsList.Count != keyFields.Length + (trackExpiry ? 1 : 0))
                throw new InvalidDataException("Streaming deduplication state schema does not match expected key columns.");
            if (tsCol >= 0 && prevRel.Schema.FieldsList[tsCol].DataType is not Int64Type)
                throw new InvalidDataException("Streaming deduplication state expiry column must be Int64.");

            foreach (var batch in prevRel.Read(token))
            {
                using (batch)
                {
                    Int64Array? tsArr = tsCol >= 0 ? (Int64Array)batch.Column(tsCol) : null;
                    for (int r = 0; r < batch.Length; r++)
                    {
                        if ((r & 1023) == 0) token.ThrowIfCancellationRequested();
                        var key = DedupKey.Read(batch, r, prevKeyCols);
                        long ts = tsArr is not null && !tsArr.IsNull(r) ? tsArr.GetValue(r)!.Value : 0L;
                        if (!seen.ContainsKey(key))
                        {
                            if (seen.Count >= maxRows)
                                throw new StateLimitException($"Streaming deduplication exceeded max_state_rows ({maxRows}).");
                            ChargeBytes(key.PayloadBytes + 16L);
                        }
                        seen[key] = ts;
                    }
                }
            }
        }

        // Stream incoming micro-batch rows, filtering out duplicates and retaining emitted batches.
        var emitOwnership = new RetainedSize.BatchTracker();
        var emitIndices = new List<int>();
        foreach (var batch in countedPreAgg.Read(token))
        {
            using (batch)
            {
                if (batch.Length == 0) continue;
                emitIndices.Clear();
                IArrowArray? evArr = evColIdx >= 0 ? batch.Column(evColIdx) : null;
                for (int r = 0; r < batch.Length; r++)
                {
                    if ((r & 1023) == 0) token.ThrowIfCancellationRequested();
                    long rowEvUs = 0;
                    if (trackExpiry)
                    {
                        long? maybeUs = ReadEventTimeUs(evArr!, evColType!, r);
                        if (!maybeUs.HasValue) continue;
                        rowEvUs = maybeUs.Value;
                    }
                    var key = DedupKey.Read(batch, r, keyIndices);
                    if (seen.TryGetValue(key, out long existingTs))
                    {
                        bool active = !withinWatermark || !effectiveWmUs.HasValue || existingTs > effectiveWmUs.Value;
                        if (active) continue;
                        seen[key] = checked(rowEvUs + wmDelayUs);
                        emitIndices.Add(r);
                        continue;
                    }
                    if (seen.Count >= maxRows)
                        throw new StateLimitException($"Streaming deduplication exceeded max_state_rows ({maxRows}).");
                    ChargeBytes(key.PayloadBytes + 16L);
                    long storeTs = withinWatermark ? checked(rowEvUs + wmDelayUs) : rowEvUs;
                    seen.Add(key, storeTs);
                    emitIndices.Add(r);
                }

                if (emitIndices.Count > 0)
                {
                    var emitted = BatchViews.Build(batch.Schema, emitIndices.Count,
                        col => ArrowValues.Gather(batch.Column(col), CollectionsMarshal.AsSpan(emitIndices), token));
                    retainedOwners.Add(new BatchOwner(emitted));
                    ChargeBytes(Math.Max(64L, emitOwnership.Add(emitted)));
                }
            }
        }

        long? maxEvUs = getMaxEventTimeUs();
        long? nextWmUs = ComputeNextWatermarkUs(hasWatermark, effectiveWmUs, maxEvUs, wmDelayUs);

        // Evict expired keys before persisting nextStatePath.
        if (trackExpiry && nextWmUs.HasValue && seen.Count > 0)
        {
            long cutoff = nextWmUs.Value;
            var toRemove = new List<DedupKey>();
            foreach (var kv in seen)
            {
                if (kv.Value <= cutoff) toRemove.Add(kv.Key);
            }
            foreach (var k in toRemove) seen.Remove(k);
        }

        // Write next deduplication key state atomically with streaming SHA-256.
        var stateFields = new List<Field>(keyFields.Length + (trackExpiry ? 1 : 0));
        stateFields.AddRange(keyFields);
        if (trackExpiry) stateFields.Add(new Field("__repark_dedup_ts", Int64Type.Default, false));
        var stateSchema = new Schema(stateFields, null);
        var stateRel = new Relation(stateSchema, ct => YieldDedupStateBatches(seen, keyFields, stateSchema, trackExpiry, options.BatchSize, ct));
        var (stateRows, stateSha) = WriteArrowAtomicWithSha256(stateRel, nextStatePath, token);

        // Apply post-dedup stateless operators and write emitPath atomically.
        var emitReplay = new Relation(preDedupSchema, ct => ReplayOwners(retainedOwners, ct));
        Relation finalEmitRel = postAggOps.Length == 0
            ? emitReplay
            : Bind(JsonSerializer.SerializeToElement(WrapPostAggOps(new JsonObject { ["op"] = "partitionInput" }, postAggOps)),
                emptySources, options, null, emitReplay);
        long emitRows = WriteArrowAtomic(finalEmitRel, emitPath, token);

        return new StreamingStateStepResult(maxEvUs, nextWmUs, getPreAggRows(), stateRows, stateSha, emitRows);
    }

    private static long NanosecondsToMicrosFloor(long raw)
    {
        var (q, r) = Math.DivRem(raw, 1_000L);
        return r < 0 ? q - 1L : q;
    }

    private static long NanosecondsToMicrosCeil(long raw)
    {
        var (q, r) = Math.DivRem(raw, 1_000L);
        return r > 0 ? q + 1L : q;
    }

    private static long? ReadEventTimeUs(IArrowArray array, IArrowType colType, int row)
    {
        if (array.IsNull(row)) return null;
        if (colType is TimestampType ts && array is TimestampArray tsArr)
        {
            long raw = tsArr.Values[row];
            return ts.Unit switch
            {
                TimeUnit.Second => checked(raw * 1_000_000L),
                TimeUnit.Millisecond => checked(raw * 1_000L),
                TimeUnit.Microsecond => raw,
                // Round sub-microsecond nanoseconds upward so dedup keys are never evicted while ts_ns > wm_us * 1000 still passes late filtering.
                TimeUnit.Nanosecond => NanosecondsToMicrosCeil(raw),
                _ => throw new NotSupportedException($"Unsupported timestamp unit '{ts.Unit}'.")
            };
        }
        if (colType is Date32Type && array is Date32Array dateArr)
            return checked((long)dateArr.Values[row] * MicrosecondsPerDay);
        throw new ArgumentException($"Unsupported watermark eventTime column type '{colType.Name}'.");
    }

    private static IEnumerable<RecordBatch> YieldDedupStateBatches(
        Dictionary<DedupKey, long> seen,
        Field[] keyFields,
        Schema stateSchema,
        bool trackExpiry,
        int batchSize,
        CancellationToken token)
    {
        if (seen.Count == 0) yield break;
        int chunk = Math.Max(1, batchSize);
        int width = keyFields.Length;
        var colBuffers = new List<object?>[width];
        for (int c = 0; c < width; c++) colBuffers[c] = new List<object?>(Math.Min(chunk, seen.Count));
        var tsBuffer = trackExpiry ? new List<long>(Math.Min(chunk, seen.Count)) : null;

        RecordBatch Flush()
        {
            int count = colBuffers[0].Count;
            var arrays = new IArrowArray[stateSchema.FieldsList.Count];
            for (int c = 0; c < width; c++)
            {
                arrays[c] = ArrowValues.Build(keyFields[c].DataType, colBuffers[c]);
                colBuffers[c].Clear();
            }
            if (trackExpiry)
            {
                var builder = new Int64Array.Builder();
                builder.Reserve(count);
                for (int i = 0; i < count; i++) builder.Append(tsBuffer![i]);
                arrays[width] = builder.Build();
                tsBuffer!.Clear();
            }
            return new RecordBatch(stateSchema, arrays, count);
        }

        int processed = 0;
        foreach (var kv in seen)
        {
            if ((processed++ & 1023) == 0) token.ThrowIfCancellationRequested();
            for (int c = 0; c < width; c++) colBuffers[c].Add(kv.Key[c]);
            tsBuffer?.Add(kv.Value);
            if (colBuffers[0].Count >= chunk)
                yield return Flush();
        }
        if (colBuffers[0].Count > 0)
            yield return Flush();
    }

    private static StreamingStateStepResult ExecuteAlgebraicStep(
        Relation countedPreAgg,
        Schema preAggSchema,
        string[] keys,
        JsonElement[] metrics,
        string? windowCol,
        string outputMode,
        JsonElement[] postAggOps,
        string? prevStatePath,
        string nextStatePath,
        string emitPath,
        bool hasWatermark,
        long wmDelayUs,
        long? effectiveWmUs,
        Func<long?> getMaxEventTimeUs,
        Func<long> getPreAggRows,
        IReadOnlyDictionary<string, string> emptySources,
        EngineOptions options,
        List<BatchOwner> retainedOwners,
        CancellationToken token)
    {
        var partialMetrics = new JsonArray();
        var mergeMetrics = new JsonArray();
        var decimalCasts = new Dictionary<string, (int Precision, int Scale)>(StringComparer.Ordinal);

        for (int i = 0; i < metrics.Length; i++)
        {
            var m = metrics[i];
            string fn = m.GetProperty("fn").GetString() ?? throw new ArgumentException("Missing metric fn.");
            string? colName = m.TryGetProperty("column", out var cEl) && cEl.ValueKind == JsonValueKind.String ? cEl.GetString() : null;
            if (fn == "count")
            {
                var p = new JsonObject { ["fn"] = "count", ["name"] = $"__st_{i}" };
                if (colName is not null) p["column"] = colName;
                partialMetrics.Add(p);
                mergeMetrics.Add(new JsonObject { ["fn"] = "sum", ["column"] = $"__st_{i}", ["name"] = $"__st_{i}" });
            }
            else if (fn == "sum")
            {
                partialMetrics.Add(new JsonObject { ["fn"] = "sum", ["column"] = colName, ["name"] = $"__st_{i}" });
                mergeMetrics.Add(new JsonObject { ["fn"] = "sum", ["column"] = $"__st_{i}", ["name"] = $"__st_{i}" });
                if (colName is not null && preAggSchema.GetFieldByName(colName).DataType is Decimal128Type dec)
                    decimalCasts[$"__st_{i}"] = (Math.Min(38, dec.Precision + 10), dec.Scale);
            }
            else if (fn is "min" or "max")
            {
                partialMetrics.Add(new JsonObject { ["fn"] = fn, ["column"] = colName, ["name"] = $"__st_{i}" });
                mergeMetrics.Add(new JsonObject { ["fn"] = fn, ["column"] = $"__st_{i}", ["name"] = $"__st_{i}" });
            }
            else if (fn == "avg")
            {
                if (colName is null) throw new ArgumentException("avg requires a column name.");
                var colType = preAggSchema.GetFieldByName(colName).DataType;
                if (colType is Int8Type or Int16Type or Int32Type or Int64Type)
                {
                    partialMetrics.Add(new JsonObject
                    {
                        ["fn"] = "sum",
                        ["expr"] = new JsonObject
                        {
                            ["op"] = "cast",
                            ["type"] = "double",
                            ["arg"] = new JsonObject { ["col"] = colName }
                        },
                        ["name"] = $"__st_{i}_sum"
                    });
                }
                else
                {
                    partialMetrics.Add(new JsonObject { ["fn"] = "sum", ["column"] = colName, ["name"] = $"__st_{i}_sum" });
                }
                partialMetrics.Add(new JsonObject { ["fn"] = "count", ["column"] = colName, ["name"] = $"__st_{i}_cnt" });
                mergeMetrics.Add(new JsonObject { ["fn"] = "sum", ["column"] = $"__st_{i}_sum", ["name"] = $"__st_{i}_sum" });
                mergeMetrics.Add(new JsonObject { ["fn"] = "sum", ["column"] = $"__st_{i}_cnt", ["name"] = $"__st_{i}_cnt" });
            }
            else
            {
                throw new ArgumentException($"Unsupported algebraic metric '{fn}'.");
            }
        }

        // Run partial aggregate on incoming batch in C# and retain compact partial batches (or empty if global & 0 rows).
        var keyArray = new JsonArray(keys.Select(k => JsonValue.Create(k)).ToArray());
        var partialPlan = new JsonObject
        {
            ["op"] = "withColumn",
            ["name"] = "__repark_touched",
            ["expr"] = new JsonObject { ["lit"] = 1 },
            ["input"] = new JsonObject
            {
                ["op"] = "aggregate",
                ["input"] = new JsonObject { ["op"] = "partitionInput" },
                ["keys"] = keyArray.DeepClone(),
                ["metrics"] = partialMetrics
            }
        };

        Relation partialRel = Bind(JsonSerializer.SerializeToElement(partialPlan), emptySources, options, null, countedPreAgg);
        var partialOwners = new List<BatchOwner>();
        Schema mergedSchema;
        try
        {
            var partialTracker = new RetainedSize.BatchTracker();
            long partialBytes = 0;
            foreach (var batch in partialRel.Read(token))
            {
                if (batch.Length == 0) { batch.Dispose(); continue; }
                partialBytes += partialTracker.Add(batch);
                if (partialBytes > options.MaxMemoryBytes)
                {
                    batch.Dispose();
                    throw new StateLimitException($"Streaming state step exceeded memory limit ({options.MaxMemoryBytes} bytes).");
                }
                partialOwners.Add(new BatchOwner(batch));
            }
            long incomingRows = getPreAggRows();
            if (keys.Length == 0 && incomingRows == 0)
            {
                // Global aggregate with zero non-late rows must not emit a synthetic touched row.
                foreach (var o in partialOwners) o.Dispose();
                partialOwners.Clear();
            }

            if (prevStatePath is not null)
            {
                var prevSources = new Dictionary<string, string>(StringComparer.Ordinal) { ["__prev"] = prevStatePath };
                var prevRowsBox = new ValueBox<long>(0);
                var prevTagPlan = new JsonObject
                {
                    ["op"] = "withColumn",
                    ["name"] = "__repark_touched",
                    ["expr"] = new JsonObject { ["lit"] = 0 },
                    ["input"] = new JsonObject { ["op"] = "scan", ["name"] = "__prev" }
                };
                var prevRel = Bind(JsonSerializer.SerializeToElement(prevTagPlan), prevSources, options);
                var prevCounted = new Relation(prevRel.Schema, ct => CountRows(prevRel.Read(ct), prevRowsBox));
                var combinedIn = new Relation(partialRel.Schema, ct => ReplayThenConcat(prevCounted, partialOwners, ct));

                var mergeAll = (JsonArray)mergeMetrics.DeepClone();
                mergeAll.Add(new JsonObject { ["fn"] = "max", ["column"] = "__repark_touched", ["name"] = "__repark_touched" });
                JsonNode mergeNode = new JsonObject
                {
                    ["op"] = "aggregate",
                    ["input"] = new JsonObject { ["op"] = "partitionInput" },
                    ["keys"] = keyArray.DeepClone(),
                    ["metrics"] = mergeAll
                };
                var mergeRel = Bind(JsonSerializer.SerializeToElement(mergeNode), emptySources, options, null, combinedIn);
                if (decimalCasts.Count > 0)
                {
                    var projCols = new JsonArray();
                    foreach (var field in mergeRel.Schema.FieldsList)
                    {
                        JsonObject colExpr = new() { ["col"] = field.Name };
                        JsonObject expr = decimalCasts.TryGetValue(field.Name, out var decSpec)
                            ? new JsonObject
                            {
                                ["op"] = "cast",
                                ["type"] = "decimal",
                                ["precision"] = decSpec.Precision,
                                ["scale"] = decSpec.Scale,
                                ["arg"] = colExpr
                            }
                            : colExpr;
                        projCols.Add(new JsonObject { ["name"] = field.Name, ["expr"] = expr });
                    }
                    var castPlan = new JsonObject
                    {
                        ["op"] = "project",
                        ["input"] = new JsonObject { ["op"] = "partitionInput" },
                        ["columns"] = projCols
                    };
                    mergeRel = Bind(JsonSerializer.SerializeToElement(castPlan), emptySources, options, null, mergeRel);
                }
                mergedSchema = mergeRel.Schema;
                var memTracker = new RetainedSize.BatchTracker();
                long retainedBytes = 0;
                foreach (var batch in mergeRel.Read(token))
                {
                    if (batch.Length == 0) { batch.Dispose(); continue; }
                    retainedBytes += memTracker.Add(batch);
                    if (retainedBytes > options.MaxMemoryBytes)
                    {
                        batch.Dispose();
                        throw new StateLimitException($"Streaming state step exceeded memory limit ({options.MaxMemoryBytes} bytes).");
                    }
                    retainedOwners.Add(new BatchOwner(batch));
                }
                if (keys.Length == 0 && incomingRows == 0 && prevRowsBox.Value == 0)
                {
                    foreach (var o in retainedOwners) o.Dispose();
                    retainedOwners.Clear();
                }
            }
            else
            {
                mergedSchema = partialRel.Schema;
                retainedOwners.AddRange(partialOwners);
                partialOwners.Clear();
            }
        }
        finally
        {
            foreach (var o in partialOwners) o.Dispose();
        }

        long? maxEvUs = getMaxEventTimeUs();
        long? nextWmUs = ComputeNextWatermarkUs(hasWatermark, effectiveWmUs, maxEvUs, wmDelayUs);

        // Split retained merged state into nextState (open windows) and emit (closed or touched).
        var mergedReplay = new Relation(mergedSchema, ct => ReplayOwners(retainedOwners, ct));
        var nextStateRel = BuildNextStateRelation(mergedReplay, mergedSchema, windowCol, nextWmUs, emptySources, options);
        var (stateRows, stateSha) = WriteArrowAtomicWithSha256(nextStateRel, nextStatePath, token);

        var emitReplay = new Relation(mergedSchema, ct => ReplayOwners(retainedOwners, ct));
        var emitRaw = BuildEmitRawRelation(emitReplay, mergedSchema, windowCol, nextWmUs, outputMode, emptySources, options);

        // Finalize algebraic partial columns into exact requested output columns.
        var finalCols = new JsonArray();
        foreach (string k in keys)
            finalCols.Add(new JsonObject { ["name"] = k, ["expr"] = new JsonObject { ["col"] = k } });
        for (int i = 0; i < metrics.Length; i++)
        {
            var m = metrics[i];
            string fn = m.GetProperty("fn").GetString()!;
            string outName = m.GetProperty("name").GetString()!;
            if (fn == "count")
            {
                finalCols.Add(new JsonObject
                {
                    ["name"] = outName,
                    ["expr"] = new JsonObject
                    {
                        ["op"] = "cast",
                        ["type"] = "long",
                        ["arg"] = new JsonObject
                        {
                            ["op"] = "coalesce",
                            ["args"] = new JsonArray
                            {
                                new JsonObject { ["col"] = $"__st_{i}" },
                                new JsonObject { ["lit"] = 0L }
                            }
                        }
                    }
                });
            }
            else if (fn == "avg")
            {
                finalCols.Add(new JsonObject
                {
                    ["name"] = outName,
                    ["expr"] = new JsonObject
                    {
                        ["op"] = "if",
                        ["arg"] = new JsonObject
                        {
                            ["op"] = "gt",
                            ["left"] = new JsonObject { ["col"] = $"__st_{i}_cnt" },
                            ["right"] = new JsonObject { ["lit"] = 0L }
                        },
                        ["left"] = new JsonObject
                        {
                            ["op"] = "div",
                            ["left"] = new JsonObject
                            {
                                ["op"] = "cast",
                                ["type"] = "double",
                                ["arg"] = new JsonObject { ["col"] = $"__st_{i}_sum" }
                            },
                            ["right"] = new JsonObject
                            {
                                ["op"] = "cast",
                                ["type"] = "double",
                                ["arg"] = new JsonObject { ["col"] = $"__st_{i}_cnt" }
                            }
                        },
                        ["right"] = new JsonObject
                        {
                            ["op"] = "cast",
                            ["type"] = "double",
                            ["arg"] = new JsonObject { ["lit"] = null }
                        }
                    }
                });
            }
            else
            {
                finalCols.Add(new JsonObject { ["name"] = outName, ["expr"] = new JsonObject { ["col"] = $"__st_{i}" } });
            }
        }
        JsonNode emitPlan = new JsonObject
        {
            ["op"] = "project",
            ["input"] = new JsonObject { ["op"] = "partitionInput" },
            ["columns"] = finalCols
        };
        emitPlan = WrapPostAggOps(emitPlan, postAggOps);
        var emitRel = Bind(JsonSerializer.SerializeToElement(emitPlan), emptySources, options, null, emitRaw);
        long emitRows = WriteArrowAtomic(emitRel, emitPath, token);

        return new StreamingStateStepResult(maxEvUs, nextWmUs, getPreAggRows(), stateRows, stateSha, emitRows);
    }

    private static StreamingStateStepResult ExecuteHolisticStep(
        Relation countedPreAgg,
        string[] keys,
        JsonElement[] metrics,
        string? windowCol,
        string outputMode,
        JsonElement[] postAggOps,
        string? prevStatePath,
        string nextStatePath,
        string emitPath,
        bool hasWatermark,
        long wmDelayUs,
        long? effectiveWmUs,
        Func<long?> getMaxEventTimeUs,
        Func<long> getPreAggRows,
        IReadOnlyDictionary<string, string> emptySources,
        EngineOptions options,
        List<BatchOwner> retainedOwners,
        CancellationToken token)
    {
        var tagIncomingPlan = new JsonObject
        {
            ["op"] = "withColumn",
            ["name"] = "__repark_touched",
            ["expr"] = new JsonObject { ["lit"] = 1 },
            ["input"] = new JsonObject { ["op"] = "partitionInput" }
        };
        var incomingTagged = Bind(JsonSerializer.SerializeToElement(tagIncomingPlan), emptySources, options, null, countedPreAgg);
        Schema combinedSchema = incomingTagged.Schema;
        long combinedRows = 0;

        var memTracker = new RetainedSize.BatchTracker();
        long retainedBytes = 0;
        if (prevStatePath is not null)
        {
            var prevSources = new Dictionary<string, string>(StringComparer.Ordinal) { ["__prev"] = prevStatePath };
            var prevTagPlan = new JsonObject
            {
                ["op"] = "withColumn",
                ["name"] = "__repark_touched",
                ["expr"] = new JsonObject { ["lit"] = 0 },
                ["input"] = new JsonObject { ["op"] = "scan", ["name"] = "__prev" }
            };
            var prevTagged = Bind(JsonSerializer.SerializeToElement(prevTagPlan), prevSources, options);
            foreach (var batch in prevTagged.Read(token))
            {
                if (batch.Length == 0) { batch.Dispose(); continue; }
                retainedBytes += memTracker.Add(batch);
                combinedRows += batch.Length;
                if (retainedBytes > options.MaxMemoryBytes)
                {
                    batch.Dispose();
                    throw new StateLimitException($"Streaming state step exceeded memory limit ({options.MaxMemoryBytes} bytes).");
                }
                if (combinedRows > options.MaxStateRows)
                {
                    batch.Dispose();
                    throw new StateLimitException($"Streaming state step exceeded max_state_rows ({options.MaxStateRows}).");
                }
                retainedOwners.Add(new BatchOwner(batch));
            }
        }
        foreach (var batch in incomingTagged.Read(token))
        {
            if (batch.Length == 0) { batch.Dispose(); continue; }
            retainedBytes += memTracker.Add(batch);
            combinedRows += batch.Length;
            if (retainedBytes > options.MaxMemoryBytes)
            {
                batch.Dispose();
                throw new StateLimitException($"Streaming state step exceeded memory limit ({options.MaxMemoryBytes} bytes).");
            }
            if (combinedRows > options.MaxStateRows)
            {
                batch.Dispose();
                throw new StateLimitException($"Streaming state step exceeded max_state_rows ({options.MaxStateRows}).");
            }
            retainedOwners.Add(new BatchOwner(batch));
        }

        long? maxEvUs = getMaxEventTimeUs();
        long? nextWmUs = ComputeNextWatermarkUs(hasWatermark, effectiveWmUs, maxEvUs, wmDelayUs);

        // Next state = open combined raw rows (without __repark_touched).
        var nextReplay = new Relation(combinedSchema, ct => ReplayOwners(retainedOwners, ct));
        var nextStateRel = BuildNextStateRelation(nextReplay, combinedSchema, windowCol, nextWmUs, emptySources, options);
        var (stateRows, stateSha) = WriteArrowAtomicWithSha256(nextStateRel, nextStatePath, token);

        // Run user aggregate + max(__repark_touched) on combined rows.
        var metricsWithTag = new JsonArray();
        foreach (var m in metrics) metricsWithTag.Add(JsonNode.Parse(m.GetRawText()));
        metricsWithTag.Add(new JsonObject { ["fn"] = "max", ["column"] = "__repark_touched", ["name"] = "__repark_touched" });
        JsonNode aggNode = new JsonObject
        {
            ["op"] = "aggregate",
            ["input"] = new JsonObject { ["op"] = "partitionInput" },
            ["keys"] = new JsonArray(keys.Select(k => JsonValue.Create(k)).ToArray()),
            ["metrics"] = metricsWithTag
        };
        if (combinedRows == 0 && keys.Length == 0)
            aggNode = new JsonObject { ["op"] = "limit", ["input"] = aggNode, ["count"] = 0 };

        var aggReplay = new Relation(combinedSchema, ct => ReplayOwners(retainedOwners, ct));
        var aggRel = Bind(JsonSerializer.SerializeToElement(aggNode), emptySources, options, null, aggReplay);
        var emitRaw = BuildEmitRawRelation(aggRel, aggRel.Schema, windowCol, nextWmUs, outputMode, emptySources, options);

        JsonNode emitPlan = new JsonObject
        {
            ["op"] = "drop",
            ["input"] = new JsonObject { ["op"] = "partitionInput" },
            ["columns"] = new JsonArray { "__repark_touched" }
        };
        emitPlan = WrapPostAggOps(emitPlan, postAggOps);
        var emitRel = Bind(JsonSerializer.SerializeToElement(emitPlan), emptySources, options, null, emitRaw);
        long emitRows = WriteArrowAtomic(emitRel, emitPath, token);

        return new StreamingStateStepResult(maxEvUs, nextWmUs, getPreAggRows(), stateRows, stateSha, emitRows);
    }

    private static long? ComputeNextWatermarkUs(bool hasWatermark, long? effectiveWmUs, long? maxEventTimeUs, long delayUs)
    {
        if (!hasWatermark || !maxEventTimeUs.HasValue) return effectiveWmUs;
        long candidate = checked(maxEventTimeUs.Value - delayUs);
        return effectiveWmUs.HasValue ? Math.Max(effectiveWmUs.Value, candidate) : candidate;
    }

    private static Relation ApplyLateFilter(
        Relation input,
        bool hasWatermark,
        string? windowCol,
        string? wmEventTime,
        long? effectiveWmUs,
        bool filterEventTimeInStep,
        EngineOptions options)
    {
        if (!hasWatermark) return input;
        JsonObject? predicate = null;
        if (windowCol is not null)
        {
            var notNull = new JsonObject { ["op"] = "isnotnull", ["arg"] = new JsonObject { ["col"] = windowCol } };
            if (effectiveWmUs.HasValue)
            {
                var structType = (StructType)input.Schema.GetFieldByName(windowCol).DataType;
                var endType = structType.Fields.First(f => f.Name == "end").DataType;
                predicate = new JsonObject
                {
                    ["op"] = "and",
                    ["left"] = notNull,
                    ["right"] = new JsonObject
                    {
                        ["op"] = "gt",
                        ["left"] = new JsonObject
                        {
                            ["op"] = "getField",
                            ["arg"] = new JsonObject { ["col"] = windowCol },
                            ["field"] = "end"
                        },
                        ["right"] = TimestampLiteralNode(effectiveWmUs.Value, endType)
                    }
                };
            }
            else
            {
                predicate = notNull;
            }
        }
        else if (filterEventTimeInStep && wmEventTime is not null)
        {
            var notNull = new JsonObject { ["op"] = "isnotnull", ["arg"] = new JsonObject { ["col"] = wmEventTime } };
            if (effectiveWmUs.HasValue)
            {
                var fieldType = input.Schema.GetFieldByName(wmEventTime).DataType;
                predicate = new JsonObject
                {
                    ["op"] = "gt",
                    ["left"] = new JsonObject { ["col"] = wmEventTime },
                    ["right"] = TimestampLiteralNode(effectiveWmUs.Value, fieldType)
                };
            }
            else
            {
                predicate = notNull;
            }
        }
        if (predicate is null) return input;
        var filterPlan = new JsonObject
        {
            ["op"] = "filter",
            ["input"] = new JsonObject { ["op"] = "partitionInput" },
            ["predicate"] = predicate
        };
        return Bind(JsonSerializer.SerializeToElement(filterPlan), new Dictionary<string, string>(StringComparer.Ordinal), options, null, input);
    }

    private static Relation BuildNextStateRelation(
        Relation input,
        Schema schema,
        string? windowCol,
        long? nextWmUs,
        IReadOnlyDictionary<string, string> emptySources,
        EngineOptions options)
    {
        JsonNode root = new JsonObject { ["op"] = "partitionInput" };
        if (windowCol is not null && nextWmUs.HasValue)
        {
            var structType = (StructType)schema.GetFieldByName(windowCol).DataType;
            var endType = structType.Fields.First(f => f.Name == "end").DataType;
            root = new JsonObject
            {
                ["op"] = "filter",
                ["input"] = root,
                ["predicate"] = new JsonObject
                {
                    ["op"] = "gt",
                    ["left"] = new JsonObject
                    {
                        ["op"] = "getField",
                        ["arg"] = new JsonObject { ["col"] = windowCol },
                        ["field"] = "end"
                    },
                    ["right"] = TimestampLiteralNode(nextWmUs.Value, endType)
                }
            };
        }
        root = new JsonObject
        {
            ["op"] = "drop",
            ["input"] = root,
            ["columns"] = new JsonArray { "__repark_touched" }
        };
        return Bind(JsonSerializer.SerializeToElement(root), emptySources, options, null, input);
    }

    private static Relation BuildEmitRawRelation(
        Relation input,
        Schema schema,
        string? windowCol,
        long? nextWmUs,
        string outputMode,
        IReadOnlyDictionary<string, string> emptySources,
        EngineOptions options)
    {
        JsonObject predicate;
        if (outputMode == "append")
        {
            if (windowCol is not null && nextWmUs.HasValue)
            {
                var structType = (StructType)schema.GetFieldByName(windowCol).DataType;
                var endType = structType.Fields.First(f => f.Name == "end").DataType;
                predicate = new JsonObject
                {
                    ["op"] = "le",
                    ["left"] = new JsonObject
                    {
                        ["op"] = "getField",
                        ["arg"] = new JsonObject { ["col"] = windowCol },
                        ["field"] = "end"
                    },
                    ["right"] = TimestampLiteralNode(nextWmUs.Value, endType)
                };
            }
            else
            {
                predicate = new JsonObject { ["lit"] = false };
            }
        }
        else
        {
            predicate = new JsonObject
            {
                ["op"] = "eq",
                ["left"] = new JsonObject { ["col"] = "__repark_touched" },
                ["right"] = new JsonObject { ["lit"] = 1 }
            };
        }
        var plan = new JsonObject
        {
            ["op"] = "filter",
            ["input"] = new JsonObject { ["op"] = "partitionInput" },
            ["predicate"] = predicate
        };
        return Bind(JsonSerializer.SerializeToElement(plan), emptySources, options, null, input);
    }

    private static JsonNode WrapPostAggOps(JsonNode input, JsonElement[] postAggOps)
    {
        JsonNode current = input;
        foreach (var op in postAggOps)
        {
            var copy = JsonNode.Parse(op.GetRawText())?.AsObject()
                ?? throw new ArgumentException("Post-aggregate operator must be a JSON object.");
            copy["input"] = current;
            current = copy;
        }
        return current;
    }

    private static JsonObject TimestampLiteralNode(long micros, IArrowType fieldType)
    {
        if (fieldType is Date32Type)
        {
            long days = micros >= 0 ? micros / MicrosecondsPerDay : (micros - MicrosecondsPerDay + 1) / MicrosecondsPerDay;
            return new JsonObject
            {
                ["lit"] = new JsonObject
                {
                    ["type"] = "date32",
                    ["days"] = checked((int)days)
                }
            };
        }
        if (fieldType is TimestampType ts)
        {
            return new JsonObject
            {
                ["lit"] = new JsonObject
                {
                    ["type"] = "timestamp",
                    ["unit"] = "us",
                    ["timezone"] = ts.Timezone ?? "",
                    ["value"] = micros
                }
            };
        }
        throw new ArgumentException($"Unsupported eventTime type for watermark filter: '{fieldType.Name}'.");
    }

    private static long? ComputeMaxEventTimeUs(Relation relation, string eventTimeCol, CancellationToken token)
    {
        int colIdx = relation.Schema.GetFieldIndex(eventTimeCol, StringComparer.Ordinal);
        if (colIdx < 0)
            throw new ArgumentException($"Watermark event-time column '{eventTimeCol}' not found.");
        var colType = relation.Schema[colIdx].DataType;
        long? maxUs = null;
        foreach (var batch in relation.Read(token))
        {
            using (batch)
                UpdateMaxEventTimeUs(batch.Column(colIdx), colType, ref maxUs);
        }
        return maxUs;
    }

    private static IEnumerable<RecordBatch> ObserveEventTime(
        IEnumerable<RecordBatch> source, int colIdx, IArrowType colType, ValueBox<long?> maxUs)
    {
        foreach (var batch in source)
        {
            long? current = maxUs.Value;
            UpdateMaxEventTimeUs(batch.Column(colIdx), colType, ref current);
            maxUs.Value = current;
            yield return batch;
        }
    }

    private static void UpdateMaxEventTimeUs(IArrowArray array, IArrowType colType, ref long? maxUs)
    {
        if (array.Length == 0 || array.NullCount == array.Length) return;
        if (colType is TimestampType ts && array is TimestampArray tsArr)
        {
            var values = tsArr.Values;
            bool hasNulls = tsArr.NullCount != 0;
            for (int i = 0; i < tsArr.Length; i++)
            {
                if (hasNulls && tsArr.IsNull(i)) continue;
                long raw = values[i];
                long us = ts.Unit switch
                {
                    TimeUnit.Second => checked(raw * 1_000_000L),
                    TimeUnit.Millisecond => checked(raw * 1_000L),
                    TimeUnit.Microsecond => raw,
                    TimeUnit.Nanosecond => NanosecondsToMicrosFloor(raw),
                    _ => throw new NotSupportedException($"Unsupported timestamp unit '{ts.Unit}'.")
                };
                if (!maxUs.HasValue || us > maxUs.Value) maxUs = us;
            }
            return;
        }
        if (colType is Date32Type && array is Date32Array dateArr)
        {
            var values = dateArr.Values;
            bool hasNulls = dateArr.NullCount != 0;
            for (int i = 0; i < dateArr.Length; i++)
            {
                if (hasNulls && dateArr.IsNull(i)) continue;
                long us = checked((long)values[i] * MicrosecondsPerDay);
                if (!maxUs.HasValue || us > maxUs.Value) maxUs = us;
            }
            return;
        }
        throw new ArgumentException($"Unsupported watermark eventTime column type '{colType.Name}'.");
    }

    private static IEnumerable<RecordBatch> CountRows(IEnumerable<RecordBatch> source, ValueBox<long> totalRows)
    {
        foreach (var batch in source)
        {
            totalRows.Value += batch.Length;
            yield return batch;
        }
    }

    private static IEnumerable<RecordBatch> ReplayOwners(List<BatchOwner> owners, CancellationToken token)
    {
        foreach (var owner in owners)
        {
            token.ThrowIfCancellationRequested();
            yield return owner.Slice(0, owner.Batch.Length);
        }
    }

    private static IEnumerable<RecordBatch> ReplayThenConcat(Relation first, List<BatchOwner> second, CancellationToken token)
    {
        foreach (var batch in first.Read(token))
        {
            token.ThrowIfCancellationRequested();
            yield return batch;
        }
        foreach (var owner in second)
        {
            token.ThrowIfCancellationRequested();
            yield return owner.Slice(0, owner.Batch.Length);
        }
    }

    private static (long Rows, string Sha256) WriteArrowAtomicWithSha256(Relation relation, string targetPath, CancellationToken token)
    {
        string fullTarget = Path.GetFullPath(targetPath);
        string dir = Path.GetDirectoryName(fullTarget) ?? throw new ArgumentException("Invalid target path.");
        Directory.CreateDirectory(dir);
        string scratch = Path.Combine(dir, $".repark-pending-{Guid.NewGuid():N}");
        long rows = 0;
        string shaHex;
        try
        {
            using (var file = new FileStream(scratch, FileMode.CreateNew, FileAccess.Write, FileShare.None, 65536))
            using (var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256))
            using (var hashing = new HashingWriteStream(file, hasher))
            using (var writer = new ArrowStreamWriter(hashing, relation.Schema, leaveOpen: true))
            {
                writer.WriteStart();
                foreach (var batch in relation.Read(token))
                {
                    using (batch)
                    {
                        writer.WriteRecordBatch(batch);
                        rows += batch.Length;
                    }
                }
                writer.WriteEnd();
                hashing.Flush();
                file.Flush(flushToDisk: true);
                shaHex = Convert.ToHexStringLower(hasher.GetCurrentHash());
            }
            File.Move(scratch, fullTarget, overwrite: true);
            return (rows, shaHex);
        }
        catch
        {
            try { if (File.Exists(scratch)) File.Delete(scratch); } catch { }
            throw;
        }
    }

    private static long WriteArrowAtomic(Relation relation, string targetPath, CancellationToken token)
    {
        string fullTarget = Path.GetFullPath(targetPath);
        string dir = Path.GetDirectoryName(fullTarget) ?? throw new ArgumentException("Invalid target path.");
        Directory.CreateDirectory(dir);
        string scratch = Path.Combine(dir, $".repark-pending-{Guid.NewGuid():N}");
        long rows = 0;
        try
        {
            using (var file = new FileStream(scratch, FileMode.CreateNew, FileAccess.Write, FileShare.None, 65536))
            using (var writer = new ArrowStreamWriter(file, relation.Schema, leaveOpen: true))
            {
                writer.WriteStart();
                foreach (var batch in relation.Read(token))
                {
                    using (batch)
                    {
                        writer.WriteRecordBatch(batch);
                        rows += batch.Length;
                    }
                }
                writer.WriteEnd();
                file.Flush(flushToDisk: false);
            }
            File.Move(scratch, fullTarget, overwrite: true);
            return rows;
        }
        catch
        {
            try { if (File.Exists(scratch)) File.Delete(scratch); } catch { }
            throw;
        }
    }

    private sealed class HashingWriteStream(Stream inner, IncrementalHash hash) : Stream
    {
        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override void Flush() => inner.Flush();
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count)
        {
            hash.AppendData(buffer, offset, count);
            inner.Write(buffer, offset, count);
        }
        public override void Write(ReadOnlySpan<byte> buffer)
        {
            hash.AppendData(buffer);
            inner.Write(buffer);
        }
        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            hash.AppendData(buffer, offset, count);
            return inner.WriteAsync(buffer, offset, count, cancellationToken);
        }
        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            hash.AppendData(buffer.Span);
            return inner.WriteAsync(buffer, cancellationToken);
        }
    }
}
