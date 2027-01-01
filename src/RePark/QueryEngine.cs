using System.Buffers;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using RePark.Iceberg;

namespace RePark;

public sealed record EngineOptions(int BatchSize = 8192, int MaxStateRows = 1_000_000,
    long MaxMemoryBytes = 268_435_456, string? SpillDirectory = null, long MaxSpillBytes = 1_073_741_824)
{
    /// <summary>Collect pull-based operator metrics for the completion callback.</summary>
    public bool ProfileOperators { get; init; }

    /// <summary>Maximum concurrent Parquet readers per eligible local scan. One preserves serial execution.</summary>
    public int ParquetParallelism { get; init; } = 1;

    /// <summary>Automatic costing applies only to inner equijoins.</summary>
    public JoinStrategy JoinStrategy { get; init; } = JoinStrategy.Auto;

    /// <summary>Keep bounded groups in memory ahead of spill-enabled ordered reduction.</summary>
    public bool AdaptiveAggregation { get; init; } = true;

    /// <summary>Order eligible inner equijoins by estimated build cost and key availability.</summary>
    public bool ReorderJoins { get; init; } = true;

    /// <summary>Reject definite misses in eligible join chains and before spilling probe partitions.</summary>
    public bool RuntimeJoinFilters { get; init; } = true;

    /// <summary>Gather and replay eligible spilled join partitions as Arrow batches.</summary>
    public bool ArrowJoinSpill { get; init; } = true;

    /// <summary>Combine eligible aggregate inputs before external reduction.</summary>
    public bool PartialAggregation { get; init; } = true;

    /// <summary>Fuse eligible grouped counts over distinct keys into a single ordered reduction.</summary>
    public bool FuseDistinctCount { get; init; } = true;

    /// <summary>Evaluate eligible decimal arithmetic directly over Arrow buffers.</summary>
    public bool BatchDecimalExpressions { get; init; } = true;

    /// <summary>Cache eligible short string keys during adaptive grouping.</summary>
    public bool CompactStringGroups { get; init; } = true;

    /// <summary>Maximum workers per eligible compute operator, independent of Parquet readers.</summary>
    public int ExecutionParallelism { get; init; } = 1;

    /// <summary>Use typed masks for supported date, decimal and string filters.</summary>
    public bool BatchPredicates { get; init; } = true;

    /// <summary>Fuse eligible filtered exact reductions and grouped aggregates.</summary>
    public bool FuseFilteredAggregate { get; init; } = true;

    /// <summary>Split distinct pair counts at proven Parquet range boundaries.</summary>
    public bool RangeDistinctCount { get; init; } = true;

    /// <summary>Reduce resident sorted integer pairs without an intermediate Arrow batch.</summary>
    public bool DirectPairReduction { get; init; } = true;

    /// <summary>Use proven unique keys to bound rows in inner join chains.</summary>
    public bool UniqueJoinBounds { get; init; } = true;

    /// <summary>Count distinct values directly within verified ordered key runs.</summary>
    public bool ClusteredDistinctCount { get; init; } = true;

    /// <summary>Decline decoded prefixes with low estimated scan coverage.</summary>
    public bool AdaptiveParquetPages { get; init; } = true;

    /// <summary>Probe large integer join indexes with bounded parallel workers.</summary>
    public bool ParallelJoinProbe { get; init; } = true;

    /// <summary>Share eligible numeric reductions and count right-side matches directly in grouped left joins.</summary>
    public bool FuseMultiAggregate { get; init; } = true;

    /// <summary>Retain a bounded prefix of repeated fixed-width Parquet projections.</summary>
    public bool ReuseParquetPages { get; init; } = true;
    /// <summary>Use 64 KiB native read-ahead buffers for enlarged local parallel Parquet pulls.</summary>
    public bool BufferParquetInput { get; init; }
    internal WorkerParquetPages? WorkerPages { get; init; }
    internal IcebergRemoteCache? RemoteCache { get; init; }
    internal IcebergExecutionContextScope? ExecutionRemoteScope { get; init; }

    /// <summary>Use a bounded lookup table for sparse integer join probes.</summary>
    public bool SparseJoinProbe { get; init; } = true;

    /// <summary>Replay eligible integer-only inner join builds as a unique set or per-key match counts.</summary>
    public bool CompactJoinReplay { get; init; } = true;

    /// <summary>Reuse completed Parquet predicate selections within one query.</summary>
    public bool ReuseParquetFilters { get; init; } = true;

    /// <summary>Reduce sorted integer pairs in typed batches.</summary>
    public bool TypedDistinctCount { get; init; } = true;

    /// <summary>Apply eligible exact count predicates before materializing key-only distinct groups.</summary>
    public bool FilterDistinctCount { get; init; } = true;

    /// <summary>Sort within ordered groups in integer pair runs.</summary>
    public bool ClusteredPairSort { get; init; } = true;

    /// <summary>Use compact membership for proven unique integer join keys.</summary>
    public bool CompactKeyJoin { get; init; } = true;

    /// <summary>Narrow representable Int64 columns in temporary integer pair runs.</summary>
    public bool NarrowPairSpill { get; init; } = true;

    /// <summary>Use SIMD for eligible integer join probes.</summary>
    public bool VectorizedJoinProbe { get; init; } = true;

    /// <summary>Drop filter-only fields after their last use.</summary>
    public bool NarrowFilterOutput { get; init; } = true;

    /// <summary>Decode payload values after selective, total Parquet predicates.</summary>
    public bool LateParquetMaterialization { get; init; } = true;

    /// <summary>Probe eligible integer equijoins in batches.</summary>
    public bool BatchJoinProbe { get; init; } = true;

    /// <summary>Derive necessary input filters from supported inner join predicates.</summary>
    public bool JoinPredicatePushdown { get; init; } = true;

    public EngineOptions(int batchSize, int maxStateRows) : this(batchSize, maxStateRows, 268_435_456) { }
    public void Deconstruct(out int batchSize, out int maxStateRows) =>
        (batchSize, maxStateRows) = (BatchSize, MaxStateRows);
}

/// <summary>The schema is available before execution. The consumer owns each yielded batch.</summary>
public sealed record Relation(Schema Schema, Func<CancellationToken, IEnumerable<RecordBatch>> Read)
{
    // Only an exhaustive fused reducer may consume unsliced native batches.
    internal Func<CancellationToken, IEnumerable<RecordBatch>>? ReadGrouped { get; init; }
    internal Func<CancellationToken, RelationEstimate?>? Estimate { get; init; }
    // A proof from grouping, never inferred from cardinality or sampled data.
    internal int? UniqueKey { get; init; }
    // Each relation must be drained before requesting the next range. The
    // iterator owns the pinned file, and ranges are strictly ordered by key.
    internal Func<int, CancellationToken, IEnumerable<Relation>>? KeyRanges { get; init; }
    internal JoinChainFilter? ChainFilter { get; init; }
    internal Func<PayloadProbe, CancellationToken, IEnumerable<RecordBatch>>? ReadPayload { get; init; }
    internal Func<ProbeSelection, CancellationToken, IEnumerable<RecordBatch>>? ReadProbe { get; init; }
    internal RelationalOps.LeftCountSource? LeftCount { get; init; }
    internal RelationalOps.DistinctCountPlan? DistinctCount { get; init; }
    internal bool IsLeftJoinCount { get; init; }
    internal bool IsFilteredDistinctCount { get; init; }
    internal Func<CancellationToken, JoinDecision>? PredictJoin { get; init; }
    internal IReadOnlyList<Func<CancellationToken, JoinExplanation>> JoinPlans { get; init; } = [];

    // A subset can still retain whole input buffers, even if only one row survives.
    internal Relation WithSubsetEstimate(Relation input, string source, long? limit = null)
    {
        if (input.Estimate is not { } estimate) return this;
        return this with { Estimate = EstimateSubset };

        RelationEstimate? EstimateSubset(CancellationToken token)
        {
            if (estimate(token) is not { } original) return null;
            long rows = Math.Min(original.Rows, limit ?? long.MaxValue);
            return new(rows, original.Bytes, rows == 0 || (limit.HasValue && original.ExactRows), source);
        }
    }

    /// <summary>Evaluate eligible build choices in physical plan order without reading data pages.</summary>
    public IReadOnlyList<JoinDecision> ExplainJoins(CancellationToken token = default) =>
        ExplainJoinPlan(token).Decisions;

    public JoinExplanation ExplainJoinPlan(CancellationToken token = default)
    {
        var plans = JoinPlans.Select(predict => predict(token)).ToArray();
        return new(plans.SelectMany(p => p.Decisions).ToArray(), plans.SelectMany(p => p.Orders).ToArray());
    }

    /// <summary>Materialize a typed zero-row batch for consumers that require one.</summary>
    public RecordBatch EmptyBatch() => new(Schema,
        Schema.FieldsList.Select(field => ArrowValues.Build(field.DataType, [])), 0);
}

public static partial class QueryEngine
{
    public static Relation Bind(JsonElement plan, IReadOnlyDictionary<string, string> sources, EngineOptions options) =>
        Bind(plan, sources, options, null);

    public static Relation Bind(JsonElement plan, IReadOnlyDictionary<string, string> sources, EngineOptions options,
        Action<QueryMetrics>? onCompleted) =>
        Bind(plan, sources, options, onCompleted, null);

    internal static Relation Bind(JsonElement plan, IReadOnlyDictionary<string, string> sources, EngineOptions options,
        Action<QueryMetrics>? onCompleted, Relation? partitionInput)
    {
        ArgumentNullException.ThrowIfNull(sources);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.ExecutionParallelism);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(options.ExecutionParallelism, 8);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.ParquetParallelism);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(options.ParquetParallelism, 8);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxStateRows);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxSpillBytes);
        if (options.SpillDirectory is not null) ArgumentException.ThrowIfNullOrWhiteSpace(options.SpillDirectory);
        if (!Enum.IsDefined(options.JoinStrategy)) throw new ArgumentOutOfRangeException(nameof(options.JoinStrategy));
        var joins = new List<Func<CancellationToken, JoinExplanation>>();
        var icebergDeletes = new IcebergDeletePlan();
        var reuse = options.ReuseParquetFilters || options.ReuseParquetPages ? new ParquetReusePlan() : null;
        int operatorId = 0;
        Func<Relation, string, Relation>? stage = options.ProfileOperators
            ? (input, name) => OperatorProfiler.Wrap(input, operatorId++, name) : null;
        HashSet<string>? referencedVirtuals = null;
        bool virtualsScanned = false;
        Func<HashSet<string>?> getVirtuals = () =>
        {
            if (!virtualsScanned)
            {
                virtualsScanned = true;
                referencedVirtuals = NativeIcebergScan.CollectReferencedVirtualColumns(plan);
            }
            return referencedVirtuals;
        };
        var bound = BindNode(plan);
        bool hasVirtual = false;
        for (int i = 0; i < bound.Schema.FieldsList.Count; i++)
            if (NativeIcebergScan.IsVirtualField(bound.Schema[i])) { hasVirtual = true; break; }
        if (hasVirtual)
        {
            var visibleFields = new List<Field>(bound.Schema.FieldsList.Count);
            var visibleOrdinals = new List<int>(bound.Schema.FieldsList.Count);
            for (int i = 0; i < bound.Schema.FieldsList.Count; i++)
                if (!NativeIcebergScan.IsVirtualField(bound.Schema[i]))
                { visibleFields.Add(bound.Schema[i]); visibleOrdinals.Add(i); }
            bound = ProjectColumns(bound, visibleFields, visibleOrdinals.ToArray());
        }
        var executable = icebergDeletes.HasDeletes ? new Relation(bound.Schema, ReadWithIcebergDeletes) : bound;
        return new Relation(bound.Schema, token => QueryResources.Execute(executable, options, token, onCompleted))
        {
            JoinPlans = joins
        };

        IEnumerable<RecordBatch> ReadWithIcebergDeletes(CancellationToken token)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Iceberg deletes");
            resources.IcebergDeletes = icebergDeletes.Load(options, memory, token);
            try
            {
                foreach (var batch in bound.Read(token)) yield return batch;
            }
            finally { resources.IcebergDeletes = null; }
        }

        Relation BindNode(JsonElement node)
        {
            var op = node.GetProperty("op").GetString() ?? throw new ArgumentException("Missing operator.");
            if (op == "pipelineSelect") return BindNode(LowerPipelineSelect(node));
            int id = options.ProfileOperators ? operatorId++ : 0;
            var result = BindOperator(node, op, out string name);
            if (result.IsLeftJoinCount) name = "leftJoinCount";
            if (result.IsFilteredDistinctCount) name = "filteredDistinctCount";
            return options.ProfileOperators ? OperatorProfiler.Wrap(result, id, name) : result;
        }

        Relation BindOperator(JsonElement node, string op, out string name)
        {
            name = op;
            if (op == "aggregate" && RelationalOps.TryBindDistinctCount(node, BindNode, options) is { } distinctCount)
            {
                name = "distinctCount";
                return distinctCount;
            }
            if (op is "parquet" or "snapshot" or "filter" or "project" or "aggregate" &&
                BindScanPipeline(node, sources, options, icebergDeletes, reuse: reuse, stage: stage,
                    getExtraVirtuals: getVirtuals) is { } scan)
            {
                name = "scanPipeline";
                return scan;
            }
            if (op is "project" or "aggregate" &&
                BindExistencePipeline(node, BindNode, sources, options, icebergDeletes) is { } existence)
            {
                name = "existencePipeline";
                return existence;
            }
            if (op == "aggregate" && options.JoinPredicatePushdown && options.SpillDirectory is null &&
                BindFilteredParquetAggregate(node, sources, options, joins) is { } groupedJoin)
            {
                name = "filteredJoinAggregate";
                return groupedJoin;
            }
            if (op == "filter" && options.JoinPredicatePushdown &&
                BindFilteredJoin(node, BindNode, options, joins) is { } filtered)
            {
                name = "filteredJoin";
                return filtered;
            }
            if (op == "join")
            {
                if (JoinSequence.TryBind(node, BindNode, options, joins) is { } chain)
                {
                    name = "joinChain";
                    return chain;
                }
                var relation = RelationalOps.Join(node, BindNode, options);
                if (relation.PredictJoin is { } predict) joins.Add(ct => new([predict(ct)], []));
                return relation;
            }
            return op switch
            {
                "partitionInput" when partitionInput is not null => partitionInput,
                "oneRow" => OneRow(),
                "range" => BindRange(node),
                "inlineArrow" => BindInlineArrow(node),
                "renameColumns" => RenameColumns(BindNode(node.GetProperty("input")), node.GetProperty("names")),
                "sqlSelect" => QualifiedJoinBinder.Bind(node, BindNode, options),
                "iceberg" => NativeIcebergScan.Bind(node, sources, options, extraVirtuals: getVirtuals()),
                "scan" => Scan(node.GetProperty("name").GetString(), sources, options.BatchSize, node),
                "project" => Project(BindNode(node.GetProperty("input")), node.GetProperty("columns"), options),
                "withColumn" => WithColumn(BindNode(node.GetProperty("input")), node, options),
                "drop" => Drop(BindNode(node.GetProperty("input")), node.GetProperty("columns")),
                "distinct" => RelationalOps.Distinct(BindNode(node.GetProperty("input")), options),
                "correlatedFilter" => BindCorrelatedFilter(node, BindNode, options),
                "filter" => Filter(BindNode(node.GetProperty("input")), node.GetProperty("predicate"), options),
                "limit" => BindLimit(node),
                "slice" => BindSlice(node),
                "withRowIndex" => BindWithRowIndex(node),
                "withWatermark" => BindWatermark(node, BindNode(node.GetProperty("input"))),
                "streamingDeduplicate" => BindStreamingDeduplicate(node, BindNode(node.GetProperty("input"))),
                "aggregate" or "maskedAggregate" or "sort" or "union" or "intersect" or "except" => RelationalOps.Bind(node, BindNode, options),
                _ => throw new NotSupportedException($"Unknown plan operator '{op}'.")
            };
        }

        Relation BindWatermark(JsonElement node, Relation input)
        {
            string eventTime = node.GetProperty("eventTime").GetString() ?? throw new ArgumentException("withWatermark requires eventTime column name.");
            long delayUs = node.GetProperty("delayThresholdUs").GetInt64();
            if (delayUs < 0) throw new ArgumentException("withWatermark delayThreshold must be nonnegative.");
            int colIdx = input.Schema.GetFieldIndex(eventTime, StringComparer.Ordinal);
            if (colIdx < 0) throw new ArgumentException($"Unknown eventTime column '{eventTime}' for withWatermark.");
            var fieldType = input.Schema[colIdx].DataType;
            if (fieldType is not (Apache.Arrow.Types.TimestampType or Apache.Arrow.Types.Date32Type))
                throw new ArgumentException($"withWatermark eventTime column '{eventTime}' must be a timestamp or date, got '{fieldType.Name}'.");
            return input;
        }

        Relation BindStreamingDeduplicate(JsonElement node, Relation input)
        {
            var keyCols = node.GetProperty("keys").EnumerateArray()
                .Select(e => e.GetString() ?? throw new ArgumentException("streamingDeduplicate key name cannot be null."))
                .ToArray();
            if (keyCols.Length == 0)
            {
                foreach (var field in input.Schema.FieldsList)
                    if (!ArrowValues.IsKeySupported(field.DataType))
                        throw new NotSupportedException($"Unsupported deduplication key type '{field.DataType.Name}' on column '{field.Name}'.");
            }
            else
            {
                foreach (string key in keyCols)
                {
                    int idx = input.Schema.GetFieldIndex(key, StringComparer.Ordinal);
                    if (idx < 0) throw new ArgumentException($"Unknown deduplication column '{key}'.");
                    if (!ArrowValues.IsKeySupported(input.Schema[idx].DataType))
                        throw new NotSupportedException($"Unsupported deduplication key type '{input.Schema[idx].DataType.Name}' on column '{key}'.");
                }
            }
            return new Relation(input.Schema, _ =>
                throw new InvalidOperationException("streamingDeduplicate must execute via ExecuteStreamingStateStep."));
        }

        Relation BindLimit(JsonElement node) =>
            BindLimitCore(node.GetProperty("input"), node.GetProperty("count").GetInt64());

        Relation BindLimitCore(JsonElement input, long count)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(count);
            if (count == 0 && NativeIcebergScan.ContainsScan(input))
            {
                var schema = BindNode(input).Schema;
                return new Relation(schema, token => NativeIcebergScan.ValidateEmpty(input, sources, options, token));
            }
            if (input.GetProperty("op").GetString() == "sort")
            {
                if (options.SpillDirectory is not null)
                    return RelationalOps.SpillingTopK(input, BindNode, count, options);
                if (count <= options.MaxStateRows)
                    return RelationalOps.TopK(input, BindNode, (int)count, options);
            }
            return Limit(BindNode(input), count);
        }

        Relation BindSlice(JsonElement node)
        {
            long offset = node.GetProperty("offset").GetInt64();
            ArgumentOutOfRangeException.ThrowIfNegative(offset);
            long? length = null;
            if (node.TryGetProperty("length", out var lenProp) && lenProp.ValueKind != JsonValueKind.Null)
            {
                long parsed = lenProp.GetInt64();
                ArgumentOutOfRangeException.ThrowIfNegative(parsed);
                length = parsed;
            }
            var input = node.GetProperty("input");
            if (length == 0) return BindLimitCore(input, 0);
            if (offset == 0) return length is long count ? BindLimitCore(input, count) : BindNode(input);
            return Slice(BindNode(input), offset, length);
        }

        Relation BindWithRowIndex(JsonElement node)
        {
            string colName = node.GetProperty("name").GetString() ?? "";
            if (string.IsNullOrEmpty(colName))
                throw new ArgumentException("Expected a nonempty row index column name.");
            long offset = node.TryGetProperty("offset", out var offProp) && offProp.ValueKind != JsonValueKind.Null
                ? offProp.GetInt64()
                : 0L;
            return WithRowIndex(BindNode(node.GetProperty("input")), colName, offset);
        }

        Relation BindRange(JsonElement node)
        {
            long start = node.TryGetProperty("start", out var s) ? s.GetInt64() : 0L;
            long end = node.GetProperty("end").GetInt64();
            long step = node.TryGetProperty("step", out var st) ? st.GetInt64() : 1L;
            if (step == 0) throw new ArgumentException("Range step must be nonzero.");
            long count = 0;
            if ((step > 0 && start < end) || (step < 0 && start > end))
            {
                Int128 diff = step > 0 ? (Int128)end - start - 1 : (Int128)start - end - 1;
                Int128 absStep = step > 0 ? step : -(Int128)step;
                Int128 total = diff / absStep + 1;
                if (total > 10_000_000) throw new StateLimitException("Range row count exceeds the 10,000,000 row limit.");
                count = (long)total;
            }
            var schema = new Schema([new Field("id", Apache.Arrow.Types.Int64Type.Default, false)], null);
            int batchSize = options.BatchSize;
            return new Relation(schema, ReadRange);

            IEnumerable<RecordBatch> ReadRange(CancellationToken token)
            {
                long produced = 0;
                long cur = start;
                while (produced < count)
                {
                    token.ThrowIfCancellationRequested();
                    int len = (int)Math.Min(batchSize, count - produced);
                    var builder = new Int64Array.Builder().Reserve(len);
                    for (int i = 0; i < len; i++)
                    {
                        builder.Append(cur);
                        cur = unchecked(cur + step);
                    }
                    produced += len;
                    yield return new RecordBatch(schema, [builder.Build()], len);
                }
            }
        }

        Relation BindInlineArrow(JsonElement node)
        {
            string b64 = node.GetProperty("base64").GetString() ?? throw new ArgumentException("Expected base64 Arrow IPC payload.");
            if (b64.Length > (6 << 20)) throw new StateLimitException("Inline Arrow payload exceeds limit.");
            byte[] payload = Convert.FromBase64String(b64);
            if (payload.Length > (4 << 20)) throw new StateLimitException("Inline Arrow payload exceeds 4 MiB limit.");
            Schema schema;
            using (var probeStream = new MemoryStream(payload, writable: false))
            using (var probeReader = new ArrowStreamReader(probeStream))
                schema = probeReader.Schema;
            return new Relation(schema, ReadInline);

            IEnumerable<RecordBatch> ReadInline(CancellationToken token)
            {
                using var stream = new MemoryStream(payload, writable: false);
                using var reader = new ArrowStreamReader(stream);
                while (true)
                {
                    token.ThrowIfCancellationRequested();
                    var batch = reader.ReadNextRecordBatch();
                    if (batch is null) yield break;
                    yield return batch;
                }
            }
        }
    }

    // A source-free SELECT uses the ordinary projection and aggregate
    // operators, including their type inference and error behavior.
    private static Relation OneRow()
    {
        var schema = new Schema([], null);
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            yield return new RecordBatch(schema, [], 1);
        }
    }

    private static Relation Scan(string? name, IReadOnlyDictionary<string, string> sources, int batchSize,
        JsonElement? stage = null)
    {
        if (string.IsNullOrEmpty(name) || !sources.TryGetValue(name, out string? source))
            throw new ArgumentException($"Unknown table '{name}'.");
        var path = Path.GetFullPath(source);
        using var schemaReader = Open(path);
        var schema = schemaReader.Schema;
        ValidateArrowInput(schema, allowNested: true);
        var relation = new Relation(schema, Read);
        // Private Python stages record the row count while writing IPC. Other IPC
        // streams lack a footer and remain unknown. Never decode inputs for costing.
        if (stage is not { } node || !node.TryGetProperty("stagedRows", out var rows) ||
            !node.TryGetProperty("stagedBytes", out var size))
            return relation;
        long count = rows.GetInt64(), bytes = size.GetInt64();
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        return relation with { Estimate = Estimate };

        RelationEstimate? Estimate(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            return new FileInfo(path).Length == bytes ? new(count, bytes, true, "staged-ipc") : null;
        }

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            using var reader = Open(path);
            // A direct CLI caller may replace the source after binding.
            if (!SchemaMatches(schema, reader.Schema)) throw new InvalidDataException($"Schema of '{name}' changed after binding.");
            foreach (var batch in ReadArrowBatches(reader, batchSize, token, isPipe: false)) yield return batch;
        }
    }

    private static IEnumerable<RecordBatch> ReadArrowBatches(ArrowStreamReader reader, int batchSize,
        CancellationToken token, bool isPipe)
    {
        QueryResources.Current.RecordArrowScan();
        while (true)
        {
            token.ThrowIfCancellationRequested();
            // A pipe can block indefinitely waiting for the producer. Local
            // sequential files are synchronous and already check between batches.
            var next = isPipe
                ? reader.ReadNextRecordBatchAsync(token).GetAwaiter().GetResult()
                : reader.ReadNextRecordBatch();
            if (next is null) yield break;
            QueryResources.Current.RecordArrowRead(next.Length);
            if (next.Length <= batchSize)
            {
                yield return next;
                continue;
            }

            using var owner = new BatchOwner(next);
            for (int offset = 0; offset < next.Length;)
            {
                token.ThrowIfCancellationRequested();
                int size = Math.Min(batchSize, next.Length - offset);
                yield return owner.Slice(offset, size);
                offset += size;
            }
        }
    }

    private static void ValidateArrowInput(Schema schema, bool allowNested = false)
    {
        EnsureUnique(schema.FieldsList);
        foreach (var field in schema.FieldsList)
        {
            if (!(allowNested ? ArrowValues.IsPayloadSupported(field.DataType) : ArrowValues.IsSupported(field.DataType)))
                throw new NotSupportedException($"Column '{field.Name}' has unsupported Arrow type '{field.DataType.Name}'.");
        }
    }

    private static ArrowStreamReader Open(string path) => new(
        new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 64 * 1024, FileOptions.SequentialScan));

    internal static bool SchemaMatches(Schema expected, Schema found) =>
        expected.FieldsList.Count == found.FieldsList.Count && expected.FieldsList.Zip(found.FieldsList)
            .All(pair => pair.First.Name == pair.Second.Name && pair.First.IsNullable == pair.Second.IsNullable &&
                ArrowValues.SameType(pair.First.DataType, pair.Second.DataType));

    private static void EnsureUnique(IEnumerable<Field> fields)
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var field in fields)
        {
            if (!names.Add(field.Name)) throw new ArgumentException($"Duplicate column '{field.Name}'.");
        }
    }

    private static Relation RenameColumns(Relation input, JsonElement namesNode)
    {
        var names = namesNode.EnumerateArray().Select(n => n.GetString() ?? throw new ArgumentException("Expected a column name.")).ToArray();
        if (names.Length != input.Schema.FieldsList.Count)
            throw new ArgumentException($"CTE column list expects {names.Length} columns, but query returned {input.Schema.FieldsList.Count}.");
        var renamed = new List<Field>(names.Length);
        for (int i = 0; i < names.Length; i++)
        {
            var field = input.Schema[i];
            renamed.Add(new Field(names[i], field.DataType, field.IsNullable, field.Metadata));
        }
        EnsureUnique(renamed);
        var schema = new Schema(renamed, input.Schema.Metadata);
        return new Relation(schema, Read) { UniqueKey = input.UniqueKey, Estimate = input.Estimate };

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            foreach (var batch in input.Read(ct))
            {
                using var owner = new BatchOwner(batch);
                ct.ThrowIfCancellationRequested();
                yield return BatchViews.Build(schema, batch.Length,
                    i => ArrowArrayFactory.SliceShared(batch.Column(i), 0, batch.Length), owner);
            }
        }
    }

    internal static Relation FilterNode(Relation input, JsonElement predicate, EngineOptions options) =>
        Filter(input, predicate, options);

    internal static Relation ProjectNode(Relation input, JsonElement columns, EngineOptions options) =>
        Project(input, columns, options);

    internal static Relation ProjectFirstColumns(Relation input, int count)
    {
        var fields = input.Schema.FieldsList.Take(count).ToList();
        var ordinals = Enumerable.Range(0, count).ToArray();
        return ProjectColumns(input, fields, ordinals);
    }

    internal static Relation ProjectSelectedColumns(Relation input, int[] ordinals) =>
        ProjectColumns(input, ordinals.Select(i => input.Schema[i]).ToList(), ordinals);

    private static Relation WithColumn(Relation input, JsonElement node, EngineOptions options)
    {
        string name = node.GetProperty("name").GetString() ?? throw new ArgumentException("Expected a column name.");
        var expressionNode = node.GetProperty("expr");
        if (IsGenerator(expressionNode)) return WithGeneratedColumn(input, name, expressionNode, options);
        if (ContainsWindow(expressionNode)) return ProjectWindowColumn(input, name, expressionNode, options);
        var expression = ScalarExpression.BindCore(expressionNode, input.Schema, allowStruct: true);
        var columns = ExistingColumns(input).ToList();
        int existing = input.Schema.GetFieldIndex(name, StringComparer.Ordinal);
        if (existing >= 0) columns[existing] = (name, expression);
        else columns.Add((name, expression));
        return Project(input, columns);
    }

    private static Relation Drop(Relation input, JsonElement columns)
    {
        var removed = columns.EnumerateArray().Select(col =>
            col.GetString() ?? throw new ArgumentException("Expected a column name.")).ToHashSet(StringComparer.Ordinal);
        var kept = ExistingColumns(input).Where(c => !removed.Contains(c.Name)).ToList();
        if (kept.Count == 0) throw new ArgumentException("Dropping every column would produce an empty schema.");
        return Project(input, kept);
    }

    private static IEnumerable<(string Name, ScalarExpression Expr)> ExistingColumns(Relation input) =>
        input.Schema.FieldsList.Select((field, i) => (field.Name, ScalarExpression.Reference(input.Schema, i)));

    internal static Relation KeysFirst(Relation input, int[] keys)
    {
        if (keys.Select((key, position) => key == position).All(same => same)) return input;
        var order = keys.Concat(Enumerable.Range(0, input.Schema.FieldsList.Count).Except(keys));
        return Project(input, order.Select(i => (input.Schema[i].Name, ScalarExpression.Reference(input.Schema, i))));
    }

    internal static Relation ProjectAggregateArguments(Relation input,
        List<(JsonElement Node, ScalarExpression Value)> arguments, bool batchDecimals)
    {
        var columns = ExistingColumns(input).ToList();
        var names = columns.Select(c => c.Name).ToHashSet(StringComparer.Ordinal);
        foreach (var (_, argument) in arguments)
        {
            string name = $"__arg_{columns.Count}";
            while (!names.Add(name)) name += "_";
            columns.Add((name, argument));
        }
        var products = batchDecimals ? ScalarExpression.TryCompileAdjustedProducts(arguments, input.Schema) : null;
        return Project(input, columns, products);
    }

    private static Relation Filter(Relation input, JsonElement predicate, EngineOptions options)
    {
        var select = FilterKernel.BindChecked(predicate, input.Schema, options.BatchPredicates, out bool total);
        return FilterRows(input, select, total: total) with
        {
            DistinctCount = input.DistinctCount?.Filter(predicate)
        };
    }

    private static Relation FilterRows(Relation input, SelectIndices select, bool beforeJoin = false,
        SelectionOutput? output = null, bool total = false)
    {
        var schema = output?.Schema ?? input.Schema;
        int unique = input.UniqueKey is int key ? schema.GetFieldIndex(input.Schema[key].Name, StringComparer.Ordinal) : -1;
        return new(schema, ct => Read(input, ct))
        {
            UniqueKey = unique >= 0 ? unique : null,
            ReadProbe = total && !beforeJoin ? (probe, ct) => Read(input, ct, probe) : null,
            KeyRanges = total && input.KeyRanges is { } ranges
                ? (index, ct) => TransformRanges(ranges(output?.SourceOrdinal(index) ?? index, ct), schema,
                    (part, token) => Read(part, token), ct)
                : null,
            Estimate = input.Estimate is { } estimate
                ? ct => estimate(ct) is { } source ? source with { ExactRows = false } : null
                : null
        };

        IEnumerable<RecordBatch> Read(Relation source, CancellationToken token, ProbeSelection? probe = null)
        {
            SelectIndices predicate = select;
            if (probe is { } active)
            {
                int ordinal = output?.SourceOrdinal(active.Ordinal) ?? active.Ordinal;
                predicate = (batch, rows, ct) =>
                {
                    int count = select(batch, rows, ct);
                    return active.Select(batch.Column(ordinal), rows, count, ct);
                };
            }
            foreach (var batch in source.Read(token))
            {
                using var owner = new BatchOwner(batch);
                var selected = SelectRows(owner, predicate, token, output);
                if (beforeJoin)
                    QueryResources.Current.RecordPreJoinFilter(batch.Length, batch.Length - (selected?.Length ?? 0));
                if (selected is null) continue;
                if (output is not null)
                    QueryResources.Current.RecordFilterNarrowing(batch.ColumnCount - selected.ColumnCount,
                        selected is ISourceView ? 0 : selected.Length);
                yield return selected;
            }
        }
    }

    internal static RecordBatch? SelectRows(BatchOwner owner, SelectIndices select, CancellationToken token,
        SelectionOutput? output = null, bool allowSlice = true)
    {
        var batch = owner.Batch;
        var rows = ArrayPool<int>.Shared.Rent(batch.Length);
        try
        {
            int count = select(batch, rows, token);
            return count == 0 ? null : MaterializeSelection(owner, rows, count, token, output, allowSlice);
        }
        finally
        {
            ArrayPool<int>.Shared.Return(rows);
        }
    }

    internal static RecordBatch MaterializeSelection(BatchOwner owner, int[] rows, int count,
        CancellationToken token, SelectionOutput? output, bool allowSlice = true)
    {
        var batch = owner.Batch;
        if (allowSlice && rows[count - 1] - rows[0] + 1 == count)
            return output is null ? owner.Slice(rows[0], count) : output.Slice(owner, rows[0], count);
        if (output is not null) return output.Gather(batch, rows, count, token);
        return BatchViews.Build(batch.Schema, count, column => ArrowValues.Gather(batch.Column(column), rows.AsSpan(0, count), token));
    }

    private static Relation Limit(Relation input, long count)
    {
        return new Relation(input.Schema, Read) { UniqueKey = input.UniqueKey }.WithSubsetEstimate(input, "limit", count);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            long remaining = count;
            if (remaining == 0) yield break;
            foreach (var batch in input.Read(token))
            {
                int length = batch.Length;
                if (remaining < length)
                {
                    using var owner = new BatchOwner(batch);
                    yield return owner.Slice(0, (int)remaining);
                    yield break;
                }
                yield return batch;
                remaining -= length;
                if (remaining == 0) yield break;
            }
        }
    }

    private static Relation Slice(Relation input, long offset, long? length)
    {
        return new Relation(input.Schema, Read) { UniqueKey = input.UniqueKey }.WithSubsetEstimate(input, "slice", length);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            if (length == 0) yield break;
            long toSkip = offset;
            long? remaining = length;
            foreach (var batch in input.Read(token))
            {
                token.ThrowIfCancellationRequested();
                int batchLen = batch.Length;
                if (toSkip >= batchLen)
                {
                    toSkip -= batchLen;
                    batch.Dispose();
                    continue;
                }
                int start = (int)toSkip;
                toSkip = 0;
                int avail = batchLen - start;
                int take = remaining is long rem ? (int)Math.Min(avail, rem) : avail;
                if (start == 0 && take == batchLen)
                {
                    yield return batch;
                }
                else
                {
                    using var owner = new BatchOwner(batch);
                    yield return owner.Slice(start, take);
                }
                if (remaining is long r)
                {
                    remaining = r - take;
                    if (remaining == 0) yield break;
                }
            }
        }
    }

    private static Relation WithRowIndex(Relation input, string name, long offset)
    {
        if (input.Schema.GetFieldIndex(name, StringComparer.Ordinal) >= 0)
            throw new ArgumentException($"Duplicate output column '{name}'.");
        var fields = new List<Field>(input.Schema.FieldsList.Count + 1)
        {
            new(name, Apache.Arrow.Types.Int64Type.Default, nullable: false)
        };
        fields.AddRange(input.Schema.FieldsList);
        var schema = new Schema(fields, input.Schema.Metadata);
        return new Relation(schema, Read) { UniqueKey = 0 };

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            long cursor = offset;
            bool exhausted = false;
            foreach (var batch in input.Read(token))
            {
                using var owner = new BatchOwner(batch);
                token.ThrowIfCancellationRequested();
                int len = batch.Length;
                if (len > 0)
                {
                    if (exhausted || cursor > long.MaxValue - (len - 1))
                        throw new OverflowException("Row index exceeded Int64 range.");
                }
                var builder = new Int64Array.Builder();
                builder.Reserve(len);
                for (int i = 0; i < len; i++)
                    builder.Append(cursor + i);
                if (len > 0)
                {
                    if (cursor == long.MaxValue - (len - 1))
                        exhausted = true;
                    else
                        cursor += len;
                }
                var indexArray = builder.Build();
                yield return BatchViews.Build(schema, len,
                    i => i == 0 ? indexArray : ArrowArrayFactory.SliceShared(batch.Column(i - 1), 0, len), owner);
            }
        }
    }
}
