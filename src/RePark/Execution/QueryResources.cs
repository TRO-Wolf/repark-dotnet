using Apache.Arrow;

namespace RePark;

/// <summary>Execution totals captured after operator iterators have released their accounts.</summary>
public sealed partial record QueryMetrics(long PeakMemoryBytes, long CurrentMemoryBytes, long PeakSpillBytes,
    long CurrentSpillBytes, long SpillBytesWritten, long SpillRuns, long ParquetRowGroupsRead,
    long ParquetRowGroupsSkipped, long ParquetColumnChunksRead)
{
    /// <summary>Present only when ProfileOperators is enabled.</summary>
    public WorkerGcMetrics? WorkerGc { get; init; }
    /// <summary>Process-wide compilation deltas when ProfileOperators is enabled.</summary>
    public WorkerJitMetrics? WorkerJit { get; init; }
    public IReadOnlyList<OperatorMetrics> Operators { get; init; } = [];
    /// <summary>Largest data reader window opened by an individual Parquet scan.</summary>
    public int MaxParquetReadersPerScan { get; init; }
    /// <summary>Largest explicit native read-ahead setting on an opened reader, zero for the default.</summary>
    public long MaxParquetInputBufferBytes { get; init; }
    /// <summary>Managed inputs measured only in profiled enlarged parallel local scans, including reader metadata.</summary>
    public long ParquetInputProfiledReaders { get; init; }
    /// <summary>Completed reads on those inputs; excludes planning, remote and worker-image reads.</summary>
    public long ParquetInputReadCalls { get; init; }
    /// <summary>Compressed-file bytes returned by those inputs, including repeated reads; not physical disk I/O.</summary>
    public long ParquetInputReadBytes { get; init; }
    /// <summary>Largest requested buffer length among completed reads on those inputs.</summary>
    public int MaxParquetInputReadRequestBytes { get; init; }
    /// <summary>Largest completed input read; not a native allocation or Arrow retention measurement.</summary>
    public int MaxParquetInputReadBytes { get; init; }
    /// <summary>Rows evaluated before selective Parquet payload materialization.</summary>
    public long ParquetLatePredicateRows { get; init; }
    /// <summary>Output-only payload values materialized after the predicate.</summary>
    public long ParquetLateMaterializedValues { get; init; }
    /// <summary>Physical payload row values bypassed by native Skip or an unread suffix.</summary>
    public long ParquetLateSkippedValues { get; init; }
    /// <summary>Successful native payload ReadBatch calls, excluding the predicate reader.</summary>
    public long ParquetLateReadCalls { get; init; }
    /// <summary>Successful native payload Skip calls, excluding unread suffixes.</summary>
    public long ParquetLateSkipCalls { get; init; }
    /// <summary>Payload positions returned by ReadBatch, including nulls and gaps between matches.</summary>
    public long ParquetLateDecodedValues { get; init; }
    /// <summary>Decisions for in-memory inner joins that began execution.</summary>
    public IReadOnlyList<JoinDecision> JoinDecisions { get; init; } = [];
    public IReadOnlyList<JoinDecision> SpillJoinDecisions { get; init; } = [];
    public IReadOnlyList<JoinOrder> JoinOrders { get; init; } = [];
    public long JoinFilterProbeRows { get; init; }
    public long JoinFilterRejectedRows { get; init; }
    public long JoinChainFilterRows { get; init; }
    public long JoinChainFilterRejectedRows { get; init; }
    public long JoinFilterBytes { get; init; }
    public long BufferedLeftJoinRows { get; init; }
    public long BufferedInnerJoinRows { get; init; }
    public long IntegerJoinPartitionRows { get; init; }
    public long ArrowJoinPartitionRows { get; init; }
    public long CountedReplayBuildRows { get; init; }
    public long IndexedJoinBuildRows { get; init; }
    public long StridedJoinBuildRows { get; init; }
    public long ReusedJoinIndexRows { get; init; }
    public long PackedJoinProbeRows { get; init; }
    public long JoinProbeBatchesSaved { get; init; }
    public long ArrowJoinProbeRows { get; init; }
    public long PartialAggregationInputRows { get; init; }
    public long PartialAggregationOutputRows { get; init; }
    public long OrderedPartialRows { get; init; }
    public long FinalPartialRows { get; init; }
    public long PartialOrderFallbacks { get; init; }
    /// <summary>Rows in external sort buffers verified in order, counting each check of retained top-k rows.</summary>
    public long PresortedRunRows { get; init; }
    public long IntegerPairSortRows { get; init; }
    public long DistinctCountInputRows { get; init; }
    public long DistinctCountUniqueRows { get; init; }
    /// <summary>Exact distinct groups checked before key-only output materialization.</summary>
    public long FilteredDistinctCountGroups { get; init; }
    public long FilteredDistinctCountRejectedGroups { get; init; }
    public long DistinctCountProbeRejectedGroups { get; init; }
    public long BatchPredicateRows { get; init; }
    public long ParquetDecodeRuns { get; init; }
    public long ParquetDecodeGroups { get; init; }
    /// <summary>Completed decoder pulls including end of stream, when profiling.</summary>
    public long ParquetDecoderCalls { get; init; }
    public long ParquetDecoderBatches { get; init; }
    public long ParquetDecoderRows { get; init; }
    /// <summary>Decoder rows read into pooled Arrow buffers for integer key ranges.</summary>
    public long ParquetPairRows { get; init; }
    /// <summary>Decoder rows read into pooled Arrow buffers for integer-backed decimal projections.</summary>
    public long ParquetDecimalRows { get; init; }
    public int MaxParquetDecoderBatchRows { get; init; }
    /// <summary>Parallel decoder batches split by the driver into logical slices.</summary>
    public long ParquetSlicedParents { get; init; }
    public long PeakParquetSlicedParents { get; init; }
    /// <summary>Exposed Arrow buffer lengths of live sliced parents, excluding queued batches.</summary>
    public long PeakParquetSlicedParentBytes { get; init; }
    /// <summary>Bytes still held by returned slices when the query snapshot was taken.</summary>
    public long CurrentParquetSlicedParentBytes { get; init; }
    /// <summary>Successful publications to profiled parallel Parquet scan channels.</summary>
    public long ParquetQueuedBatches { get; init; }
    /// <summary>Cumulative exposed Arrow buffer lengths published, including nested and dictionary buffers.</summary>
    public long ParquetQueuedBytes { get; init; }
    /// <summary>Largest simultaneous channel occupancy across those scans, ending at driver dequeue.</summary>
    public long PeakParquetQueuedBatches { get; init; }
    /// <summary>Largest simultaneous exposed buffer bytes, without deduplicating shared buffers.</summary>
    public long PeakParquetQueuedBytes { get; init; }
    public long CurrentParquetQueuedBatches { get; init; }
    /// <summary>Published buffer bytes not yet dequeued; excludes decoder-local batches, driver results and native pools.</summary>
    public long CurrentParquetQueuedBytes { get; init; }
    /// <summary>Query-local native reader pool counters for profiled enlarged local scans.</summary>
    public long ParquetReaderPoolAllocations { get; init; }
    public long ParquetReaderPoolAllocatedBytes { get; init; }
    public long PeakParquetReaderPoolBytes { get; init; }
    public long CurrentParquetReaderPoolBytes { get; init; }
    /// <summary>Sum across readers. Concurrent pulls can overlap.</summary>
    public double ParquetDecoderMilliseconds { get; init; }
    /// <summary>Time the driver waited for pending parallel scan channels.</summary>
    public double ParquetReaderWaitMilliseconds { get; init; }
    public long PreJoinFilterRows { get; init; }
    public long PreJoinFilterRejectedRows { get; init; }
    public long FusedAggregateInputRows { get; init; }
    public long FusedAggregateSelectedRows { get; init; }
    /// <summary>Selected rows consumed by source index instead of gathering a dense filtered batch.</summary>
    public long DenseSelectionRows { get; init; }
    public long DirectPairReductionRows { get; init; }
    public long RangeDistinctSegments { get; init; }
    public long RangeDistinctRows { get; init; }
    public long ParallelJoinProbeRows { get; init; }
    public int MaxJoinProbeWorkers { get; init; }
    public long MultiAggregateRows { get; init; }
    public long MultiAggregateMetricUpdates { get; init; }
    public long ParquetAggregateReuseRows { get; init; }
    public long ParquetPageReuseRows { get; init; }
    public long ParquetPageReuseGroups { get; init; }
    public long ParquetPageCacheBypasses { get; init; }
    public long ClusteredDistinctCountRows { get; init; }
    public long SparseJoinProbeRows { get; init; }
    public long SparseJoinProbeMisses { get; init; }
    public long CompactReplayBuildRows { get; init; }
    public long CompactReplayProbeRows { get; init; }
    public long ParquetFilterReuseRows { get; init; }
    public long ParquetFilterColumnsSkipped { get; init; }
    public long TypedDistinctCountRows { get; init; }
    public long ClusteredPairSortRows { get; init; }
    public long CompactKeyBuildRows { get; init; }
    public long CompactBitmapBuildRows { get; init; }
    public long CompactKeyProbeRows { get; init; }
    public long NarrowedPairSpillRows { get; init; }
    public long ReplayedPairRows { get; init; }
    public long VectorJoinProbeRows { get; init; }
    public long FilterColumnsDropped { get; init; }
    public long FilterValuesSkipped { get; init; }
    public long BatchJoinProbeRows { get; init; }
    public long ParallelMergeRows { get; init; }
    public int MaxMergeWorkers { get; init; }
    public long ParallelSortRows { get; init; }
    public int MaxSortWorkers { get; init; }
    public long ParallelAggregateRows { get; init; }
    public int MaxAggregateWorkers { get; init; }
    public long BatchDecimalRows { get; init; }
    public long AdjustedProductRows { get; init; }
    public long ReusedDecimalRows { get; init; }
    /// <summary>Input rows summed by the resident two-integer-key decimal reducer.</summary>
    public long PairDecimalGroupRows { get; init; }
    /// <summary>Rows admitted to the typed ordered two-key SUM reducer.</summary>
    public long OrderedPairDecimalRows { get; init; }
    /// <summary>Duplicate rows combined within the initial buffers, before merging.</summary>
    public long PairDecimalCombinedRows { get; init; }
    public long CompactStringGroupHits { get; init; }
    public long CompactStringGroupMisses { get; init; }
    /// <summary>Resident text and integer pairs resolved without constructing a managed key.</summary>
    public long TextIntegerGroupHits { get; init; }
    /// <summary>Eligible text and integer probes absent from the resident table.</summary>
    public long TextIntegerGroupMisses { get; init; }
    public long AggregateResidentGroups { get; init; }
    public long AggregateResidentRows { get; init; }
    public long AggregateBoundInputRows { get; init; }
    public long AggregateOverflowRows { get; init; }
    public long ArrowScans { get; init; }
    public long ArrowRowsRead { get; init; }
    public long ArrowBatchesRead { get; init; }
}

internal sealed partial class QueryResources(EngineOptions options)
{
    // Only the thread driving MoveNext updates accounts and ordinary metrics.
    // Parallel queue occupancy uses an explicitly shared, synchronized profile.
    // Install the execution only during the call, never while a result is yielded to the caller.
    [ThreadStatic] private static QueryResources? active;
    private CancellationToken cancellation;
    internal static ResourceAccount? CurrentMemoryAccount(string name) => active?.MemoryAccount(name);
    internal static CancellationToken CurrentCancellation => active?.cancellation ?? default;
    internal static QueryResources? CurrentOrNull => active;
    internal static QueryResources Current => active ?? throw new InvalidOperationException("No query is executing.");

    internal WorkerParquetPages? WorkerPages => options.WorkerPages;
    internal bool BufferParquetInput => options.BufferParquetInput;
    private long collectionStateItems;

    internal void ReserveCollectionItem(string operatorName)
    {
        if (++collectionStateItems > options.MaxStateRows)
            throw new StateLimitException($"{operatorName} exceeded maxStateRows ({options.MaxStateRows}).");
    }

    internal void ReleaseCollectionItems(long count)
    {
        collectionStateItems = Math.Max(0, collectionStateItems - count);
    }
    internal OperatorProfiler? Profiler { get; } = options.ProfileOperators ? new() : null;
    internal ParquetDecoderProfile? ParquetDecoder { get; } = options.ProfileOperators ? new() : null;
    internal ParquetParentProfile? ParquetParents { get; } = options.ProfileOperators ? new() : null;
    internal ParquetQueueProfile? ParquetQueue { get; } = options.ProfileOperators ? new() : null;
    private ParquetReaderPool? readerPool;
    internal ParquetReaderPool ProfiledReaderPool => readerPool ??= new();
    private readonly ResourceBudget memory = new(options.MaxMemoryBytes, "maxMemoryBytes");
    private readonly ResourceBudget spill = new(options.MaxSpillBytes, "maxSpillBytes");
    private long spillBytes, runs, groupsRead, groupsSkipped, chunksRead;
    private int maxParquetReadersPerScan;
    private long maxParquetInputBufferBytes;
    private List<JoinDecision>? joinDecisions;
    internal void RecordJoin(JoinDecision choice) => (joinDecisions ??= []).Add(choice);
    private List<JoinDecision>? spillJoinDecisions;
    internal void RecordSpillJoin(JoinDecision choice) => (spillJoinDecisions ??= []).Add(choice);
    private List<JoinOrder>? joinOrders;
    internal void RecordJoinOrder(JoinOrder order) => (joinOrders ??= []).Add(order);

    private long chainFilterRows, chainFilterRejectedRows;

    internal void RecordChainFilter(long rows, long rejected)
    {
        chainFilterRows += rows;
        chainFilterRejectedRows += rejected;
    }

    private long joinFilterProbeRows, joinFilterRejectedRows, joinFilterBytes;

    internal void RecordJoinFilter(long probeRows, long rejectedRows, long filterBytes)
    {
        joinFilterProbeRows += probeRows;
        joinFilterRejectedRows += rejectedRows;
        joinFilterBytes += filterBytes;
    }

    private long bufferedLeftJoinRows;
    internal void RecordBufferedLeftJoin(long rows) => bufferedLeftJoinRows += rows;
    private long bufferedInnerJoinRows;
    internal void RecordBufferedInnerJoin(long rows) => bufferedInnerJoinRows += rows;

    private long integerJoinPartitionRows, arrowJoinPartitionRows, arrowJoinProbeRows;
    private long packedJoinProbeRows, joinProbeBatchesSaved, countedReplayBuildRows;
    private long indexedJoinBuildRows, stridedJoinBuildRows, reusedJoinIndexRows;

    internal void RecordCountedReplay(int rows) => countedReplayBuildRows += rows;

    internal void RecordIndexedJoinBuild(int rows, bool reused, bool strided = false)
    {
        indexedJoinBuildRows += rows;
        if (strided) stridedJoinBuildRows += rows;
        if (reused) reusedJoinIndexRows += rows;
    }

    internal void RecordPackedJoinProbe(int rows, int batches)
    {
        packedJoinProbeRows += rows;
        joinProbeBatchesSaved += batches - 1;
    }

    private long partialAggregationInputRows, partialAggregationOutputRows;
    private long orderedPartialRows, finalPartialRows, partialOrderFallbacks;

    internal void RecordPartialOrder(long orderedRows, bool fallback, bool distinct = false)
    {
        orderedPartialRows += orderedRows;
        if (distinct) finalPartialRows += orderedRows;
        if (fallback) partialOrderFallbacks++;
    }


    internal void RecordArrowJoinSpill(long partitionRows, long probeRows, long integerRows = 0)
    {
        integerJoinPartitionRows += integerRows;
        arrowJoinPartitionRows += partitionRows;
        arrowJoinProbeRows += probeRows;
    }

    internal void RecordPartialAggregation(long inputRows, long outputRows)
    {
        partialAggregationInputRows += inputRows;
        partialAggregationOutputRows += outputRows;
    }

    private bool BatchDecimalExpressions { get; } = options.BatchDecimalExpressions;
    internal static bool UseBatchDecimalExpressions => active?.BatchDecimalExpressions == true;
    private long batchPredicateRows, parallelSortRows, parallelAggregateRows;
    private int maxSortWorkers, maxAggregateWorkers, maxMergeWorkers;
    private long fusedAggregateInputRows, fusedAggregateSelectedRows, vectorJoinProbeRows;
    private long filterColumnsDropped, filterValuesSkipped, denseSelectionRows;
    internal void RecordDenseSelection(long rows) => denseSelectionRows += rows;

    internal void RecordFusedAggregate(long inputRows, long selectedRows)
    {
        fusedAggregateInputRows += inputRows;
        fusedAggregateSelectedRows += selectedRows;
    }

    private long directPairReductionRows, rangeDistinctSegments, rangeDistinctRows;
    internal void RecordDirectPairReduction(long rows) => directPairReductionRows += rows;
    internal void RecordDistinctRanges(long segments, long rows)
    {
        rangeDistinctSegments += segments;
        rangeDistinctRows += rows;
    }

    private long typedDistinctCountRows, clusteredPairSortRows, compactKeyBuildRows, compactBitmapBuildRows, compactKeyProbeRows;
    internal void RecordTypedDistinctCount(long rows) => typedDistinctCountRows += rows;
    internal void RecordClusteredPairSort(long rows) => clusteredPairSortRows += rows;
    internal void RecordCompactKeyBuild(long rows, bool bitmap)
    {
        compactKeyBuildRows += rows;
        if (bitmap) compactBitmapBuildRows += rows;
    }
    internal void RecordCompactKeyProbe(long rows) => compactKeyProbeRows += rows;

    private int maxJoinProbeWorkers;
    private long parallelJoinProbeRows, multiAggregateRows, multiAggregateMetricUpdates;
    private long parquetAggregateReuseRows, parquetPageReuseRows, parquetPageReuseGroups;
    private long parquetPageCacheBypasses;
    private long clusteredDistinctCountRows;

    internal void RecordClusteredDistinctCount(long rows) => clusteredDistinctCountRows += rows;

    internal void RecordParquetPageCacheBypass() => parquetPageCacheBypasses++;

    internal void RecordParallelJoinProbe(long rows, int workers)
    {
        parallelJoinProbeRows += rows;
        maxJoinProbeWorkers = Math.Max(workers, maxJoinProbeWorkers);
    }

    internal void RecordMultiAggregate(long rows, long metrics)
    {
        multiAggregateRows += rows;
        multiAggregateMetricUpdates += metrics;
    }

    internal void RecordParquetAggregateReuse(int rows) => parquetAggregateReuseRows += rows;

    internal void RecordParquetPageReuse(long rows, long groups)
    {
        parquetPageReuseRows += rows;
        parquetPageReuseGroups += groups;
    }

    private long sparseJoinProbeRows, sparseJoinProbeMisses, compactReplayBuildRows, compactReplayProbeRows;
    private long parquetFilterReuseRows, parquetFilterColumnsSkipped;

    internal void RecordSparseJoinProbe(long rows, long misses)
    {
        sparseJoinProbeRows += rows;
        sparseJoinProbeMisses += misses;
    }

    internal void RecordCompactReplay(long buildRows, long probeRows)
    {
        compactReplayBuildRows += buildRows;
        compactReplayProbeRows += probeRows;
    }

    internal void RecordParquetFilterReuse(long rows, int columns)
    {
        parquetFilterReuseRows += rows;
        parquetFilterColumnsSkipped += columns;
    }

    private long narrowedPairSpillRows, replayedPairRows;
    internal void RecordReplayedPairRows(long rows) => replayedPairRows += rows;
    internal void RecordNarrowedPairSpill(long rows) => narrowedPairSpillRows += rows;

    internal void RecordVectorJoinProbe(long rows) => vectorJoinProbeRows += rows;

    internal void RecordFilterNarrowing(int columns, int gatheredRows)
    {
        filterColumnsDropped += columns;
        filterValuesSkipped += (long)columns * gatheredRows;
    }

    private long parallelMergeRows, batchJoinProbeRows;
    private long preJoinFilterRows, preJoinFilterRejectedRows;

    internal void RecordPreJoinFilter(long rows, long rejected)
    {
        preJoinFilterRows += rows;
        preJoinFilterRejectedRows += rejected;
    }
    private long parquetDecodeRuns, parquetDecodeGroups;

    internal void RecordParquetDecodeRun(int groups)
    {
        parquetDecodeRuns++;
        parquetDecodeGroups += groups;
    }

    internal void RecordBatchJoinProbe(long rows) => batchJoinProbeRows += rows;

    internal void RecordParallelMerge(long rows, int workers)
    {
        parallelMergeRows += rows;
        maxMergeWorkers = Math.Max(maxMergeWorkers, workers);
    }

    internal void RecordBatchPredicate(long rows) => batchPredicateRows += rows;

    internal void RecordParallelSort(long rows, int workers)
    {
        parallelSortRows += rows;
        maxSortWorkers = Math.Max(maxSortWorkers, workers);
    }

    internal void RecordParallelAggregate(long rows, int workers)
    {
        parallelAggregateRows += rows;
        maxAggregateWorkers = Math.Max(maxAggregateWorkers, workers);
    }

    private long batchDecimalRows, adjustedProductRows, reusedDecimalRows, pairDecimalGroupRows;
    private long distinctCountInputRows, distinctCountUniqueRows;
    private long filteredDistinctCountGroups, filteredDistinctCountRejectedGroups;

    private long distinctCountProbeRejectedGroups;

    internal void RecordFilteredDistinctCount(long groups, long rejected, long probeRejected = 0)
    {
        filteredDistinctCountGroups += groups;
        filteredDistinctCountRejectedGroups += rejected;
        distinctCountProbeRejectedGroups += probeRejected;
    }

    internal void RecordAdjustedProduct(int rows, bool reused)
    {
        batchDecimalRows += rows;
        adjustedProductRows += rows;
        if (reused) reusedDecimalRows += rows;
    }

    private long orderedPairDecimalRows, pairDecimalCombinedRows;
    internal void RecordOrderedPairDecimal(int rows) => orderedPairDecimalRows += rows;
    internal void RecordPairDecimalCombined(int rows) => pairDecimalCombinedRows += rows;
    internal void RecordPairDecimalGroups(int rows) => pairDecimalGroupRows += rows;
    private long compactStringGroupHits, compactStringGroupMisses, integerPairSortRows;
    private long textIntegerGroupHits, textIntegerGroupMisses;

    internal long AvailableMemoryBytes => memory.Available;
    private long presortedRunRows;
    internal void RecordPresortedRun(long rows) => presortedRunRows += rows;
    internal void RecordIntegerPairSort(long rows) => integerPairSortRows += rows;

    internal void RecordBatchDecimal(long rows) => batchDecimalRows += rows;

    internal void RecordDistinctCount(long inputRows, long distinctRows)
    {
        distinctCountInputRows += inputRows;
        distinctCountUniqueRows += distinctRows;
    }

    internal void RecordTextIntegerGroups(long hits, long misses)
    {
        textIntegerGroupHits += hits;
        textIntegerGroupMisses += misses;
    }

    internal void RecordCompactStringGroups(long hits, long misses)
    {
        compactStringGroupHits += hits;
        compactStringGroupMisses += misses;
    }

    private long residentGroups, residentRows, overflowRows, boundInputRows;

    internal void RecordAggregation(int groups, long rows, long overflow, long boundRows = 0)
    {
        residentGroups += groups;
        residentRows += rows;
        boundInputRows += boundRows;
        overflowRows += overflow;
    }

    private long arrowScans, arrowRows, arrowBatches;
    internal long StartUnixMicroseconds { get; } = (DateTime.UtcNow.Ticks - DateTime.UnixEpoch.Ticks) / 10;
    internal Dictionary<IcebergParquetFile, IcebergRowDeletes>? IcebergDeletes { get; set; }

    internal ParquetScanCache ParquetScans { get; } = new();

    internal ResourceAccount MemoryAccount(string name) => new(memory, name);
    internal ResourceAccount SpillAccount(string name) => new(spill, name);

    internal void RecordSpill(long bytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        spillBytes = checked(spillBytes + bytes);
        runs++;
    }

    internal void RecordParquetReaders(int count, long inputBufferBytes = 0)
    {
        maxParquetReadersPerScan = Math.Max(maxParquetReadersPerScan, count);
        maxParquetInputBufferBytes = Math.Max(maxParquetInputBufferBytes, inputBufferBytes);
    }

    internal void RecordParquetRead(int columnChunks)
    {
        groupsRead++;
        chunksRead += columnChunks;
    }

    internal void RecordParquetSkip() => groupsSkipped++;

    private long parquetLatePredicateRows, parquetLateMaterializedValues;
    private ParquetPayloadProfile? payload;
    internal ParquetPayloadProfile ParquetPayload => payload ??= new();
    internal void RecordParquetLateRows(long rows, long values)
    {
        parquetLatePredicateRows += rows;
        parquetLateMaterializedValues += values;
    }
    internal void RecordParquetChunks(int columns) => chunksRead += columns;

    internal void RecordArrowScan() => arrowScans++;

    internal void RecordArrowRead(int rows)
    {
        arrowRows += rows;
        arrowBatches++;
    }

    private QueryMetrics Snapshot() => new(memory.Peak, memory.Used, spill.Peak, spill.Used,
        spillBytes, runs, groupsRead, groupsSkipped, chunksRead)
    {
        WorkerGc = Profiler?.WorkerGc(),
        WorkerJit = Profiler?.WorkerJit(),
        Operators = Profiler?.Snapshot() ?? [],
        S3ObjectBytes = s3ObjectBytes, S3FetchedBytes = s3FetchedBytes, S3GetRequests = s3GetRequests,
        MaxParquetReadersPerScan = maxParquetReadersPerScan,
        MaxParquetInputBufferBytes = maxParquetInputBufferBytes,
        ParquetInputProfiledReaders = ParquetDecoder?.InputProfiledReaders ?? 0,
        ParquetInputReadCalls = ParquetDecoder?.InputReadCalls ?? 0,
        ParquetInputReadBytes = ParquetDecoder?.InputReadBytes ?? 0,
        MaxParquetInputReadRequestBytes = ParquetDecoder?.MaxInputReadRequestBytes ?? 0,
        MaxParquetInputReadBytes = ParquetDecoder?.MaxInputReadBytes ?? 0,
        ParquetLatePredicateRows = parquetLatePredicateRows,
        ParquetLateMaterializedValues = parquetLateMaterializedValues,
        ParquetLateSkippedValues = payload?.SkippedValues ?? 0,
        ParquetLateReadCalls = payload?.ReadCalls ?? 0,
        ParquetLateSkipCalls = payload?.SkipCalls ?? 0,
        ParquetLateDecodedValues = payload?.DecodedValues ?? 0,
        JoinDecisions = joinDecisions?.ToArray() ?? [],
        SpillJoinDecisions = spillJoinDecisions?.ToArray() ?? [],
        JoinOrders = joinOrders?.ToArray() ?? [],
        JoinFilterProbeRows = joinFilterProbeRows,
        JoinFilterRejectedRows = joinFilterRejectedRows,
        JoinChainFilterRows = chainFilterRows,
        JoinChainFilterRejectedRows = chainFilterRejectedRows,
        JoinFilterBytes = joinFilterBytes,
        BufferedLeftJoinRows = bufferedLeftJoinRows,
        BufferedInnerJoinRows = bufferedInnerJoinRows,
        IntegerJoinPartitionRows = integerJoinPartitionRows,
        ArrowJoinPartitionRows = arrowJoinPartitionRows,
        CountedReplayBuildRows = countedReplayBuildRows,
        IndexedJoinBuildRows = indexedJoinBuildRows,
        StridedJoinBuildRows = stridedJoinBuildRows,
        ReusedJoinIndexRows = reusedJoinIndexRows,
        PackedJoinProbeRows = packedJoinProbeRows,
        JoinProbeBatchesSaved = joinProbeBatchesSaved,
        ArrowJoinProbeRows = arrowJoinProbeRows,
        PartialAggregationInputRows = partialAggregationInputRows,
        PartialAggregationOutputRows = partialAggregationOutputRows,
        OrderedPartialRows = orderedPartialRows,
        FinalPartialRows = finalPartialRows,
        PartialOrderFallbacks = partialOrderFallbacks,
        PresortedRunRows = presortedRunRows,
        IntegerPairSortRows = integerPairSortRows,
        DistinctCountInputRows = distinctCountInputRows,
        DistinctCountUniqueRows = distinctCountUniqueRows,
        FilteredDistinctCountGroups = filteredDistinctCountGroups,
        FilteredDistinctCountRejectedGroups = filteredDistinctCountRejectedGroups,
        DistinctCountProbeRejectedGroups = distinctCountProbeRejectedGroups,
        BatchPredicateRows = batchPredicateRows,
        ParquetDecodeRuns = parquetDecodeRuns,
        ParquetDecodeGroups = parquetDecodeGroups,
        ParquetDecoderCalls = ParquetDecoder?.Calls ?? 0,
        ParquetDecoderBatches = ParquetDecoder?.Batches ?? 0,
        ParquetDecoderRows = ParquetDecoder?.Rows ?? 0,
        ParquetPairRows = ParquetDecoder?.PairRows ?? 0,
        ParquetDecimalRows = ParquetDecoder?.DecimalRows ?? 0,
        MaxParquetDecoderBatchRows = ParquetDecoder?.MaxBatchRows ?? 0,
        ParquetSlicedParents = ParquetParents?.Batches ?? 0,
        PeakParquetSlicedParents = ParquetParents?.PeakCount ?? 0,
        PeakParquetSlicedParentBytes = ParquetParents?.PeakBytes ?? 0,
        CurrentParquetSlicedParentBytes = ParquetParents?.LiveBytes ?? 0,
        ParquetQueuedBatches = ParquetQueue?.Batches ?? 0,
        ParquetQueuedBytes = ParquetQueue?.Bytes ?? 0,
        PeakParquetQueuedBatches = ParquetQueue?.PeakCount ?? 0,
        PeakParquetQueuedBytes = ParquetQueue?.PeakBytes ?? 0,
        CurrentParquetQueuedBatches = ParquetQueue?.LiveCount ?? 0,
        CurrentParquetQueuedBytes = ParquetQueue?.LiveBytes ?? 0,
        ParquetReaderPoolAllocations = readerPool?.Pool.NumAllocations ?? 0,
        ParquetReaderPoolAllocatedBytes = readerPool?.Pool.TotalBytesAllocated ?? 0,
        PeakParquetReaderPoolBytes = readerPool?.Pool.MaxMemory ?? 0,
        CurrentParquetReaderPoolBytes = readerPool?.Pool.BytesAllocated ?? 0,
        ParquetDecoderMilliseconds = ParquetDecoder?.ReadMilliseconds ?? 0,
        ParquetReaderWaitMilliseconds = ParquetDecoder?.WaitMilliseconds ?? 0,
        PreJoinFilterRows = preJoinFilterRows,
        PreJoinFilterRejectedRows = preJoinFilterRejectedRows,
        FusedAggregateInputRows = fusedAggregateInputRows,
        FusedAggregateSelectedRows = fusedAggregateSelectedRows,
        DenseSelectionRows = denseSelectionRows,
        DirectPairReductionRows = directPairReductionRows,
        RangeDistinctSegments = rangeDistinctSegments,
        RangeDistinctRows = rangeDistinctRows,
        ParallelJoinProbeRows = parallelJoinProbeRows,
        MaxJoinProbeWorkers = maxJoinProbeWorkers,
        MultiAggregateRows = multiAggregateRows,
        MultiAggregateMetricUpdates = multiAggregateMetricUpdates,
        ParquetAggregateReuseRows = parquetAggregateReuseRows,
        ParquetPageReuseRows = parquetPageReuseRows,
        ParquetPageReuseGroups = parquetPageReuseGroups,
        ParquetPageCacheBypasses = parquetPageCacheBypasses,
        ClusteredDistinctCountRows = clusteredDistinctCountRows,
        SparseJoinProbeRows = sparseJoinProbeRows,
        SparseJoinProbeMisses = sparseJoinProbeMisses,
        CompactReplayBuildRows = compactReplayBuildRows,
        CompactReplayProbeRows = compactReplayProbeRows,
        ParquetFilterReuseRows = parquetFilterReuseRows,
        ParquetFilterColumnsSkipped = parquetFilterColumnsSkipped,
        TypedDistinctCountRows = typedDistinctCountRows,
        ClusteredPairSortRows = clusteredPairSortRows,
        CompactKeyBuildRows = compactKeyBuildRows,
        CompactBitmapBuildRows = compactBitmapBuildRows,
        CompactKeyProbeRows = compactKeyProbeRows,
        NarrowedPairSpillRows = narrowedPairSpillRows,
        ReplayedPairRows = replayedPairRows,
        VectorJoinProbeRows = vectorJoinProbeRows,
        FilterColumnsDropped = filterColumnsDropped,
        FilterValuesSkipped = filterValuesSkipped,
        BatchJoinProbeRows = batchJoinProbeRows,
        ParallelMergeRows = parallelMergeRows,
        MaxMergeWorkers = maxMergeWorkers,
        ParallelSortRows = parallelSortRows,
        MaxSortWorkers = maxSortWorkers,
        ParallelAggregateRows = parallelAggregateRows,
        MaxAggregateWorkers = maxAggregateWorkers,
        BatchDecimalRows = batchDecimalRows,
        AdjustedProductRows = adjustedProductRows,
        ReusedDecimalRows = reusedDecimalRows,
        PairDecimalGroupRows = pairDecimalGroupRows,
        OrderedPairDecimalRows = orderedPairDecimalRows,
        PairDecimalCombinedRows = pairDecimalCombinedRows,
        CompactStringGroupHits = compactStringGroupHits,
        CompactStringGroupMisses = compactStringGroupMisses,
        TextIntegerGroupHits = textIntegerGroupHits,
        TextIntegerGroupMisses = textIntegerGroupMisses,
        AggregateResidentGroups = residentGroups,
        AggregateResidentRows = residentRows,
        AggregateBoundInputRows = boundInputRows,
        AggregateOverflowRows = overflowRows,
        ArrowScans = arrowScans,
        ArrowRowsRead = arrowRows,
        ArrowBatchesRead = arrowBatches
    };

    internal static IEnumerable<RecordBatch> Execute(Relation plan, EngineOptions options, CancellationToken token,
        Action<QueryMetrics>? onCompleted)
    {
        var resources = new QueryResources(options) { cancellation = token };
        resources.memory.Reclaim = resources.ParquetScans.ReleaseIdlePages;
        IEnumerator<RecordBatch>? reader = null;
        try
        {
            while (true)
            {
                RecordBatch batch;
                var previous = active;
                active = resources;
                try
                {
                    token.ThrowIfCancellationRequested();
                    reader ??= plan.Read(token).GetEnumerator();
                    if (!reader.MoveNext()) yield break;
                    batch = reader.Current;
                }
                finally { active = previous; }
                yield return batch;
            }
        }
        finally
        {
            var previous = active;
            active = resources;
            try
            {
                using var scans = resources.ParquetScans;
                reader?.Dispose();
            }
            finally
            {
                active = previous;
                // Close readers and scan caches before sampling their native pool.
                using var pool = resources.readerPool;
                onCompleted?.Invoke(resources.Snapshot());
            }
        }
    }
}

// Accounts are confined to one synchronous query execution. Multiple operators
// draw concurrently-live reservations from that query's common memory or disk budget.
internal sealed class ResourceBudget(long limit, string optionName)
{
    internal Action? Reclaim { get; set; }
    internal long Used { get; private set; }
    internal long Peak { get; private set; }
    internal long Available => limit - Used;
    internal string Description => $"{optionName} ({limit} bytes)";

    internal bool TryReserve(long bytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        if (bytes > Available) return false;
        Used += bytes;
        Peak = Math.Max(Peak, Used);
        return true;
    }

    internal void Release(long bytes) => Used -= bytes;
}

internal sealed class ResourceAccount(ResourceBudget budget, string name) : IDisposable
{
    private bool closed;
    internal long HeldBytes { get; private set; }
    internal long AvailableBytes => budget.Available;

    internal bool TryReserve(long bytes)
    {
        ObjectDisposedException.ThrowIf(closed, this);
        if (!budget.TryReserve(bytes)) return false;
        HeldBytes += bytes;
        return true;
    }

    internal void Reserve(long bytes)
    {
        if (TryReserve(bytes)) return;
        // Only mandatory reservations can evict cached pages. Optional scratch
        // probes and the spill budget keep their original refusal semantics.
        budget.Reclaim?.Invoke();
        if (!TryReserve(bytes)) throw new StateLimitException(
            $"{name} exceeded {budget.Description}: requested {bytes} bytes with {budget.Available} available.");
    }

    internal void Release(long bytes)
    {
        ObjectDisposedException.ThrowIf(closed, this);
        ArgumentOutOfRangeException.ThrowIfNegative(bytes);
        if (bytes > HeldBytes) throw new InvalidOperationException($"Release exceeds {name}'s reservation.");
        HeldBytes -= bytes;
        budget.Release(bytes);
    }

    internal void Replace(long previous, long next)
    {
        if (next > previous) Reserve(next - previous);
        else if (previous > next) Release(previous - next);
    }

    public void Dispose()
    {
        if (closed) return;
        budget.Release(HeldBytes);
        HeldBytes = 0;
        closed = true;
    }
}
