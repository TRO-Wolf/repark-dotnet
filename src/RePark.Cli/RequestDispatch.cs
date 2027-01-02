using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using RePark;
using RePark.Iceberg;

namespace RePark.Cli;

internal enum RequestMode { OneShot, Duplex, Worker }

internal static partial class RequestDispatch
{
    private const string PartitionAnalysisMetadata = "repark.partition.required_ordinals";
    private static readonly JsonSerializerOptions PlanJsonOptions = new() { MaxDepth = 256 };

    public static async Task Execute(JsonObject request, Stream inputStream, Stream output, RequestMode mode,
        Guid queryId, CancellationToken cancellation, CancellationTokenSource deadline, WorkerPlanCache? plans = null,
        WorkerParquetPages? pages = null, MergePhaseProfile? mergeProfile = null, IcebergRemoteCache? remoteCache = null)
    {
        int? version = request["version"]?.GetValue<int>();
        if (mode == RequestMode.Worker && version != 3)
            throw new ArgumentException("Worker requests require protocol version 3.");
        if (version is not (1 or 2 or 3)) throw new ArgumentException("Expected protocol version 1, 2 or 3.");
        if (request["options"]?["timeoutMilliseconds"] is { } timeout)
        {
            int ms = timeout.GetValue<int>();
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(ms);
            deadline.CancelAfter(ms);
        }
        using var execution = CancellationTokenSource.CreateLinkedTokenSource(cancellation, deadline.Token);
        var token = execution.Token;
        token.ThrowIfCancellationRequested();
        using var oneShotCache = remoteCache is null && mode != RequestMode.Worker
            ? IcebergRemoteCache.CreateFromEnvironment()
            : null;
        await Dispatch(request, inputStream, output, mode, queryId, token, plans, pages, mergeProfile, remoteCache ?? oneShotCache);
        token.ThrowIfCancellationRequested();
    }

    private static async Task Dispatch(JsonObject request, Stream inputStream, Stream output, RequestMode mode,
        Guid queryId, CancellationToken token, WorkerPlanCache? plans, WorkerParquetPages? pages, MergePhaseProfile? mergeProfile,
        IcebergRemoteCache? remoteCache)
    {
        int version = request["version"]!.GetValue<int>();
        bool duplex = mode == RequestMode.Duplex;
        bool worker = mode == RequestMode.Worker;
        string action = request["action"]?.GetValue<string>() ?? throw new ArgumentException("Missing action.");
        if (request.ContainsKey("mergeRebindTargetSnapshot") && action != "icebergRowMutation")
            throw new ArgumentException("A rebound MERGE target requires the icebergRowMutation action.");
        if (action == "workerRuntime")
        {
            if (!worker) throw new ArgumentException("workerRuntime requires a persistent version-3 worker.");
            await WriteText(output, WorkerRuntime(), token);
            return;
        }
        if (action == "workerMemory")
        {
            if (!worker) throw new ArgumentException("workerMemory requires a persistent version-3 worker.");
            await WriteText(output, WorkerMemory(request), token);
            return;
        }
        if (worker && action is not ("execute" or "analyze" or "profile" or "explain" or "parseSql" or "sqlStatement" or "streamingStateStep" or "icebergInspect" or "icebergPin" or "icebergCacheControl"))
            throw new ArgumentException($"Action '{action}' is not supported in worker mode.");
        if (duplex != (action == "executePartitionStream"))
            throw new ArgumentException("The executePartitionStream action requires --stream-partition.");
        if (action is "shuffle" or "analyze" or "analyzePartition" or "executePartition" or "executePartitionStream" or "parseSql" or "sqlStatement" or "streamingStateStep" or "icebergInspect" or "icebergPin" or "icebergCacheControl" or "icebergFilePages" or "icebergMerge" or "icebergRowMutation" or "icebergWrite" or "icebergWriteChecked" or "icebergCreateEmpty" or "icebergReplaceTable" or "icebergEvolve" or "icebergPartition" or "icebergProperties" or "icebergSortOrder" or "icebergCompact" or "icebergNamespace" or "icebergDropNamespace" or "icebergDropTable" or "icebergRenameTable" or "icebergInitJournal" or "icebergReconcile" or "icebergInspectUploads" or "icebergEpochRejection" or "icebergFence" or "icebergRecoverMergeStaging" or "icebergInspectMergePromotion" or "icebergFenceMerge" or "icebergReserveMerge" or "icebergRegisterReader" or "icebergReleaseReader" or "icebergLookupMerge" or "icebergFormatUpgrade" or "icebergRef" or "icebergDelete" or "icebergMetadataTable" or "icebergMaintenance" or "icebergRemoteCatalog" or "parquetGroups" &&
            version != 3)
            throw new ArgumentException($"{action} requires protocol version 3.");
        if (action == "icebergCacheControl")
        {
            await WriteText(output, HandleCacheControl(request, remoteCache), token);
            return;
        }
        if (action == "sqlStatement")
        {
            await WriteText(output, await SqlStatementExecutor.RunAsync(request, worker, remoteCache, token, mergeProfile: mergeProfile), token);
            return;
        }
        if (action == "icebergFilePages")
        {
            await IcebergFilePageStream.WriteAsync(request, output, token);
            return;
        }
        if (action == "icebergMetadataTable")
        {
            var (rel, owner) = await IcebergRequests.MetadataTableAsync(request, token);
            using (owner)
                await WriteArrow(output, rel.Schema, rel.Read(token), token);
            return;
        }
        if (action == "icebergFormatUpgrade")
        {
            await WriteText(output, await IcebergRequests.FormatUpgradeAsync(request, token), token);
            return;
        }
        if (action == "icebergRef")
        {
            await WriteText(output, await IcebergRequests.RefAsync(request, token), token);
            return;
        }
        if (action == "icebergMaintenance")
        {
            await WriteText(output, await IcebergRequests.MaintenanceAsync(request, token), token);
            return;
        }
        if (action == "icebergRemoteCatalog")
        {
            await WriteText(output, await IcebergRemoteRequests.CatalogCommandAsync(request, token), token);
            return;
        }
        if (action == "icebergSortOrder")
        {
            await WriteText(output, await IcebergRequests.SortOrderAsync(request, token), token);
            return;
        }
        if (action == "icebergDelete" && request["deleteKind"]?.GetValue<string>() != "equality")
        {
            await WriteText(output, await IcebergRequests.DeleteAsync(request, null, ReadOptions(request["options"]), token), token);
            return;
        }
        if (action == "icebergCreateEmpty")
        {
            await WriteText(output, await IcebergRequests.CreateEmptyAsync(request, ReadInputSchema(request), token), token);
            return;
        }
        if (action == "icebergReplaceTable" && request.ContainsKey("inputSchema"))
        {
            await WriteText(output, await IcebergRequests.ReplaceTableAsync(request, ReadInputSchema(request), null, ReadOptions(request["options"]), token), token);
            return;
        }
        if (action == "icebergCompact")
        {
            await WriteText(output, await IcebergRequests.CompactAsync(request, ReadOptions(request["options"]), token), token);
            return;
        }
        if (action == "icebergPartition")
        {
            await WriteText(output, await IcebergRequests.PartitionAsync(request, token), token);
            return;
        }
        if (action == "icebergEvolve")
        {
            await WriteText(output, await IcebergRequests.EvolveAsync(request, token), token);
            return;
        }
        if (action == "icebergProperties")
        {
            await WriteText(output, await IcebergRequests.PropertiesAsync(request, token), token);
            return;
        }
        if (action is "icebergNamespace" or "icebergDropNamespace" or "icebergDropTable" or "icebergRenameTable" or "icebergInitJournal" or "icebergReconcile" or "icebergInspectUploads" or "icebergEpochRejection" or "icebergFence" or "icebergRecoverMergeStaging" or "icebergInspectMergePromotion" or "icebergFenceMerge" or "icebergReserveMerge" or "icebergRegisterReader" or "icebergReleaseReader" or "icebergLookupMerge")
        {
            await WriteText(output, await IcebergRequests.CommandAsync(request, action, token), token);
            return;
        }
        if (action is "icebergPin" or "icebergInspect")
        {
            await WriteText(output, await IcebergRequests.ReadAsync(request, token, remoteCache), token);
            return;
        }
        if (action == "parquetGroups")
        {
            var files = JsonSerializer.SerializeToElement(request["files"]);
            await WriteText(output, JsonSerializer.Serialize(QueryEngine.PlanParquetGroups(files, token)), token);
            return;
        }
        if (action == "parseSql")
        {
            string text = request["sql"]?.GetValue<string>() ?? throw new ArgumentException("Missing sql.");
            await WriteText(output, SqlPlanner.ParseCatalogQuery(text).ToJsonString(), token);
            return;
        }
        if (action is not ("execute" or "explain" or "profile" or "streamingStateStep" or "icebergMerge" or "icebergRowMutation" or "icebergWrite" or "icebergWriteChecked" or "icebergReplaceTable" or "icebergDelete" or "shuffle" or "analyze" or "analyzePartition" or "executePartition" or "executePartitionStream"))
            throw new ArgumentException($"Unknown action '{action}'.");
        var options = ReadOptions(request["options"]);
        if (action != "icebergRowMutation" && IcebergRequests.HasMergeFields(request))
            throw new ArgumentException("SQL MERGE requires the icebergRowMutation action.");
        if (action is "icebergWrite" or "icebergWriteChecked" &&
            (request.ContainsKey("predicate") || request.ContainsKey("updateClause") || request.ContainsKey("assignments")))
            throw new ArgumentException("Predicate writes require the icebergRowMutation action.");
        IcebergRequests.Mutation? mutation;
        using (mergeProfile?.Measure("mutation-parse-catalog"))
            mutation = action == "icebergRowMutation" ? IcebergRequests.ParseMutation(request) : null;
        if (mutation is { RequiresInput: false })
        {
            // DELETE and UPDATE have no incoming relation. Never open sources or execute an incidental plan.
            await WriteText(output, await mutation.ApplyAsync(null, options, token), token);
            return;
        }
        if (pages is not null)
        {
            pages.BeginRequest(options);
            if (options.ReuseParquetPages) options = options with { WorkerPages = pages };
        }
        using var remoteScope = new IcebergExecutionContextScope();
        options = options with { RemoteCache = remoteCache, ExecutionRemoteScope = remoteScope };
        if (action is "analyzePartition" or "executePartition" or "executePartitionStream")
        {
            if (request.ContainsKey("plan") || request.ContainsKey("bindings"))
                throw new ArgumentException("Partition requests accept a single SQL statement.");
            var sql = request["sql"]?.GetValue<string>() ?? throw new ArgumentException("Missing sql.");
            if (action == "analyzePartition")
            {
                if (request.ContainsKey("sources"))
                    throw new ArgumentException("Partition analysis accepts only a typed input schema.");
                var analysis = QueryEngine.AnalyzePartition(sql, ReadInputSchema(request), options);
                var schema = request["includeRequiredColumns"]?.GetValue<bool>() == true
                    ? AddPartitionAnalysisMetadata(analysis)
                    : analysis.OutputSchema;
                await WriteArrow(output, schema, [], token);
            }
            else if (duplex)
            {
                if (request.ContainsKey("sources") || request.ContainsKey("inputSchema"))
                    throw new ArgumentException("Duplex partition input must be an Arrow stream on stdin.");
                using var tracked = new PartitionInputStream(inputStream);
                using var reader = new ArrowStreamReader(tracked, leaveOpen: true);
                var partition = QueryEngine.BindPartition(sql, reader, options);
                await WriteArrow(output, partition.Schema, partition.Read(token), token, async () =>
                {
                    if (tracked.SawEof || (await inputStream.ReadAsync(new byte[1], token)) != 0)
                        throw new ArgumentException("Missing Arrow input end marker or trailing input bytes.");
                });
            }
            else
            {
                var (input, parquet) = ReadSources(request["sources"]);
                if (input.Count != 1 || parquet.Count != 0 || !input.TryGetValue("input", out var path))
                    throw new ArgumentException("Partition execution requires exactly one IPC source named 'input'.");
                var partition = QueryEngine.BindPartition(sql, path, options);
                await WriteArrow(output, partition.Schema, partition.Read(token), token);
            }
            return;
        }
        var (catalog, parquetSources) = ReadSources(request["sources"]);
        JsonObject? plan = null;
        bool reused = false;
        JsonElement compiled;
        using (mergeProfile?.Measure("plan-prepare"))
            compiled = plans is not null && action != "explain"
                ? plans.Prepare(request, parquetSources, out reused)
                : JsonSerializer.SerializeToElement(
                    plan = PlanPreparation.Prepare(request, parquetSources), PlanJsonOptions);
        if (action == "streamingStateStep")
        {
            var streamingObj = request["streaming"] as JsonObject
                ?? throw new ArgumentException("streamingStateStep requires a 'streaming' object.");
            var preparedStreaming = (JsonObject)streamingObj.DeepClone();
            if (preparedStreaming["watermark"] is JsonObject wmObj && wmObj["preWatermarkPlan"] is JsonObject preWmNode)
            {
                var preWmReq = new JsonObject { ["plan"] = preWmNode.DeepClone() };
                if (request["bindings"] is JsonObject b) preWmReq["bindings"] = b.DeepClone();
                wmObj["preWatermarkPlan"] = PlanPreparation.Prepare(preWmReq, parquetSources);
            }
            var stepResult = QueryEngine.ExecuteStreamingStateStep(
                compiled,
                JsonSerializer.SerializeToElement(preparedStreaming),
                catalog,
                options,
                token);
            await WriteText(output, JsonSerializer.Serialize(stepResult, JsonSerializerOptions.Web), token);
            return;
        }
        if (mutation is not null)
        {
            var pins = mutation.IsMerge ? IcebergRequests.MergePins(compiled).ToArray() : null;
            Relation incoming;
            using (mergeProfile?.Measure("source-bind"))
                incoming = QueryEngine.Bind(compiled, catalog, options);
            string receipt;
            using (mergeProfile?.Measure("mutation-execute-receipt"))
                receipt = await mutation.ApplyAsync(incoming, options, token, pins);
            using (mergeProfile?.Measure("response-write"))
                await WriteText(output, receipt, token);
            return;
        }
        if (action == "icebergMerge")
        {
            var source = QueryEngine.Bind(compiled, catalog, options);
            await WriteText(output, await IcebergRequests.MergeAsync(request, source, options, token), token);
            return;
        }
        if (action is "icebergWrite" or "icebergWriteChecked")
        {
            if (action == "icebergWriteChecked" && request["expectedSchemaId"] is null && request["expectedSpecId"] is null)
                throw new ArgumentException("A checked Iceberg write requires an expected schema or partition spec.");
            var writeInput = QueryEngine.Bind(compiled, catalog, options);
            await WriteText(output, await IcebergRequests.WriteAsync(request, writeInput, options, token), token);
            return;
        }
        if (action == "icebergReplaceTable")
        {
            var replaceInput = QueryEngine.Bind(compiled, catalog, options);
            await WriteText(output, await IcebergRequests.ReplaceTableAsync(request, replaceInput.Schema, replaceInput, options, token), token);
            return;
        }
        if (action == "icebergDelete")
        {
            var deleteInput = QueryEngine.Bind(compiled, catalog, options);
            await WriteText(output, await IcebergRequests.DeleteAsync(request, deleteInput, options, token), token);
            return;
        }
        if (action == "profile")
        {
            QueryMetrics? metrics = null;
            var cacheBefore = remoteCache?.GetStats();
            using var host = Process.GetCurrentProcess();
            var initialCpu = host.TotalProcessorTime;
            var watch = Stopwatch.StartNew();
            var query = QueryEngine.Bind(compiled, catalog, options with { ProfileOperators = true }, report => metrics = report);
            long outputRows = 0, outputBatches = 0;
            foreach (var batch in query.Read(token))
            {
                using (batch)
                {
                    outputRows += batch.Length;
                    outputBatches++;
                }
            }
            watch.Stop();
            host.Refresh();
            var cacheAfter = remoteCache?.GetStats();
            if (metrics is null) throw new InvalidOperationException("Missing execution metrics.");
            var profile = JsonSerializer.SerializeToNode(new
            {
                queryId, outputRows, outputBatches, elapsedMilliseconds = watch.Elapsed.TotalMilliseconds,
                cpuMilliseconds = (host.TotalProcessorTime - initialCpu).TotalMilliseconds,
                hostPeakWorkingSetBytes = host.PeakWorkingSet64,
                metrics.WorkerGc, metrics.WorkerJit, metrics.Operators, metrics.PeakMemoryBytes, metrics.CurrentMemoryBytes, metrics.PeakSpillBytes,
                metrics.CurrentSpillBytes, metrics.SpillBytesWritten, metrics.SpillRuns,
                metrics.S3ObjectBytes, metrics.S3FetchedBytes, metrics.S3GetRequests,
                metrics.ParquetRowGroupsRead, metrics.ParquetRowGroupsSkipped, metrics.ParquetColumnChunksRead,
                metrics.ParquetLatePredicateRows, metrics.ParquetLateMaterializedValues, metrics.ParquetLateSkippedValues,
                metrics.ParquetLateReadCalls, metrics.ParquetLateSkipCalls, metrics.ParquetLateDecodedValues,
                metrics.AggregateResidentGroups, metrics.AggregateResidentRows, metrics.AggregateOverflowRows,
                metrics.AggregateBoundInputRows,
                metrics.JoinOrders, metrics.JoinFilterProbeRows, metrics.JoinFilterRejectedRows, metrics.JoinFilterBytes,
                metrics.BufferedLeftJoinRows,
                metrics.BufferedInnerJoinRows,
                metrics.ArrowJoinPartitionRows, metrics.IntegerJoinPartitionRows, metrics.ArrowJoinProbeRows,
                metrics.PackedJoinProbeRows, metrics.JoinProbeBatchesSaved, metrics.IndexedJoinBuildRows,
                metrics.ReusedJoinIndexRows, metrics.StridedJoinBuildRows, metrics.CountedReplayBuildRows,
                metrics.PartialAggregationInputRows, metrics.PartialAggregationOutputRows,
                metrics.OrderedPartialRows, metrics.FinalPartialRows, metrics.PartialOrderFallbacks,
                metrics.JoinChainFilterRows, metrics.JoinChainFilterRejectedRows,
                metrics.PresortedRunRows, metrics.IntegerPairSortRows,
                metrics.DistinctCountInputRows, metrics.DistinctCountUniqueRows,
                metrics.FilteredDistinctCountGroups, metrics.FilteredDistinctCountRejectedGroups,
                metrics.DistinctCountProbeRejectedGroups,
                metrics.ParquetDecodeRuns, metrics.ParquetDecodeGroups,
                metrics.ParquetDecoderCalls, metrics.ParquetDecoderBatches, metrics.ParquetDecoderRows,
                metrics.ParquetPairRows, metrics.ParquetDecimalRows,
                metrics.MaxParquetInputBufferBytes,
                metrics.ParquetInputProfiledReaders, metrics.ParquetInputReadCalls, metrics.ParquetInputReadBytes,
                metrics.MaxParquetInputReadRequestBytes, metrics.MaxParquetInputReadBytes,
                metrics.MaxParquetDecoderBatchRows, metrics.ParquetDecoderMilliseconds, metrics.ParquetReaderWaitMilliseconds,
                metrics.ParquetSlicedParents, metrics.PeakParquetSlicedParents,
                metrics.PeakParquetSlicedParentBytes, metrics.CurrentParquetSlicedParentBytes,
                metrics.ParquetQueuedBatches, metrics.ParquetQueuedBytes,
                metrics.PeakParquetQueuedBatches, metrics.PeakParquetQueuedBytes,
                metrics.CurrentParquetQueuedBatches, metrics.CurrentParquetQueuedBytes,
                metrics.ParquetReaderPoolAllocations, metrics.ParquetReaderPoolAllocatedBytes,
                metrics.PeakParquetReaderPoolBytes, metrics.CurrentParquetReaderPoolBytes,
                metrics.PreJoinFilterRows, metrics.PreJoinFilterRejectedRows,
                metrics.FusedAggregateInputRows, metrics.FusedAggregateSelectedRows, metrics.DenseSelectionRows,
                metrics.DirectPairReductionRows, metrics.RangeDistinctSegments, metrics.RangeDistinctRows,
                metrics.ParallelJoinProbeRows, metrics.MaxJoinProbeWorkers,
                metrics.MultiAggregateRows, metrics.MultiAggregateMetricUpdates,
                metrics.ParquetAggregateReuseRows, metrics.ParquetPageReuseRows, metrics.ParquetPageReuseGroups,
                metrics.ParquetPageCacheBypasses,
                metrics.ClusteredDistinctCountRows,
                metrics.SparseJoinProbeRows, metrics.SparseJoinProbeMisses,
                metrics.CompactReplayBuildRows, metrics.CompactReplayProbeRows,
                metrics.ParquetFilterReuseRows, metrics.ParquetFilterColumnsSkipped,
                metrics.TypedDistinctCountRows, metrics.ClusteredPairSortRows,
                metrics.CompactKeyBuildRows, metrics.CompactBitmapBuildRows, metrics.CompactKeyProbeRows,
                metrics.NarrowedPairSpillRows, metrics.ReplayedPairRows,
                metrics.VectorJoinProbeRows, metrics.FilterColumnsDropped, metrics.FilterValuesSkipped,
                metrics.BatchJoinProbeRows, metrics.ParallelMergeRows, metrics.MaxMergeWorkers,
                metrics.BatchPredicateRows, metrics.ParallelSortRows, metrics.MaxSortWorkers,
                metrics.ParallelAggregateRows, metrics.MaxAggregateWorkers,
                metrics.BatchDecimalRows, metrics.AdjustedProductRows, metrics.ReusedDecimalRows, metrics.PairDecimalGroupRows,
                metrics.OrderedPairDecimalRows, metrics.PairDecimalCombinedRows,
                metrics.CompactStringGroupHits, metrics.CompactStringGroupMisses,
                metrics.TextIntegerGroupHits, metrics.TextIntegerGroupMisses,
                metrics.JoinDecisions, metrics.SpillJoinDecisions, metrics.MaxParquetReadersPerScan, metrics.ArrowScans, metrics.ArrowRowsRead, metrics.ArrowBatchesRead
            }, new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase })!.AsObject();
            if (cacheBefore is not null && cacheAfter is not null)
            {
                profile["s3HeadRequests"] = Math.Max(0L, cacheAfter.S3HeadRequests - cacheBefore.S3HeadRequests);
                profile["catalogRequests"] = Math.Max(0L, cacheAfter.CatalogRequests - cacheBefore.CatalogRequests);
                profile["cacheRamHits"] = Math.Max(0L, cacheAfter.RamHits - cacheBefore.RamHits);
                profile["cacheDiskHits"] = Math.Max(0L, cacheAfter.DiskHits - cacheBefore.DiskHits);
                profile["cacheMisses"] = Math.Max(0L, cacheAfter.Misses - cacheBefore.Misses);
                profile["cacheBytesFromRam"] = Math.Max(0L, cacheAfter.BytesFromRam - cacheBefore.BytesFromRam);
                profile["cacheBytesFromDisk"] = Math.Max(0L, cacheAfter.BytesFromDisk - cacheBefore.BytesFromDisk);
                profile["cacheBytesFromS3"] = Math.Max(0L, cacheAfter.BytesFromS3 - cacheBefore.BytesFromS3);
            }
            if (worker)
            {
                profile["workerPid"] = Environment.ProcessId;
                profile["workerPlanReused"] = reused;
                profile["workerParquetCacheBytes"] = pages?.Bytes ?? 0;
                profile["workerParquetReusedRows"] = pages?.ReusedRows ?? 0;
                profile["workerParquetReusedGroups"] = pages?.ReusedGroups ?? 0;
                profile["hostPeakWorkingSetScope"] = "process_lifetime";
            }
            await WriteText(output, profile.ToJsonString(), token);
            return;
        }
        var relation = QueryEngine.Bind(compiled, catalog, options);
        if (action == "shuffle")
        {
            var spec = request["shuffle"]?.AsObject() ?? throw new ArgumentException("Missing shuffle options.");
            var keys = spec["keys"]?.AsArray().Select(k => k?.GetValue<string>() ??
                throw new ArgumentException("Expected a shuffle key name.")).ToArray() ?? throw new ArgumentException("Missing shuffle keys.");
            var parts = HashShuffle.Write(relation, keys,
                spec["buckets"]?.GetValue<int>() ?? throw new ArgumentException("Missing shuffle buckets."),
                spec["directory"]?.GetValue<string>() ?? throw new ArgumentException("Missing shuffle directory."),
                spec["maxOutputBytes"]?.GetValue<long>() ?? throw new ArgumentException("Missing maxOutputBytes."), token);
            await WriteText(output, JsonSerializer.Serialize(new
            {
                hashVersion = HashShuffle.HashVersion, workerPid = Environment.ProcessId,
                workerHost = Environment.MachineName, partitions = parts
            }, new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.CamelCase }), token);
            return;
        }
        if (action == "explain")
        {
            token.ThrowIfCancellationRequested();
            await WriteText(output, PlanPreparation.Explain(plan!, relation.Schema, options, relation.ExplainJoinPlan(token)), token);
            return;
        }

        await WriteArrow(output, relation.Schema, action == "analyze" ? [] : relation.Read(token), token);
    }

    private static string HandleCacheControl(JsonObject request, IcebergRemoteCache? remoteCache)
    {
        string op = request["op"]?.GetValue<string>() ?? "stats";
        if (remoteCache is null)
        {
            using var ephemeral = new IcebergRemoteCache();
            return JsonSerializer.Serialize(ephemeral.GetStats(), JsonSerializerOptions.Web);
        }
        switch (op)
        {
            case "stats":
                return JsonSerializer.Serialize(remoteCache.GetStats(), JsonSerializerOptions.Web);
            case "clear":
                remoteCache.Clear();
                return JsonSerializer.Serialize(remoteCache.GetStats(), JsonSerializerOptions.Web);
            case "invalidateTable":
            {
                string[] identifier = request["identifier"]?.Deserialize<string[]>() ??
                    throw new ArgumentException("invalidateTable requires an identifier.");
                string? scope = request["catalogScope"]?.GetValue<string>();
                remoteCache.InvalidateTable(scope, identifier);
                return JsonSerializer.Serialize(remoteCache.GetStats(), JsonSerializerOptions.Web);
            }
            case "configure":
            {
                var current = remoteCache.Options;
                var validation = current.ValidationMode;
                if (request["validationMode"]?.GetValue<string>() is { } modeText)
                {
                    validation = modeText.ToLowerInvariant() switch
                    {
                        "immutable" => IcebergCacheValidationMode.Immutable,
                        "etag" => IcebergCacheValidationMode.ETag,
                        _ => throw new ArgumentException($"Unsupported cache validationMode '{modeText}'.")
                    };
                }
                string? diskDirectory = current.DiskDirectory;
                if (request.ContainsKey("diskDirectory"))
                {
                    string? requestedDir = request["diskDirectory"]?.GetValue<string>();
                    if (string.IsNullOrWhiteSpace(requestedDir))
                    {
                        diskDirectory = null;
                    }
                    else
                    {
                        IcebergRemoteReadFactory.RequireCacheDirectory(requestedDir);
                        diskDirectory = Path.GetFullPath(requestedDir);
                    }
                }
                long maxDiskBytes = request["maxDiskBytes"]?.GetValue<long>() ?? current.MaxDiskBytes;
                long policyMaxDisk = IcebergRemoteReadFactory.ReadCacheMaxDiskBytesPolicy();
                if (maxDiskBytes <= 0 || maxDiskBytes > policyMaxDisk)
                    throw new UnauthorizedAccessException("Requested Iceberg cache disk size exceeds trusted process policy.");
                var updated = current with
                {
                    Enabled = request["enabled"]?.GetValue<bool>() ?? current.Enabled,
                    MaxMemoryBytes = request["maxMemoryBytes"]?.GetValue<long>() ?? current.MaxMemoryBytes,
                    DiskDirectory = diskDirectory,
                    MaxDiskBytes = maxDiskBytes,
                    BlockSizeBytes = request["blockSizeBytes"]?.GetValue<int>() ?? current.BlockSizeBytes,
                    ValidationMode = validation,
                    CatalogHeadTtlSeconds = request["catalogHeadTtlSeconds"]?.GetValue<int>() ?? current.CatalogHeadTtlSeconds
                };
                remoteCache.Configure(updated);
                return JsonSerializer.Serialize(remoteCache.GetStats(), JsonSerializerOptions.Web);
            }
            default:
                throw new ArgumentException($"Unknown icebergCacheControl op '{op}'.");
        }
    }

    private static Schema ReadInputSchema(JsonObject request)
    {
        var encoded = request["inputSchema"]?.GetValue<string>() ?? throw new ArgumentException("Missing inputSchema.");
        using var bytes = new MemoryStream(Convert.FromBase64String(encoded), writable: false);
        using var reader = new ArrowStreamReader(bytes, leaveOpen: true);
        var schema = reader.Schema;
        if (bytes.Position != bytes.Length)
            throw new ArgumentException("inputSchema must contain exactly one serialized Arrow schema message.");
        return schema;
    }

    private static Schema AddPartitionAnalysisMetadata(PartitionAnalysis analysis)
    {
        var schema = analysis.OutputSchema;
        var metadata = schema.Metadata is { } original ? new Dictionary<string, string>(original) : [];
        metadata.TryGetValue(PartitionAnalysisMetadata, out var previous);
        metadata[PartitionAnalysisMetadata] = JsonSerializer.Serialize(new
        {
            ordinals = analysis.RequiredColumns.Select(column => column.Index),
            previous
        });
        return new Schema(schema.FieldsList, metadata);
    }

    private static async Task WriteArrow(Stream output, Schema schema, IEnumerable<RecordBatch> batches, CancellationToken token,
        Func<Task>? finishInput = null)
    {
        using var writer = new ArrowStreamWriter(output, schema, leaveOpen: true);
        await writer.WriteStartAsync(token);
        bool framed = output is WorkerOutputStream;
        if (framed) await output.FlushAsync(token);
        foreach (var batch in batches)
        {
            using (batch) await writer.WriteRecordBatchAsync(batch, token);
            if (framed) await output.FlushAsync(token);
        }
        if (finishInput is not null) await finishInput();
        await writer.WriteEndAsync(token);
        await output.FlushAsync(token);
    }

    // Read only on an explicit follow-up request, after timed actions have ended.
    // The samples include process startup and dispatch of the observer itself.
    private static string WorkerRuntime()
    {
        var jit = WorkerJitSample.Capture();
        var gc = WorkerGcSample.Capture();
        return JsonSerializer.Serialize(new
        {
            workerPid = Environment.ProcessId,
            scope = "process_lifetime",
            workerJit = jit.Since(default),
            workerGc = gc.Since(default)
        }, JsonSerializerOptions.Web);
    }

    private static async Task WriteText(Stream output, string text, CancellationToken token)
    {
        using var writer = new StreamWriter(output, new UTF8Encoding(false), leaveOpen: true);
        await writer.WriteLineAsync(text.AsMemory(), token);
        await writer.FlushAsync(token);
    }

    private static (Dictionary<string, string> Paths, HashSet<string> ParquetSources) ReadSources(JsonNode? sources)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        var parquet = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (key, node) in sources?.AsObject() ?? throw new ArgumentException("Missing sources object."))
        {
            string? path;
            if (node is JsonObject descriptor)
            {
                path = descriptor["path"]?.GetValue<string>();
                var format = descriptor["format"]?.GetValue<string>();
                if (format == "parquet") parquet.Add(key);
                else if (format != "ipc") throw new ArgumentException("Source format must be ipc or parquet.");
            }
            else path = node?.GetValue<string>();
            if (string.IsNullOrEmpty(key) || path is null || !Path.IsPathFullyQualified(path))
                throw new ArgumentException("Sources require a nonempty name and an absolute local path.");
            result.Add(key, path);
        }
        return (result, parquet);
    }

    private static EngineOptions ReadOptions(JsonNode? node)
    {
        var options = node?.AsObject();
        var defaults = new EngineOptions();
        var batchSize = options?["batchSize"]?.GetValue<int>() ?? defaults.BatchSize;
        var maxState = options?["maxStateRows"]?.GetValue<int>() ?? defaults.MaxStateRows;
        if (batchSize <= 0 || maxState <= 0) throw new ArgumentException("batchSize and maxStateRows must be positive integers.");
        long memory = options?["maxMemoryBytes"]?.GetValue<long>() ?? defaults.MaxMemoryBytes;
        long spill = options?["maxSpillBytes"]?.GetValue<long>() ?? defaults.MaxSpillBytes;
        string? directory = options?["spillDirectory"]?.GetValue<string>();
        if (directory is not null && (!Path.IsPathFullyQualified(directory) || !Directory.Exists(directory)))
            throw new ArgumentException("spillDirectory must be an existing absolute directory.");
        return new(batchSize, maxState, memory, directory, spill)
        {
            ExecutionParallelism = options?["executionParallelism"]?.GetValue<int>() ?? defaults.ExecutionParallelism,
            JoinPredicatePushdown = options?["joinPredicatePushdown"]?.GetValue<bool>() ?? defaults.JoinPredicatePushdown,
            FuseFilteredAggregate = options?["fuseFilteredAggregate"]?.GetValue<bool>() ?? defaults.FuseFilteredAggregate,
            RangeDistinctCount = options?["rangeDistinctCount"]?.GetValue<bool>() ?? defaults.RangeDistinctCount,
            DirectPairReduction = options?["directPairReduction"]?.GetValue<bool>() ?? defaults.DirectPairReduction,
            UniqueJoinBounds = options?["uniqueJoinBounds"]?.GetValue<bool>() ?? defaults.UniqueJoinBounds,
            ClusteredDistinctCount = options?["clusteredDistinctCount"]?.GetValue<bool>() ?? defaults.ClusteredDistinctCount,
            AdaptiveParquetPages = options?["adaptiveParquetPages"]?.GetValue<bool>() ?? defaults.AdaptiveParquetPages,
            ParallelJoinProbe = options?["parallelJoinProbe"]?.GetValue<bool>() ?? defaults.ParallelJoinProbe,
            FuseMultiAggregate = options?["fuseMultiAggregate"]?.GetValue<bool>() ?? defaults.FuseMultiAggregate,
            ReuseParquetPages = options?["reuseParquetPages"]?.GetValue<bool>() ?? defaults.ReuseParquetPages,
            BufferParquetInput = options?["bufferParquetInput"]?.GetValue<bool>() ?? defaults.BufferParquetInput,
            SparseJoinProbe = options?["sparseJoinProbe"]?.GetValue<bool>() ?? defaults.SparseJoinProbe,
            CompactJoinReplay = options?["compactJoinReplay"]?.GetValue<bool>() ?? defaults.CompactJoinReplay,
            ReuseParquetFilters = options?["reuseParquetFilters"]?.GetValue<bool>() ?? defaults.ReuseParquetFilters,
            TypedDistinctCount = options?["typedDistinctCount"]?.GetValue<bool>() ?? defaults.TypedDistinctCount,
            FilterDistinctCount = options?["filterDistinctCount"]?.GetValue<bool>() ?? defaults.FilterDistinctCount,
            ClusteredPairSort = options?["clusteredPairSort"]?.GetValue<bool>() ?? defaults.ClusteredPairSort,
            CompactKeyJoin = options?["compactKeyJoin"]?.GetValue<bool>() ?? defaults.CompactKeyJoin,
            NarrowPairSpill = options?["narrowPairSpill"]?.GetValue<bool>() ?? defaults.NarrowPairSpill,
            VectorizedJoinProbe = options?["vectorizedJoinProbe"]?.GetValue<bool>() ?? defaults.VectorizedJoinProbe,
            NarrowFilterOutput = options?["narrowFilterOutput"]?.GetValue<bool>() ?? defaults.NarrowFilterOutput,
            LateParquetMaterialization = options?["lateParquetMaterialization"]?.GetValue<bool>() ?? defaults.LateParquetMaterialization,
            BatchJoinProbe = options?["batchJoinProbe"]?.GetValue<bool>() ?? defaults.BatchJoinProbe,
            BatchPredicates = options?["batchPredicates"]?.GetValue<bool>() ?? defaults.BatchPredicates,
            ParquetParallelism = options?["parquetParallelism"]?.GetValue<int>() ?? defaults.ParquetParallelism,
            AdaptiveAggregation = options?["adaptiveAggregation"]?.GetValue<bool>() ?? defaults.AdaptiveAggregation,
            ReorderJoins = options?["reorderJoins"]?.GetValue<bool>() ?? defaults.ReorderJoins,
            RuntimeJoinFilters = options?["runtimeJoinFilters"]?.GetValue<bool>() ?? defaults.RuntimeJoinFilters,
            ArrowJoinSpill = options?["arrowJoinSpill"]?.GetValue<bool>() ?? defaults.ArrowJoinSpill,
            PartialAggregation = options?["partialAggregation"]?.GetValue<bool>() ?? defaults.PartialAggregation,
            FuseDistinctCount = options?["fuseDistinctCount"]?.GetValue<bool>() ?? defaults.FuseDistinctCount,
            BatchDecimalExpressions = options?["batchDecimalExpressions"]?.GetValue<bool>() ?? defaults.BatchDecimalExpressions,
            CompactStringGroups = options?["compactStringGroups"]?.GetValue<bool>() ?? defaults.CompactStringGroups,
            JoinStrategy = options?["joinStrategy"]?.GetValue<string>() switch
            {
                null or "auto" => JoinStrategy.Auto,
                "build_right" => JoinStrategy.BuildRight,
                _ => throw new ArgumentException("joinStrategy must be auto or build_right.")
            }
        };
    }
}
