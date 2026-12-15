using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

public static partial class QueryEngine
{
    private static Relation ReuseParquetAggregate(ParquetReusePlan.Slot slot, JsonElement node,
        Relation aggregate, EngineOptions options)
    {
        var keys = node.GetProperty("keys");
        var metrics = node.GetProperty("metrics");
        if (keys.GetArrayLength() != 1 || metrics.GetArrayLength() != 1 ||
            metrics[0].GetProperty("fn").GetString() != "sum" ||
            aggregate.Schema[0].DataType is not (Int32Type or Int64Type) ||
            aggregate.Schema[1].DataType is not Decimal128Type) return aggregate;

        slot.RegisterAggregate(keys, metrics);
        return aggregate with { Read = token => slot.ShareAggregate ? Read(token) : aggregate.Read(token) };

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            var resources = QueryResources.Current;
            var cache = resources.ParquetScans;
            if (cache.Lookup(slot) is { } existing)
            {
                // A nested consumer can arrive while the first reduction is
                // suspended. It must neither see nor extend a partial result.
                var batches = existing.AggregateReady
                    ? existing.ReplayAggregate(aggregate.Schema, token) : aggregate.Read(token);
                foreach (var batch in batches) yield return batch;
                yield break;
            }

            ParquetScanCache.Entry? producer = null;
            bool first = true;
            try
            {
                foreach (var batch in aggregate.Read(token))
                {
                    try
                    {
                        // Only a fully traversed, pinned source can authorize replay.
                        // Refusal or reclamation during any page abandons the whole sum.
                        if (first)
                        {
                            first = false;
                            if (cache.Lookup(slot) is { Ready: true } entry)
                            {
                                producer = entry;
                                entry.Aggregate = ParquetPageBuffer.TryCreate(aggregate.Schema, options, resources);
                            }
                        }
                        if (producer?.Aggregate is { } pages && !pages.TryAppend(batch, token))
                            producer.DropAggregate();
                    }
                    catch { batch.Dispose(); throw; }
                    yield return batch;
                }
                token.ThrowIfCancellationRequested();
                if (producer?.Aggregate is { Rows: > 0 })
                {
                    producer.ReleasePrefix();
                    producer.AggregateReady = true;
                }
            }
            finally
            {
                if (producer is { AggregateReady: false }) producer.DropAggregate();
            }
        }
    }
}
