using System.Text.Json;
using Apache.Arrow;
using Microsoft.Win32.SafeHandles;

namespace RePark;

public static partial class QueryEngine
{
    private static Relation ReuseParquetScan(ParquetReusePlan.Slot slot, Schema raw, Relation filtered,
        SelectIndices? select, SelectionOutput? output, JsonElement? predicate, EngineOptions options, bool coalesce)
    {
        // Both ordinary and segmented consumers visit the same logical row
        // order. The mask uses file offsets independent of Arrow batch sizes.
        bool Eligible() => slot.Repeated && (slot.Filtered || slot.SharedOutput is not null || slot.Projection is not null);
        return filtered with
        {
            Read = token => Eligible() ? Read(token) : filtered.Read(token),
            // A shared prefix must contain the same rows for every consumer.
            ReadPayload = filtered.ReadPayload is { } readPayload
                ? (probe, token) => Eligible() ? Read(token) : readPayload(probe, token) : null,
            ReadProbe = filtered.ReadProbe is { } readProbe
                ? (probe, token) => Eligible() ? Read(token, probe) : readProbe(probe, token) : null,
            KeyRanges = (key, token) => Eligible() ? Ranges(key, token) : filtered.KeyRanges!(key, token)
        };

        IEnumerable<RecordBatch> Read(CancellationToken token, ProbeSelection? probe = null)
        {
            foreach (var range in Ranges(-1, token, probe))
                foreach (var batch in range.Read(token)) yield return batch;
        }

        IEnumerable<Relation> Ranges(int ordinal, CancellationToken token, ProbeSelection? probe = null)
        {
            var resources = QueryResources.Current;
            var cache = resources.ParquetScans;
            if (cache.Acquire(slot, token) is not { } entry)
            {
                if (ordinal < 0) yield return filtered;
                else foreach (var part in filtered.KeyRanges!(ordinal, token)) yield return part;
                yield break;
            }

            bool replay = entry.Ready;
            long offset = 0;
            bool valid = true;
            var schema = replay ? filtered.Schema : raw;
            int key = replay || ordinal < 0 || output is null ? ordinal : output.SourceOrdinal(ordinal);
            try
            {
                var projection = slot.Projection;
                if (!replay && options.ReuseParquetPages && (slot.SharedOutput ?? projection?.Shared) is { } shared)
                    entry.StartPages(shared, options, slot.Replays);

                // A ranged consumer needs its own proof of key boundaries.
                // A flat consumer can resume at any complete row group.
                int skipGroups = 0;
                if (replay && ordinal < 0 && entry.Prefix is { } cached)
                {
                    if (projection is not null && projection.IsWide(schema))
                    {
                        foreach (var part in ParquetScan.ReplayProjection(slot.Path, entry.Handle, schema,
                            cached, projection, options, coalesce, token)) yield return part;
                        yield break;
                    }
                    yield return new Relation(schema, cached.Read);
                    offset = cached.RawRows;
                    skipGroups = cached.Groups;
                    if (slot.Filtered) resources.RecordParquetFilterReuse(offset, raw.FieldsList.Count - schema.FieldsList.Count);
                    if (offset == entry.Rows) yield break;
                }
                using var scratch = replay && slot.Filtered ? resources.MemoryAccount("Parquet replay selection") : null;
                var selection = scratch is null ? output : SelectionOutput.ForPairReplay(schema, options.BatchSize, scratch);
                bool verifyRows = !replay && projection is not null && entry.Prefix is not null;
                var parts = ParquetScan.PinnedRanges(slot.Path, entry.Handle, schema,
                    replay ? null : predicate, options, coalesce && !verifyRows, key, token, skipGroups, verifyRows);
                foreach (var part in parts)
                {
                    // Opening the range validates even a new projection's
                    // schema. An empty selection needs no data pages at all.
                    if (replay && slot.Filtered && entry.Mask.IsEmpty)
                    {
                        resources.RecordParquetFilterReuse(entry.Rows, raw.FieldsList.Count - schema.FieldsList.Count);
                        yield break;
                    }
                    var selected = slot.Filtered ? FilterRows(part, Apply, output: selection) : part;
                    yield return !replay && entry.Prefix is { } capture
                        ? capture.Capture(selected, projection?.CaptureColumns(schema)) : selected;
                }
                // Pruned groups and early disposal leave a partial mask. Only
                // a complete traversal of all physical rows may be replayed.
                if (!replay && valid) entry.Seal(token);
            }
            finally
            {
                if (!entry.Ready) cache.Discard(slot);
            }

            int Apply(RecordBatch batch, int[] positions, CancellationToken ct)
            {
                if (!replay)
                {
                    int matches = select!(batch, positions, ct);
                    if (valid) valid = entry.Mask.Append(batch.Length, positions.AsSpan(0, matches), ct);
                    if (valid) entry.ObserveSelection();
                    // The mask owns the full predicate result. Only the
                    // private positions can be narrowed, and only after
                    // page capture is disabled or has been abandoned.
                    if (entry.Prefix is not null || probe is not { } first) return matches;
                    int column = output?.SourceOrdinal(first.Ordinal) ?? first.Ordinal;
                    return first.Select(batch.Column(column), positions, matches, ct);
                }
                int count = entry.Mask.Select(offset, batch.Length, positions, ct);
                resources.RecordParquetFilterReuse(batch.Length, offset == 0
                    ? raw.FieldsList.Count - schema.FieldsList.Count : 0);
                offset += batch.Length;
                return probe is { } active ? active.Select(batch.Column(active.Ordinal), positions, count, ct) : count;
            }
        }
    }
}

internal static partial class ParquetScan
{
    internal static IEnumerable<Relation> PinnedRanges(string path, SafeFileHandle handle, Schema schema,
        JsonElement? predicate, EngineOptions options, bool coalesce, int ordinal, CancellationToken token, int skipGroups,
        bool verifyRows = false) =>
        ReadKeyRanges(path, schema, schema.FieldsList.Select(f => f.Name).ToHashSet(StringComparer.Ordinal),
            predicate, options.BatchSize, options.ParquetParallelism, coalesce, ordinal, token, handle, skipGroups, verifyRows);
}
