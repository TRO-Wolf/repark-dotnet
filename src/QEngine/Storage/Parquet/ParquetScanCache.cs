using System.Text.Json;
using Apache.Arrow;
using Microsoft.Win32.SafeHandles;
using ParquetSharp.Arrow;

namespace QEngine;

// The plan holds only the identity of repeated scans. Every enumeration has
// its own cache, including two concurrent executions of the same bound plan.
internal sealed class ParquetReusePlan
{
    private readonly Dictionary<(string Path, string Predicate), Slot> slots = [];

    internal sealed class Slot(string path, Schema output, bool filtered)
    {
        internal string Path { get; } = path;
        internal bool Filtered { get; } = filtered;
        internal int Replays { get; set; }
        internal bool Repeated => Replays > 0;
        internal Schema? SharedOutput { get; set; } = output;
    }

    internal Slot Register(string path, JsonElement? predicate, Schema output)
    {
        var key = (path, predicate?.GetRawText() ?? string.Empty);
        if (slots.TryGetValue(key, out var existing))
        {
            existing.Replays++;
            if (existing.SharedOutput is { } first && !QueryEngine.SchemaMatches(first, output))
                existing.SharedOutput = null;
            return existing;
        }
        return slots[key] = new Slot(path, output, predicate.HasValue);
    }
}

internal sealed class ParquetScanCache : IDisposable
{
    // Limit pinned descriptors and the total fraction of memory used by masks.
    private const int MaxEntries = 4;
    private readonly Dictionary<ParquetReusePlan.Slot, Entry> entries = [];

    internal sealed class Entry(SafeFileHandle handle, ParquetSelectionMask? mask, long rows, int groups) : IDisposable
    {
        internal long Rows => rows;
        internal SafeFileHandle Handle => handle;
        internal ParquetSelectionMask Mask => mask ?? throw new InvalidOperationException("Unfiltered scan has no mask.");
        internal bool Ready { get; private set; }

        internal ParquetPagePrefix? Prefix { get; private set; }

        private const int SampleRows = 65_536;
        private long nextSample = long.MaxValue;
        private long targetRows;

        internal void StartPages(Schema schema, EngineOptions options, int replays)
        {
            if (ParquetPageBuffer.TryCreate(schema, options, QueryResources.Current) is not { } pages) return;
            Prefix = new ParquetPagePrefix(pages);
            if (!options.AdaptiveParquetPages || rows <= SampleRows) return;

            // Require the anticipated replays together to avoid decoding at
            // least a third of one pass. Saturate the reuse credit at four.
            targetRows = pages.RowCapacity * 3 * Math.Min(replays, 4);
            if (rows <= targetRows) return;
            if (mask is null) DeclinePages();
            else nextSample = SampleRows;
        }

        internal void ObserveSelection()
        {
            // A sample influences only whether bytes are retained. The exact
            // bitmap is still populated and must cover every physical row.
            if (mask is null || mask.AppendedRows < nextSample || Prefix is null) return;
            nextSample = mask.AppendedRows * 2;
            if ((double)mask.SelectedRows * rows > (double)targetRows * mask.AppendedRows)
                DeclinePages();
        }

        private void DeclinePages()
        {
            ReleaseIdlePages();
            QueryResources.Current.RecordParquetPageCacheBypass();
            // An unfiltered pass can continue reading the pinned file with
            // no payload, even if another consumer starts before it finishes.
            if (mask is null) Ready = true;
        }

        internal void Seal(CancellationToken token)
        {
            if (mask is null ? Prefix?.ObservedRows != rows : !mask.Complete()) return;
            if (Prefix is { } prefix && !prefix.Seal(handle, mask, rows, groups, token))
            {
                prefix.Dispose();
                Prefix = null;
            }
            Ready = mask is not null || Prefix is not null;
        }

        internal void ReleaseIdlePages()
        {
            if (Prefix is not { InUse: false } cached) return;
            Prefix = null;
            cached.Dispose();
        }

        public void Dispose()
        {
            Prefix?.Dispose();
            mask?.Dispose();
            handle.Dispose();
        }
    }

    internal Entry? Acquire(ParquetReusePlan.Slot slot, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();

        // A nested consumer may run before the producer finishes. Never use
        // an incomplete bitmap, or write a second stream into its positions.
        if (entries.TryGetValue(slot, out var existing)) return existing.Ready ? existing : null;
        if (entries.Count >= MaxEntries) return null;
        var handle = File.OpenHandle(slot.Path, FileMode.Open, FileAccess.Read, FileShare.Read, FileOptions.RandomAccess);
        bool retained = false;
        try
        {
            using var reader = new FileReader(new ParquetInput(handle));
            using var parquet = reader.ParquetReader;
            using var metadata = parquet.FileMetaData;
            // A pruned group must leave a hole in the mask. Verify that the
            // declared total accounts for every group before using it to seal.
            long rows = 0;
            for (int index = 0; index < reader.NumRowGroups; index++)
            {
                token.ThrowIfCancellationRequested();
                using var group = parquet.RowGroup(index);
                long count = group.MetaData.NumRows;
                if (count < 0 || count > metadata.NumRows - rows) return null;
                rows += count;
            }
            if (rows != metadata.NumRows) return null;
            var mask = slot.Filtered ? ParquetSelectionMask.TryCreate(rows, QueryResources.Current) : null;
            if (slot.Filtered && mask is null) return null;
            var entry = new Entry(handle, mask, rows, reader.NumRowGroups);
            entries.Add(slot, entry);
            retained = true;
            return entry;
        }
        finally { if (!retained) handle.Dispose(); }
    }

    internal void ReleaseIdlePages()
    {
        foreach (var entry in entries.Values) entry.ReleaseIdlePages();
    }

    internal void Discard(ParquetReusePlan.Slot slot)
    {
        if (entries.Remove(slot, out var entry)) entry.Dispose();
    }

    public void Dispose()
    {
        foreach (var entry in entries.Values) entry.Dispose();
        entries.Clear();
    }
}
