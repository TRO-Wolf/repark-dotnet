using Apache.Arrow;
using Microsoft.Win32.SafeHandles;
using ParquetSharp.Arrow;

namespace QEngine;

// A pair of unfiltered scans where every field of the narrower scan occurs
// unchanged in the wider one. No producer reads a column it did not request.
internal sealed class ParquetProjectionReuse(Schema shared, Schema extra, int[] fromWide, int[] restore)
{
    internal Schema Shared => shared;
    internal Schema Extra => extra;
    internal int[]? CaptureColumns(Schema schema) => IsWide(schema) ? fromWide : null;
    internal bool IsWide(Schema schema) => schema.FieldsList.Count == restore.Length;

    internal static ParquetProjectionReuse? TryCreate(Schema first, Schema second)
    {
        if (first.FieldsList.Count == second.FieldsList.Count) return null;
        var (narrow, wide) = first.FieldsList.Count < second.FieldsList.Count ? (first, second) : (second, first);
        if (narrow.FieldsList.Count == 0 || !ParquetPageBuffer.Supports(wide)) return null;

        var fromWide = narrow.FieldsList.Select(field => wide.GetFieldIndex(field.Name, StringComparer.Ordinal)).ToArray();
        if (fromWide.Any(index => index < 0) ||
            !QueryEngine.SchemaMatches(narrow, new Schema(fromWide.Select(index => wide.GetFieldByIndex(index)), wide.Metadata)))
            return null;

        // Nonnegative ordinals select shared fields. The complemented ordinals
        // select fields decoded by the second scan, in their original order.
        var restore = new int[wide.FieldsList.Count];
        var missing = new List<Field>();
        for (int i = 0; i < restore.Length; i++)
        {
            int index = System.Array.IndexOf(fromWide, i);
            restore[i] = index >= 0 ? index : ~missing.Count;
            if (index < 0) missing.Add(wide.GetFieldByIndex(i));
        }
        return new(narrow, new Schema(missing, wide.Metadata), fromWide, restore);
    }

    internal IEnumerable<RecordBatch> Merge(Schema schema, ParquetPagePrefix prefix,
        IEnumerable<RecordBatch> missing, CancellationToken token)
    {
        using var saved = prefix.ReadUncounted(token).GetEnumerator();
        RecordBatch? cached = null;
        int cachedOffset = 0;
        var resources = QueryResources.Current;
        try
        {
            // Keep the cache active from before the first native read until the
            // merge ends. It can be reclaimed before or after this interval.
            if (saved.MoveNext()) cached = saved.Current;
            foreach (var batch in missing)
            {
                using var owner = new BatchOwner(batch);
                int offset = 0;
                while (offset < batch.Length)
                {
                    token.ThrowIfCancellationRequested();
                    if (cached is null) throw new InvalidDataException("Parquet projections disagree on prefix length.");
                    var current = cached;
                    int length = Math.Min(batch.Length - offset, current.Length - cachedOffset);
                    var output = BatchViews.Build(schema, length, i => restore[i] >= 0
                        ? ArrowArrayFactory.SliceShared(current.Column(restore[i]), cachedOffset, length)
                        : ArrowArrayFactory.SliceShared(batch.Column(~restore[i]), offset, length), owner);
                    resources.RecordParquetPageReuse(length, 0);
                    yield return output;
                    offset += length;
                    cachedOffset += length;
                    if (cachedOffset != current.Length) continue;
                    cached = null;
                    current.Dispose();
                    cachedOffset = 0;
                    if (saved.MoveNext()) cached = saved.Current;
                }
            }
            if (cached is not null) throw new InvalidDataException("Parquet projections disagree on prefix length.");
        }
        finally { cached?.Dispose(); }
    }
}

internal static partial class ParquetScan
{
    internal static IEnumerable<Relation> ReplayProjection(string path, SafeFileHandle handle, Schema schema,
        ParquetPagePrefix prefix, ParquetProjectionReuse projection, EngineOptions options, bool coalesce,
        CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        using var readerOptions = ArrowReaderProperties.GetDefault();
        readerOptions.BatchSize = options.BatchSize;
        readerOptions.PreBuffer = false;
        using var reader = new FileReader(new ParquetInput(handle), arrowProperties: readerOptions);
        var required = schema.FieldsList.Select(field => field.Name).ToHashSet(StringComparer.Ordinal);
        if (!QueryEngine.SchemaMatches(schema, SelectFields(reader.Schema, required)))
            throw new InvalidDataException($"Parquet schema changed after binding '{path}'.");

        using var scope = new RangeScope(schema, Read, token);
        yield return scope.Relation;

        IEnumerable<RecordBatch> Read(CancellationToken cancellation)
        {
            var missing = ReadOpened(reader, handle, projection.Extra, null, options.BatchSize, cancellation,
                parallelism: options.ParquetParallelism, groupCount: prefix.Groups, verifyRows: true);
            foreach (var batch in projection.Merge(schema, prefix, missing, cancellation)) yield return batch;
            if (prefix.Groups < reader.NumRowGroups)
                foreach (var batch in ReadOpened(reader, handle, schema, null, options.BatchSize, cancellation,
                    parallelism: options.ParquetParallelism, coalesce: coalesce,
                    firstGroup: prefix.Groups, groupCount: reader.NumRowGroups - prefix.Groups)) yield return batch;
        }
    }
}
