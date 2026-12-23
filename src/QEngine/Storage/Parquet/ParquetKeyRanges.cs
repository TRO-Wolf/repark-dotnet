using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Microsoft.Win32.SafeHandles;
using ParquetSharp;
using ParquetSharp.Arrow;

namespace QEngine;

internal static partial class ParquetScan
{
    private static IEnumerable<Relation> ReadKeyRanges(string path, Schema schema, HashSet<string>? required,
        JsonElement? predicate, int batchSize, int parallelism, bool coalesce, int ordinal, CancellationToken token,
        SafeFileHandle? pinned = null, int skipGroups = 0, bool verifyRows = false)
    {
        token.ThrowIfCancellationRequested();
        using var local = pinned is null ? File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read,
            FileOptions.RandomAccess) : null;
        var handle = pinned ?? local!;
        using var options = ArrowReaderProperties.GetDefault();
        options.BatchSize = batchSize;
        options.PreBuffer = false;
        using var reader = new FileReader(new ParquetInput(handle), arrowProperties: options);
        var current = reader.Schema;
        if (!QueryEngine.SchemaMatches(schema, SelectFields(current, required)))
            throw new InvalidDataException($"Parquet schema changed after binding '{path}'.");

        // Coalescing is the planner's exhaustive-consumer proof. Selective,
        // early-limit and row-verified prefix reads retain ordinary pulls. Do
        // not enlarge the serial footer reader: single-group ranges stay small.
        int decodeSize = coalesce && predicate is null && !verifyRows
            ? ParquetParallelScan.PinnedDecodeSize(schema, batchSize, parallelism,
                QueryResources.Current.AvailableMemoryBytes)
            : batchSize;

        var proof = ordinal >= 0 && ordinal < schema.FieldsList.Count &&
                    schema.GetFieldByIndex(ordinal).DataType is Int32Type or Int64Type
            ? ParquetRangeProof.TryRead(handle, reader, schema.GetFieldByIndex(ordinal),
                PhysicalColumns(reader, current, schema)[schema.GetFieldByIndex(ordinal).Name], token)
            : null;
        if (proof is null)
        {
            using var scope = new RangeScope(schema, cancellation => ReadOpened(reader, handle, schema, predicate,
                batchSize, cancellation, parallelism: parallelism, coalesce: coalesce,
                firstGroup: skipGroups, groupCount: reader.NumRowGroups - skipGroups, verifyRows: verifyRows,
                physicalBatchSize: decodeSize), token);
            yield return scope.Relation;
            yield break;
        }

        // The complete footer has already proved monotonic minima AND maxima.
        // Consequently an adjacent strict gap also separates every preceding
        // group from every subsequent one. Equal edges never form a boundary.
        long target = Math.Min(196608, Math.Max(1, proof.Value.Rows / 2));
        long rows = 0, previousMax = 0;
        bool hasPrevious = false;
        int start = 0, remainingEdges = proof.Value.Edges;
        using var workers = parallelism > 1 ? new ParquetParallelScan(handle, batchSize, parallelism, decodeSize,
            bufferInput: QueryResources.Current.BufferParquetInput) : null;
        using var parquet = reader.ParquetReader;
        for (int index = 0; index < reader.NumRowGroups; index++)
        {
            token.ThrowIfCancellationRequested();
            using var group = parquet.RowGroup(index);
            var metadata = group.MetaData;
            long count = metadata.NumRows;
            if (count > 0)
            {
                var bounds = ParquetPruning.Bounds(metadata, proof.Value.Column)!.Value;
                if (hasPrevious && previousMax < bounds.Min)
                {
                    remainingEdges--;
                    // Even a tiny file (or one with only one legal gap) can
                    // release state. Larger files normally split near 192k rows.
                    if (rows >= target || start == 0 && remainingEdges == 0)
                    {
                        int first = start, length = index - start;
                        using (var scope = new RangeScope(schema, cancellation => ReadOpened(reader, handle, schema,
                            predicate, batchSize, cancellation, parallelism: parallelism, coalesce: coalesce,
                            firstGroup: first, groupCount: length, sharedReaders: workers, verifyRows: verifyRows,
                            physicalBatchSize: decodeSize), token))
                            yield return scope.Relation;
                        start = index;
                        rows = 0;
                    }
                }
                previousMax = bounds.Max;
                hasPrevious = true;
            }
            rows = checked(rows + count);
        }
        using (var scope = new RangeScope(schema, cancellation => ReadOpened(reader, handle, schema, predicate,
            batchSize, cancellation, parallelism: parallelism, coalesce: coalesce,
            firstGroup: start, groupCount: reader.NumRowGroups - start, sharedReaders: workers, verifyRows: verifyRows,
            physicalBatchSize: decodeSize), token))
            yield return scope.Relation;
    }

    // A segment belongs to its outer enumeration and can be read once. Close
    // an abandoned inner iterator before closing its pinned parent file reader.
    private sealed class RangeScope : IDisposable
    {
        internal Relation Relation { get; }
        private IEnumerator<RecordBatch>? active;
        private bool started, closed;

        internal RangeScope(Schema schema, Func<CancellationToken, IEnumerable<RecordBatch>> read,
            CancellationToken outer)
        {
            Relation = new(schema, Read);

            IEnumerable<RecordBatch> Read(CancellationToken token)
            {
                ObjectDisposedException.ThrowIf(closed, this);
                if (started) throw new InvalidOperationException("A Parquet key range can only be read once.");
                started = true;
                using var cancel = CancellationTokenSource.CreateLinkedTokenSource(outer, token);
                try
                {
                    active = read(cancel.Token).GetEnumerator();
                    while (true)
                    {
                        ObjectDisposedException.ThrowIf(closed, this);
                        cancel.Token.ThrowIfCancellationRequested();
                        if (!active.MoveNext()) break;
                        yield return active.Current;
                    }
                }
                finally { active?.Dispose(); active = null; }
            }
        }

        public void Dispose()
        {
            if (closed) return;
            closed = true;
            active?.Dispose();
            active = null;
        }
    }
}
