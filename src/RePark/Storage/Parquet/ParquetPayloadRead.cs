using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;

namespace RePark;

// A single pinned-file scan borrows the driver's completed membership bitset.
// Its owner cannot resume probing until every reader job has been joined.
internal sealed class ParquetPayloadRead : IDisposable
{
    internal sealed class Counters
    {
        internal readonly ParquetPayloadProfile Profile = new();
        internal int Columns;
        internal long Rows;
        internal long Materialized;
        internal bool ReadAll;

        internal void Publish(QueryResources resources)
        {
            resources.RecordParquetRead(1 + Columns);
            if (ReadAll) return;
            resources.RecordParquetLateRows(Rows, Materialized);
            var total = resources.ParquetPayload;
            total.ReadCalls += Profile.ReadCalls;
            total.SkipCalls += Profile.SkipCalls;
            total.SkippedValues += Profile.SkippedValues;
            total.DecodedValues += Profile.DecodedValues;
        }
    }

    private readonly Schema schema;
    private readonly int[] columns;
    private readonly PayloadProbe probe;
    private readonly int batchSize;
    private readonly ResourceAccount scratch;
    private readonly ParquetFixedWidthRead? keyPlan;
    private readonly int[] keyColumns;

    private ParquetPayloadRead(Schema schema, int[] columns, PayloadProbe probe, int batchSize,
        ResourceAccount scratch, ParquetFixedWidthRead? keyPlan)
    {
        this.schema = schema;
        this.columns = columns;
        this.probe = probe;
        this.batchSize = batchSize;
        this.scratch = scratch;
        this.keyPlan = keyPlan;
        keyColumns = [columns[probe.Ordinal]];
    }

    internal static ParquetPayloadRead? TryCreate(FileReader reader, Schema schema, int[] columns,
        PayloadProbe probe, int batchSize, int parallelism, QueryResources resources)
    {
        if (batchSize < 1024 || columns.Length != schema.FieldsList.Count ||
            reader.Schema.FieldsList.Any(f => ArrowValues.IsNested(f.DataType))) return null;
        using var parquet = reader.ParquetReader;
        using var metadata = parquet.FileMetaData;
        for (int i = 0; i < columns.Length; i++)
            if (schema[i].DataType is not (Int32Type or Int64Type or Decimal128Type) ||
                !ParquetSelectedColumn.Supports(schema[i], metadata.Schema.Column(columns[i]))) return null;
        long perReader = 1024L + (long)batchSize * sizeof(int) + ParquetPayloadBuffer.Bytes(columns.Length - 1, 1024);
        int readers = Math.Min(reader.NumRowGroups, parallelism);
        // Reserve the positions, descriptors and a reusable physical buffer
        // for every possible in-flight lane before reading the first key.
        if (readers < 1 || perReader > resources.AvailableMemoryBytes / 16 / readers) return null;
        var scratch = resources.MemoryAccount("Parquet join payload");
        if (scratch.TryReserve(perReader * readers))
        {
            // The key descriptor was validated above. A tight budget can
            // still use sparse payload reads with the ordinary key reader.
            var keyPlan = ParquetFixedWidthRead.TryCreateKey(schema[probe.Ordinal], batchSize, readers, resources);
            return new(schema, columns, probe, batchSize, scratch, keyPlan);
        }
        scratch.Dispose();
        return null;
    }

    internal sealed class Lane(ParquetPayloadRead plan)
    {
        // A lane is reused only after the previous job finishes. Values
        // and positions never escape into the consumer's Arrow batches.
        private readonly int[] positions = new int[plan.batchSize];
        private readonly ParquetFixedWidthRead.Lane? keys = plan.keyPlan is { } key ? new(key) : null;
        private readonly ParquetPayloadBuffer buffer = new(1024);

        internal IEnumerable<RecordBatch> Read(FileReader reader, ParquetGroup selected, ParquetDecoderProfile? profile,
            Counters counters, CancellationToken token) =>
            plan.Read(reader, selected, profile, counters, positions, buffer, keys, token);
    }

    private IEnumerable<RecordBatch> Read(FileReader reader, ParquetGroup selected, ParquetDecoderProfile? profile,
        Counters counters, int[] positions, ParquetPayloadBuffer buffer,
        ParquetFixedWidthRead.Lane? keyReader, CancellationToken token)
    {
        int key = probe.Ordinal;
        using var parquet = reader.ParquetReader;
        using var group = parquet.RowGroup(selected.Index);
        using var source = keyReader is null ? reader.GetRecordBatchReader([selected.Index], keyColumns) : null;
        using var keyBatches = keyReader?.Read(reader, selected, keyColumns, profile, token).GetEnumerator();
        var payload = new ParquetSelectedColumn?[columns.Length];
        long offset = 0;
        try
        {
            while (true)
            {
                token.ThrowIfCancellationRequested();
                using var batch = keyBatches is null ? ParquetDecoderProfile.ReadNext(source!, profile, token)
                    : keyBatches.MoveNext() ? keyBatches.Current : null;
                if (batch is null) break;
                if (batch.Length > positions.Length || batch.Length > selected.Rows - offset)
                    throw new InvalidDataException("Invalid membership batch length.");
                var keys = batch.Column(0);
                int count = probe.Select(keys, positions, token);
                // A small build can match a hot key throughout a group.
                // Before publishing any output, return dense groups to
                // the ordinary projected reader on this same file handle.
                if (offset == 0 && count > batch.Length / 8)
                {
                    counters.ReadAll = true;
                    counters.Columns = columns.Length;
                    yield break;
                }
                counters.Rows += batch.Length;
                counters.Materialized += (long)count * (columns.Length - 1);
                if (count != 0)
                    yield return BatchViews.Build(schema, count, i =>
                    {
                        var matches = positions.AsSpan(0, count);
                        if (i == key) return ArrowValues.Gather(keys, matches, token);
                        if (payload[i] is null)
                        {
                            payload[i] = ParquetSelectedColumn.Create(schema[i], group.Column(columns[i]), buffer, 256);
                            counters.Columns++;
                        }
                        return payload[i]!.Read(offset, matches, counters.Profile, token);
                    });
                offset += batch.Length;
            }
            if (offset != selected.Rows) throw new InvalidDataException("Incomplete Parquet membership scan.");
            for (int i = 0; i < payload.Length; i++)
                if (i != key) counters.Profile.SkippedValues += offset - (payload[i]?.Position ?? 0);
        }
        finally { foreach (var column in payload) column?.Dispose(); }
    }

    public void Dispose()
    {
        keyPlan?.Dispose();
        scratch.Dispose();
    }
}
