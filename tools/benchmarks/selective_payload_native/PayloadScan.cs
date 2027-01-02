using Apache.Arrow;
using ParquetSharp.Arrow;

namespace RePark.Benchmarks;

// A decoder experiment on the flat, generated Q8 projection. Independent
// readers each consume a contiguous range of groups from the same fixture.
internal sealed class PayloadScan
{
    private const int BatchSize = 8192;
    private const int Capacity = 1024;
    private const int Key = 1;
    private static readonly string[] Names = ["l_orderkey", "l_partkey", "l_suppkey", "l_extendedprice", "l_discount"];
    private readonly EngineOptions options = new(BatchSize: BatchSize, MaxMemoryBytes: 64L << 20, MaxStateRows: 32768);
    private readonly string path;
    private readonly HashSet<long> parts = [];
    private readonly Schema projection;
    private readonly int[] physical;
    private readonly long[] starts;

    internal readonly record struct Row(long Position, long? Order, long? Part, long? Supplier, Int128? Price, Int128? Discount)
    {
        internal static Row Read(RecordBatch batch, int i, long position) => new(position,
            ((Int64Array)batch.Column(0)).GetValue(i),
            ((Int64Array)batch.Column(Key)).GetValue(i),
            ((Int64Array)batch.Column(2)).GetValue(i),
            DecimalMath.Read((Decimal128Array)batch.Column(3), i),
            DecimalMath.Read((Decimal128Array)batch.Column(4), i));
    }

    internal PayloadScan(string directory)
    {
        var dimension = ParquetScan.Bind(Path.Combine(directory, "part.parquet"), ["p_partkey", "p_type"], null, BatchSize);
        foreach (var batch in QueryResources.Execute(dimension, options, default, null))
        {
            using (batch)
            {
                var keys = (Int64Array)batch.Column(dimension.Schema.GetFieldIndex("p_partkey", StringComparer.Ordinal));
                var types = (StringArray)batch.Column(dimension.Schema.GetFieldIndex("p_type", StringComparer.Ordinal));
                for (int i = 0; i < batch.Length; i++)
                    if (types.IsValid(i) && types.GetBytes(i).SequenceEqual("ECONOMY ANODIZED STEEL"u8)
                        && keys.GetValue(i) is { } id)
                        parts.Add(id);
            }
        }

        path = Path.Combine(directory, "lineitem.parquet");
        using var reader = new FileReader(path);
        using var parquet = reader.ParquetReader;
        using var metadata = parquet.FileMetaData;
        var schema = reader.Schema;
        physical = Names.Select(n => schema.GetFieldIndex(n, StringComparer.Ordinal)).ToArray();
        if (physical.Any(c => c < 0 || !ParquetSelectedColumn.Supports(schema[c], metadata.Schema.Column(c))))
            throw new InvalidDataException("Expected flat TPC-H lineitem columns.");
        projection = new Schema(physical.Select(c => schema[c]), schema.Metadata);
        starts = new long[reader.NumRowGroups + 1];
        for (int i = 0; i < reader.NumRowGroups; i++)
        {
            using var group = parquet.RowGroup(i);
            starts[i + 1] = checked(starts[i] + group.MetaData.NumRows);
        }
    }

    internal Row[] Reference(CancellationToken token)
    {
        // The normal engine projection supplies the independent full decode.
        var source = ParquetScan.Bind(path, Names.ToHashSet(), null, BatchSize);
        if (!QueryEngine.SchemaMatches(source.Schema, projection))
            throw new InvalidDataException("Unexpected Q8 projection.");
        var result = new List<Row>();
        long offset = 0;
        foreach (var batch in QueryResources.Execute(source, options, token, null))
        {
            using (batch)
            {
                var keys = (Int64Array)batch.Column(Key);
                for (int i = 0; i < batch.Length; i++)
                    if (keys.GetValue(i) is { } id && parts.Contains(id))
                        result.Add(Row.Read(batch, i, offset + i));
                offset += batch.Length;
            }
        }
        if (offset != starts[^1]) throw new InvalidDataException("Incomplete reference scan.");
        return result.ToArray();
    }

    internal (long SkippedValues, long ScratchBytes, long ReadCalls, long SkipCalls, long DecodedValues)
        Check(int readers, int gap, Row[] reference, CancellationToken token)
    {
        int groups = starts.Length - 1;
        long skipped = 0, scratch = 0, reads = 0, skips = 0, decoded = 0;
        Parallel.For(0, readers, new ParallelOptions { MaxDegreeOfParallelism = readers, CancellationToken = token }, lane =>
        {
            int begin = groups * lane / readers, end = groups * (lane + 1) / readers;
            // Each lane checks a disjoint slice of the reference, so timed
            // scans need no second materialized copy or synchronized merge.
            int next = LowerBound(starts[begin]), limit = LowerBound(starts[end]);
            var positions = new int[BatchSize];
            long offset = 0;
            var plan = new Relation(projection, ct => Read(begin, end, gap, positions, start => offset = start, ct));
            foreach (var batch in QueryResources.Execute(plan, options, token, metrics =>
            {
                if (metrics.CurrentMemoryBytes != 0) throw new InvalidDataException("Leaked tracked memory.");
                Interlocked.Add(ref skipped, metrics.ParquetLateSkippedValues);
                Interlocked.Add(ref reads, metrics.ParquetLateReadCalls);
                Interlocked.Add(ref skips, metrics.ParquetLateSkipCalls);
                Interlocked.Add(ref decoded, metrics.ParquetLateDecodedValues);
                Interlocked.Add(ref scratch, metrics.PeakMemoryBytes);
            }))
            {
                using (batch)
                {
                    if (!QueryEngine.SchemaMatches(projection, batch.Schema)) throw new InvalidDataException("Schema changed.");
                    for (int i = 0; i < batch.Length; i++)
                        if (next == limit || reference[next++] != Row.Read(batch, i, offset + positions[i]))
                            throw new InvalidDataException($"Payload or order mismatch in lane {lane} with gap {gap}.");
                }
            }
            if (next != limit) throw new InvalidDataException($"Incomplete lane {lane} with gap {gap}.");
        });
        if (gap != 0 && decoded + skipped != starts[^1] * (Names.Length - 1))
            throw new InvalidDataException("Incomplete payload accounting.");
        return (skipped, scratch, reads, skips, decoded);

        int LowerBound(long position)
        {
            int lo = 0, hi = reference.Length;
            while (lo < hi)
            {
                int middle = lo + (hi - lo) / 2;
                if (reference[middle].Position < position) lo = middle + 1;
                else hi = middle;
            }
            return lo;
        }
    }

    private IEnumerable<RecordBatch> Read(int begin, int end, int gap, int[] positions, Action<long> setOffset,
        CancellationToken token)
    {
        using var memory = QueryResources.Current.MemoryAccount("Payload benchmark");
        memory.Reserve(1024L + BatchSize * sizeof(int) +
            (gap == 0 ? 0 : ParquetPayloadBuffer.Bytes(Names.Length - 1, Capacity)));
        var buffer = gap == 0 ? null : new ParquetPayloadBuffer(Capacity);
        using var properties = ArrowReaderProperties.GetDefault();
        properties.BatchSize = BatchSize;
        properties.PreBuffer = false;
        using var reader = new FileReader(path, arrowProperties: properties);
        using var parquet = reader.ParquetReader;
        int[] columns = gap == 0 ? physical : [physical[Key]];
        for (int index = begin; index < end; index++)
        {
            token.ThrowIfCancellationRequested();
            using var group = parquet.RowGroup(index);
            using var source = reader.GetRecordBatchReader([index], columns);
            var payload = new ParquetSelectedColumn?[Names.Length];
            long offset = 0;
            try
            {
                while (ParquetDecoderProfile.ReadNext(source, null, token) is { } batch)
                {
                    using (batch)
                    {
                        var keys = (Int64Array)batch.Column(gap == 0 ? Key : 0);
                        int count = 0;
                        for (int i = 0; i < batch.Length; i++)
                        {
                            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                            if (keys.GetValue(i) is { } key && parts.Contains(key)) positions[count++] = i;
                        }
                        if (count > 0)
                        {
                            setOffset(starts[index] + offset);
                            yield return BatchViews.Build(projection, count, c =>
                            {
                                var selected = positions.AsSpan(0, count);
                                if (gap == 0 || c == Key)
                                    return ArrowValues.Gather(c == Key ? keys : batch.Column(c), selected, token);
                                var column = payload[c] ??= ParquetSelectedColumn.Create(projection[c],
                                    group.Column(physical[c]), buffer!, gap);
                                return column.Read(offset, selected, QueryResources.Current.ParquetPayload, token);
                            });
                        }
                        offset += batch.Length;
                    }
                }
                if (offset != starts[index + 1] - starts[index])
                    throw new InvalidDataException("Unexpected row-group size.");
                if (gap > 0)
                    for (int c = 0; c < payload.Length; c++)
                        if (c != Key) QueryResources.Current.ParquetPayload.SkippedValues += offset - (payload[c]?.Position ?? 0);
            }
            finally { foreach (var column in payload) column?.Dispose(); }
        }
    }
}
