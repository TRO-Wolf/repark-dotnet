using System.Text.Json;
using Apache.Arrow;
using ParquetSharp;
using ParquetSharp.Arrow;

namespace RePark;

internal static partial class ParquetScan
{
    internal static Relation LateFilter(string path, Schema raw, Relation fallback, JsonElement predicate,
        EngineOptions options)
    {
        // The selective decoder addresses one physical leaf per output column.
        if (raw.FieldsList.Any(field => ArrowValues.IsNested(field.DataType))) return fallback;
        var names = new HashSet<string>(StringComparer.Ordinal);
        PredicateColumns(predicate, names);
        var test = new Schema(raw.FieldsList.Where(field => names.Contains(field.Name)), raw.Metadata);
        var payload = fallback.Schema.FieldsList.Where(field => !names.Contains(field.Name)).ToArray();
        // No extra footer or reader for predicates without a costable range,
        // or for outputs containing only the already decoded predicate fields.
        var identity = raw.FieldsList.Select((field, ordinal) => (field.Name, ordinal))
            .ToDictionary(item => item.Name, item => item.ordinal, StringComparer.Ordinal);
        if (payload.Length == 0 || ParquetSelectivity.Ranges(predicate, raw, identity) is null) return fallback;
        var select = FilterKernel.BindChecked(predicate, test, options.BatchPredicates, out bool total);
        if (!total) return fallback;
        var ordinary = FilterKernel.Bind(predicate, raw, options.BatchPredicates);
        var ordinaryOutput = new SelectionOutput(raw,
            fallback.Schema.FieldsList.Select(field => field.Name).ToHashSet(StringComparer.Ordinal));
        return fallback with
        {
            Read = token => Read(token, fallback.Read),
            ReadProbe = fallback.ReadProbe is { } readProbe
                ? (probe, token) => Read(token, ct => readProbe(probe, ct)) : null
        };

        IEnumerable<RecordBatch> Read(CancellationToken token, Func<CancellationToken, IEnumerable<RecordBatch>> readFallback)
        {
            token.ThrowIfCancellationRequested();
            using var properties = ArrowReaderProperties.GetDefault();
            properties.BatchSize = options.BatchSize;
            properties.PreBuffer = false;
            using var reader = new FileReader(path, arrowProperties: properties);
            if (!QueryEngine.SchemaMatches(raw, SelectFields(reader.Schema,
                raw.FieldsList.Select(field => field.Name).ToHashSet(StringComparer.Ordinal))))
                throw new InvalidDataException($"Parquet schema changed after binding '{path}'.");
            var physical = PhysicalColumns(reader, reader.Schema, raw);
            var ranges = ParquetSelectivity.Ranges(predicate, raw, physical);
            var prune = ParquetPruning.Bind(predicate, raw, physical);
            using var parquet = reader.ParquetReader;
            using var metadata = parquet.FileMetaData;
            var resources = QueryResources.Current;
            int capacity = Math.Min(options.BatchSize, 1024);
            // Managed physical buffers, optional definition levels, selection,
            // descriptors and builders. Arrow output retains its usual ownership.
            long scratchBytes = 1024L + (long)options.BatchSize * sizeof(int) +
                ParquetPayloadBuffer.Bytes(payload.Length, capacity);
            using var memory = resources.MemoryAccount("Parquet late materialization");
            bool eligible = payload.All(field => ParquetSelectedColumn.Supports(field,
                metadata.Schema.Column(physical[field.Name]))) && HasSelectiveGroup() &&
                scratchBytes <= resources.AvailableMemoryBytes / 16 && memory.TryReserve(scratchBytes);
            if (!eligible)
            {
                foreach (var batch in readFallback(token)) yield return batch;
                yield break;
            }
            var positions = new int[options.BatchSize];
            var buffer = new ParquetPayloadBuffer(capacity);
            int[] predicateColumns = test.FieldsList.Select(field => physical[field.Name]).ToArray();
            int[] outputTest = fallback.Schema.FieldsList.Select(field => test.GetFieldIndex(field.Name,
                StringComparer.Ordinal)).ToArray();
            for (int index = 0; index < reader.NumRowGroups; index++)
            {
                token.ThrowIfCancellationRequested();
                using var group = parquet.RowGroup(index);
                var info = group.MetaData;
                if (prune is not null && !prune(info))
                {
                    resources.RecordParquetSkip();
                    continue;
                }
                if (!Selective(info))
                {
                    foreach (var batch in ReadOpened(reader, null, raw, predicate, options.BatchSize,
                        token, firstGroup: index, groupCount: 1))
                    {
                        using var owner = new BatchOwner(batch);
                        var result = QueryEngine.SelectRows(owner, ordinary, token, ordinaryOutput);
                        if (result is not null) yield return result;
                    }
                    continue;
                }
                resources.RecordParquetRead(predicateColumns.Length);
                resources.RecordParquetReaders(1);
                using var batches = reader.GetRecordBatchReader([index], predicateColumns);
                var columns = new ParquetSelectedColumn?[payload.Length];
                long offset = 0;
                try
                {
                    while (true)
                    {
                        token.ThrowIfCancellationRequested();
                        using var batch = ParquetDecoderProfile.ReadNext(batches, resources.ParquetDecoder, token);
                        if (batch is null) break;
                        if (batch.Length > positions.Length || batch.Length > info.NumRows - offset)
                            throw new InvalidDataException("Invalid Parquet predicate batch length.");
                        int selected = select(batch, positions, token);
                        resources.RecordParquetLateRows(batch.Length, (long)selected * payload.Length);
                        if (selected != 0)
                        {
                            int value = 0;
                            var result = BatchViews.Build(fallback.Schema, selected, output =>
                            {
                                int testIndex = outputTest[output];
                                if (testIndex >= 0)
                                    return ArrowValues.Gather(batch.Column(testIndex), positions.AsSpan(0, selected), token);
                                int ordinal = value++;
                                if (columns[ordinal] is null)
                                {
                                    int coalesceGap = info.NumRows >= 4096 ? 256 : 32;
                                    columns[ordinal] = ParquetSelectedColumn.Create(payload[ordinal],
                                        group.Column(physical[payload[ordinal].Name]), buffer, coalesceGap);
                                    resources.RecordParquetChunks(1);
                                }
                                return columns[ordinal]!.Read(offset, positions.AsSpan(0, selected),
                                    resources.ParquetPayload, token);
                            });
                            offset += batch.Length;
                            yield return result;
                        }
                        else offset += batch.Length;
                    }
                    if (offset != info.NumRows) throw new InvalidDataException("Invalid Parquet predicate row count.");
                    // A trailing rejected suffix need not be decoded or read.
                    foreach (var column in columns)
                        resources.ParquetPayload.SkippedValues += info.NumRows - (column?.Position ?? 0);
                }
                finally { foreach (var column in columns) column?.Dispose(); }
            }

            // Random 3-4% date filters already decode cheaply in Arrow. Keep
            // sparse native reads for ranges predicted to retain at most 1/64.
            bool Selective(RowGroupMetaData group) => group.NumRows > 0 &&
                ParquetSelectivity.Predict(ranges, group, group.NumRows) <= group.NumRows / 64;

            bool HasSelectiveGroup()
            {
                for (int index = 0; index < reader.NumRowGroups; index++)
                {
                    token.ThrowIfCancellationRequested();
                    using var group = parquet.RowGroup(index);
                    if ((prune is null || prune(group.MetaData)) && Selective(group.MetaData)) return true;
                }
                return false;
            }
        }
    }

    private static void PredicateColumns(JsonElement expression, HashSet<string> names)
    {
        if (expression.ValueKind == JsonValueKind.Object)
            foreach (var property in expression.EnumerateObject())
            {
                if (property.Name == "col" && property.Value.ValueKind == JsonValueKind.String)
                    names.Add(property.Value.GetString()!);
                else PredicateColumns(property.Value, names);
            }
        else if (expression.ValueKind == JsonValueKind.Array)
            foreach (var child in expression.EnumerateArray()) PredicateColumns(child, names);
    }
}
