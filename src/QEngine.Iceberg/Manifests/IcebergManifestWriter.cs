using System.Globalization;
using System.Numerics;
using System.Runtime.CompilerServices;

namespace QEngine.Iceberg;

/// <summary>
/// Streams v2 Avro metadata to caller-owned staging streams. A failed or cancelled output must
/// be discarded; publish it only after this method successfully returns its complete descriptor.
/// </summary>
public sealed class IcebergManifestWriter
{
    private readonly IcebergManifestWriteOptions options;

    public IcebergManifestWriter(IcebergManifestWriteOptions? options = null)
    {
        this.options = options ?? new IcebergManifestWriteOptions();
        this.options.Validate();
    }

    public Task<IcebergManifest> WriteManifestAsync(Stream output, string manifestPath, IcebergSchema schema,
        IcebergPartitionSpec spec, IcebergManifestContent content, long snapshotId, long sequenceNumber,
        IEnumerable<IcebergManifestWriteEntry> entries, CancellationToken cancellationToken = default,
        int formatVersion = 2, long? firstRowId = null) =>
        WriteManifestAsync(output, manifestPath, schema, spec, content, snapshotId, sequenceNumber,
            AsAsync(entries, cancellationToken), cancellationToken, formatVersion, firstRowId);

    public async Task<IcebergManifest> WriteManifestAsync(Stream output, string manifestPath, IcebergSchema schema,
        IcebergPartitionSpec spec, IcebergManifestContent content, long snapshotId, long sequenceNumber,
        IAsyncEnumerable<IcebergManifestWriteEntry> entries, CancellationToken cancellationToken = default,
        int formatVersion = 2, long? firstRowId = null)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(spec);
        ArgumentNullException.ThrowIfNull(entries);
        ArgumentException.ThrowIfNullOrWhiteSpace(manifestPath);
        if (formatVersion is not (2 or 3)) throw new NotSupportedException($"Unsupported Iceberg manifest write format version '{formatVersion}'.");
        if (spec.Fields.Count > options.Limits.MaxCollectionItems) throw new InvalidDataException("Partition spec exceeds its field limit.");
        if (sequenceNumber < 0 || spec.SpecId < 0) throw new InvalidDataException("Invalid manifest sequence or partition spec ID.");
        if (content is not (IcebergManifestContent.Data or IcebergManifestContent.Deletes)) throw new NotSupportedException("Unsupported manifest content.");
        var schemaJson = IcebergManifestAvroSchemas.Manifest(schema, spec, formatVersion);
        var writerSchema = AvroSchema.Parse(System.Text.Encoding.UTF8.GetBytes(schemaJson.ToJsonString()), options.Limits.MaxSchemaDepth);
        var metadata = new Dictionary<string, string>
        {
            ["schema"] = IcebergManifestAvroSchemas.TableSchema(schema).ToJsonString(),
            ["partition-spec"] = IcebergManifestAvroSchemas.PartitionSpec(spec).ToJsonString(),
            ["partition-spec-id"] = spec.SpecId.ToString(CultureInfo.InvariantCulture),
            ["format-version"] = formatVersion.ToString(CultureInfo.InvariantCulture),
            ["content"] = content == IcebergManifestContent.Data ? "data" : "deletes"
        };
        int[] counts = new int[3];
        long[] rows = new long[3];
        long minSequence = sequenceNumber;
        long length = await AvroObjectContainerWriter.WriteAsync(output, schemaJson, metadata, Records(cancellationToken), options, cancellationToken).ConfigureAwait(false);
        return new IcebergManifest(manifestPath, length, spec.SpecId, content, sequenceNumber, minSequence, snapshotId)
        {
            ExistingFilesCount = counts[0], AddedFilesCount = counts[1], DeletedFilesCount = counts[2],
            ExistingRowsCount = rows[0], AddedRowsCount = rows[1], DeletedRowsCount = rows[2],
            FirstRowId = formatVersion >= 3 ? firstRowId : null
        };

        async IAsyncEnumerable<AvroRecord> Records([EnumeratorCancellation] CancellationToken token)
        {
            await foreach (var entry in entries.WithCancellation(token).ConfigureAwait(false))
            {
                ArgumentNullException.ThrowIfNull(entry);
                if (entry.Status is < IcebergEntryStatus.Existing or > IcebergEntryStatus.Deleted) throw new InvalidDataException("Invalid manifest entry status.");
                long? dataSequence = entry.SequenceNumber;
                long? fileSequence = entry.FileSequenceNumber;
                if (entry.Status == IcebergEntryStatus.Added) { dataSequence ??= sequenceNumber; fileSequence ??= sequenceNumber; }
                if (dataSequence is null || fileSequence is null || dataSequence < 0 || dataSequence > fileSequence || fileSequence > sequenceNumber)
                    throw new InvalidDataException("Invalid manifest entry sequence assignment.");
                AvroRecord record = EntryRecord(writerSchema, schema, spec, entry, formatVersion);
                IcebergManifestReader.ReadDataFile((AvroRecord)record.Values[4]!, formatVersion, content, spec.Fields.Select(field => field.FieldId).ToHashSet());
                try
                {
                    counts[(int)entry.Status] = checked(counts[(int)entry.Status] + 1);
                    rows[(int)entry.Status] = checked(rows[(int)entry.Status] + entry.DataFile.RecordCount);
                }
                catch (OverflowException error) { throw new InvalidDataException("Manifest summary count overflow.", error); }
                if (entry.Status != IcebergEntryStatus.Deleted) minSequence = Math.Min(minSequence, dataSequence.Value);
                yield return record;
            }
        }
    }

    public Task<long> WriteManifestListAsync(Stream output, long snapshotId, long? parentSnapshotId,
        long sequenceNumber, IEnumerable<IcebergManifest> manifests, CancellationToken cancellationToken = default,
        int formatVersion = 2) =>
        WriteManifestListAsync(output, snapshotId, parentSnapshotId, sequenceNumber,
            AsAsync(manifests, cancellationToken), cancellationToken, formatVersion);

    public async Task<long> WriteManifestListAsync(Stream output, long snapshotId, long? parentSnapshotId,
        long sequenceNumber, IAsyncEnumerable<IcebergManifest> manifests, CancellationToken cancellationToken = default,
        int formatVersion = 2)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(manifests);
        if (formatVersion is not (2 or 3)) throw new NotSupportedException($"Unsupported Iceberg manifest list write format version '{formatVersion}'.");
        if (sequenceNumber < 0) throw new InvalidDataException("Invalid snapshot sequence number.");
        var schemaJson = IcebergManifestAvroSchemas.ManifestList(formatVersion);
        var schema = AvroSchema.Parse(System.Text.Encoding.UTF8.GetBytes(schemaJson.ToJsonString()), options.Limits.MaxSchemaDepth);
        var metadata = new Dictionary<string, string>
        {
            ["format-version"] = formatVersion.ToString(CultureInfo.InvariantCulture),
            ["snapshot-id"] = snapshotId.ToString(CultureInfo.InvariantCulture),
            ["parent-snapshot-id"] = parentSnapshotId?.ToString(CultureInfo.InvariantCulture) ?? "null",
            ["sequence-number"] = sequenceNumber.ToString(CultureInfo.InvariantCulture)
        };
        return await AvroObjectContainerWriter.WriteAsync(output, schemaJson, metadata, Records(cancellationToken), options, cancellationToken).ConfigureAwait(false);

        async IAsyncEnumerable<AvroRecord> Records([EnumeratorCancellation] CancellationToken token)
        {
            await foreach (var manifest in manifests.WithCancellation(token).ConfigureAwait(false))
            {
                IcebergManifestReader.ValidateManifest(manifest);
                if (manifest.SequenceNumber > sequenceNumber) throw new InvalidDataException("Manifest sequence exceeds snapshot sequence.");
                var partitionsSchema = schema.Fields[13].Schema.Branches[1].Items!;
                List<object?>? partitions = manifest.Partitions?.Select(summary => (object?)new AvroRecord(partitionsSchema,
                    [summary.ContainsNull, summary.ContainsNaN, summary.LowerBound, summary.UpperBound])).ToList();
                var values = new List<object?>
                {
                    manifest.ManifestPath, manifest.ManifestLength, manifest.PartitionSpecId, (int)manifest.Content,
                    manifest.SequenceNumber, manifest.MinSequenceNumber, manifest.AddedSnapshotId,
                    RequireCount(manifest.AddedFilesCount), RequireCount(manifest.ExistingFilesCount), RequireCount(manifest.DeletedFilesCount),
                    RequireRows(manifest.AddedRowsCount), RequireRows(manifest.ExistingRowsCount), RequireRows(manifest.DeletedRowsCount), partitions, null
                };
                if (formatVersion >= 3) values.Add(manifest.FirstRowId);
                yield return new AvroRecord(schema, values.ToArray());
            }
        }
    }

    private AvroRecord EntryRecord(AvroSchema schema, IcebergSchema tableSchema, IcebergPartitionSpec spec, IcebergManifestWriteEntry entry, int formatVersion)
    {
        ArgumentNullException.ThrowIfNull(entry.DataFile);
        var file = entry.DataFile;
        foreach (int count in new[] { file.ColumnSizes?.Count ?? 0, file.ValueCounts?.Count ?? 0, file.NullValueCounts?.Count ?? 0,
            file.NaNValueCounts?.Count ?? 0, file.LowerBounds?.Count ?? 0, file.UpperBounds?.Count ?? 0,
            file.SplitOffsets?.Count ?? 0, file.EqualityIds?.Count ?? 0 })
            if (count > options.Limits.MaxCollectionItems) throw new InvalidDataException("File metrics exceed their collection item limit.");
        var fileSchema = schema.Fields[4].Schema;
        var partitionSchema = fileSchema.Fields[3].Schema;
        if (file.Partition.Count != spec.Fields.Count || spec.Fields.Any(field => !file.Partition.ContainsKey(field.FieldId)))
            throw new InvalidDataException("File partition tuple does not match the writer partition spec.");
        var partition = new AvroRecord(partitionSchema, spec.Fields.Select(field =>
            NormalizePartition(file.Partition[field.FieldId], IcebergManifestAvroSchemas.PartitionType(tableSchema, field), field.Transform)).ToArray());
        var fileValues = new List<object?>
        {
            (int)file.Content, file.FilePath, file.FileFormat.ToUpperInvariant(), partition, file.RecordCount, file.FileSizeInBytes,
            MetricMap(fileSchema.Fields[6].Schema, file.ColumnSizes), MetricMap(fileSchema.Fields[7].Schema, file.ValueCounts),
            MetricMap(fileSchema.Fields[8].Schema, file.NullValueCounts), MetricMap(fileSchema.Fields[9].Schema, file.NaNValueCounts),
            MetricMap(fileSchema.Fields[10].Schema, file.LowerBounds), MetricMap(fileSchema.Fields[11].Schema, file.UpperBounds), null,
            file.SplitOffsets?.Cast<object?>().ToList(), file.EqualityIds?.Cast<object?>().ToList(), file.SortOrderId, file.ReferencedDataFile
        };
        if (formatVersion >= 3)
        {
            fileValues.Add(file.FirstRowId);
            fileValues.Add(file.ContentOffset);
            fileValues.Add(file.ContentSizeInBytes);
        }
        var dataFile = new AvroRecord(fileSchema, fileValues.ToArray());
        return new AvroRecord(schema, [(int)entry.Status, entry.SnapshotId, entry.SequenceNumber, entry.FileSequenceNumber, dataFile]);
    }

    private static List<object?>? MetricMap<T>(AvroSchema optionalSchema, IReadOnlyDictionary<int, T>? values)
    {
        if (values is null) return null;
        var pairSchema = optionalSchema.Branches[1].Items!;
        return values.OrderBy(pair => pair.Key).Select(pair => (object?)new AvroRecord(pairSchema, [pair.Key, pair.Value])).ToList();
    }

    private static object? NormalizePartition(object? value, IcebergPrimitiveType type, string transform)
    {
        if (value is null) return null;
        if (transform == "void") throw new InvalidDataException("Void partition values must be null.");
        if (type.Precision is { } precision)
        {
            var number = value switch
            {
                decimal clr => IcebergDecimal.Parse(clr.ToString(CultureInfo.InvariantCulture)),
                IcebergDecimal exact => exact,
                byte[] or Memory<byte> or ReadOnlyMemory<byte> =>
                    (IcebergDecimal)IcebergSingleValue.Decode(type, IcebergSingleValue.Bytes(value)),
                _ => throw new InvalidDataException("Invalid decimal partition value.")
            };
            int actualScale = number.Scale;
            BigInteger unscaled = number.UnscaledValue;
            int scaleDelta = type.Scale!.Value - actualScale;
            if (scaleDelta >= 0) unscaled *= BigInteger.Pow(10, scaleDelta);
            else
            {
                unscaled = BigInteger.DivRem(unscaled, BigInteger.Pow(10, -scaleDelta), out var remainder);
                if (remainder != 0) throw new InvalidDataException("Decimal partition has a different scale.");
            }
            if (BigInteger.Abs(unscaled) >= BigInteger.Pow(10, precision)) throw new InvalidDataException("Decimal partition exceeds its precision.");
            int size = IcebergManifestAvroSchemas.DecimalSize(precision);
            byte[] raw = unscaled.ToByteArray(isUnsigned: false, isBigEndian: true);
            byte[] padded = new byte[size];
            if (unscaled.Sign < 0) Array.Fill(padded, (byte)255);
            raw.CopyTo(padded.AsSpan(size - raw.Length));
            return padded;
        }
        return (type.Name, value) switch
        {
            ("uuid", Guid uuid) => uuid.ToByteArray(bigEndian: true),
            ("date", DateOnly date) => date.DayNumber - DateOnly.FromDateTime(DateTime.UnixEpoch).DayNumber,
            ("time", TimeOnly time) => Microseconds(time.Ticks),
            ("timestamp", DateTime local) when local.Kind == DateTimeKind.Unspecified => Microseconds(local.Ticks - DateTime.UnixEpoch.Ticks),
            ("timestamptz", DateTime utc) when utc.Kind == DateTimeKind.Utc => Microseconds(utc.Ticks - DateTime.UnixEpoch.Ticks),
            ("timestamptz", DateTimeOffset utc) => Microseconds(utc.UtcTicks - DateTime.UnixEpoch.Ticks),
            _ => value
        };
    }

    private static long Microseconds(long ticks) => ticks % 10 == 0 ? ticks / 10 : throw new InvalidDataException("Partition timestamp has sub-microsecond precision.");
    private static int RequireCount(int? count) => count is >= 0 ? count.Value : throw new InvalidDataException("V2 manifest lists require known non-negative file counts.");
    private static long RequireRows(long? count) => count is >= 0 ? count.Value : throw new InvalidDataException("V2 manifest lists require known non-negative row counts.");

    private static async IAsyncEnumerable<T> AsAsync<T>(IEnumerable<T> source, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        await Task.CompletedTask.ConfigureAwait(false);
        foreach (var item in source) { cancellationToken.ThrowIfCancellationRequested(); yield return item; }
    }
}
