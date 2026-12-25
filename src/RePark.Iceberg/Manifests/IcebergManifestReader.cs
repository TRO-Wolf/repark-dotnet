using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;

namespace QEngine.Iceberg;

/// <summary>
/// Reads Iceberg v1/v2 Avro metadata without opening data files. Streams remain caller-owned.
/// Record and collection decoding is bounded; only one encoded/decoded Avro block is retained.
/// </summary>
public sealed class IcebergManifestReader
{
    private readonly IcebergManifestReadOptions options;

    public IcebergManifestReader(IcebergManifestReadOptions? options = null)
    {
        this.options = options ?? new IcebergManifestReadOptions();
        this.options.Validate();
    }

    public async IAsyncEnumerable<IcebergManifest> ReadManifestListAsync(
        Stream input, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        int version = 1;
        var container = new AvroObjectContainer(input, options, (metadata, schema) =>
        {
            version = FormatVersion(metadata);
            RequireFields(schema, ("manifest_path", 500), ("manifest_length", 501), ("partition_spec_id", 502), ("added_snapshot_id", 503));
            if (version >= 2) RequireFields(schema, ("content", 517), ("sequence_number", 515), ("min_sequence_number", 516));
        });
        await foreach (var record in container.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            string path = RequiredString(record, "manifest_path", 500);
            long length = NonNegative(RequiredLong(record, "manifest_length", 501), "manifest length");
            int specId = NonNegative(RequiredInt(record, "partition_spec_id", 502), "partition spec ID");
            bool isV2Plus = record.TryGet("content", 517, out var contentValue);
            if (version >= 2 && !isV2Plus) throw new InvalidDataException("V2/V3 manifest list is missing content.");
            int content = isV2Plus ? AsInt(contentValue, "manifest content") : 0;
            if (content is not (0 or 1)) throw new NotSupportedException($"Unsupported Iceberg manifest content '{content}'.");
            long sequence = isV2Plus ? RequiredLong(record, "sequence_number", 515) : 0;
            long minSequence = isV2Plus ? RequiredLong(record, "min_sequence_number", 516) : 0;
            NonNegative(sequence, "manifest sequence number");
            NonNegative(minSequence, "manifest minimum sequence number");
            if (minSequence > sequence) throw new InvalidDataException("Manifest minimum sequence exceeds its sequence number.");
            long snapshot = RequiredLong(record, "added_snapshot_id", 503);
            RejectEncryption(record.Get("key_metadata", 519));
            long? firstRowId = version >= 3 ? OptionalNonNegativeLong(record, "first_row_id", 520) : null;
            if (version >= 3 && (IcebergManifestContent)content == IcebergManifestContent.Deletes && firstRowId.HasValue)
                throw new InvalidDataException("Iceberg v3 delete manifests cannot carry a first_row_id.");
            yield return new IcebergManifest(path, length, specId, (IcebergManifestContent)content, sequence, minSequence, snapshot)
            {
                AddedFilesCount = OptionalNonNegativeInt(record, "added_files_count", 504),
                ExistingFilesCount = OptionalNonNegativeInt(record, "existing_files_count", 505),
                DeletedFilesCount = OptionalNonNegativeInt(record, "deleted_files_count", 506),
                AddedRowsCount = OptionalNonNegativeLong(record, "added_rows_count", 512),
                ExistingRowsCount = OptionalNonNegativeLong(record, "existing_rows_count", 513),
                DeletedRowsCount = OptionalNonNegativeLong(record, "deleted_rows_count", 514),
                Partitions = PartitionSummaries(record.Get("partitions", 507)),
                FirstRowId = firstRowId
            };
        }
    }

    public async IAsyncEnumerable<IcebergManifestEntry> ReadManifestAsync(
        Stream input, IcebergManifest manifest, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(manifest);
        ValidateManifest(manifest);
        if (manifest.Content == IcebergManifestContent.Deletes && manifest.FirstRowId.HasValue)
            throw new InvalidDataException("Iceberg delete manifests cannot carry a first_row_id.");
        int version = 1;
        HashSet<int>? partitionIds = null;
        var container = new AvroObjectContainer(input, options, (metadata, schema) =>
        {
            version = FormatVersion(metadata);
            RequireFields(schema, ("status", 0), ("data_file", 2));
            if (version >= 2) RequireFields(schema, ("snapshot_id", 1), ("sequence_number", 3), ("file_sequence_number", 4));
            var fileSchema = schema.FindField("data_file", 2)!.Schema;
            if (fileSchema.Kind != "record") throw new InvalidDataException("Manifest data_file schema must be a record.");
            RequireFields(fileSchema, ("file_path", 100), ("file_format", 101), ("partition", 102), ("record_count", 103), ("file_size_in_bytes", 104));
            if (version >= 2) RequireFields(fileSchema, ("content", 134));
            int specId = MetadataInt(metadata, "partition-spec-id", 0);
            if (specId != manifest.PartitionSpecId) throw new InvalidDataException("Manifest partition spec disagrees with the manifest list.");
            if (metadata.TryGetValue("content", out var contentBytes))
            {
                string content = AvroObjectContainer.DecodeString(contentBytes);
                if (content != (manifest.Content == IcebergManifestContent.Data ? "data" : "deletes"))
                    throw new InvalidDataException("Manifest content disagrees with the manifest list.");
            }
            else if (version >= 2) throw new InvalidDataException("Iceberg v2/v3 manifest is missing content metadata.");
            else if (manifest.Content != IcebergManifestContent.Data) throw new InvalidDataException("Iceberg v1 manifests cannot contain deletes.");
            if (metadata.TryGetValue("partition-spec", out var partitionSpec)) partitionIds = ReadPartitionIds(partitionSpec);
        });
        long? nextInheritedRowId = manifest.FirstRowId;
        await foreach (var record in container.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            int statusValue = RequiredInt(record, "status", 0);
            if (statusValue is < 0 or > 2) throw new InvalidDataException("Invalid Iceberg manifest entry status.");
            var status = (IcebergEntryStatus)statusValue;
            long snapshotId = OptionalLong(record, "snapshot_id", 1) ?? manifest.AddedSnapshotId;
            long? dataSequence = OptionalLong(record, "sequence_number", 3);
            long? fileSequence = OptionalLong(record, "file_sequence_number", 4);
            if (version == 1)
            {
                dataSequence ??= 0;
                fileSequence ??= 0;
            }
            else if (status == IcebergEntryStatus.Added)
            {
                dataSequence ??= manifest.SequenceNumber;
                fileSequence ??= manifest.SequenceNumber;
            }
            if (dataSequence is null || fileSequence is null)
                throw new InvalidDataException("Existing and deleted v2/v3 entries require explicit data and file sequence numbers.");
            NonNegative(dataSequence.Value, "entry data sequence number");
            NonNegative(fileSequence.Value, "entry file sequence number");
            if (dataSequence > fileSequence || fileSequence > manifest.SequenceNumber)
                throw new InvalidDataException("Manifest entry sequence numbers are inconsistent with its manifest.");
            if (status != IcebergEntryStatus.Deleted && dataSequence < manifest.MinSequenceNumber)
                throw new InvalidDataException("Live entry data sequence precedes its manifest minimum.");
            var file = ReadDataFile(RequiredRecord(record, "data_file", 2), version, manifest.Content, partitionIds);
            long? entryFirstRowId = file.FirstRowId;
            if (manifest.Content == IcebergManifestContent.Deletes && entryFirstRowId.HasValue)
                throw new InvalidDataException("Iceberg delete manifest entries cannot carry a first_row_id.");
            // Inherit manifest.FirstRowId even for surviving v2 manifests referenced by a v3 manifest list.
            if (manifest.Content == IcebergManifestContent.Data && status != IcebergEntryStatus.Deleted)
            {
                if (!entryFirstRowId.HasValue && nextInheritedRowId.HasValue)
                {
                    entryFirstRowId = nextInheritedRowId.Value;
                    nextInheritedRowId = checked(nextInheritedRowId.Value + file.RecordCount);
                    file = file with { FirstRowId = entryFirstRowId };
                }
            }
            yield return new IcebergManifestEntry(status, snapshotId, dataSequence.Value, fileSequence.Value, file, entryFirstRowId);
        }
    }

    public async IAsyncEnumerable<IcebergManifestEntry> ReadLiveEntriesAsync(
        Stream input, IcebergManifest manifest, [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        await foreach (var entry in ReadManifestAsync(input, manifest, cancellationToken).ConfigureAwait(false))
            if (entry.IsLive) yield return entry;
    }

    internal static IcebergDataFile ReadDataFile(AvroRecord record, int version, IcebergManifestContent manifestContent, HashSet<int>? partitionIds)
    {
        int content = version == 1 ? OptionalInt(record, "content", 134) ?? 0 : RequiredInt(record, "content", 134);
        if (content is < 0 or > 2) throw new NotSupportedException($"Unsupported Iceberg file content '{content}'.");
        if ((manifestContent == IcebergManifestContent.Data) != (content == 0))
            throw new InvalidDataException("File content disagrees with the manifest content.");
        RejectEncryption(record.Get("key_metadata", 131));
        long? contentOffset = OptionalNonNegativeLong(record, "content_offset", 144);
        long? contentSize = OptionalNonNegativeLong(record, "content_size_in_bytes", 145);
        long? firstRowId = OptionalNonNegativeLong(record, "first_row_id", 142);
        if (version < 3 && (contentOffset.HasValue || contentSize.HasValue))
            throw new NotSupportedException("Iceberg deletion vectors are unsupported.");
        if (contentOffset.HasValue != contentSize.HasValue)
            throw new InvalidDataException("Deletion vector entries require both content_offset and content_size_in_bytes.");
        bool isDv = contentOffset.HasValue;
        if (isDv && content != 1)
            throw new InvalidDataException("Only position delete entries may carry deletion vector offsets.");
        string format = RequiredString(record, "file_format", 101).ToUpperInvariant();
        if (isDv)
        {
            if (format != "PUFFIN") throw new InvalidDataException("Iceberg v3 deletion vectors must use PUFFIN format.");
        }
        else if (format is not ("PARQUET" or "AVRO" or "ORC"))
            throw new NotSupportedException($"Unsupported Iceberg file format '{format}'.");
        var partition = RequiredRecord(record, "partition", 102);
        Dictionary<int, object?> values = [];
        Dictionary<int, string> names = [];
        for (int i = 0; i < partition.Schema.Fields.Count; ++i)
        {
            var field = partition.Schema.Fields[i];
            if (field.Id is not { } id || id <= 0) throw new InvalidDataException("Partition fields require durable positive field IDs.");
            if (partition.Values[i] is AvroRecord or List<object?> or Dictionary<string, object?>)
                throw new InvalidDataException("Iceberg partition fields must be primitive.");
            values.Add(id, partition.Values[i]);
            names.Add(id, field.Name);
        }
        if (partitionIds is not null && !partitionIds.SetEquals(values.Keys))
            throw new InvalidDataException("Manifest partition schema disagrees with its partition spec.");
        long size = NonNegative(RequiredLong(record, "file_size_in_bytes", 104), "file size");
        long count = NonNegative(RequiredLong(record, "record_count", 103), "record count");
        var equalityIds = IntArray(record.Get("equality_ids", 135), "equality IDs");
        if (content == 2 && (equalityIds is null || equalityIds.Count == 0))
            throw new InvalidDataException("Equality delete files require equality field IDs.");
        if (content != 2 && equalityIds is { Count: > 0 }) throw new InvalidDataException("Only equality delete files may carry equality field IDs.");
        string? referenced = OptionalString(record, "referenced_data_file", 143);
        if (referenced is not null && content != 1) throw new InvalidDataException("Only position delete files may reference a data file.");
        if (isDv && (referenced is null || contentOffset!.Value < 4 || contentSize!.Value < 12 || contentSize.Value > size || contentOffset.Value > size - contentSize.Value))
            throw new InvalidDataException("Invalid Iceberg deletion vector slice or missing referenced_data_file.");
        var splits = LongArray(record.Get("split_offsets", 132), "split offsets");
        long previous = -1;
        if (splits is not null)
            foreach (long offset in splits)
            {
                if (offset <= previous || offset >= size) throw new InvalidDataException("Split offsets must increase within the file.");
                previous = offset;
            }
        return new IcebergDataFile
        {
            Content = (IcebergFileContent)content,
            FilePath = RequiredString(record, "file_path", 100),
            FileFormat = format,
            Partition = values.AsReadOnly(),
            PartitionFieldNames = names.AsReadOnly(),
            RecordCount = count,
            FileSizeInBytes = size,
            ColumnSizes = LongMap(record.Get("column_sizes", 108), 117, 118),
            ValueCounts = LongMap(record.Get("value_counts", 109), 119, 120),
            NullValueCounts = LongMap(record.Get("null_value_counts", 110), 121, 122),
            NaNValueCounts = LongMap(record.Get("nan_value_counts", 137), 138, 139),
            LowerBounds = BytesMap(record.Get("lower_bounds", 125), 126, 127),
            UpperBounds = BytesMap(record.Get("upper_bounds", 128), 129, 130),
            SplitOffsets = splits,
            EqualityIds = equalityIds,
            SortOrderId = OptionalNonNegativeInt(record, "sort_order_id", 140),
            ReferencedDataFile = referenced,
            FirstRowId = firstRowId,
            ContentOffset = contentOffset,
            ContentSizeInBytes = contentSize
        };
    }

    private static IReadOnlyDictionary<int, long>? LongMap(object? value, int keyId, int valueId)
    {
        if (value is null) return null;
        var entries = AsArray(value, "metric map");
        Dictionary<int, long> result = [];
        foreach (object? entry in entries)
        {
            if (entry is not AvroRecord pair) throw new InvalidDataException("Invalid Iceberg metric map entry.");
            int key = Positive(AsInt(pair.Get("key", keyId), "metric field ID"), "metric field ID");
            long count = NonNegative(AsLong(pair.Get("value", valueId), "metric value"), "metric value");
            if (!result.TryAdd(key, count)) throw new InvalidDataException("Duplicate Iceberg metric field ID.");
        }
        return result.AsReadOnly();
    }

    private static IReadOnlyDictionary<int, byte[]>? BytesMap(object? value, int keyId, int valueId)
    {
        if (value is null) return null;
        var entries = AsArray(value, "bounds map");
        Dictionary<int, byte[]> result = [];
        foreach (object? entry in entries)
        {
            if (entry is not AvroRecord pair) throw new InvalidDataException("Invalid Iceberg bounds map entry.");
            int key = Positive(AsInt(pair.Get("key", keyId), "bound field ID"), "bound field ID");
            if (pair.Get("value", valueId) is not byte[] bytes) throw new InvalidDataException("Invalid Iceberg bound bytes.");
            if (!result.TryAdd(key, bytes)) throw new InvalidDataException("Duplicate Iceberg bound field ID.");
        }
        return result.AsReadOnly();
    }

    private static IReadOnlyList<IcebergPartitionSummary>? PartitionSummaries(object? value)
    {
        if (value is null) return null;
        List<IcebergPartitionSummary> summaries = [];
        foreach (object? item in AsArray(value, "partition summaries"))
        {
            if (item is not AvroRecord record) throw new InvalidDataException("Invalid partition summary.");
            object? hasNull = record.Get("contains_null", 509);
            object? hasNaN = record.Get("contains_nan", 518);
            object? lower = record.Get("lower_bound", 510);
            object? upper = record.Get("upper_bound", 511);
            if (hasNull is not bool || hasNaN is not (null or bool) || lower is not (null or byte[]) || upper is not (null or byte[]))
                throw new InvalidDataException("Invalid partition summary fields.");
            summaries.Add(new IcebergPartitionSummary((bool)hasNull, (bool?)hasNaN, (byte[]?)lower, (byte[]?)upper));
        }
        return summaries.AsReadOnly();
    }

    private static IReadOnlyList<int>? IntArray(object? value, string label)
    {
        if (value is null) return null;
        int[] items = AsArray(value, label).Select(x => Positive(AsInt(x, label), label)).ToArray();
        if (items.Distinct().Count() != items.Length) throw new InvalidDataException($"Duplicate {label}.");
        return Array.AsReadOnly(items);
    }

    private static IReadOnlyList<long>? LongArray(object? value, string label) => value is null ? null :
        Array.AsReadOnly(AsArray(value, label).Select(x => NonNegative(AsLong(x, label), label)).ToArray());
    private static List<object?> AsArray(object? value, string label) => value as List<object?> ?? throw new InvalidDataException($"Invalid {label} array.");
    private static AvroRecord RequiredRecord(AvroRecord record, string name, int id) => record.Get(name, id) as AvroRecord ?? throw new InvalidDataException($"Missing or invalid '{name}' record.");
    private static long RequiredLong(AvroRecord record, string name, int id) => AsLong(record.Get(name, id), name);
    private static long? OptionalLong(AvroRecord record, string name, int id) => record.Get(name, id) is { } value ? AsLong(value, name) : null;
    private static int RequiredInt(AvroRecord record, string name, int id) => AsInt(record.Get(name, id), name);
    private static int? OptionalInt(AvroRecord record, string name, int id) => record.Get(name, id) is { } value ? AsInt(value, name) : null;
    private static int? OptionalNonNegativeInt(AvroRecord record, string name, int id) => OptionalInt(record, name, id) is { } value ? NonNegative(value, name) : null;
    private static long? OptionalNonNegativeLong(AvroRecord record, string name, int id) => OptionalLong(record, name, id) is { } value ? NonNegative(value, name) : null;
    private static string RequiredString(AvroRecord record, string name, int id) => OptionalString(record, name, id) ?? throw new InvalidDataException($"Missing '{name}'.");
    private static string? OptionalString(AvroRecord record, string name, int id) => record.Get(name, id) is null ? null : record.Get(name, id) is string { Length: > 0 } text ? text : throw new InvalidDataException($"Invalid '{name}' string.");
    private static long AsLong(object? value, string label) => value switch { long number => number, int number => number, _ => throw new InvalidDataException($"Missing or invalid '{label}' integer.") };
    private static int AsInt(object? value, string label) => value is int number ? number : throw new InvalidDataException($"Missing or invalid '{label}' int.");
    private static long NonNegative(long value, string label) => value >= 0 ? value : throw new InvalidDataException($"Negative {label}.");
    private static int NonNegative(int value, string label) => value >= 0 ? value : throw new InvalidDataException($"Negative {label}.");
    private static int Positive(int value, string label) => value > 0 ? value : throw new InvalidDataException($"Non-positive {label}.");
    private static void RejectEncryption(object? value)
    {
        if (value is not null) throw new NotSupportedException("Encrypted Iceberg manifests and files are unsupported.");
    }

    private static int FormatVersion(IReadOnlyDictionary<string, byte[]> metadata)
    {
        int version = MetadataInt(metadata, "format-version", 1);
        if (version is not (1 or 2 or 3)) throw new NotSupportedException($"Unsupported Iceberg manifest format version '{version}'.");
        return version;
    }

    private static int MetadataInt(IReadOnlyDictionary<string, byte[]> metadata, string name, int fallback)
    {
        if (!metadata.TryGetValue(name, out var bytes)) return fallback;
        if (!int.TryParse(AvroObjectContainer.DecodeString(bytes), NumberStyles.None, CultureInfo.InvariantCulture, out int value))
            throw new InvalidDataException($"Invalid manifest '{name}' metadata.");
        return value;
    }

    private HashSet<int> ReadPartitionIds(byte[] json)
    {
        try
        {
            using var doc = JsonDocument.Parse(json, new JsonDocumentOptions { MaxDepth = options.MaxSchemaDepth });
            if (doc.RootElement.ValueKind != JsonValueKind.Array) throw new InvalidDataException("Manifest partition spec must be an array.");
            HashSet<int> ids = [];
            foreach (var field in doc.RootElement.EnumerateArray())
                if (!field.TryGetProperty("field-id", out var id) || !id.TryGetInt32(out int value) || value <= 0 || !ids.Add(value))
                    throw new InvalidDataException("Invalid manifest partition spec field ID.");
            return ids;
        }
        catch (Exception error) when (error is JsonException or InvalidOperationException or FormatException or OverflowException)
        { throw new InvalidDataException("Invalid manifest partition spec JSON.", error); }
    }

    private static void RequireFields(AvroSchema schema, params (string Name, int Id)[] fields)
    {
        foreach (var field in fields)
            if (schema.FindField(field.Name, field.Id) is null)
                throw new InvalidDataException($"Iceberg Avro schema is missing '{field.Name}'.");
    }

    internal static void ValidateManifest(IcebergManifest manifest)
    {
        if (string.IsNullOrEmpty(manifest.ManifestPath) || manifest.ManifestLength < 0 || manifest.PartitionSpecId < 0 ||
            manifest.SequenceNumber < 0 || manifest.MinSequenceNumber < 0 || manifest.MinSequenceNumber > manifest.SequenceNumber)
            throw new InvalidDataException("Invalid Iceberg manifest descriptor.");
        if (manifest.Content is not (IcebergManifestContent.Data or IcebergManifestContent.Deletes))
            throw new NotSupportedException("Unsupported Iceberg manifest content.");
    }
}
