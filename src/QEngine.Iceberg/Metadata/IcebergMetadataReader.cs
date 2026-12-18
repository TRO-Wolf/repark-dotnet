using System.Collections.ObjectModel;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;
using static QEngine.Iceberg.MetadataJson;

namespace QEngine.Iceberg;

public sealed partial class IcebergTableMetadata
{
    private IcebergTableMetadata(JsonElement root, bool inspectionOnly)
    {
        Object(root);
        RawJson = root;
        FormatVersion = Int(root, "format-version");
        if (FormatVersion is not (2 or 3))
            throw new NotSupportedException($"Iceberg format version {FormatVersion} is not supported; this reader supports v2 and v3.");
        TableUuid = Text(root, "table-uuid");
        if (!Guid.TryParseExact(TableUuid, "D", out _)) throw Error("Table UUID must be a valid UUID.");
        Location = Text(root, "location");
        LastSequenceNumber = Long(root, "last-sequence-number", 0);
        NextRowId = FormatVersion >= 3 ? Long(root, "next-row-id", 0) : OptionalLong(root, "next-row-id", 0) ?? 0L;
        LastUpdatedMs = Long(root, "last-updated-ms");
        LastColumnId = Int(root, "last-column-id");
        Schemas = Array(root, "schemas", value => new IcebergSchemaReader(inspectionOnly, FormatVersion).Read(value), required: true);
        var schemas = Index(Schemas, schema => schema.SchemaId, "schema");
        CurrentSchemaId = Int(root, "current-schema-id");
        if (!schemas.TryGetValue(CurrentSchemaId, out var currentSchema)) throw Error("Current schema ID is missing from schemas.");
        CurrentSchema = currentSchema;
        ValidateLastColumnId(root);

        PartitionSpecs = Array(root, "partition-specs", value => ReadPartitionSpec(value, FormatVersion), required: true);
        var specs = Index(PartitionSpecs, spec => spec.SpecId, "partition spec");
        DefaultSpecId = Int(root, "default-spec-id");
        if (!specs.ContainsKey(DefaultSpecId)) throw Error("Default partition spec ID is missing from partition specs.");
        LastPartitionId = Int(root, "last-partition-id");
        var partitionIdentities = new Dictionary<int, IcebergPartitionField>();
        foreach (var spec in PartitionSpecs)
            foreach (var field in spec.Fields)
            {
                if (field.FieldId > LastPartitionId) throw Error("Partition field ID exceeds last-partition-id.");
                if (partitionIdentities.TryGetValue(field.FieldId, out var prior) &&
                    (!prior.EffectiveSourceIds.SequenceEqual(field.EffectiveSourceIds) ||
                     prior.Transform != field.Transform && prior.Transform != "void" && field.Transform != "void"))
                    throw Error("A partition field ID cannot be reused for a different source or transform.");
                partitionIdentities[field.FieldId] = field;
            }

        SortOrders = Array(root, "sort-orders", value => ReadSortOrder(value, FormatVersion), required: true);
        var orders = Index(SortOrders, order => order.OrderId, "sort order");
        DefaultSortOrderId = Int(root, "default-sort-order-id");
        // The unsorted order (0) is implicit, and some writers omit it after setting an explicit order.
        if (DefaultSortOrderId != 0 && !orders.ContainsKey(DefaultSortOrderId)) throw Error("Default sort order ID is missing from sort orders.");
        ValidateSources();

        Properties = StringMap(Optional(root, "properties"));
        NameMapping = ReadNameMapping(Properties);
        EncryptionKeys = ReadEncryptionKeys(root, FormatVersion);
        Snapshots = Array(root, "snapshots", value => ReadSnapshot(value, FormatVersion));
        _snapshotsById = Index(Snapshots, snapshot => snapshot.SnapshotId, "snapshot");
        ValidateSnapshots(schemas, inspectionOnly);
        CurrentSnapshotId = OptionalLong(root, "current-snapshot-id", -1);
        if (CurrentSnapshotId == -1) CurrentSnapshotId = null; // Legacy empty-table sentinel written by Java.
        if (CurrentSnapshotId.HasValue && !_snapshotsById.ContainsKey(CurrentSnapshotId.Value))
            throw Error("Current snapshot ID is missing from snapshots.");

        References = ReadReferences(root);
        SnapshotLog = Array(root, "snapshot-log", value => new IcebergSnapshotLogEntry(Long(value, "timestamp-ms"), Long(value, "snapshot-id", 0)));
        ValidateLog(SnapshotLog.Select(entry => entry.TimestampMs), "snapshot");
        foreach (var entry in SnapshotLog)
            if (!inspectionOnly && !_snapshotsById.ContainsKey(entry.SnapshotId)) throw Error("Snapshot log references a missing or expired snapshot.");
        if (SnapshotLog.Count > 0 && SnapshotLog[^1].SnapshotId != CurrentSnapshotId)
            throw Error("The last snapshot log entry does not match the current snapshot.");
        MetadataLog = Array(root, "metadata-log", value => new IcebergMetadataLogEntry(Long(value, "timestamp-ms"), Text(value, "metadata-file")));
        ValidateLog(MetadataLog.Select(entry => entry.TimestampMs), "metadata");
        Statistics = Array(root, "statistics", ReadStatistics);
        PartitionStatistics = Array(root, "partition-statistics", value => new IcebergPartitionStatisticsFile(
            Long(value, "snapshot-id", 0), Text(value, "statistics-path"), Long(value, "file-size-in-bytes", 0)));
        _ = Index(Statistics, statistics => statistics.SnapshotId, "statistics snapshot");
        _ = Index(PartitionStatistics, statistics => statistics.SnapshotId, "partition statistics snapshot");
    }

    private void ValidateLastColumnId(JsonElement root)
    {
        void Validate(JsonElement value)
        {
            if (value.ValueKind == JsonValueKind.Object)
                foreach (var property in value.EnumerateObject())
                {
                    if (property.Name is "id" or "element-id" or "key-id" or "value-id")
                    {
                        if (Long(property.Value) > LastColumnId) throw Error("Schema field ID exceeds last-column-id.");
                    }
                    else if (property.Name is "type" or "fields" or "element" or "key" or "value") Validate(property.Value);
                }
            else if (value.ValueKind == JsonValueKind.Array)
                foreach (var item in value.EnumerateArray()) Validate(item);
        }
        Validate(Required(root, "schemas"));
    }

    private static IcebergPartitionSpec ReadPartitionSpec(JsonElement value, int formatVersion)
    {
        var id = Int(value, "spec-id");
        var fields = Array(value, "fields", field =>
        {
            var sourceIds = ReadSourceIds(field, formatVersion);
            return new IcebergPartitionField(sourceIds[0], Int(field, "field-id", 1), Text(field, "name"),
                ReadTransform(field, formatVersion), sourceIds.Count > 1 ? sourceIds : null);
        }, required: true);
        _ = Index(fields, field => field.FieldId, "partition field");
        if (fields.Select(field => field.Name).Distinct(StringComparer.Ordinal).Count() != fields.Count)
            throw Error("Duplicate partition field name.");
        if (fields.Select(field => (string.Join(',', field.EffectiveSourceIds), field.Transform)).Distinct().Count() != fields.Count)
            throw Error("Duplicate partition source and transform.");
        return new IcebergPartitionSpec(id, fields);
    }

    private static IcebergSortOrder ReadSortOrder(JsonElement value, int formatVersion)
    {
        var id = Int(value, "order-id");
        var fields = Array(value, "fields", field =>
        {
            var direction = Text(field, "direction");
            var nullOrder = Text(field, "null-order");
            if (direction is not ("asc" or "desc")) throw Error("Invalid sort direction.");
            if (nullOrder is not ("nulls-first" or "nulls-last")) throw Error("Invalid sort null order.");
            var sourceIds = ReadSourceIds(field, formatVersion);
            return new IcebergSortField(sourceIds[0], ReadTransform(field, formatVersion), direction, nullOrder,
                sourceIds.Count > 1 ? sourceIds : null);
        }, required: true);
        if ((id == 0) != (fields.Count == 0)) throw Error("Sort order 0 alone represents the unsorted order.");
        return new IcebergSortOrder(id, fields);
    }

    private static IReadOnlyList<int> ReadSourceIds(JsonElement field, int formatVersion)
    {
        var single = Optional(field, "source-id");
        var multi = Optional(field, "source-ids");
        if (single.HasValue && multi.HasValue)
            throw Error("Partition or sort field cannot specify both 'source-id' and 'source-ids'.");
        if (multi.HasValue)
        {
            if (formatVersion < 3) throw new NotSupportedException("Multi-source partition and sort transforms require Iceberg v3.");
            var ids = Array(multi.Value, IcebergSchemaReader.FieldId);
            if (ids.Count == 0) throw Error("source-ids must contain at least one field ID.");
            return ids;
        }
        return [Int(field, "source-id", 1)];
    }

    private static string ReadTransform(JsonElement field, int formatVersion)
    {
        if (formatVersion < 3 && Optional(field, "source-ids").HasValue)
            throw new NotSupportedException("Multi-source partition and sort transforms require Iceberg v3.");
        var text = Text(field, "transform");
        if (text.StartsWith("bucket[", StringComparison.Ordinal) || text.StartsWith("truncate[", StringComparison.Ordinal))
        {
            var match = Regex.Match(text, @"^(bucket|truncate)\[([0-9]+)\]$", RegexOptions.CultureInvariant);
            if (!match.Success || !int.TryParse(match.Groups[2].Value, CultureInfo.InvariantCulture, out var parameter) || parameter < 1)
                throw Error($"Invalid partition/sort transform '{text}'.");
        }
        return text;
    }

    private void ValidateSources()
    {
        IcebergNestedField? Find(int id) => Schemas.Select(schema => schema.FindField(id)).FirstOrDefault(field => field is not null);
        foreach (var spec in PartitionSpecs)
            foreach (var field in spec.Fields)
            {
                bool multi = field.EffectiveSourceIds.Count > 1;
                foreach (int sourceId in field.EffectiveSourceIds)
                {
                    var source = Find(sourceId);
                    if (source is null && field.Transform != "void") throw Error($"Partition source field {sourceId} is missing.");
                    if (source is not null)
                    {
                        if (!Schemas.Any(schema => schema.IsTransformSource(sourceId)))
                            throw Error("Partition sources cannot be contained in a list or map.");
                        if (!multi) ValidateTransformType(field.Transform, source.Type);
                    }
                    if (spec.SpecId == DefaultSpecId && CurrentSchema.FindField(sourceId) is null && field.Transform != "void")
                        throw Error("The default partition spec references a missing current schema field.");
                }
            }
        foreach (var order in SortOrders)
            foreach (var field in order.Fields)
            {
                bool multi = field.EffectiveSourceIds.Count > 1;
                foreach (int sourceId in field.EffectiveSourceIds)
                {
                    var source = Find(sourceId);
                    if (source is not null)
                    {
                        if (!Schemas.Any(schema => schema.IsTransformSource(sourceId)))
                            throw Error("Sort sources cannot be contained in a list or map.");
                        if (!multi) ValidateTransformType(field.Transform, source.Type);
                    }
                    if (order.OrderId == DefaultSortOrderId && CurrentSchema.FindField(sourceId) is null)
                        throw Error("The default sort order references a missing current schema field.");
                }
            }
    }

    private static void ValidateTransformType(string transform, IcebergType type)
    {
        if (type is not IcebergPrimitiveType primitive) throw Error("Partition and sort sources must be primitive fields.");
        if (primitive.Name is "variant" or "unknown" || primitive.IsGeospatial)
        {
            if (transform != "void")
                throw Error($"Transform '{transform}' does not support source type '{type}'.");
            return;
        }
        var name = primitive.Precision.HasValue ? "decimal" : primitive.Length.HasValue ? "fixed" : primitive.Name;
        var valid = transform switch
        {
            "year" or "month" or "day" => name is "date" or "timestamp" or "timestamptz" or "timestamp_ns" or "timestamptz_ns",
            "hour" => name is "timestamp" or "timestamptz" or "timestamp_ns" or "timestamptz_ns",
            _ when transform.StartsWith("bucket[", StringComparison.Ordinal) => name is "int" or "long" or "decimal" or "date" or "time" or "timestamp" or "timestamptz" or "timestamp_ns" or "timestamptz_ns" or "string" or "uuid" or "fixed" or "binary",
            _ when transform.StartsWith("truncate[", StringComparison.Ordinal) => name is "int" or "long" or "decimal" or "string" or "binary",
            _ => true
        };
        if (!valid) throw Error($"Transform '{transform}' does not support source type '{type}'.");
    }

    private static IReadOnlyList<IcebergEncryptionKey> ReadEncryptionKeys(JsonElement root, int formatVersion)
    {
        var keysEl = Optional(root, "encryption-keys");
        if (!keysEl.HasValue) return System.Array.Empty<IcebergEncryptionKey>();
        if (formatVersion < 3) throw new NotSupportedException("Iceberg table encryption-keys require format version 3.");
        var keys = Array(keysEl.Value, entry =>
        {
            Object(entry);
            string keyId = Text(entry, "key-id");
            string encrypted = Text(entry, "encrypted-key-metadata");
            try { _ = Convert.FromBase64String(encrypted); }
            catch (FormatException ex) { throw new InvalidDataException("Invalid base64 encrypted-key-metadata.", ex); }
            string? byId = Optional(entry, "encrypted-by-id") is { } b ? String(b) : null;
            var props = StringMap(Optional(entry, "properties"));
            return new IcebergEncryptionKey(keyId, encrypted, byId, props);
        });
        var byId = new Dictionary<string, IcebergEncryptionKey>(StringComparer.Ordinal);
        foreach (var k in keys)
            if (!byId.TryAdd(k.KeyId, k)) throw Error($"Duplicate encryption key ID '{k.KeyId}'.");
        foreach (var k in keys)
            if (k.EncryptedById is not null && !byId.ContainsKey(k.EncryptedById))
                throw Error($"Encryption key '{k.KeyId}' references missing parent key '{k.EncryptedById}'.");
        var completed = new HashSet<string>(StringComparer.Ordinal);
        foreach (var k in keys)
        {
            var path = new HashSet<string>(StringComparer.Ordinal);
            var current = k;
            while (!completed.Contains(current.KeyId))
            {
                if (!path.Add(current.KeyId))
                    throw Error($"Encryption key hierarchy contains a cycle involving '{current.KeyId}'.");
                if (current.EncryptedById is null || !byId.TryGetValue(current.EncryptedById, out current!)) break;
            }
            completed.UnionWith(path);
        }
        return keys;
    }

    private static IcebergSnapshot ReadSnapshot(JsonElement value, int formatVersion)
    {
        if (Optional(value, "manifests").HasValue) throw Error("A v2/v3 snapshot must use manifest-list, not manifests.");
        var summary = StringMap(Required(value, "summary"));
        if (!summary.TryGetValue("operation", out var operation) || operation is not ("append" or "replace" or "overwrite" or "delete"))
            throw Error("Snapshot summary requires a supported operation.");
        long? firstRowId = OptionalLong(value, "first-row-id", 0);
        long? addedRows = OptionalLong(value, "added-rows", 0);
        if (formatVersion < 3 && (firstRowId.HasValue || addedRows.HasValue))
            throw new NotSupportedException("Snapshot row lineage fields require Iceberg v3.");
        return new IcebergSnapshot(Long(value, "snapshot-id", 0), OptionalLong(value, "parent-snapshot-id", 0),
            Long(value, "sequence-number", 0), Long(value, "timestamp-ms"), Text(value, "manifest-list"),
            OptionalInt(value, "schema-id"), summary, firstRowId, addedRows);
    }

    private void ValidateSnapshots(Dictionary<int, IcebergSchema> schemas, bool inspectionOnly)
    {
        foreach (var snapshot in Snapshots)
        {
            if (snapshot.SequenceNumber > LastSequenceNumber) throw Error("Snapshot sequence exceeds last-sequence-number.");
            if (!inspectionOnly && snapshot.SchemaId.HasValue && !schemas.ContainsKey(snapshot.SchemaId.Value)) throw Error("Snapshot schema ID is missing.");
            if (snapshot.ParentSnapshotId == snapshot.SnapshotId) throw Error("Snapshot is its own parent.");
            if (snapshot.ParentSnapshotId.HasValue && _snapshotsById.TryGetValue(snapshot.ParentSnapshotId.Value, out var parent) &&
                snapshot.SequenceNumber > 0 && snapshot.SequenceNumber <= parent.SequenceNumber)
                throw Error("Snapshot sequence must be greater than its retained parent's sequence.");
            if (FormatVersion >= 3)
            {
                if (snapshot.FirstRowId.HasValue && snapshot.FirstRowId.Value > NextRowId)
                    throw Error("Snapshot first-row-id exceeds table next-row-id.");
                if (snapshot.FirstRowId.HasValue && snapshot.AddedRows.HasValue)
                {
                    try
                    {
                        if (checked(snapshot.FirstRowId.Value + snapshot.AddedRows.Value) > NextRowId)
                            throw Error("Snapshot row lineage range exceeds table next-row-id.");
                    }
                    catch (OverflowException ex)
                    {
                        throw new InvalidDataException("Invalid Iceberg metadata: Snapshot row lineage range overflows 64-bit integer.", ex);
                    }
                }
            }
        }
        var completed = new HashSet<long>();
        foreach (var snapshot in Snapshots)
        {
            var path = new HashSet<long>();
            var current = snapshot;
            while (!completed.Contains(current.SnapshotId))
            {
                if (!path.Add(current.SnapshotId)) throw Error("Snapshot ancestry contains a cycle.");
                if (!current.ParentSnapshotId.HasValue || !_snapshotsById.TryGetValue(current.ParentSnapshotId.Value, out current!)) break;
            }
            completed.UnionWith(path);
        }
    }

    private IReadOnlyDictionary<string, IcebergSnapshotReference> ReadReferences(JsonElement root)
    {
        var result = new Dictionary<string, IcebergSnapshotReference>(StringComparer.Ordinal);
        var refs = Optional(root, "refs");
        if (refs.HasValue)
        {
            Object(refs.Value);
            foreach (var property in refs.Value.EnumerateObject())
            {
                if (string.IsNullOrWhiteSpace(property.Name) || property.Name.Any(char.IsControl)) throw Error("Invalid snapshot reference name.");
                var value = property.Value;
                var type = Text(value, "type");
                if (type is not ("branch" or "tag")) throw Error("Snapshot reference type must be branch or tag.");
                var id = Long(value, "snapshot-id", 0);
                if (!_snapshotsById.ContainsKey(id)) throw Error("Snapshot reference points to a missing snapshot.");
                var min = OptionalInt(value, "min-snapshots-to-keep", 1);
                var maxAge = OptionalLong(value, "max-snapshot-age-ms", 1);
                var maxRefAge = OptionalLong(value, "max-ref-age-ms", 1);
                if (type == "tag" && (min.HasValue || maxAge.HasValue)) throw Error("Tag references cannot have branch retention settings.");
                result.Add(property.Name, new IcebergSnapshotReference(id, type, min, maxAge, maxRefAge));
            }
        }
        if (result.TryGetValue("main", out var main))
        {
            if (main.Type != "branch" || main.SnapshotId != CurrentSnapshotId) throw Error("Main branch does not match current-snapshot-id.");
        }
        else if (CurrentSnapshotId.HasValue)
            result.Add("main", new IcebergSnapshotReference(CurrentSnapshotId.Value, "branch", null, null, null));
        return new ReadOnlyDictionary<string, IcebergSnapshotReference>(result);
    }

    private static void ValidateLog(IEnumerable<long> timestamps, string kind)
    {
        var previous = long.MinValue;
        foreach (var timestamp in timestamps)
        {
            if (timestamp < previous) throw Error($"The {kind} log timestamps must be nondecreasing.");
            previous = timestamp;
        }
    }

    private static IcebergStatisticsFile ReadStatistics(JsonElement value)
    {
        var size = Long(value, "file-size-in-bytes", 0);
        var footer = Long(value, "file-footer-size-in-bytes", 0);
        if (footer > size) throw Error("Statistics footer is larger than the statistics file.");
        var key = Optional(value, "key-metadata");
        var keyMetadata = key.HasValue ? String(key.Value) : null;
        if (keyMetadata is not null)
        {
            try { _ = Convert.FromBase64String(keyMetadata); }
            catch (FormatException ex) { throw new InvalidDataException("Invalid Iceberg statistics key metadata encoding.", ex); }
        }
        var blobs = Array(value, "blob-metadata", blob => new IcebergStatisticsBlob(Text(blob, "type"),
            Long(blob, "snapshot-id", 0), Long(blob, "sequence-number", 0),
            Array(blob, "fields", IcebergSchemaReader.FieldId, required: true), StringMap(Optional(blob, "properties"))), required: true);
        return new IcebergStatisticsFile(Long(value, "snapshot-id", 0), Text(value, "statistics-path"), size, footer, keyMetadata, blobs);
    }

    private static IReadOnlyList<IcebergNameMapping> ReadNameMapping(IReadOnlyDictionary<string, string> properties)
    {
        if (!properties.TryGetValue("schema.name-mapping.default", out var json)) return System.Array.Empty<IcebergNameMapping>();
        using var document = JsonDocument.Parse(json, new JsonDocumentOptions { MaxDepth = MaxJsonDepth });
        ValidateTree(document.RootElement);
        var ids = new HashSet<int>();
        IReadOnlyList<IcebergNameMapping> Read(JsonElement values)
        {
            var names = new HashSet<string>(StringComparer.Ordinal);
            return Array(values, value =>
            {
                var idValue = Optional(value, "field-id");
                var id = idValue.HasValue ? IcebergSchemaReader.FieldId(idValue.Value) : (int?)null;
                if (id.HasValue && !ids.Add(id.Value)) throw Error("Duplicate name mapping field ID.");
                var aliases = Array(value, "names", String, required: true);
                foreach (var alias in aliases)
                    if (string.IsNullOrWhiteSpace(alias) || alias.Any(char.IsControl) || !names.Add(alias))
                        throw Error("Conflicting or invalid name mapping alias.");
                var children = Optional(value, "fields");
                return new IcebergNameMapping(id, aliases, children.HasValue ? Read(children.Value) : System.Array.Empty<IcebergNameMapping>());
            });
        }
        return Read(document.RootElement);
    }
}
