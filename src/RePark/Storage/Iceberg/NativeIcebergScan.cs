using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using ParquetSharp.Arrow;
using QEngine.Iceberg;

namespace QEngine;

public static partial class QueryEngine
{
    /// <summary>Bind a standalone Iceberg scan. Each yielded Arrow batch belongs to the caller.</summary>
    public static Relation BindIceberg(IcebergTable table, EngineOptions? options = null, long? snapshotId = null,
        string? reference = null, long? asOfTimestampMs = null, IEnumerable<string>? columns = null)
    {
        ArgumentNullException.ThrowIfNull(table);
        options ??= new();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxStateRows);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        var pin = IcebergScanPin.Create(table, snapshotId, reference, asOfTimestampMs);
        var required = columns?.ToHashSet(StringComparer.Ordinal);
        var plan = NativeIcebergScan.Bind(table, pin, options, required: required);
        return new(plan.Schema, token => QueryResources.Execute(plan, options, token, null));
    }

    /// <summary>Read selected immutable file identities from the current schema and snapshot.</summary>
    public static Relation BindIcebergFiles(IcebergTable table, IReadOnlySet<string> filePaths, EngineOptions? options = null,
        IEnumerable<string>? columns = null)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(filePaths);
        options ??= new();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        var paths = filePaths.ToHashSet(StringComparer.Ordinal);
        var required = columns?.ToHashSet(StringComparer.Ordinal);
        var plan = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), options, required: required, selectedFiles: paths);
        return new(plan.Schema, token => QueryResources.Execute(plan, options, token, null));
    }
}

internal static partial class NativeIcebergScan
{
    internal static Relation Bind(JsonElement node, IReadOnlyDictionary<string, string> sources, EngineOptions options,
        HashSet<string>? required = null, JsonElement? predicate = null, bool preflightOnly = false,
        IcebergFieldSelection? selection = null, HashSet<string>? extraVirtuals = null)
    {
        using var source = Prepare(node, sources, options);
        return source.Bind(required, predicate, preflightOnly, selection, extraVirtuals);
    }

    // A projection may need the source shape to resolve implicit output names
    // before determining its final leaf set. Share only this binding's revision.
    internal sealed class PreparedScan(IcebergTable table, IcebergScanPin pin, EngineOptions options,
        IcebergAppendRange? appends = null, IcebergRemoteReadSettings? remote = null,
        IcebergRemoteReadContext? context = null, string? metadataTable = null,
        string[]? remoteIdentifier = null, string? remoteKey = null) : IDisposable
    {
        private bool disposed;

        internal Relation Bind(HashSet<string>? required = null, JsonElement? predicate = null,
            bool preflightOnly = false, IcebergFieldSelection? selection = null, HashSet<string>? extraVirtuals = null)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            if (metadataTable is not null)
                return remote is null
                    ? IcebergMetadataTableRelation.Bind(table, metadataTable, pin.SnapshotId)
                    : BindRemoteMetadataTable(table, pin, remote, options, metadataTable, remoteIdentifier, remoteKey);
            return remote is null
                ? NativeIcebergScan.Bind(table, pin, options, required, predicate, appends,
                    preflightOnly: preflightOnly, selection: selection, extraVirtuals: extraVirtuals)
                : BindRemote(table, pin, remote, options, required, predicate, preflightOnly, selection, remoteIdentifier, extraVirtuals, appends, remoteKey);
        }

        public void Dispose()
        {
            if (disposed) return;
            disposed = true;
            context?.Dispose();
        }
    }

    internal static PreparedScan Prepare(JsonElement node, IReadOnlyDictionary<string, string> sources, EngineOptions options)
    {
        if (node.TryGetProperty("remote", out var remote)) return PrepareRemote(node, remote, options);
        if (node.GetProperty("name").GetString() is not { } name || !sources.TryGetValue(name, out string? warehouse))
            throw new ArgumentException("Unknown Iceberg warehouse source.");
        var files = new IcebergLocalFileIO(warehouse,
            node.TryGetProperty("logicalPrefix", out var prefix) ? prefix.GetString() : null);
        var pin = node.GetProperty("pin").Deserialize<IcebergScanPin>(JsonSerializerOptions.Web) ??
            throw new ArgumentException("Missing Iceberg scan pin.");
        var table = pin.ReopenAsync(files).AsTask().GetAwaiter().GetResult();
        IcebergAppendRange? appends = null;
        if (node.TryGetProperty("appendRange", out var range) && range.ValueKind != JsonValueKind.Null)
        {
            appends = new IcebergIncrementalPlanner().BindAppendRange(table, range.GetProperty("tableUuid").GetString()!,
                range.GetProperty("start").GetInt64(), range.GetProperty("end").GetInt64(),
                range.GetProperty("reference").GetString()!);
            if (pin != appends.Pin) throw new InvalidDataException("Append range does not match the pinned endpoint.");
        }
        string? metadataTable = node.TryGetProperty("metadataTable", out var metaProp) && metaProp.ValueKind == JsonValueKind.String
            ? metaProp.GetString() : null;
        return new(table, pin, options, appends, metadataTable: metadataTable);
    }

    internal static Relation Bind(IcebergTable table, IcebergScanPin pin, EngineOptions options,
        HashSet<string>? required = null, JsonElement? predicate = null, IcebergAppendRange? appends = null,
        IReadOnlySet<string>? selectedFiles = null, bool preflightOnly = false,
        IcebergFieldSelection? selection = null,
        Func<IcebergDataFile, IcebergPartitionSpec, bool>? candidatePredicate = null,
        Action<string>? onFileSelected = null,
        HashSet<string>? extraVirtuals = null)
    {
        var full = table.Metadata.Schemas.Single(s => s.SchemaId == pin.SchemaId);
        var virtualColumns = new Dictionary<string, VirtualColumnKind>(StringComparer.Ordinal);
        var logicalList = new List<IcebergNestedField>();
        var outputOrder = new List<(bool IsVirtual, int Index, string Name)>();
        bool tagExtraVirtuals = required is null;
        if (required is null)
        {
            for (int i = 0; i < full.Fields.Count; i++)
            {
                logicalList.Add(full.Fields[i]);
                outputOrder.Add((false, i, full.Fields[i].Name));
            }
            if (extraVirtuals is { Count: > 0 })
            {
                foreach (string name in extraVirtuals.OrderBy(n => n, StringComparer.Ordinal))
                {
                    if (logicalList.Any(f => f.Name == name)) continue;
                    if (TryParseVirtualColumn(name, out var kind))
                    {
                        virtualColumns[name] = kind;
                        outputOrder.Add((true, (int)kind, name));
                    }
                }
            }
        }
        else
        {
            foreach (var field in full.Fields)
            {
                if (!required.Contains(field.Name)) continue;
                outputOrder.Add((false, logicalList.Count, field.Name));
                logicalList.Add(field);
            }
            foreach (string name in required.OrderBy(n => n, StringComparer.Ordinal))
            {
                if (logicalList.Any(f => f.Name == name)) continue;
                if (TryParseVirtualColumn(name, out var kind))
                {
                    virtualColumns[name] = kind;
                    outputOrder.Add((true, (int)kind, name));
                }
                else throw new ArgumentException($"Unknown Iceberg field '{name}' in projection or filter.");
            }
        }
        var logical = logicalList.ToArray();
        var selectedFieldIds = selection?.Resolve(full);
        var schemaFields = new List<Field>(outputOrder.Count);
        foreach (var item in outputOrder)
            schemaFields.Add(item.IsVirtual
                ? VirtualArrowField(item.Name, (VirtualColumnKind)item.Index, hiddenFromStar: tagExtraVirtuals)
                : ToArrowField(logical[item.Index], selectedFieldIds?.Contains(logical[item.Index].Id) == true ? selectedFieldIds : null));
        var schema = new Schema(schemaFields, null);
        bool needsRowPositions = virtualColumns.Values.Any(v => v is VirtualColumnKind.Pos or VirtualColumnKind.RowId);
        JsonElement? effectivePredicate = predicate is { } pred && !PredicateReferencesVirtual(pred) ? pred : null;
        PredicateBinding? predicates = null;
        if (effectivePredicate is { } ep)
        {
            var extraFields = CollectMissingPredicateFields(ep, logical, full);
            if (extraFields is null)
            {
                predicates = new PredicateBinding(logical, schema);
            }
            else
            {
                var predFieldArr = new IcebergNestedField[logical.Length + extraFields.Count];
                System.Array.Copy(logical, predFieldArr, logical.Length);
                for (int i = 0; i < extraFields.Count; i++) predFieldArr[logical.Length + i] = extraFields[i];
                predicates = new PredicateBinding(predFieldArr, ScanSchema(predFieldArr, null));
            }
        }
        var comparison = predicates is null ? null : BindComparison(effectivePredicate, predicates);
        var mayMatch = comparison is not null ? comparison.MayMatch :
            predicates is null ? null : BindFilePredicate(effectivePredicate, predicates);
        var manifestMayMatch = predicates is null ? null : BindManifestPredicate(effectivePredicate, predicates);
        var specs = table.Metadata.PartitionSpecs.ToDictionary(s => s.SpecId);
        var limits = new IcebergPlanningLimits(MaxIndexBytes: Math.Min(64L << 20, options.MaxMemoryBytes));
        return new(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            using var files = IcebergReadSession.Create(table.Files);
            using var transfers = new IcebergTransferCapture(files, QueryResources.Current);
            using var memory = QueryResources.Current.MemoryAccount("Iceberg scan tasks and deletes");
            memory.Reserve(1024);
            var deletes = new IcebergDeletePlan();
            var keyFields = new Dictionary<IcebergFileIdentity, Dictionary<int, Field>>();
            var pendingTasks = new List<IcebergScanTask>();
            // Bridge the engine's synchronous pull iterator to bounded asynchronous manifest reads.
            var stream = appends is null
                ? new IcebergScanPlanner(limits).PlanAsync(table, pin.SnapshotId, cancellationToken: token, manifestPredicate: manifestMayMatch)
                : new IcebergIncrementalPlanner(limits).PlanAppendAsync(table, pin.TableUuid,
                    appends.FromSnapshotIdExclusive, appends.ToSnapshotIdInclusive, appends.Reference, token);
            var tasks = stream.GetAsyncEnumerator(token);
            try
            {
                while (tasks.MoveNextAsync().AsTask().GetAwaiter().GetResult())
                {
                    token.ThrowIfCancellationRequested();
                    var task = tasks.Current;
                    if (selectedFiles is not null && !selectedFiles.Contains(task.Data.DataFile.FilePath)) continue;
                    if (preflightOnly && task.Deletes.Count == 0) continue;
                    if (mayMatch is not null && !mayMatch(task.Data.DataFile, specs[task.SpecId])) continue;
                    if (candidatePredicate is not null && !candidatePredicate(task.Data.DataFile, specs[task.SpecId])) continue;
                    onFileSelected?.Invoke(task.Data.DataFile.FilePath);
                    if (task.SnapshotHasDeletes)
                    {
                        memory.Reserve(1536L + task.Data.DataFile.FilePath.Length * 4L + ProjectionFieldCount(logical) * 512L +
                            task.Deletes.Count * 160L);
                        RegisterTaskDeletes(files, task, deletes, keyFields, token);
                        pendingTasks.Add(task);
                    }
                    else
                    {
                        var bound = BindTask(files, task, logical, outputOrder, virtualColumns, needsRowPositions, schema, selectedFieldIds, options, comparison, effectivePredicate,
                            token, preflightOnly, table.Metadata.NameMapping);
                        try
                        {
                            foreach (var batch in ReadTask(bound, schema, token)) yield return batch;
                        }
                        finally { files.Release(task.Data.DataFile.FilePath); }
                    }
                }
            }
            finally { tasks.DisposeAsync().AsTask().GetAwaiter().GetResult(); }

            if (pendingTasks.Count == 0) yield break;

            // Preflight every applicable delete before a LIMIT can expose a row. Shared keys and
            // position files are decoded once, while data files are staged lazily one task at a time.
            var taskDeletes = deletes.LoadForTasks(options, memory, token, table.Files);
            if (preflightOnly)
            {
                if (taskDeletes.HasEqualityDeletes)
                {
                    foreach (var task in pendingTasks)
                    {
                        if (!taskDeletes.TaskHasEqualityDeletes(task)) continue;
                        var bound = BindTask(files, task, logical, outputOrder, virtualColumns, needsRowPositions, schema, selectedFieldIds, options, comparison, effectivePredicate,
                            token, preflightOnly, table.Metadata.NameMapping);
                        try { _ = taskDeletes.Bind(task, bound.Target, memory); }
                        finally { files.Release(task.Data.DataFile.FilePath); }
                    }
                }
                yield break;
            }
            foreach (var task in pendingTasks)
            {
                token.ThrowIfCancellationRequested();
                var bound = BindTask(files, task, logical, outputOrder, virtualColumns, needsRowPositions, schema, selectedFieldIds, options, comparison, effectivePredicate,
                    token, preflightOnly, table.Metadata.NameMapping);
                try
                {
                    bound.Target.TaskDeletes = taskDeletes.Bind(task, bound.Target, memory);
                    foreach (var batch in ReadTask(bound, schema, token)) yield return batch;
                }
                finally { files.Release(task.Data.DataFile.FilePath); }
            }
        }
    }

    // The lookup belongs only to this schema binding. Recursive predicate terms share
    // it, while unfiltered scans do not construct any predicate lookup.
    private static List<IcebergNestedField>? CollectMissingPredicateFields(
        JsonElement expr, IcebergNestedField[] logical, IcebergSchema full)
    {
        if (logical.Length == full.Fields.Count) return null;
        List<IcebergNestedField>? extra = null;
        Scan(expr);
        return extra;

        void Scan(JsonElement node)
        {
            if (node.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in node.EnumerateArray()) Scan(item);
                return;
            }
            if (node.ValueKind != JsonValueKind.Object) return;
            if (node.TryGetProperty("col", out var colEl) && colEl.ValueKind == JsonValueKind.String &&
                colEl.GetString() is { } name)
            {
                bool found = false;
                for (int i = 0; i < logical.Length; i++)
                    if (logical[i].Name == name) { found = true; break; }
                if (!found && extra is not null)
                    for (int i = 0; i < extra.Count; i++)
                        if (extra[i].Name == name) { found = true; break; }
                if (!found)
                {
                    for (int i = 0; i < full.Fields.Count; i++)
                    {
                        var f = full.Fields[i];
                        if (f.Name == name && f.Type is IcebergPrimitiveType)
                        {
                            (extra ??= []).Add(f);
                            break;
                        }
                    }
                }
                return;
            }
            foreach (var prop in node.EnumerateObject())
                if (prop.Value.ValueKind is JsonValueKind.Object or JsonValueKind.Array)
                    Scan(prop.Value);
        }
    }

    private sealed class PredicateBinding(IcebergNestedField[] fields, Schema schema)
    {
        private Dictionary<string, int>? ids;
        private Dictionary<int, IcebergNestedField>? byId;
        internal Schema Schema => schema;
        internal IReadOnlyDictionary<string, int> Ids => ids ??=
            fields.ToDictionary(f => f.Name, f => f.Id, StringComparer.Ordinal);
        internal IcebergNestedField Field(int id) => (byId ??= fields.ToDictionary(f => f.Id))[id];
        internal IcebergNestedField? Field(string? name) => name is not null && Ids.TryGetValue(name, out int id)
            ? Field(id) : null;
    }

    private static IcebergIntegralPredicate? BindComparison(JsonElement? predicate, PredicateBinding binding)
    {
        if (predicate is not { } expr || expr.GetPropertyCount() != 3 ||
            !expr.TryGetProperty("op", out var op) || !expr.TryGetProperty("left", out var left) ||
            !expr.TryGetProperty("right", out var right)) return null;
        if (ParquetPruning.Comparison(op.GetString(), left, right, binding.Schema, binding.Ids) is not { } term) return null;
        return new(term.Index, term.Op switch
        {
            "eq" => IcebergComparison.Equal, "ne" => IcebergComparison.NotEqual,
            "lt" => IcebergComparison.Less, "le" => IcebergComparison.LessOrEqual,
            "gt" => IcebergComparison.Greater, "ge" => IcebergComparison.GreaterOrEqual,
            _ => throw new InvalidDataException("Unexpected Iceberg comparison.")
        }, term.Bound, binding.Field(term.Index).Type.Name);
    }

    internal static Schema ScanSchema(IcebergNestedField[] fields, IReadOnlySet<int>? selectedFieldIds) =>
        new(fields.Select(field => ToArrowField(field,
            selectedFieldIds?.Contains(field.Id) == true ? selectedFieldIds : null)), null);

    private static Field ToArrowField(IcebergNestedField field, IReadOnlySet<int>? selectedFieldIds) =>
        ToArrowField(field.Id, field.Name, field.Required, field.Type, selectedFieldIds);

    private static Field ToArrowField(int id, string name, bool required, IcebergType icebergType,
        IReadOnlySet<int>? selectedFieldIds)
    {
        IArrowType type = icebergType.Name switch
        {
            "struct" when icebergType is IcebergStructType structure => new StructType(structure.Fields
                .Where(child => selectedFieldIds is null || selectedFieldIds.Contains(child.Id))
                .Select(child => ToArrowField(child, selectedFieldIds)).ToArray()),
            "list" when icebergType is IcebergListType list => new ListType(ToArrowField(
                list.ElementId, "element", list.ElementRequired, list.ElementType, selectedFieldIds)),
            "map" when icebergType is IcebergMapType map => new MapType(
                ToArrowField(map.KeyId, "key", true, map.KeyType, selectedFieldIds),
                ToArrowField(map.ValueId, "value", map.ValueRequired, map.ValueType, selectedFieldIds)),
            "boolean" => BooleanType.Default,
            "int" => Int32Type.Default,
            "long" => Int64Type.Default,
            "float" => FloatType.Default,
            "double" => DoubleType.Default,
            "string" => StringType.Default,
            "binary" => BinaryType.Default,
            "uuid" => new FixedSizeBinaryType(16),
            "time" => new Time64Type(TimeUnit.Microsecond),
            "date" => Date32Type.Default,
            "timestamp" => new TimestampType(TimeUnit.Microsecond, (string?)null),
            "timestamptz" => new TimestampType(TimeUnit.Microsecond, "UTC"),
            "timestamp_ns" => new TimestampType(TimeUnit.Nanosecond, (string?)null),
            "timestamptz_ns" => new TimestampType(TimeUnit.Nanosecond, "UTC"),
            "unknown" => NullType.Default,
            "variant" => VariantStructType,
            "geometry" or "geography" => BinaryType.Default,
            _ when icebergType.Name.StartsWith("geometry(", StringComparison.Ordinal) ||
                   icebergType.Name.StartsWith("geography(", StringComparison.Ordinal) => BinaryType.Default,
            _ when icebergType is IcebergPrimitiveType { Length: int fixedLen } => new FixedSizeBinaryType(fixedLen),
            _ when icebergType is IcebergPrimitiveType { Precision: int p, Scale: int s } => new Decimal128Type(p, s),
            _ => throw new NotSupportedException($"Unsupported Iceberg scan type '{icebergType.Name}'.")
        };
        if (type is not StructType and not ListType and not MapType && !ArrowValues.IsSupported(type))
            throw new NotSupportedException($"Unsupported Arrow type '{type.Name}'.");
        var meta = new Dictionary<string, string>
        {
            ["PARQUET:field_id"] = id.ToString(System.Globalization.CultureInfo.InvariantCulture)
        };
        if (icebergType.Name is "uuid" or "variant" or "unknown" ||
            icebergType.Name.StartsWith("geometry", StringComparison.Ordinal) ||
            icebergType.Name.StartsWith("geography", StringComparison.Ordinal))
            meta["ICEBERG:type"] = icebergType.Name;
        return new(name, type, !required, meta);
    }

    internal static readonly StructType VariantStructType = new([
        new Field("metadata", BinaryType.Default, nullable: false),
        new Field("value", BinaryType.Default, nullable: false)
    ]);

    private enum VirtualColumnKind { File = 1, Pos = 2, SpecId = 3, RowId = 4, LastUpdatedSequenceNumber = 5, Partition = 6 }

    private static bool PredicateReferencesVirtual(JsonElement node)
    {
        if (node.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in node.EnumerateArray())
                if (PredicateReferencesVirtual(item)) return true;
            return false;
        }
        if (node.ValueKind != JsonValueKind.Object) return false;
        if (node.TryGetProperty("col", out var col) && col.ValueKind == JsonValueKind.String &&
            TryParseVirtualColumn(col.GetString()!, out _))
            return true;
        foreach (var prop in node.EnumerateObject())
            if (PredicateReferencesVirtual(prop.Value)) return true;
        return false;
    }

    internal const string VirtualMetadataKey = "QENGINE:virtual";
    internal static bool IsVirtualColumn(string name) => TryParseVirtualColumn(name, out _);
    internal static bool IsVirtualField(Field field) =>
        field.Metadata is not null && field.Metadata.ContainsKey(VirtualMetadataKey);

    internal static IReadOnlyDictionary<string, string>? StripVirtualMetadata(IReadOnlyDictionary<string, string>? metadata)
    {
        if (metadata is null || !metadata.ContainsKey(VirtualMetadataKey)) return metadata;
        var filtered = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var kv in metadata)
            if (kv.Key != VirtualMetadataKey) filtered[kv.Key] = kv.Value;
        return filtered.Count == 0 ? null : filtered;
    }

    internal static HashSet<string>? CollectReferencedVirtualColumns(JsonElement node)
    {
        HashSet<string>? found = null;
        Walk(node);
        return found;

        void Walk(JsonElement current)
        {
            if (current.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in current.EnumerateArray()) Walk(item);
                return;
            }
            if (current.ValueKind != JsonValueKind.Object) return;
            if (current.TryGetProperty("col", out var col) && col.ValueKind == JsonValueKind.String &&
                col.GetString() is { } colName && TryParseVirtualColumn(colName, out _))
                (found ??= new(StringComparer.Ordinal)).Add(colName);
            if (current.TryGetProperty("column", out var ordCol) && ordCol.ValueKind == JsonValueKind.String &&
                ordCol.GetString() is { } ordName && TryParseVirtualColumn(ordName, out _))
                (found ??= new(StringComparer.Ordinal)).Add(ordName);
            foreach (var prop in current.EnumerateObject())
                if (prop.Value.ValueKind is JsonValueKind.Object or JsonValueKind.Array) Walk(prop.Value);
        }
    }

    private static bool TryParseVirtualColumn(string name, out VirtualColumnKind kind)
    {
        switch (name)
        {
            case "_file": kind = VirtualColumnKind.File; return true;
            case "_pos": kind = VirtualColumnKind.Pos; return true;
            case "_spec_id": kind = VirtualColumnKind.SpecId; return true;
            case "_row_id": kind = VirtualColumnKind.RowId; return true;
            case "_last_updated_sequence_number": kind = VirtualColumnKind.LastUpdatedSequenceNumber; return true;
            case "_partition": kind = VirtualColumnKind.Partition; return true;
            default: kind = default; return false;
        }
    }

    private static Field VirtualArrowField(string name, VirtualColumnKind kind, bool hiddenFromStar = false)
    {
        IReadOnlyDictionary<string, string>? meta = hiddenFromStar
            ? new Dictionary<string, string>(StringComparer.Ordinal) { [VirtualMetadataKey] = "true" }
            : null;
        return kind switch
        {
            VirtualColumnKind.File => new(name, StringType.Default, nullable: false, meta),
            VirtualColumnKind.Pos => new(name, Int64Type.Default, nullable: false, meta),
            VirtualColumnKind.SpecId => new(name, Int32Type.Default, nullable: false, meta),
            VirtualColumnKind.RowId => new(name, Int64Type.Default, nullable: true, meta),
            VirtualColumnKind.LastUpdatedSequenceNumber => new(name, Int64Type.Default, nullable: false, meta),
            VirtualColumnKind.Partition => new(name, StringType.Default, nullable: false, meta),
            _ => throw new NotSupportedException()
        };
    }

    private static IcebergFileIdentity Identity(IIcebergLocalReadSession files, IcebergDataFile file, CancellationToken token)
    {
        if (!string.Equals(file.FileFormat, "PARQUET", StringComparison.OrdinalIgnoreCase))
            throw new NotSupportedException($"Unsupported Iceberg data file format '{file.FileFormat}'.");
        return new(files.Resolve(file.FilePath, file.FileSizeInBytes, token), file.FileSizeInBytes, file.RecordCount);
    }

    private sealed record BoundTask(IcebergParquetFile Target, Relation Scan, FieldProjection[] Projections,
        List<(bool IsVirtual, int Index, string Name)> OutputOrder, IcebergScanTask Task,
        int PhysicalRowIdOrdinal = -1, int PhysicalLastUpdatedSeqOrdinal = -1);

    private static void RegisterTaskDeletes(IIcebergLocalReadSession files, IcebergScanTask task,
        IcebergDeletePlan deletes, Dictionary<IcebergFileIdentity, Dictionary<int, Field>> keyFields, CancellationToken token)
    {
        var data = task.Data.DataFile;
        bool isAvro = string.Equals(data.FileFormat, "AVRO", StringComparison.OrdinalIgnoreCase);
        foreach (var entry in task.Deletes)
        {
            token.ThrowIfCancellationRequested();
            var file = entry.DataFile;
            if (file.IsDeletionVector)
            {
                deletes.AddTaskDeletionVector(task, file);
                continue;
            }
            if (isAvro && file.Content != IcebergFileContent.PositionDeletes)
                throw new NotSupportedException("Equality deletes over Avro data files are not supported.");
            Func<Stream>? delStreamFactory = null;
            IcebergFileIdentity delete;
            if (string.Equals(file.FileFormat, "PARQUET", StringComparison.OrdinalIgnoreCase) &&
                files is IIcebergStreamReadSession streamSession &&
                streamSession.TryOpenCachedStream(file.FilePath, file.FileSizeInBytes, out var openedFactory, token))
            {
                delStreamFactory = openedFactory;
                delete = new IcebergFileIdentity(file.FilePath, file.FileSizeInBytes, file.RecordCount, IsStreamed: true);
                deletes.RegisterStreamFactory(delete, openedFactory);
            }
            else
            {
                delete = Identity(files, file, token);
            }
            if (file.Content == IcebergFileContent.PositionDeletes)
                deletes.AddTaskPosition(task, data.FilePath, delete);
            else
            {
                if (!keyFields.TryGetValue(delete, out var keys))
                    keyFields.Add(delete, keys = delStreamFactory is not null
                        ? FieldMap(delStreamFactory, delete, file.EqualityIds)
                        : FieldMap(delete, file.EqualityIds));
                deletes.AddTaskEquality(task, delete, (file.EqualityIds ?? throw new InvalidDataException("Missing equality IDs."))
                    .Select(id => (id, keys.TryGetValue(id, out var key) ? key.Name :
                        throw new InvalidDataException("Missing equality key in delete file."))));
            }
        }
    }

    private static BoundTask BindTask(IIcebergLocalReadSession files, IcebergScanTask task,
        IcebergNestedField[] logical, List<(bool IsVirtual, int Index, string Name)> outputOrder,
        Dictionary<string, VirtualColumnKind> virtualColumns, bool needsRowPositions, Schema schema,
        IReadOnlySet<int>? selectedFieldIds, EngineOptions options, IcebergIntegralPredicate? comparison,
        JsonElement? predicate, CancellationToken token, bool preflightOnly, IReadOnlyList<IcebergNameMapping> nameMapping)
    {
        var data = task.Data.DataFile;
        if (string.Equals(data.FileFormat, "AVRO", StringComparison.OrdinalIgnoreCase))
            return BindAvroTask(files, task, logical, outputOrder, virtualColumns, needsRowPositions, schema, options, token);
        var needed = logical.Select(f => f.Id).ToHashSet();
        if (virtualColumns.ContainsKey("_row_id")) needed.Add(2147483540);
        if (virtualColumns.ContainsKey("_last_updated_sequence_number")) needed.Add(2147483539);
        foreach (var entry in task.Deletes)
            if (entry.DataFile.EqualityIds is { } ids) needed.UnionWith(ids);
        var resources = QueryResources.Current;
        Func<Stream>? streamFactory = null;
        IcebergLocalReadFile? projected = null;
        IcebergFileIdentity identity;
        if (files is IIcebergStreamReadSession streamSession &&
            streamSession.TryOpenCachedStream(data.FilePath, data.FileSizeInBytes, out var openedStreamFactory, token))
        {
            streamFactory = IcebergCachedS3Stream.ForProjection(openedStreamFactory, data, needed);
            identity = new IcebergFileIdentity(data.FilePath, data.FileSizeInBytes, data.RecordCount, IsStreamed: true);
        }
        else
        {
            projected = files is IIcebergRangeReadSession ranges
                ? ranges.ResolveProjected(data.FilePath, data.FileSizeInBytes,
                    (path, ct) => IcebergParquetRangePlan.Create(path, data, logical, needed, predicate, ct, resources, preflightOnly, selectedFieldIds, nameMapping), token) : null;
            identity = projected is null ? Identity(files, data, token) : new IcebergFileIdentity(projected.Path, data.FileSizeInBytes, data.RecordCount);
        }
        var physical = streamFactory is not null
            ? FieldMap(streamFactory, identity, needed, nameMapping)
            : FieldMap(identity, needed, nameMapping);
        var fields = physical.Where(pair => needed.Contains(pair.Key)).ToDictionary(pair => pair.Value.Name,
            pair => new IcebergParquetFile.Column(pair.Key, pair.Value.IsNullable), StringComparer.Ordinal);
        var target = new IcebergParquetFile(identity, fields)
        {
            OmittedGroups = projected?.OmittedRowGroups?.ToHashSet(),
            SelectedFieldIds = selectedFieldIds,
            NameMapping = nameMapping,
            TrackRowPositions = needsRowPositions,
            LogicalSchema = ScanSchema(logical, null)
        };
        bool sameIdentity = SameFieldNames(logical, physical);
        var scan = streamFactory is not null
            ? ParquetScan.Bind(streamFactory, data.FilePath, fields.Keys.ToHashSet(StringComparer.Ordinal), sameIdentity ? predicate : null,
                options.BatchSize, target, options.ParquetParallelism, selection: null)
            : ParquetScan.Bind(identity.Path, fields.Keys.ToHashSet(StringComparer.Ordinal), sameIdentity ? predicate : null,
                options.BatchSize, target, options.ParquetParallelism);
        var dataSchema = new Schema(outputOrder.Where(o => !o.IsVirtual).Select((o, idx) => schema.GetFieldByIndex(outputOrder.IndexOf(o))), null);
        var projections = BindProjections(logical, dataSchema, physical, scan.Schema);
        int physRowId = physical.TryGetValue(2147483540, out var rField) ? scan.Schema.GetFieldIndex(rField.Name, StringComparer.Ordinal) : -1;
        int physSeq = physical.TryGetValue(2147483539, out var sField) ? scan.Schema.GetFieldIndex(sField.Name, StringComparer.Ordinal) : -1;
        return new(target, scan, projections, outputOrder, task, physRowId, physSeq);
    }

    private static BoundTask BindAvroTask(IIcebergLocalReadSession files, IcebergScanTask task,
        IcebergNestedField[] logical, List<(bool IsVirtual, int Index, string Name)> outputOrder,
        Dictionary<string, VirtualColumnKind> virtualColumns, bool needsRowPositions, Schema schema,
        EngineOptions options, CancellationToken token)
    {
        var data = task.Data.DataFile;
        string localPath = files.Resolve(data.FilePath, data.FileSizeInBytes, token);
        var identity = new IcebergFileIdentity(localPath, data.FileSizeInBytes, data.RecordCount);
        var target = new IcebergParquetFile(identity, new Dictionary<string, IcebergParquetFile.Column>(StringComparer.Ordinal))
        {
            TrackRowPositions = needsRowPositions
        };
        var avroLogical = new List<IcebergNestedField>(logical.Length + 2);
        avroLogical.AddRange(logical);
        var dataFields = new List<Field>(logical.Length + 2);
        for (int i = 0; i < outputOrder.Count; i++)
            if (!outputOrder[i].IsVirtual) dataFields.Add(schema.GetFieldByIndex(i));
        int physRowId = -1;
        if (virtualColumns.ContainsKey("_row_id"))
        {
            physRowId = avroLogical.Count;
            avroLogical.Add(new IcebergNestedField(2147483540, "_row_id", required: false, new IcebergPrimitiveType("long")));
            dataFields.Add(new Field("_row_id", Int64Type.Default, nullable: true));
        }
        int physSeq = -1;
        if (virtualColumns.ContainsKey("_last_updated_sequence_number"))
        {
            physSeq = avroLogical.Count;
            avroLogical.Add(new IcebergNestedField(2147483539, "_last_updated_sequence_number", required: false, new IcebergPrimitiveType("long")));
            dataFields.Add(new Field("_last_updated_sequence_number", Int64Type.Default, nullable: true));
        }
        var dataSchema = new Schema(dataFields, null);
        var scan = IcebergAvroScan.Bind(localPath, data, avroLogical.ToArray(), dataSchema, target, options.BatchSize);
        var projections = new FieldProjection[logical.Length];
        for (int i = 0; i < logical.Length; i++)
            projections[i] = new FieldProjection(dataSchema.GetFieldByIndex(i), i);
        return new(target, scan, projections, outputOrder, task, physRowId, physSeq);
    }

    private static IEnumerable<RecordBatch> ReadTask(BoundTask bound, Schema schema, CancellationToken token)
    {
        foreach (var batch in bound.Scan.Read(token))
        {
            long[]? positions = bound.Target.LastBatchPositions;
            using var owner = new BatchOwner(batch);
            yield return BatchViews.Build(schema, batch.Length, i =>
            {
                var item = bound.OutputOrder[i];
                if (!item.IsVirtual)
                {
                    var proj = bound.Projections[item.Index];
                    return ProjectField(proj, proj.Ordinal < 0 ? null : batch.Column(proj.Ordinal), batch.Length, token);
                }
                return ProjectVirtual((VirtualColumnKind)item.Index, bound, batch, positions, token);
            }, owner);
        }
    }

    private static IArrowArray ProjectVirtual(VirtualColumnKind kind, BoundTask bound, RecordBatch batch, long[]? positions, CancellationToken token)
    {
        int len = batch.Length;
        switch (kind)
        {
            case VirtualColumnKind.File:
            {
                string path = bound.Task.Data.DataFile.FilePath;
                var b = new StringArray.Builder();
                for (int r = 0; r < len; r++) { if ((r & 1023) == 0) token.ThrowIfCancellationRequested(); b.Append(path); }
                return b.Build();
            }
            case VirtualColumnKind.SpecId:
            {
                int specId = bound.Task.SpecId;
                var b = new Int32Array.Builder();
                b.Reserve(len);
                for (int r = 0; r < len; r++) b.Append(specId);
                return b.Build();
            }
            case VirtualColumnKind.Pos:
            {
                if (positions is null || positions.Length != len) throw new InvalidDataException("Missing tracked row positions for _pos.");
                var b = new Int64Array.Builder();
                b.Reserve(len);
                for (int r = 0; r < len; r++) b.Append(positions[r]);
                return b.Build();
            }
            case VirtualColumnKind.RowId:
            {
                long? firstRowId = bound.Task.Data.FirstRowId ?? bound.Task.Data.DataFile.FirstRowId;
                if (bound.PhysicalRowIdOrdinal >= 0)
                {
                    var phys = (Int64Array)batch.Column(bound.PhysicalRowIdOrdinal);
                    if (phys.NullCount == 0)
                        return ArrowArrayFactory.SliceShared(phys, 0, len);
                    if (!firstRowId.HasValue)
                        return ArrowArrayFactory.SliceShared(phys, 0, len);
                    if (positions is null || positions.Length != len)
                        throw new InvalidDataException("Missing tracked row positions for _row_id fallback.");
                    var merged = new Int64Array.Builder();
                    merged.Reserve(len);
                    for (int r = 0; r < len; r++)
                        merged.Append(phys.GetValue(r) ?? checked(firstRowId.Value + positions[r]));
                    return merged.Build();
                }
                var b = new Int64Array.Builder();
                b.Reserve(len);
                if (!firstRowId.HasValue)
                {
                    for (int r = 0; r < len; r++) b.AppendNull();
                    return b.Build();
                }
                if (positions is null || positions.Length != len) throw new InvalidDataException("Missing tracked row positions for _row_id.");
                for (int r = 0; r < len; r++) b.Append(checked(firstRowId.Value + positions[r]));
                return b.Build();
            }
            case VirtualColumnKind.LastUpdatedSequenceNumber:
            {
                long seq = bound.Task.Data.SequenceNumber;
                if (bound.PhysicalLastUpdatedSeqOrdinal >= 0)
                {
                    var phys = (Int64Array)batch.Column(bound.PhysicalLastUpdatedSeqOrdinal);
                    if (phys.NullCount == 0)
                        return ArrowArrayFactory.SliceShared(phys, 0, len);
                    var merged = new Int64Array.Builder();
                    merged.Reserve(len);
                    for (int r = 0; r < len; r++)
                        merged.Append(phys.GetValue(r) ?? seq);
                    return merged.Build();
                }
                var b = new Int64Array.Builder();
                b.Reserve(len);
                for (int r = 0; r < len; r++) b.Append(seq);
                return b.Build();
            }
            case VirtualColumnKind.Partition:
            {
                var df = bound.Task.Data.DataFile;
                string partJson;
                if (df.Partition.Count == 0)
                    partJson = "{}";
                else
                {
                    var dict = new SortedDictionary<string, object?>(StringComparer.Ordinal);
                    foreach (var (id, value) in df.Partition)
                    {
                        string key = df.PartitionFieldNames.TryGetValue(id, out var n) ? n : id.ToString(System.Globalization.CultureInfo.InvariantCulture);
                        dict[key] = value is byte[] bytes ? Convert.ToBase64String(bytes) : value is IcebergDecimal dec ? dec.ToString() : value;
                    }
                    partJson = JsonSerializer.Serialize(dict);
                }
                var b = new StringArray.Builder();
                for (int r = 0; r < len; r++) { if ((r & 1023) == 0) token.ThrowIfCancellationRequested(); b.Append(partJson); }
                return b.Build();
            }
            default:
                throw new NotSupportedException();
        }
    }

    internal static bool SameFieldNames(IcebergNestedField[] logical, Dictionary<int, Field> physical) =>
        logical.All(field => physical.TryGetValue(field.Id, out var actual)
            ? actual.Name == field.Name
            : !physical.Values.Any(root => root.Name == field.Name));

    private static Dictionary<int, Field> FieldMap(IcebergFileIdentity identity, IEnumerable<int>? required = null,
        IReadOnlyList<IcebergNameMapping>? nameMapping = null)
    {
        using var reader = new FileReader(identity.Path);
        identity.Validate(reader);
        var map = IcebergParquetFieldMap.Read(reader, nameMapping);
        if (required is not null) map.ValidateSelection(required);
        return map.Roots.ToDictionary(pair => pair.Key, pair => pair.Value.Field);
    }

    private static Dictionary<int, Field> FieldMap(Func<Stream> streamFactory, IcebergFileIdentity identity,
        IEnumerable<int>? required = null, IReadOnlyList<IcebergNameMapping>? nameMapping = null)
    {
        using var reader = new FileReader(streamFactory());
        identity.Validate(reader);
        var map = IcebergParquetFieldMap.Read(reader, nameMapping);
        if (required is not null) map.ValidateSelection(required);
        return map.Roots.ToDictionary(pair => pair.Key, pair => pair.Value.Field);
    }
}
