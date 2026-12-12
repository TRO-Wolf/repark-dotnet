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
        string? reference = null, long? asOfTimestampMs = null)
    {
        ArgumentNullException.ThrowIfNull(table);
        options ??= new();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxStateRows);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        var pin = IcebergScanPin.Create(table, snapshotId, reference, asOfTimestampMs);
        var plan = NativeIcebergScan.Bind(table, pin, options);
        return new(plan.Schema, token => QueryResources.Execute(plan, options, token, null));
    }

    /// <summary>Read selected immutable file identities from the current schema and snapshot.</summary>
    public static Relation BindIcebergFiles(IcebergTable table, IReadOnlySet<string> filePaths, EngineOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(table);
        ArgumentNullException.ThrowIfNull(filePaths);
        options ??= new();
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        var paths = filePaths.ToHashSet(StringComparer.Ordinal);
        var plan = NativeIcebergScan.Bind(table, IcebergScanPin.Create(table), options, selectedFiles: paths);
        return new(plan.Schema, token => QueryResources.Execute(plan, options, token, null));
    }
}

internal static partial class NativeIcebergScan
{
    internal static Relation Bind(JsonElement node, IReadOnlyDictionary<string, string> sources, EngineOptions options,
        HashSet<string>? required = null, JsonElement? predicate = null, bool preflightOnly = false,
        IcebergFieldSelection? selection = null)
    {
        using var source = Prepare(node, sources, options);
        return source.Bind(required, predicate, preflightOnly, selection);
    }

    // A projection may need the source shape to resolve implicit output names
    // before determining its final leaf set. Share only this binding's revision.
    internal sealed class PreparedScan(IcebergTable table, IcebergScanPin pin, EngineOptions options,
        IcebergAppendRange? appends = null, IcebergRemoteReadSettings? remote = null,
        IcebergRemoteReadContext? context = null) : IDisposable
    {
        private bool disposed;

        internal Relation Bind(HashSet<string>? required = null, JsonElement? predicate = null,
            bool preflightOnly = false, IcebergFieldSelection? selection = null)
        {
            ObjectDisposedException.ThrowIf(disposed, this);
            return remote is null
                ? NativeIcebergScan.Bind(table, pin, options, required, predicate, appends,
                    preflightOnly: preflightOnly, selection: selection)
                : BindRemote(table, pin, remote, options, required, predicate, preflightOnly, selection);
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
        return new(table, pin, options, appends);
    }

    internal static Relation Bind(IcebergTable table, IcebergScanPin pin, EngineOptions options,
        HashSet<string>? required = null, JsonElement? predicate = null, IcebergAppendRange? appends = null,
        IReadOnlySet<string>? selectedFiles = null, bool preflightOnly = false,
        IcebergFieldSelection? selection = null,
        Func<IcebergDataFile, IcebergPartitionSpec, bool>? candidatePredicate = null,
        Action<string>? onFileSelected = null)
    {
        var full = table.Metadata.Schemas.Single(s => s.SchemaId == pin.SchemaId);
        var logical = full.Fields.Where(f => required is null || required.Contains(f.Name)).ToArray();
        if (required is not null && logical.Length != required.Count)
            throw new ArgumentException("Unknown Iceberg field in projection or filter.");
        var selectedFieldIds = selection?.Resolve(full);
        var schema = ScanSchema(logical, selectedFieldIds);
        var predicates = predicate is null ? null : new PredicateBinding(logical, schema);
        var comparison = predicates is null ? null : BindComparison(predicate, predicates);
        var mayMatch = comparison is not null ? comparison.MayMatch :
            predicates is null ? null : BindFilePredicate(predicate, predicates);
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
            var pending = new List<BoundTask>();
            // Bridge the engine's synchronous pull iterator to bounded asynchronous manifest reads.
            var stream = appends is null
                ? new IcebergScanPlanner(limits).PlanAsync(table, pin.SnapshotId, cancellationToken: token)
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
                        memory.Reserve(1536L + task.Data.DataFile.FilePath.Length * 4L + ProjectionFieldCount(logical) * 512L +
                            task.Deletes.Count * 160L);
                    var bound = BindTask(files, task, logical, schema, selectedFieldIds, options, comparison, predicate,
                        deletes, keyFields, token, preflightOnly, table.Metadata.NameMapping);
                    if (task.SnapshotHasDeletes) pending.Add(bound);
                    else foreach (var batch in ReadTask(bound, schema, token)) yield return batch;
                }
            }
            finally { tasks.DisposeAsync().AsTask().GetAwaiter().GetResult(); }

            // Preflight every applicable delete before a LIMIT can expose a row. Shared keys and
            // position files are decoded once. Delete-free tables still stream one task at a time.
            var index = deletes.Load(options, memory, token);
            if (preflightOnly) yield break;
            foreach (var bound in pending)
            {
                bound.Target.TaskDeletes = index.GetValueOrDefault(bound.Target);
                foreach (var batch in ReadTask(bound, schema, token)) yield return batch;
            }
        }
    }

    // The lookup belongs only to this schema binding. Recursive predicate terms share
    // it, while unfiltered scans do not construct any predicate lookup.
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
            "date" => Date32Type.Default,
            "timestamp" => new TimestampType(TimeUnit.Microsecond, (string?)null),
            "timestamptz" => new TimestampType(TimeUnit.Microsecond, "UTC"),
            _ when icebergType is IcebergPrimitiveType { Precision: int p, Scale: int s } => new Decimal128Type(p, s),
            _ => throw new NotSupportedException($"Unsupported Iceberg scan type '{icebergType.Name}'.")
        };
        if (type is not StructType and not ListType and not MapType && !ArrowValues.IsSupported(type))
            throw new NotSupportedException($"Unsupported Arrow type '{type.Name}'.");
        return new(name, type, !required, new Dictionary<string, string>
        {
            ["PARQUET:field_id"] = id.ToString(System.Globalization.CultureInfo.InvariantCulture)
        });
    }

    private static IcebergFileIdentity Identity(IIcebergLocalReadSession files, IcebergDataFile file, CancellationToken token)
    {
        if (!string.Equals(file.FileFormat, "PARQUET", StringComparison.OrdinalIgnoreCase))
            throw new NotSupportedException($"Unsupported Iceberg data file format '{file.FileFormat}'.");
        return new(files.Resolve(file.FilePath, file.FileSizeInBytes, token), file.FileSizeInBytes, file.RecordCount);
    }

    private sealed record BoundTask(IcebergParquetFile Target, Relation Scan, FieldProjection[] Projections);

    private static BoundTask BindTask(IIcebergLocalReadSession files, IcebergScanTask task,
        IcebergNestedField[] logical, Schema schema, IReadOnlySet<int>? selectedFieldIds,
        EngineOptions options, IcebergIntegralPredicate? comparison,
        JsonElement? predicate, IcebergDeletePlan deletes, Dictionary<IcebergFileIdentity, Dictionary<int, Field>> keyFields,
        CancellationToken token, bool preflightOnly, IReadOnlyList<IcebergNameMapping> nameMapping)
    {
        var data = task.Data.DataFile;
        var needed = logical.Select(f => f.Id).ToHashSet();
        foreach (var entry in task.Deletes)
            if (entry.DataFile.EqualityIds is { } ids) needed.UnionWith(ids);
        var resources = QueryResources.Current;
        IcebergLocalReadFile? projected = files is IIcebergRangeReadSession ranges
            ? ranges.ResolveProjected(data.FilePath, data.FileSizeInBytes,
                (path, ct) => IcebergParquetRangePlan.Create(path, data, logical, needed, predicate, ct, resources, preflightOnly, selectedFieldIds, nameMapping), token) : null;
        var identity = projected is null ? Identity(files, data, token) : new IcebergFileIdentity(projected.Path, data.FileSizeInBytes, data.RecordCount);
        var physical = FieldMap(identity, needed, nameMapping);
        var fields = physical.Where(pair => needed.Contains(pair.Key)).ToDictionary(pair => pair.Value.Name,
            pair => new IcebergParquetFile.Column(pair.Key, pair.Value.IsNullable), StringComparer.Ordinal);
        var target = new IcebergParquetFile(identity, fields)
        {
            OmittedGroups = projected?.OmittedRowGroups?.ToHashSet(),
            SelectedFieldIds = selectedFieldIds,
            NameMapping = nameMapping
        };
        // A stale physical column name can denote another field after a rename or drop/add.
        bool sameIdentity = logical.All(field => physical.TryGetValue(field.Id, out var actual)
            ? actual.Name == field.Name : physical.Values.All(root => root.Name != field.Name));
        var scan = ParquetScan.Bind(identity.Path, fields.Keys.ToHashSet(StringComparer.Ordinal), sameIdentity ? predicate : null,
            options.BatchSize, target, options.ParquetParallelism);
        var projections = BindProjections(logical, schema, physical, scan.Schema);

        foreach (var entry in task.Deletes)
        {
            token.ThrowIfCancellationRequested();
            var file = entry.DataFile;
            var delete = Identity(files, file, token);
            if (file.Content == IcebergFileContent.PositionDeletes)
                deletes.AddPosition(target, data.FilePath, delete);
            else
            {
                if (!keyFields.TryGetValue(delete, out var keys))
                    keyFields.Add(delete, keys = FieldMap(delete, file.EqualityIds));
                deletes.AddEquality(target, delete, (file.EqualityIds ?? throw new InvalidDataException("Missing equality IDs."))
                    .Select(id => (id, keys.TryGetValue(id, out var key) ? key.Name :
                        throw new InvalidDataException("Missing equality key in delete file."))));
            }
        }
        return new(target, scan, projections);
    }

    private static IEnumerable<RecordBatch> ReadTask(BoundTask task, Schema schema, CancellationToken token)
    {
        foreach (var batch in task.Scan.Read(token))
        {
            using var owner = new BatchOwner(batch);
            yield return BatchViews.Build(schema, batch.Length,
                i => ProjectField(task.Projections[i], task.Projections[i].Ordinal < 0 ? null :
                    batch.Column(task.Projections[i].Ordinal), batch.Length, token), owner);
        }
    }

    private static Dictionary<int, Field> FieldMap(IcebergFileIdentity identity, IEnumerable<int>? required = null,
        IReadOnlyList<IcebergNameMapping>? nameMapping = null)
    {
        using var reader = new FileReader(identity.Path);
        identity.Validate(reader);
        var map = IcebergParquetFieldMap.Read(reader, nameMapping);
        if (required is not null) map.ValidateSelection(required);
        return map.Roots.ToDictionary(pair => pair.Key, pair => pair.Value.Field);
    }
}
