using System.Numerics;
using System.Text.Json;
using System.Text.Json.Nodes;
using Apache.Arrow;
using Apache.Arrow.Types;
using QEngine.Iceberg;

namespace QEngine;

public static partial class IcebergDataWriter
{
    /// <summary>
    /// Stage data for an Iceberg table honoring its table write.* properties, default partition spec,
    /// and default sort order (via spill-capable external sort when DefaultSortOrderId != 0).
    /// </summary>
    public static IcebergDataWriteResult WriteForTableWithDigest(
        Relation input,
        IcebergTableMetadata metadata,
        string directory,
        EngineOptions? engineOptions = null,
        CancellationToken cancellationToken = default,
        IcebergDataWriteOptions? baseOptions = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(metadata);
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        var options = IcebergDataWriteOptions.FromTableProperties(metadata.Properties, baseOptions, metadata.DefaultSortOrderId);
        var ordered = SortForTable(input, metadata, engineOptions);
        return WriteWithDigest(ordered, metadata.CurrentSchema, spec, directory, cancellationToken, options);
    }

    /// <summary>Compute the input digest matching WriteForTableWithDigest (including sort-order normalization).</summary>
    public static string ComputeInputDigestForTable(
        Relation input,
        IcebergTableMetadata metadata,
        EngineOptions? engineOptions = null,
        CancellationToken cancellationToken = default,
        IcebergDataWriteOptions? baseOptions = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(metadata);
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        var options = IcebergDataWriteOptions.FromTableProperties(metadata.Properties, baseOptions, metadata.DefaultSortOrderId);
        var ordered = SortForTable(input, metadata, engineOptions);
        return ComputeInputDigest(ordered, metadata.CurrentSchema, spec, cancellationToken, options);
    }

    /// <summary>
    /// Apply the table's active DefaultSortOrder (partition-clustered when partitioned) using QEngine's
    /// spill-capable external sorter. Returns <paramref name="input"/> unchanged when unsorted.
    /// </summary>
    public static Relation SortForTable(Relation input, IcebergTableMetadata metadata, EngineOptions? engineOptions = null)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(metadata);
        if (metadata.DefaultSortOrderId == 0) return input;
        var sortOrder = metadata.SortOrders.SingleOrDefault(o => o.OrderId == metadata.DefaultSortOrderId);
        if (sortOrder is null || sortOrder.Fields.Count == 0) return input;
        var spec = metadata.PartitionSpecs.Single(s => s.SpecId == metadata.DefaultSpecId);
        return SortForOrder(input, metadata.CurrentSchema, spec, sortOrder, engineOptions);
    }

    internal static Relation SortForOrder(Relation input, IcebergSchema schema, IcebergPartitionSpec spec,
        IcebergSortOrder sortOrder, EngineOptions? engineOptions = null)
    {
        if (sortOrder.OrderId == 0 || sortOrder.Fields.Count == 0) return input;

        var syntheticSpecs = new List<SyntheticSortKey>();
        var sortKeyNodes = new JsonArray();
        var usedKeys = new HashSet<string>(StringComparer.Ordinal);
        int synthSeq = 0;

        // Prepend active partition fields so sorted output stays grouped by partition.
        foreach (var pf in spec.Fields)
        {
            if (pf.Transform == "void") continue;
            AddKey(pf.SourceId, pf.Transform, descending: false, nullsFirst: true);
        }
        foreach (var sf in sortOrder.Fields)
        {
            if (sf.Transform == "void") continue;
            if (sf.EffectiveSourceIds.Count != 1)
                throw new NotSupportedException($"Multi-argument sort transform '{sf.Transform}' is not supported during data sort execution.");
            AddKey(sf.EffectiveSourceIds[0], sf.Transform,
                descending: string.Equals(sf.Direction, "desc", StringComparison.OrdinalIgnoreCase),
                nullsFirst: string.Equals(sf.NullOrder, "nulls-first", StringComparison.OrdinalIgnoreCase));
        }

        if (sortKeyNodes.Count == 0) return input;

        int originalCount = input.Schema.FieldsList.Count;
        var augmented = syntheticSpecs.Count == 0 ? input : AppendSyntheticSortKeys(input, syntheticSpecs);
        var sortOpts = (engineOptions ?? new EngineOptions()) with { ExecutionParallelism = 1, ParquetParallelism = 1 };
        var sortNode = JsonSerializer.SerializeToElement(new JsonObject { ["keys"] = sortKeyNodes });
        var sorted = RelationalOps.Sort(sortNode, augmented, sortOpts);
        var projected = syntheticSpecs.Count == 0 ? sorted : QueryEngine.ProjectFirstColumns(sorted, originalCount);
        return new Relation(input.Schema, token =>
            QueryResources.CurrentOrNull is not null
                ? projected.Read(token)
                : QueryResources.Execute(projected, sortOpts, token, null));

        void AddKey(int sourceId, string transform, bool descending, bool nullsFirst)
        {
            if (!TryFindFieldPath(schema.Fields, sourceId, out int[] schemaPath, out IcebergPrimitiveType? sourceType))
                return;
            string rootName = schema.Fields[schemaPath[0]].Name;
            int inputOrdinal = input.Schema.GetFieldIndex(rootName, StringComparer.Ordinal);
            if (inputOrdinal < 0) return; // Omitted nullable/defaulted column is constant across all rows.

            var rootArrowType = input.Schema.GetFieldByIndex(inputOrdinal).DataType;
            bool canSortDirectly = transform == "identity" && schemaPath.Length == 1 &&
                rootArrowType is not FixedSizeBinaryType and not Time64Type;

            string keyCol;
            if (canSortDirectly)
            {
                keyCol = rootName;
            }
            else
            {
                int[] inputPath = ResolveInputPath(input.Schema, schema.Fields, schemaPath);
                if (inputPath.Length == 0) return;
                keyCol = $"__qengine_sort_{synthSeq++}";
                while (input.Schema.GetFieldIndex(keyCol, StringComparer.Ordinal) >= 0)
                    keyCol = $"__qengine_sort_{synthSeq++}";
                IArrowType sortArrowType = SortKeyArrowType(transform, sourceType!);
                syntheticSpecs.Add(new SyntheticSortKey(keyCol, inputPath, sourceType!, transform, sortArrowType));
            }
            if (!usedKeys.Add(keyCol)) return;
            sortKeyNodes.Add(new JsonObject
            {
                ["column"] = keyCol,
                ["descending"] = descending,
                ["nullsFirst"] = nullsFirst
            });
        }
    }

    private sealed record SyntheticSortKey(
        string Name,
        int[] InputPath,
        IcebergPrimitiveType SourceType,
        string Transform,
        IArrowType OutputType);

    private static int[] ResolveInputPath(Schema inputSchema, IReadOnlyList<IcebergNestedField> rootFields, int[] schemaPath)
    {
        var result = new int[schemaPath.Length];
        var currentFields = rootFields;
        IReadOnlyList<Field> arrowFields = inputSchema.FieldsList;
        for (int depth = 0; depth < schemaPath.Length; depth++)
        {
            var iceField = currentFields[schemaPath[depth]];
            int idx = -1;
            for (int i = 0; i < arrowFields.Count; i++)
                if (arrowFields[i].Name == iceField.Name) { idx = i; break; }
            if (idx < 0) return [];
            result[depth] = idx;
            if (depth + 1 < schemaPath.Length)
            {
                if (iceField.Type is not IcebergStructType ist || arrowFields[idx].DataType is not StructType ast)
                    return [];
                currentFields = ist.Fields;
                arrowFields = ast.Fields;
            }
        }
        return result;
    }

    private static IArrowType SortKeyArrowType(string transform, IcebergPrimitiveType sourceType)
    {
        if (transform is "year" or "month" or "hour" || transform.StartsWith("bucket[", StringComparison.Ordinal))
            return Int32Type.Default;
        if (transform == "day") return Date32Type.Default;
        if (sourceType.Precision.HasValue) return new Decimal128Type(sourceType.Precision.Value, sourceType.Scale!.Value);
        return sourceType.Name switch
        {
            "boolean" => BooleanType.Default,
            "int" => Int32Type.Default,
            "long" or "time" => Int64Type.Default,
            "float" => FloatType.Default,
            "double" => DoubleType.Default,
            "string" => StringType.Default,
            "binary" or "uuid" => BinaryType.Default,
            "date" => Date32Type.Default,
            "timestamp" => new TimestampType(TimeUnit.Microsecond, (string?)null),
            "timestamptz" => new TimestampType(TimeUnit.Microsecond, "UTC"),
            "timestamp_ns" => new TimestampType(TimeUnit.Nanosecond, (string?)null),
            "timestamptz_ns" => new TimestampType(TimeUnit.Nanosecond, "UTC"),
            _ when sourceType.Length.HasValue => BinaryType.Default,
            _ => throw new NotSupportedException($"Unsupported Iceberg sort key type '{sourceType.Name}'.")
        };
    }

    private static Relation AppendSyntheticSortKeys(Relation input, List<SyntheticSortKey> keys)
    {
        var fields = new List<Field>(input.Schema.FieldsList.Count + keys.Count);
        fields.AddRange(input.Schema.FieldsList);
        foreach (var k in keys) fields.Add(new Field(k.Name, k.OutputType, nullable: true));
        var augmentedSchema = new Schema(fields, input.Schema.Metadata);
        return new Relation(augmentedSchema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken token)
        {
            foreach (var batch in input.Read(token))
            {
                using var owner = new BatchOwner(batch);
                token.ThrowIfCancellationRequested();
                yield return BatchViews.Build(augmentedSchema, batch.Length, col =>
                {
                    if (col < batch.ColumnCount)
                        return ArrowArrayFactory.SliceShared(batch.Column(col), 0, batch.Length);
                    var key = keys[col - batch.ColumnCount];
                    var values = new object?[batch.Length];
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        object? raw = ReadPartitionSourceValue(batch, row, key.InputPath, key.SourceType);
                        if (raw is null) continue;
                        object? transformed = key.Transform == "identity"
                            ? raw
                            : IcebergTransforms.Apply(key.Transform, key.SourceType.Name, raw);
                        values[row] = ToSortArrowValue(transformed, key.OutputType);
                    }
                    return ArrowValues.Build(key.OutputType, values);
                }, owner);
            }
        }
    }

    private static object? ToSortArrowValue(object? value, IArrowType outputType) => value switch
    {
        null => null,
        Guid g => g.ToByteArray(bigEndian: true),
        IcebergDecimal d => (Int128)d.UnscaledValue,
        int i when outputType is Int64Type => (long)i,
        float f when outputType is DoubleType => (double)f,
        _ => value
    };
}
