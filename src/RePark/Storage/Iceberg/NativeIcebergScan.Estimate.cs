using System.Buffers.Binary;
using System.Numerics;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using RePark.Iceberg;

namespace RePark;

internal static partial class NativeIcebergScan
{
    internal sealed record Estimate(string TableUuid, long? SnapshotId, int SchemaId, string[] OutputColumns,
        int DataFiles, long DataBytes, long RecordCount, int DeleteFiles, long DeleteBytes, int[] PartitionSpecIds);

    internal static async Task<Estimate> EstimateAsync(IcebergTable table, IcebergScanPin pin, string[]? columns,
        JsonElement? predicate, long memoryLimit, CancellationToken token)
    {
        var schema = table.Metadata.Schemas.Single(s => s.SchemaId == pin.SchemaId);
        var fields = schema.Fields;
        var names = fields.Select(f => f.Name).ToHashSet(StringComparer.Ordinal);
        columns ??= fields.Select(f => f.Name).ToArray();
        if (columns.Length == 0 || columns.Any(c => !names.Contains(c) && !IsVirtualColumn(c)) || columns.Distinct().Count() != columns.Length)
            throw new ArgumentException("Expected distinct Iceberg projection columns present in the selected schema.");

        // Build the optional filter only from referenced fields. Unprojected complex columns need no Arrow conversion.
        var referenced = new HashSet<string>(StringComparer.Ordinal);
        if (predicate is { } expr) Collect(expr);
        if (referenced.Any(r => !names.Contains(r) && !IsVirtualColumn(r)))
            throw new ArgumentException("Unknown Iceberg filter column.");
        var effectivePredicate = predicate is { } pred && !PredicateReferencesVirtual(pred) ? pred : (JsonElement?)null;
        var selected = fields.Where(f => referenced.Contains(f.Name)).ToArray();
        var filterIds = IcebergFieldSelection.FilterFieldIds(schema, effectivePredicate);
        var predBinding = effectivePredicate is null ? null : new PredicateBinding(selected, ScanSchema(selected, filterIds));
        var filter = predBinding is null ? null : BindFilePredicate(effectivePredicate, predBinding);
        var manifestFilter = predBinding is null ? null : BindManifestPredicate(effectivePredicate, predBinding);
        var specs = table.Metadata.PartitionSpecs.ToDictionary(s => s.SpecId);
        var matched = new SortedSet<int>();
        var deletes = new HashSet<string>(StringComparer.Ordinal);
        int count = 0;
        long bytes = 0, records = 0, deleteBytes = 0;
        var planner = new IcebergScanPlanner(new(MaxIndexBytes: Math.Min(memoryLimit, 64L << 20)));
        await foreach (var task in planner.PlanAsync(table, pin.SnapshotId, cancellationToken: token, manifestPredicate: manifestFilter).ConfigureAwait(false))
        {
            var file = task.Data.DataFile;
            if (filter is not null && !filter(file, specs[task.SpecId])) continue;
            matched.Add(task.SpecId);
            count++;
            bytes = checked(bytes + file.FileSizeInBytes);
            records = checked(records + file.RecordCount);
            foreach (var entry in task.Deletes)
                if (deletes.Add(entry.DataFile.FilePath))
                    deleteBytes = checked(deleteBytes + entry.DataFile.FileSizeInBytes);
        }
        return new(pin.TableUuid, pin.SnapshotId, pin.SchemaId, columns, count, bytes, records,
            deletes.Count, deleteBytes, matched.ToArray());

        void Collect(JsonElement element)
        {
            if (element.ValueKind == JsonValueKind.Array)
                foreach (var child in element.EnumerateArray()) Collect(child);
            if (element.ValueKind != JsonValueKind.Object) return;
            if (element.TryGetProperty("col", out var name))
                referenced.Add(name.GetString() ?? throw new ArgumentException("Missing filter column name."));
            foreach (var property in element.EnumerateObject()) Collect(property.Value);
        }
    }

    // Inclusive manifest-list partition-summary (field-id 507) predicate.
    // Unknown evidence or missing summary always retains the manifest.
    private static Func<IcebergManifest, IcebergPartitionSpec, bool>? BindManifestPredicate(
        JsonElement? predicate, PredicateBinding binding)
    {
        if (predicate is not { ValueKind: JsonValueKind.Object } expr || !expr.TryGetProperty("op", out var operation))
            return null;
        string? op = operation.GetString();
        if (op is "and" or "or")
        {
            var left = BindManifestPredicate(expr.GetProperty("left"), binding);
            var right = BindManifestPredicate(expr.GetProperty("right"), binding);
            if (left is null || right is null) return op == "and" ? left ?? right : null;
            return op == "and" ? (m, s) => left(m, s) && right(m, s) : (m, s) => left(m, s) || right(m, s);
        }
        if (op is "isnull" or "isnotnull" or "isNull" or "isNotNull")
        {
            if (!expr.TryGetProperty("arg", out var arg) || !arg.TryGetProperty("col", out var colEl) ||
                binding.Field(colEl.GetString()) is not { } field) return null;
            bool isNull = op is "isnull" or "isNull";
            return (manifest, spec) =>
            {
                if (manifest.Partitions is not { } summaries || summaries.Count != spec.Fields.Count) return true;
                for (int i = 0; i < spec.Fields.Count; i++)
                {
                    var pf = spec.Fields[i];
                    if (pf.SourceId != field.Id || pf.Transform == "void") continue;
                    var sum = summaries[i];
                    if (isNull && !sum.ContainsNull) return false;
                    if (!isNull && sum.ContainsNull && sum.LowerBound is null && sum.UpperBound is null &&
                        (field.Type is not IcebergPrimitiveType { Name: "float" or "double" } || sum.ContainsNaN == false))
                        return false;
                }
                return true;
            };
        }
        if (op is "between" or "in")
        {
            if (!expr.TryGetProperty("arg", out var col) || !col.TryGetProperty("col", out _)) return null;
            if (op == "between" && expr.TryGetProperty("left", out var lo) && expr.TryGetProperty("right", out var hi))
            {
                var a = BindManifestComparison("ge", col, lo, binding);
                var b = BindManifestComparison("le", col, hi, binding);
                if (a is null && b is null) return null;
                if (a is null) return b;
                if (b is null) return a;
                return (m, s) => a(m, s) && b(m, s);
            }
            if (op == "in" && expr.TryGetProperty("args", out var args) && args.GetArrayLength() <= 1024)
            {
                var checks = new List<Func<IcebergManifest, IcebergPartitionSpec, bool>>();
                foreach (var item in args.EnumerateArray())
                {
                    if (item.TryGetProperty("lit", out var lv) && lv.ValueKind == JsonValueKind.Null) continue;
                    var eq = BindManifestComparison("eq", col, item, binding);
                    if (eq is null) return null;
                    checks.Add(eq);
                }
                if (checks.Count == 0) return (_, _) => false;
                return (m, s) => checks.Any(c => c(m, s));
            }
            return null;
        }
        if (expr.TryGetProperty("left", out var lhs) && expr.TryGetProperty("right", out var rhs))
        {
            if (op is "startsWith" or "like")
                return BindManifestStringPrefix(op, expr, lhs, rhs, binding);
            return BindManifestComparison(op, lhs, rhs, binding);
        }
        return null;
    }

    private static Func<IcebergManifest, IcebergPartitionSpec, bool>? BindManifestStringPrefix(
        string op, JsonElement expr, JsonElement left, JsonElement right, PredicateBinding binding)
    {
        if (left.ValueKind != JsonValueKind.Object || left.GetPropertyCount() != 1 ||
            !left.TryGetProperty("col", out var colEl) || colEl.GetString() is not { } name ||
            binding.Field(name) is not { Type: IcebergPrimitiveType { Name: "string" } } field)
            return null;
        if (!ParquetPruning.TryExtractStringPrefix(op, expr, right, out var prefixBytes, out var exclusiveUpper))
            return null;
        return (manifest, spec) =>
        {
            if (manifest.Partitions is not { } summaries || summaries.Count != spec.Fields.Count) return true;
            for (int i = 0; i < spec.Fields.Count; i++)
            {
                var pf = spec.Fields[i];
                if (pf.SourceId != field.Id || pf.Transform == "void") continue;
                var sum = summaries[i];
                if (sum.LowerBound is null && sum.UpperBound is null)
                {
                    if (sum.ContainsNull) return false;
                    continue;
                }
                if (sum.LowerBound is null || sum.UpperBound is null) continue;
                if (pf.Transform == "identity")
                {
                    if (!PrefixBytesRangeMayMatch(sum.LowerBound, sum.UpperBound, prefixBytes, exclusiveUpper))
                        return false;
                }
            }
            return true;
        };
    }

    private static Func<IcebergManifest, IcebergPartitionSpec, bool>? BindManifestComparison(
        string? op, JsonElement left, JsonElement right, PredicateBinding binding)
    {
        if (op is not ("eq" or "ne" or "lt" or "le" or "gt" or "ge")) return null;
        if (!left.TryGetProperty("col", out var column))
        {
            if (!right.TryGetProperty("col", out column)) return null;
            (left, right) = (right, left);
            op = op switch { "lt" => "gt", "le" => "ge", "gt" => "lt", "ge" => "le", _ => op };
        }
        string? name = column.GetString();
        if (left.GetPropertyCount() != 1 || name is null ||
            binding.Field(name) is not { Type: IcebergPrimitiveType fieldType } field)
            return null;
        if (!TryExtractLiteralExpr(fieldType, right, out object? targetValue)) return null;
        if (targetValue is null) return null;
        var cmpKind = op switch
        {
            "eq" => IcebergComparison.Equal, "ne" => IcebergComparison.NotEqual,
            "lt" => IcebergComparison.Less, "le" => IcebergComparison.LessOrEqual,
            "gt" => IcebergComparison.Greater, "ge" => IcebergComparison.GreaterOrEqual,
            _ => IcebergComparison.Equal
        };
        return (manifest, spec) =>
        {
            if (manifest.Partitions is not { } summaries || summaries.Count != spec.Fields.Count) return true;
            for (int i = 0; i < spec.Fields.Count; i++)
            {
                var pf = spec.Fields[i];
                if (pf.SourceId != field.Id || pf.Transform == "void") continue;
                var sum = summaries[i];
                // All-null manifest cannot match any non-null comparison; for float/double,
                // require explicit ContainsNaN == false because NaN-only manifests omit bounds.
                if (sum.LowerBound is null && sum.UpperBound is null)
                {
                    if (sum.ContainsNull && (fieldType.Name is not ("float" or "double") || sum.ContainsNaN == false))
                        return false;
                    continue;
                }
                if (sum.LowerBound is null || sum.UpperBound is null) continue;
                if (pf.Transform == "identity")
                {
                    if (cmpKind is IcebergComparison.NotEqual or IcebergComparison.Greater or IcebergComparison.GreaterOrEqual &&
                        fieldType.Name is "float" or "double" && sum.ContainsNaN != false)
                        continue;
                    if (!BoundsRangeMayMatch(fieldType, sum.LowerBound, sum.UpperBound, cmpKind, targetValue))
                        return false;
                    continue;
                }
                if (cmpKind == IcebergComparison.NotEqual) continue;
                bool isBucket = pf.Transform.StartsWith("bucket[", StringComparison.Ordinal);
                if (isBucket && cmpKind != IcebergComparison.Equal) continue;
                if (pf.Transform == "hour" && cmpKind != IcebergComparison.Equal) continue;
                object? projected;
                try { projected = IcebergTransforms.Apply(pf.Transform, fieldType.Name, targetValue); }
                catch (Exception ex) when (ex is ArgumentException or NotSupportedException or OverflowException) { continue; }
                if (projected is null) continue;
                var resultType = IcebergManifestAvroSchemas.PartitionType(
                    new IcebergSchema(0, [field], [], new Dictionary<int, IcebergNestedField> { [field.Id] = field }), pf);
                // Monotonic transforms map strictly-less / strictly-greater to inclusive <= / >= on partition summaries.
                var projectedCmp = cmpKind switch
                {
                    IcebergComparison.Less => IcebergComparison.LessOrEqual,
                    IcebergComparison.Greater => IcebergComparison.GreaterOrEqual,
                    _ => cmpKind
                };
                if (!BoundsRangeMayMatch(resultType, sum.LowerBound, sum.UpperBound, projectedCmp, projected))
                    return false;
            }
            return true;
        };
    }

    // This is an inclusive projection. An unknown bound keeps the file and execution always applies the residual.
    private static Func<IcebergDataFile, IcebergPartitionSpec, bool>? BindFilePredicate(
        JsonElement? predicate, PredicateBinding binding)
    {
        if (predicate is not { ValueKind: JsonValueKind.Object } expr || !expr.TryGetProperty("op", out var operation))
            return null;
        string? op = operation.GetString();
        if (op is "and" or "or")
        {
            var left = BindFilePredicate(expr.GetProperty("left"), binding);
            var right = BindFilePredicate(expr.GetProperty("right"), binding);
            if (left is null || right is null) return op == "and" ? left ?? right : null;
            return op == "and" ? (f, s) => left(f, s) && right(f, s) : (f, s) => left(f, s) || right(f, s);
        }
        if (op is "isnull" or "isnotnull" or "isNull" or "isNotNull")
        {
            if (!expr.TryGetProperty("arg", out var arg) || !arg.TryGetProperty("col", out var colEl) ||
                binding.Field(colEl.GetString()) is not { } field) return null;
            bool isNull = op is "isnull" or "isNull";
            return (file, spec) =>
            {
                if (isNull)
                {
                    foreach (var pf in spec.Fields)
                        if (pf.SourceId == field.Id && pf.Transform != "void" &&
                            file.Partition.TryGetValue(pf.FieldId, out var pv) && pv is not null)
                            return false;
                    if (file.NullValueCounts is not null && file.NullValueCounts.TryGetValue(field.Id, out long nulls) && nulls == 0)
                        return false;
                    return true;
                }
                foreach (var pf in spec.Fields)
                    if (pf.SourceId == field.Id && pf.Transform != "void" &&
                        file.Partition.TryGetValue(pf.FieldId, out var pv) && pv is null)
                        return false;
                if (file.NullValueCounts is not null && file.NullValueCounts.TryGetValue(field.Id, out long nCount) &&
                    nCount == file.RecordCount)
                    return false;
                return true;
            };
        }
        if (op is "between" or "in")
        {
            if (!expr.TryGetProperty("arg", out var column) || !column.TryGetProperty("col", out _)) return null;
            if (op == "between" && expr.TryGetProperty("left", out var loExpr) && expr.TryGetProperty("right", out var hiExpr))
            {
                var lo = BindTypedFileComparison("ge", column, loExpr, binding);
                var hi = BindTypedFileComparison("le", column, hiExpr, binding);
                if (lo is null && hi is null) return null;
                if (lo is null) return hi;
                if (hi is null) return lo;
                return (f, s) => lo(f, s) && hi(f, s);
            }
            if (op == "in" && expr.TryGetProperty("args", out var args) && args.GetArrayLength() <= 1024)
            {
                var values = new List<Func<IcebergDataFile, IcebergPartitionSpec, bool>>();
                foreach (var argument in args.EnumerateArray())
                {
                    if (argument.TryGetProperty("lit", out var value) && value.ValueKind == JsonValueKind.Null) continue;
                    var eq = BindTypedFileComparison("eq", column, argument, binding);
                    if (eq is null) return null;
                    values.Add(eq);
                }
                if (values.Count == 0) return (_, _) => false;
                return (f, s) => values.Any(v => v(f, s));
            }
            return null;
        }
        if (expr.TryGetProperty("left", out var lhs) && expr.TryGetProperty("right", out var rhs))
        {
            if (op is "startsWith" or "like")
                return BindFileStringPrefix(op, expr, lhs, rhs, binding);
            return BindTypedFileComparison(op, lhs, rhs, binding);
        }
        return null;
    }

    private static Func<IcebergDataFile, IcebergPartitionSpec, bool>? BindFileStringPrefix(
        string op, JsonElement expr, JsonElement left, JsonElement right, PredicateBinding binding)
    {
        if (left.ValueKind != JsonValueKind.Object || left.GetPropertyCount() != 1 ||
            !left.TryGetProperty("col", out var colEl) || colEl.GetString() is not { } name ||
            binding.Field(name) is not { Type: IcebergPrimitiveType { Name: "string" } } field)
            return null;
        if (!ParquetPruning.TryExtractStringPrefix(op, expr, right, out var prefixBytes, out var exclusiveUpper))
            return null;
        return (file, spec) =>
        {
            foreach (var pf in spec.Fields)
            {
                if (pf.SourceId != field.Id || pf.Transform == "void" ||
                    !file.Partition.TryGetValue(pf.FieldId, out var partVal)) continue;
                if (partVal is null) return false;
                if (pf.Transform == "identity" && partVal is string s)
                {
                    var bytes = Encoding.UTF8.GetBytes(s);
                    if (!bytes.AsSpan().StartsWith(prefixBytes)) return false;
                }
            }
            if (file.NullValueCounts is not null && file.NullValueCounts.TryGetValue(field.Id, out long nulls) &&
                nulls == file.RecordCount)
                return false;
            if (file.LowerBounds is not null && file.UpperBounds is not null &&
                file.LowerBounds.TryGetValue(field.Id, out var loBytes) &&
                file.UpperBounds.TryGetValue(field.Id, out var hiBytes))
            {
                if (!PrefixBytesRangeMayMatch(loBytes, hiBytes, prefixBytes, exclusiveUpper))
                    return false;
            }
            return true;
        };
    }

    private static bool PrefixBytesRangeMayMatch(byte[] loBytes, byte[] hiBytes, byte[] prefixBytes, byte[]? exclusiveUpper)
    {
        if (loBytes.AsSpan().SequenceCompareTo(hiBytes) > 0) return true;
        if (hiBytes.AsSpan().SequenceCompareTo(prefixBytes) < 0) return false;
        if (exclusiveUpper is not null && loBytes.AsSpan().SequenceCompareTo(exclusiveUpper) >= 0) return false;
        return true;
    }

    private static Func<IcebergDataFile, IcebergPartitionSpec, bool>? BindTypedFileComparison(
        string? op, JsonElement left, JsonElement right, PredicateBinding binding)
    {
        if (op is not ("eq" or "ne" or "lt" or "le" or "gt" or "ge")) return null;
        // Fast path for integral/date/time/timestamp comparisons via IcebergIntegralPredicate.
        if (ParquetPruning.Comparison(op, left, right, binding.Schema, binding.Ids) is { } term)
        {
            var pred = new IcebergIntegralPredicate(term.Index, term.Op switch
            {
                "eq" => IcebergComparison.Equal, "ne" => IcebergComparison.NotEqual,
                "lt" => IcebergComparison.Less, "le" => IcebergComparison.LessOrEqual,
                "gt" => IcebergComparison.Greater, "ge" => IcebergComparison.GreaterOrEqual,
                _ => IcebergComparison.Equal
            }, term.Bound, binding.Field(term.Index).Type.Name);
            return pred.MayMatch;
        }
        if (!left.TryGetProperty("col", out var column))
        {
            if (!right.TryGetProperty("col", out column)) return null;
            (left, right) = (right, left);
            op = op switch { "lt" => "gt", "le" => "ge", "gt" => "lt", "ge" => "le", _ => op };
        }
        string? name = column.GetString();
        if (left.GetPropertyCount() != 1 || name is null ||
            binding.Field(name) is not { Type: IcebergPrimitiveType fieldType } field)
            return null;
        if (!TryExtractLiteralExpr(fieldType, right, out object? targetValue) || targetValue is null) return null;
        var cmpKind = op switch
        {
            "eq" => IcebergComparison.Equal, "ne" => IcebergComparison.NotEqual,
            "lt" => IcebergComparison.Less, "le" => IcebergComparison.LessOrEqual,
            "gt" => IcebergComparison.Greater, "ge" => IcebergComparison.GreaterOrEqual,
            _ => IcebergComparison.Equal
        };
        return (file, spec) =>
        {
            // 1. Check partition values (identity + bucket/truncate/temporal transforms).
            foreach (var pf in spec.Fields)
            {
                if (pf.SourceId != field.Id || pf.Transform == "void" ||
                    !file.Partition.TryGetValue(pf.FieldId, out var partVal)) continue;
                if (partVal is null) return false;
                if (pf.Transform == "identity")
                {
                    if (!SingleValueMayMatch(fieldType, partVal, cmpKind, targetValue)) return false;
                    continue;
                }
                if (cmpKind == IcebergComparison.NotEqual) continue;
                bool isBucket = pf.Transform.StartsWith("bucket[", StringComparison.Ordinal);
                if (isBucket && cmpKind != IcebergComparison.Equal) continue;
                object? projected;
                try { projected = IcebergTransforms.Apply(pf.Transform, fieldType.Name, targetValue); }
                catch (Exception ex) when (ex is ArgumentException or NotSupportedException or OverflowException) { continue; }
                if (projected is null) continue;
                var resultType = IcebergManifestAvroSchemas.PartitionType(
                    new IcebergSchema(0, [field], [], new Dictionary<int, IcebergNestedField> { [field.Id] = field }), pf);
                var projectedCmp = cmpKind switch
                {
                    IcebergComparison.Less => IcebergComparison.LessOrEqual,
                    IcebergComparison.Greater => IcebergComparison.GreaterOrEqual,
                    _ => cmpKind
                };
                if (!SingleValueMayMatch(resultType, partVal, projectedCmp, projected)) return false;
            }
            // 2. Check all-null column.
            if (file.NullValueCounts is not null && file.NullValueCounts.TryGetValue(field.Id, out long nulls) &&
                nulls == file.RecordCount)
                return false;
            // 3. Check file-level lower/upper bounds.
            if (file.LowerBounds is not null && file.UpperBounds is not null &&
                file.LowerBounds.TryGetValue(field.Id, out var loBytes) &&
                file.UpperBounds.TryGetValue(field.Id, out var hiBytes))
            {
                // Under Spark total float ordering (NaN > finite), a NaN satisfies >, >=, and !=.
                // Only prune those operators when Iceberg NaNValueCounts proves zero NaNs in the file.
                if (cmpKind is IcebergComparison.NotEqual or IcebergComparison.Greater or IcebergComparison.GreaterOrEqual &&
                    fieldType.Name is "float" or "double" &&
                    !(file.NaNValueCounts is not null && file.NaNValueCounts.TryGetValue(field.Id, out long nans) && nans == 0))
                    return true;
                if (!BoundsRangeMayMatch(fieldType, loBytes, hiBytes, cmpKind, targetValue))
                    return false;
            }
            return true;
        };
    }

    private static bool TryExtractLiteralExpr(IcebergPrimitiveType type, JsonElement expr, out object? value)
    {
        value = null;
        if (type.Name is "float" or "double" && ParquetPruning.TryParseFloatingExpr(expr, out double d))
        {
            value = d;
            return true;
        }
        if (expr.ValueKind == JsonValueKind.Object && expr.GetPropertyCount() == 1 &&
            expr.TryGetProperty("lit", out var literal))
            return TryExtractLiteral(type, literal, out value);
        return false;
    }

    private static bool TryExtractLiteral(IcebergPrimitiveType type, JsonElement literal, out object? value)
    {
        value = null;
        if (literal.ValueKind == JsonValueKind.Null) return false;
        if (type.Precision.HasValue)
        {
            var decArrow = new Decimal128Type(type.Precision.Value, type.Scale!.Value);
            if (!ParquetPruning.TryParseDecimalLiteral(literal, decArrow, out BigInteger unscaled)) return false;
            value = new IcebergDecimal(unscaled, type.Scale.Value);
            return true;
        }
        if (type.Length.HasValue)
        {
            if (!ParquetPruning.TryParseBinaryLiteral(literal, out byte[]? fixedBytes)) return false;
            value = fixedBytes!;
            return true;
        }
        switch (type.Name)
        {
            case "boolean" when literal.ValueKind is JsonValueKind.True or JsonValueKind.False:
                value = literal.GetBoolean(); return true;
            case "int" when literal.ValueKind == JsonValueKind.Number && literal.TryGetInt32(out int i32):
                value = i32; return true;
            case "long" when literal.ValueKind == JsonValueKind.Number && literal.TryGetInt64(out long i64):
                value = i64; return true;
            case "float" or "double" when ParquetPruning.TryParseFloatingLiteral(literal, out double d):
                value = d; return true;
            case "string" when literal.ValueKind == JsonValueKind.String:
                value = literal.GetString()!; return true;
            case "binary" when ParquetPruning.TryParseBinaryLiteral(literal, out byte[]? b):
                value = b!; return true;
            case "date" when literal.ValueKind == JsonValueKind.Object &&
                literal.TryGetProperty("type", out var dk) && dk.GetString() == "date32" &&
                literal.TryGetProperty("days", out var dd) && dd.TryGetInt32(out int days):
                value = days; return true;
            case "time" when literal.ValueKind == JsonValueKind.Object &&
                literal.TryGetProperty("type", out var tk) && tk.GetString() == "time64" &&
                literal.TryGetProperty("value", out var tv) && tv.TryGetInt64(out long tVal):
                value = tVal; return true;
            case "timestamp" when ParquetPruning.TryParseTimestampLiteral(literal, new TimestampType(TimeUnit.Microsecond, (string?)null), out long ts):
                value = ts; return true;
            case "timestamptz" when ParquetPruning.TryParseTimestampLiteral(literal, new TimestampType(TimeUnit.Microsecond, "UTC"), out long tz):
                value = tz; return true;
            case "timestamp_ns" when ParquetPruning.TryParseTimestampLiteral(literal, new TimestampType(TimeUnit.Nanosecond, (string?)null), out long tsNs):
                value = tsNs; return true;
            case "timestamptz_ns" when ParquetPruning.TryParseTimestampLiteral(literal, new TimestampType(TimeUnit.Nanosecond, "UTC"), out long tzNs):
                value = tzNs; return true;
            default:
                return false;
        }
    }

    private static bool SingleValueMayMatch(IcebergPrimitiveType type, object stored, IcebergComparison cmp, object target)
    {
        object normalized = NormalizeStored(type, stored);
        if (!TryCompareValues(type, normalized, target, out int c)) return true;
        return cmp switch
        {
            IcebergComparison.Equal => c == 0,
            IcebergComparison.NotEqual => c != 0,
            IcebergComparison.Less => c < 0,
            IcebergComparison.LessOrEqual => c <= 0,
            IcebergComparison.Greater => c > 0,
            IcebergComparison.GreaterOrEqual => c >= 0,
            _ => true
        };
    }

    private static bool BoundsRangeMayMatch(IcebergPrimitiveType type, byte[] lowerBytes, byte[] upperBytes,
        IcebergComparison cmp, object target)
    {
        object min, max;
        try
        {
            min = IcebergSingleValue.Decode(type, lowerBytes);
            max = IcebergSingleValue.Decode(type, upperBytes);
        }
        catch (Exception ex) when (ex is InvalidDataException or ArgumentException or NotSupportedException)
        {
            return true;
        }
        if ((min is float mf && float.IsNaN(mf)) || (max is float xf && float.IsNaN(xf)) ||
            (min is double md && double.IsNaN(md)) || (max is double xd && double.IsNaN(xd)))
            return true;
        if (!TryCompareValues(type, min, max, out int minMax) || minMax > 0) return true;
        if (!TryCompareValues(type, min, target, out int cmpMin) || !TryCompareValues(type, max, target, out int cmpMax))
            return true;
        return cmp switch
        {
            IcebergComparison.Equal => cmpMin <= 0 && cmpMax >= 0,
            IcebergComparison.NotEqual => cmpMin != 0 || cmpMax != 0,
            IcebergComparison.Less => cmpMin < 0,
            IcebergComparison.LessOrEqual => cmpMin <= 0,
            IcebergComparison.Greater => cmpMax > 0,
            IcebergComparison.GreaterOrEqual => cmpMax >= 0,
            _ => true
        };
    }

    private static object NormalizeStored(IcebergPrimitiveType type, object stored)
    {
        if (type.Precision.HasValue && stored is byte[] rawDec)
            return new IcebergDecimal(new BigInteger(rawDec, isUnsigned: false, isBigEndian: true), type.Scale!.Value);
        if (type.Name == "uuid" && stored is byte[] rawUuid && rawUuid.Length == 16)
            return new Guid(rawUuid, bigEndian: true);
        return stored;
    }

    private static bool TryCompareValues(IcebergPrimitiveType type, object left, object right, out int result)
    {
        switch (left, right)
        {
            case (bool a, bool b): result = a.CompareTo(b); return true;
            case (int a, int b): result = a.CompareTo(b); return true;
            case (long a, long b): result = a.CompareTo(b); return true;
            case (int a, long b): result = ((long)a).CompareTo(b); return true;
            case (long a, int b): result = a.CompareTo((long)b); return true;
            case (float a, float b): result = ArrowValues.CompareDouble(a, b); return true;
            case (double a, double b): result = ArrowValues.CompareDouble(a, b); return true;
            case (float a, double b): result = ArrowValues.CompareDouble(a, b); return true;
            case (double a, float b): result = ArrowValues.CompareDouble(a, b); return true;
            case (string a, string b):
                result = Encoding.UTF8.GetBytes(a).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(b));
                return true;
            case (byte[] a, byte[] b):
                result = a.AsSpan().SequenceCompareTo(b);
                return true;
            case (Guid a, Guid b):
                result = a.ToByteArray(bigEndian: true).AsSpan().SequenceCompareTo(b.ToByteArray(bigEndian: true));
                return true;
            case (IcebergDecimal a, IcebergDecimal b) when a.Scale == b.Scale:
                result = a.UnscaledValue.CompareTo(b.UnscaledValue);
                return true;
            default:
                result = 0;
                return false;
        }
    }
}
