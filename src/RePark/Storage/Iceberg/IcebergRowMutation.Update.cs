using System.Linq.Expressions;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using RePark.Iceberg;

namespace RePark;

public static partial class IcebergRowMutation
{
    /// <summary>Stream an UPDATE over selected immutable files, evaluating every RHS against its original row.</summary>
    public static async Task<IcebergWriteReceipt> UpdateAsync(IcebergLocalCatalog catalog, IcebergWriteRequest request,
        JsonElement predicate, JsonElement assignments, EngineOptions options, long maxStageBytes,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        if (request is not null && !string.IsNullOrWhiteSpace(request.ExpectedTableUuid) &&
            IsMergeOnRead(await catalog.TryGetWritePropertyAsync(request.Identifier, "write.update.mode", request.OperationId, token).ConfigureAwait(false)))
        {
            return await ApplyMergeOnReadUpdateAsync(catalog, request, predicate, assignments, options, maxStageBytes, token).ConfigureAwait(false);
        }
        return await UpdateCoreAsync(catalog.UpdateAsync, request!, predicate, assignments, options, maxStageBytes, token).ConfigureAwait(false);
    }

    public static async Task<IcebergWriteReceipt> UpdateAsync(IcebergRestWriter catalog, IcebergWriteRequest request,
        JsonElement predicate, JsonElement assignments, EngineOptions options, long maxStageBytes,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        if (request is not null && !string.IsNullOrWhiteSpace(request.ExpectedTableUuid) &&
            IsMergeOnRead(await catalog.TryGetWritePropertyAsync("write.update.mode", request.OperationId, token).ConfigureAwait(false)))
        {
            return await ApplyMergeOnReadUpdateAsync(catalog, request, predicate, assignments, options, maxStageBytes, token).ConfigureAwait(false);
        }
        return await UpdateCoreAsync((req, pred, asgn, stage, ct) =>
            catalog.UpdateAsync(req, pred, asgn, stage, maxStageBytes, ct),
            request!, predicate, assignments, options, maxStageBytes, token).ConfigureAwait(false);
    }

    public static async Task<IcebergWriteReceipt> UpdateAsync(IcebergGlueWriter catalog, IcebergWriteRequest request,
        JsonElement predicate, JsonElement assignments, EngineOptions options, long maxStageBytes,
        CancellationToken token = default)
    {
        ArgumentNullException.ThrowIfNull(catalog);
        if (request is not null && !string.IsNullOrWhiteSpace(request.ExpectedTableUuid) &&
            IsMergeOnRead(await catalog.TryGetWritePropertyAsync("write.update.mode", request.OperationId, token).ConfigureAwait(false)))
        {
            return await ApplyMergeOnReadUpdateAsync(catalog, request, predicate, assignments, options, maxStageBytes, token).ConfigureAwait(false);
        }
        return await UpdateCoreAsync((req, pred, asgn, stage, ct) =>
            catalog.UpdateAsync(req, pred, asgn, stage, maxStageBytes, ct),
            request!, predicate, assignments, options, maxStageBytes, token).ConfigureAwait(false);
    }

    private static Task<IcebergWriteReceipt> UpdateCoreAsync(
        Func<IcebergWriteRequest, JsonElement, JsonElement, Func<IcebergTable, string, CancellationToken, IcebergRewriteData>,
            CancellationToken, Task<IcebergWriteReceipt>> publish,
        IcebergWriteRequest request, JsonElement predicate, JsonElement assignments, EngineOptions options, long maxStageBytes,
        CancellationToken token)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(options);
        token.ThrowIfCancellationRequested();
        if (request.Mode != IcebergWriteMode.Overwrite)
            throw new ArgumentException("UPDATE requires overwrite mode.", nameof(request));
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.BatchSize);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxMemoryBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxStateRows);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxStageBytes);
        ValidatePredicate(predicate);
        ValidateAssignments(assignments);
        predicate = predicate.Clone();
        assignments = assignments.Clone();
        var writer = Writer(options, maxStageBytes);
        return publish(request, predicate, assignments, Stage, token);

        IcebergRewriteData Stage(IcebergTable table, string directory, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            var schema = table.Metadata.CurrentSchema;
            bool preserveLineage = table.Metadata.FormatVersion >= 3;
            var writeSchema = preserveLineage ? schema.WithRowLineageFields() : schema;
            var spec = table.Metadata.PartitionSpecs.Single(value => value.SpecId == table.Metadata.DefaultSpecId);
            var replaced = new MutationFileIndex(Math.Min(64L << 20, options.MaxMemoryBytes / 8));
            var target = NativeIcebergScan.BindForMutation(table, predicate,
                options with { ParquetParallelism = 1, ExecutionParallelism = 1 }, replaced.Add, preserveLineage);
            var userSchema = preserveLineage ? NativeIcebergScan.ScanSchema(schema.Fields.ToArray(), null) : target.Schema;
            var matches = BindPredicate(predicate, userSchema);
            var state = new UpdateExpressionBudget(writer.MaxValueBytes);
            var bound = BindAssignments(assignments, userSchema, state, out var evaluationSchema);
            int seqCol = preserveLineage ? target.Schema.GetFieldIndex("_last_updated_sequence_number", StringComparer.Ordinal) : -1;
            var outputSchema = WithNullableLineageSeq(target.Schema, seqCol);
            // Validate the complete writer shape, including untouched payload columns, on empty/no-match targets.
            _ = IcebergDataWriter.ComputeInputDigest(Empty(outputSchema), writeSchema, spec, cancellation, writer);
            var counts = new Counts();
            var changes = new Relation(outputSchema,
                ct => ReadUpdated(target, outputSchema, evaluationSchema, userSchema.FieldsList.Count, bound, matches, state, counts, seqCol, ct));
            var tableWriter = IcebergDataWriteOptions.FromTableProperties(table.Metadata.Properties, writer, table.Metadata.DefaultSortOrderId);
            var input = IcebergDataWriter.SortForTable(
                new Relation(outputSchema, ct => QueryResources.Execute(changes, options, ct, null)),
                table.Metadata, options);
            var staged = IcebergDataWriter.WriteWithDigest(input, writeSchema, spec, directory, cancellation, tableWriter);
            return new(new(staged.Files, IcebergLocalCatalog.UpdateDigest), counts.Matched, 0)
                { ReplacedFilePaths = replaced.Paths, ScannedSurvivingRows = counts.Scanned };
        }
    }

    private static Schema WithNullableLineageSeq(Schema schema, int seqCol)
    {
        if (seqCol < 0) return schema;
        var fields = schema.FieldsList.ToArray();
        var f = fields[seqCol];
        fields[seqCol] = new Field(f.Name, f.DataType, nullable: true, f.Metadata);
        return new Schema(fields, schema.Metadata);
    }

    private static void ValidateAssignments(JsonElement assignments)
    {
        if (assignments.ValueKind != JsonValueKind.Array || assignments.GetArrayLength() is < 1 or > 128 ||
            Encoding.UTF8.GetByteCount(assignments.GetRawText()) > 65_536)
            throw new ArgumentException("UPDATE requires 1 to 128 assignments totaling at most 64 KiB.", nameof(assignments));
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var assignment in assignments.EnumerateArray())
        {
            if (assignment.ValueKind != JsonValueKind.Object || assignment.GetPropertyCount() != 2 ||
                !assignment.TryGetProperty("name", out var name) || name.ValueKind != JsonValueKind.String ||
                string.IsNullOrEmpty(name.GetString()) || !assignment.TryGetProperty("expr", out var expression))
                throw new ArgumentException("An UPDATE assignment requires a name and expression.", nameof(assignments));
            if (!names.Add(name.GetString()!)) throw new ArgumentException($"Duplicate UPDATE column '{name.GetString()}'.", nameof(assignments));
            ValidatePredicate(expression); // The same deterministic scalar safety boundary applies to both clauses.
        }
    }

    private sealed record UpdateAssignment(int Column, Func<RecordBatch, CancellationToken, IArrowArray>? Project,
        int PayloadColumn = -1);

    private static UpdateAssignment[] BindAssignments(JsonElement assignments, Schema schema,
        UpdateExpressionBudget state, out Schema evaluationSchema)
    {
        string helper = "__repark_update_match";
        while (schema.GetFieldIndex(helper, StringComparer.Ordinal) >= 0) helper += "_";
        evaluationSchema = new Schema(schema.FieldsList.Append(new Field(helper, BooleanType.Default, false)), schema.Metadata);
        var mask = ScalarExpression.Reference(evaluationSchema, schema.FieldsList.Count);
        var test = Expression.Equal(mask.Body, Expression.Constant((bool?)true, typeof(bool?)));
        var result = new List<UpdateAssignment>();
        foreach (var assignment in assignments.EnumerateArray())
        {
            string name = assignment.GetProperty("name").GetString()!;
            int column = schema.GetFieldIndex(name, StringComparer.Ordinal);
            if (column < 0) throw new ArgumentException($"Unknown UPDATE column '{name}'.", nameof(assignments));
            var field = schema.GetFieldByIndex(column);
            var node = assignment.GetProperty("expr");
            // Bind exclusively against the original schema: the helper is never a user-visible column.
            var value = ScalarExpression.BindCore(node, schema,
                allowStruct: node.TryGetProperty("col", out _) || ArrowValues.IsNested(field.DataType));
            if ((value.Type is NullType || value.Body is ConstantExpression { Value: null }) && !field.IsNullable)
                throw new ArgumentException($"UPDATE cannot assign NULL to required column '{name}'.", nameof(assignments));
            if (!LosslessUpdateType(value.Type, field.DataType))
                throw new ArgumentException($"UPDATE expression must match column '{name}' without a lossy conversion.", nameof(assignments));
            if (ArrowValues.IsNested(field.DataType))
            {
                // Nested values are payloads, not scalar operands. A direct reference or NULL is safe to forward.
                if (value.Type is not NullType && value.Column < 0)
                    throw new NotSupportedException("UPDATE nested payloads require a direct column reference or NULL.");
                result.Add(new(column, null, value.Column));
                continue;
            }
            var old = ScalarExpression.Reference(schema, column);
            Expression rhs = value.Type is NullType ? Expression.Block(value.Body, Expression.Constant(null, old.Body.Type)) :
                ArrowValues.SameType(value.Type, field.DataType) ? value.Body :
                ScalarExpression.Cast(value, field.DataType, tolerant: false).Body;
            Expression body = Expression.Condition(test, rhs, old.Body);
            body = new UpdateExpressionGuard(state).Visit(body)!;
            if (field.DataType is StringType)
                body = Expression.Call(Expression.Constant(state), nameof(UpdateExpressionBudget.Output), null, body);
            if (field.DataType is BinaryType || (field.DataType is FixedSizeBinaryType and not Decimal128Type))
                body = Expression.Call(Expression.Constant(state), nameof(UpdateExpressionBudget.OutputBinary), null, body);
            var projected = new ScalarExpression(field.DataType, body, field.IsNullable || value.Nullable);
            result.Add(new(column, projected.CompileProjection()));
        }
        return result.ToArray();
    }

    private static bool LosslessUpdateType(IArrowType source, IArrowType target) =>
        source is NullType || ArrowValues.SameType(source, target) ||
        source is Int8Type && target is Int16Type or Int32Type or Int64Type or FloatType or DoubleType or Decimal128Type ||
        source is Int16Type && target is Int32Type or Int64Type or FloatType or DoubleType or Decimal128Type ||
        source is Int32Type && target is Int64Type or DoubleType or Decimal128Type ||
        source is Int64Type && target is Decimal128Type ||
        source is FloatType && target is DoubleType ||
        source is Date32Type && target is TimestampType ||
        source is Decimal128Type sDec && target is Decimal128Type tDec && tDec.Scale >= sDec.Scale;

    private static IEnumerable<RecordBatch> ReadUpdated(Relation target, Schema outputSchema, Schema evaluationSchema, int userColumnCount,
        UpdateAssignment[] assignments, Func<RecordBatch, int, bool?> matches, UpdateExpressionBudget state,
        Counts counts, int seqCol, CancellationToken token)
    {
        foreach (var batch in target.Read(token))
        {
            using var owner = new BatchOwner(batch);
            using var memory = QueryResources.Current.MemoryAccount("Iceberg UPDATE batch");
            memory.Reserve(new RetainedSize.BatchTracker().Add(batch));
            memory.Reserve(checked(1024L + batch.Length * (32L + 40L * assignments.Length) + 256L * assignments.Length));
            state.Begin(memory, token);
            var builder = new BooleanArray.Builder();
            builder.Reserve(batch.Length);
            int matched = 0;
            for (int row = 0; row < batch.Length; row++)
            {
                token.ThrowIfCancellationRequested();
                bool selected = matches(batch, row) == true;
                builder.Append(selected);
                if (selected) matched++;
            }
            counts.Scanned = checked(counts.Scanned + batch.Length);
            counts.Matched = checked(counts.Matched + matched);
            using var mask = builder.Build();
            if (matched == 0)
            {
                yield return seqCol >= 0
                    ? BatchViews.Build(outputSchema, batch.Length, c => ArrowArrayFactory.SliceShared(batch.Column(c), 0, batch.Length), owner)
                    : owner.Slice(0, batch.Length);
                continue;
            }
            using var evaluation = BatchViews.Build(evaluationSchema, batch.Length, column =>
                ArrowArrayFactory.SliceShared(column == userColumnCount ? mask : batch.Column(column), 0, batch.Length), owner);
            var byColumn = assignments.ToDictionary(value => value.Column);
            yield return BatchViews.Build(outputSchema, batch.Length, column =>
            {
                if (column == seqCol)
                {
                    var prior = (Int64Array)batch.Column(column);
                    var seqBuilder = new Int64Array.Builder();
                    seqBuilder.Reserve(batch.Length);
                    for (int row = 0; row < batch.Length; row++)
                    {
                        if (mask.GetValue(row) == true) seqBuilder.AppendNull();
                        else if (prior.GetValue(row) is long value) seqBuilder.Append(value);
                        else seqBuilder.AppendNull();
                    }
                    return seqBuilder.Build();
                }
                if (!byColumn.TryGetValue(column, out var assignment))
                    return ArrowArrayFactory.SliceShared(batch.Column(column), 0, batch.Length);
                var output = assignment.Project is not null ? assignment.Project(evaluation, token) :
                    ArrowValues.Build(outputSchema.GetFieldByIndex(column).DataType, PayloadValues(assignment));
                if (!outputSchema.GetFieldByIndex(column).IsNullable && output.NullCount != 0)
                {
                    output.Dispose();
                    throw new ArgumentException($"UPDATE produced NULL for required column '{outputSchema.GetFieldByIndex(column).Name}'.");
                }
                return output;
            }, owner);

            IEnumerable<object?> PayloadValues(UpdateAssignment assignment)
            {
                for (int row = 0; row < batch.Length; row++)
                {
                    token.ThrowIfCancellationRequested();
                    int source = mask.GetValue(row) == true ? assignment.PayloadColumn : assignment.Column;
                    if (source < 0) { yield return null; continue; }
                    memory.Reserve(checked(RetainedSize.Value(batch.Column(source), row, token) * 3));
                    yield return StructColumns.ReadPayload(batch.Column(source), row);
                }
            }
        }
    }

    // String concatenation must be checked before allocation. The final value also charges
    // geometrically grown Arrow buffers while the original batch and other updated columns are live.
    private sealed class UpdateExpressionBudget(int maxValueBytes)
    {
        private ResourceAccount? memory;
        private CancellationToken token;
        internal void Begin(ResourceAccount account, CancellationToken cancellation) { memory = account; token = cancellation; }
        public string? Check(string? value)
        {
            token.ThrowIfCancellationRequested();
            if (value is not null && (value.Length > maxValueBytes || Encoding.UTF8.GetByteCount(value) > maxValueBytes))
                throw new InvalidDataException("Iceberg UPDATE value exceeded its byte limit.");
            return value;
        }
        public string? Output(string? value)
        {
            Check(value);
            if (value is not null) memory!.Reserve(checked(32L + 3L * Encoding.UTF8.GetByteCount(value)));
            return value;
        }
        public string? Concat(string?[] values)
        {
            long bytes = 0;
            foreach (var value in values)
            {
                token.ThrowIfCancellationRequested();
                if (value is null) return null;
                bytes = checked(bytes + Encoding.UTF8.GetByteCount(value));
                if (bytes > maxValueBytes) throw new InvalidDataException("Iceberg UPDATE concatenation exceeded its byte limit.");
            }
            return string.Concat(values);
        }
        public byte[]? ReadBinary(BinaryArray array, int row)
        {
            token.ThrowIfCancellationRequested();
            if (array.IsNull(row)) return null;
            var bytes = array.GetBytes(row);
            if (bytes.Length > maxValueBytes) throw new InvalidDataException("Iceberg UPDATE binary value exceeded its byte limit.");
            memory!.Reserve(checked(24L + bytes.Length));
            return bytes.ToArray();
        }
        public byte[]? OutputBinary(byte[]? value)
        {
            token.ThrowIfCancellationRequested();
            if (value is not null) memory!.Reserve(checked(24L + 3L * value.Length));
            return value;
        }
    }

    private sealed class UpdateExpressionGuard(UpdateExpressionBudget state) : ExpressionVisitor
    {
        protected override Expression VisitUnary(UnaryExpression node)
        {
            if (node.NodeType is ExpressionType.Convert or ExpressionType.ConvertChecked)
            {
                var src = Nullable.GetUnderlyingType(node.Operand.Type) ?? node.Operand.Type;
                var dst = Nullable.GetUnderlyingType(node.Type) ?? node.Type;
                if ((src == typeof(long) && dst is { } d && (d == typeof(double) || d == typeof(float))) ||
                    (src == typeof(int) && dst == typeof(float)))
                    throw new ArgumentException("UPDATE does not permit lossy integral-to-floating conversions.");
            }
            return base.VisitUnary(node);
        }

        protected override Expression VisitBinary(BinaryExpression node)
        {
            var result = base.VisitBinary(node);
            if (node.NodeType is ExpressionType.Add or ExpressionType.AddChecked or ExpressionType.Subtract or
                ExpressionType.SubtractChecked or ExpressionType.Multiply or ExpressionType.MultiplyChecked or ExpressionType.Divide)
            {
                if (node.Type == typeof(double?))
                    return Expression.Call(typeof(IcebergRowMutation), nameof(CheckUpdateDouble), null, result);
                if (node.Type == typeof(float?))
                    return Expression.Call(typeof(IcebergRowMutation), nameof(CheckUpdateFloat), null, result);
            }
            return result;
        }

        protected override Expression VisitMethodCall(MethodCallExpression node)
        {
            var visited = (MethodCallExpression)base.VisitMethodCall(node);
            if (node.Method.DeclaringType == typeof(ScalarExpression))
            {
                if (node.Method.Name == "ConvertValue" && node.Arguments.Count == 4 &&
                    node.Arguments[1] is ConstantExpression { Value: IArrowType source } &&
                    node.Arguments[2] is ConstantExpression { Value: IArrowType target } &&
                    target is not StringType &&
                    !(source is Decimal128Type dec && target is DoubleType && dec.Precision <= 15) &&
                    !(source is Decimal128Type decF && target is FloatType && decF.Precision <= 6) &&
                    !LosslessUpdateType(source, target))
                    throw new ArgumentException("UPDATE does not permit lossy implicit conversions.");
                if (node.Method.Name == "ConcatStrings")
                    return Expression.Call(Expression.Constant(state), nameof(UpdateExpressionBudget.Concat), null, visited.Arguments.ToArray());
                if (node.Method.Name == "ReadBinary")
                    return Expression.Call(Expression.Constant(state), nameof(UpdateExpressionBudget.ReadBinary), null, visited.Arguments.ToArray());
                if (node.Method.Name == "DivideDouble")
                    return Expression.Call(typeof(IcebergRowMutation), nameof(CheckUpdateDouble), null, visited);
            }
            return visited.Type == typeof(string)
                ? Expression.Call(Expression.Constant(state), nameof(UpdateExpressionBudget.Check), null, visited) : visited;
        }
    }

    private static float? CheckUpdateFloat(float? value) => value.HasValue && !float.IsFinite(value.Value)
        ? throw new OverflowException("UPDATE floating-point arithmetic overflowed.") : value;

    private static double? CheckUpdateDouble(double? value) => value.HasValue && !double.IsFinite(value.Value)
        ? throw new OverflowException("UPDATE floating-point arithmetic overflowed.") : value;
}
