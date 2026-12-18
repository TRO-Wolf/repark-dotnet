using System.Buffers;
using System.Buffers.Binary;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    internal static Relation? TryFilteredAggregate(JsonElement aggregate, Relation input, JsonElement predicate,
        EngineOptions options)
    {
        if (!options.FuseFilteredAggregate) return null;
        if (aggregate.GetProperty("keys").GetArrayLength() != 0)
            return TryFilteredIntegerGroups(aggregate, input, predicate, options);
        var definitions = aggregate.GetProperty("metrics").EnumerateArray().ToArray();
        if (definitions.Length == 0 || definitions.Any(metric =>
            RequiredText(metric.GetProperty("fn")) is not ("count" or "sum") ||
            metric.TryGetProperty("orderBy", out _) || metric.TryGetProperty("orderExpr", out _))) return null;

        long stateBytes = checked(GroupStateBytes(definitions.Length) + 32 +
            (long)Unsafe.SizeOf<SelectedDecimal>() * definitions.Length);
        long selectionCapacity = 16;
        while (selectionCapacity < options.BatchSize) selectionCapacity *= 2;
        // The ordinary filter does not retain a charged selection vector. Keep
        // that path for small budgets rather than introducing a new failure for
        // an otherwise successful bounded aggregate (especially COUNT).
        long comfortableBytes = checked(2 * (stateBytes + selectionCapacity * sizeof(int) +
            Accumulator.DecimalRetainedBytes * (long)definitions.Length));
        if (comfortableBytes > options.MaxMemoryBytes) return null;

        // The original pipeline binds the filter before aggregate arguments.
        var select = FilterKernel.Bind(predicate, input.Schema, options.BatchPredicates);

        var metrics = new Metric[definitions.Length];
        var columns = new int[definitions.Length];
        var expressions = new ReduceSelectedDecimal?[definitions.Length];
        var fields = input.Schema.FieldsList.ToList();
        var names = fields.Select(field => field.Name).ToHashSet(StringComparer.Ordinal);
        for (int i = 0; i < definitions.Length; i++)
        {
            var definition = definitions[i];
            bool named = definition.TryGetProperty("column", out var column);
            int index = -1;
            if (definition.TryGetProperty("expr", out var expressionNode))
            {
                if (named) throw new ArgumentException("An aggregate argument accepts either 'column' or 'expr', not both.");
                var expression = ScalarExpression.Bind(expressionNode, input.Schema);
                if (expression.Column >= 0) index = expression.Column;
                else
                {
                    if (expression.Type is not Decimal128Type) return null;
                    index = fields.Count;
                    string name = $"__filtered_arg_{i}";
                    while (!names.Add(name)) name += "_";
                    fields.Add(new Field(name, expression.Type, expression.Nullable));
                    expressions[i] = expression.CompileSelectedDecimal(RequiredText(definition.GetProperty("fn")) == "sum");
                }
            }
            else if (named) index = Resolve(input.Schema, RequiredText(column));
            columns[i] = index;
        }
        var argumentSchema = new Schema(fields, null);
        for (int i = 0; i < definitions.Length; i++)
        {
            metrics[i] = BindMetric(definitions[i], argumentSchema, columns[i], -1);
            if (metrics[i].Kind == AggregateKind.Sum && metrics[i].DecimalInput is null) return null;
        }
        var schema = OutputSchema(metrics.Select(metric => metric.Output));
        return new(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Filtered aggregate");
            memory.Reserve(stateBytes);
            var total = new Accumulator[metrics.Length];
            var pending = new SelectedDecimal[metrics.Length];
            foreach (var batch in input.Read(ct))
            {
                using (batch)
                {
                    ct.ThrowIfCancellationRequested();
                    var positions = ArrayPool<int>.Shared.Rent(batch.Length);
                    long selectionBytes = positions.LongLength * sizeof(int);
                    bool reserved = false;
                    try
                    {
                        memory.Reserve(selectionBytes);
                        reserved = true;
                        int selected = select(batch, positions, ct);
                        QueryResources.Current.RecordFusedAggregate(batch.Length, selected);
                        if (selected == 0) continue;
                        // Projection evaluates whole arguments in definition order
                        // before aggregate state changes. Stage exact totals to
                        // retain that order even when a later expression throws.
                        for (int i = 0; i < metrics.Length; i++)
                            if (expressions[i] is { } evaluate)
                                pending[i] = evaluate(batch, positions, selected, total[i].SelectedDecimalBasis(), ct);
                        for (int i = 0; i < metrics.Length; i++)
                        {
                            if (expressions[i] is not null)
                            {
                                if (metrics[i].Kind == AggregateKind.Count) total[i].AddSelectedCount(pending[i].Count);
                                else total[i].AddSelectedDecimal(pending[i], memory);
                            }
                            else if (metrics[i].Kind == AggregateKind.Count)
                                total[i].AddSelectedCount(CountSelected(columns[i] < 0 ? null : batch.Column(columns[i]),
                                    positions, selected, ct));
                            else
                                total[i].AddSelectedDecimal(SumSelected((Decimal128Array)batch.Column(columns[i]),
                                    positions, selected, total[i].SelectedDecimalBasis(), ct), memory);
                        }
                    }
                    finally
                    {
                        if (reserved) memory.Release(selectionBytes);
                        ArrayPool<int>.Shared.Return(positions);
                    }
                }
            }
            ct.ThrowIfCancellationRequested();
            yield return BuildBatch(schema, 1, (column, _) => total[column].Finish(metrics[column]));
        }
    }

    private static int CountSelected(IArrowArray? input, int[] positions, int length, CancellationToken ct)
    {
        if (input is null || input.NullCount == 0) return length;
        if (input.NullCount == input.Length) return 0;
        int count = 0;
        for (int i = 0; i < length; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            if (input.IsValid(positions[i])) count++;
        }
        return count;
    }

    private static SelectedDecimal SumSelected(Decimal128Array input, int[] positions, int length,
        DecimalReduction.Total basis, CancellationToken ct)
    {
        var values = input.Data.Buffers[1].Span;
        var validity = input.NullCount == 0 ? default : input.NullBitmapBuffer.Span;
        int count = 0;
        for (int i = 0; i < length; i++)
        {
            if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
            int row = input.Offset + positions[i];
            if (!validity.IsEmpty && !BitUtility.GetBit(validity, row)) continue;
            basis.Add(BinaryPrimitives.ReadInt128LittleEndian(values.Slice(row * 16, 16)));
            count++;
        }
        return new(basis, count);
    }
}
