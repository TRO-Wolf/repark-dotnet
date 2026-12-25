using Apache.Arrow;

namespace QEngine;

// A predicate or existence join may inspect columns the consumer never sees.
// Bind the output ordinals once so a sparse selection gathers only live values.
internal sealed class SelectionOutput
{
    private readonly int[]? columns;
    internal Schema Schema { get; }

    internal SelectionOutput(Schema input, IReadOnlySet<string>? required = null)
    {
        Schema = input;
        if (required is null || required.Count == input.FieldsList.Count) return;
        columns = Enumerable.Range(0, input.FieldsList.Count).Where(i => required.Contains(input[i].Name)).ToArray();
        Schema = new Schema(columns.Select(i => input[i]), input.Metadata);
    }

    internal int SourceOrdinal(int output) => columns?[output] ?? output;

    internal RecordBatch Slice(BatchOwner owner, int start, int count) =>
        columns is null ? owner.Slice(start, count) : BatchViews.Build(Schema, count,
            i => ArrowArrayFactory.SliceShared(owner.Batch.Column(columns[i]), start, count), owner);

    internal RecordBatch Gather(RecordBatch batch, int[] rows, int count, CancellationToken token) =>
        BatchViews.Build(Schema, count, i =>
            ArrowValues.Gather(batch.Column(columns is null ? i : columns[i]), rows.AsSpan(0, count), token));
}
