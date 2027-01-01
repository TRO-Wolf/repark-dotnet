using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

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

    // A replay reads an already projected pair. Give this enumeration one
    // charged builder. Each non-contiguous result owns its own Arrow buffers.
    private ArrowBuffer.Builder<byte>? PairBuffer { get; init; }

    private static int AlignedBytes(int rows) => (rows * sizeof(long) + 63) & ~63;

    internal static SelectionOutput? ForPairReplay(Schema schema, int batchSize, ResourceAccount scratch)
    {
        if (batchSize is < 1024 or > 8192 || schema.FieldsList.Count != 2 ||
            schema.FieldsList.Any(field => field.DataType is not Int64Type)) return null;
        int bytes = AlignedBytes(batchSize);
        if (bytes > scratch.AvailableBytes / 64 || !scratch.TryReserve(bytes)) return null;
        return new SelectionOutput(schema) { PairBuffer = new ArrowBuffer.Builder<byte>(bytes) };
    }

    internal int SourceOrdinal(int output) => columns?[output] ?? output;

    internal RecordBatch Slice(BatchOwner owner, int start, int count) =>
        columns is null ? owner.Slice(start, count) : BatchViews.Build(Schema, count,
            i => ArrowArrayFactory.SliceShared(owner.Batch.Column(columns[i]), start, count), owner);

    internal RecordBatch Gather(RecordBatch batch, int[] rows, int count, CancellationToken token) =>
        BatchViews.Build(Schema, count, i =>
        {
            var source = batch.Column(SourceOrdinal(i));
            if (PairBuffer is null || source is not Int64Array { NullCount: 0 } longs ||
                count > PairBuffer.Capacity / sizeof(long))
                return ArrowValues.Gather(source, rows.AsSpan(0, count), token);

            // Build copies into a 64-byte aligned allocation. A short
            // selection must not expose the tail of a previous result.
            PairBuffer.Resize(AlignedBytes(count));
            var target = MemoryMarshal.Cast<byte, long>(PairBuffer.Span);
            ArrowValues.CopySelected(longs.Values, rows.AsSpan(0, count), target, token);
            target[count..].Clear();
            var data = PairBuffer.Build(PooledArrowAllocator.Shared);
            try { return new Int64Array(data, ArrowBuffer.Empty, count, 0, 0); }
            catch { data.Dispose(); throw; }
        });
}
