using System.Buffers;
using Apache.Arrow;
using Expr = System.Linq.Expressions.Expression;

namespace QEngine;

internal sealed partial record ScalarExpression
{
    private sealed record CollectionProjection(int ParentColumn, int KeyColumn, byte[]? LiteralKey,
        Expr? Index, string Op);

    private CollectionProjection? LookupProjection { get; init; }

    // These views and spans belong to this invocation. Preparing them once keeps
    // short lookups cheap without sharing mutable state between parallel readers.
    private Func<RecordBatch, CancellationToken, IArrowArray> CompileCollectionProjection()
    {
        var plan = LookupProjection!;
        var readIndex = plan.Index is null ? null
            : Expr.Lambda<Func<RecordBatch, int, long?>>(plan.Index, Batch, Row).Compile();
        bool elementAt = plan.Op is "element_at" or "try_element_at";
        bool tolerant = plan.Op is "get" or "try_element_at";
        return (batch, token) =>
        {
            token.ThrowIfCancellationRequested();
            var parent = (ListArray)batch.Column(plan.ParentColumn);
            var offsets = parent.ValueOffsets;
            var rowBuffer = ArrayPool<int>.Shared.Rent(batch.Length);
            try
            {
                var rows = rowBuffer.AsSpan(0, batch.Length);
                IArrowArray values;
                if (readIndex is { } indexAt)
                {
                    values = parent.Values;
                    for (int row = 0; row < rows.Length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        rows[row] = -1;
                        // Evaluate the key even for null parents, as the scalar path does.
                        long? key = indexAt(batch, row);
                        if (parent.IsNull(row) || !key.HasValue) continue;
                        int start = offsets[row], length = offsets[row + 1] - start;
                        long index = key.Value;
                        if (elementAt)
                        {
                            if (index == 0) throw new ArgumentOutOfRangeException("key", "Array element_at index must not be zero.");
                            index = index > 0 ? index - 1 : length + index;
                        }
                        if (index < 0 || index >= length)
                        {
                            if (tolerant) continue;
                            throw new ArgumentOutOfRangeException("key", "Array lookup index is out of bounds.");
                        }
                        rows[row] = checked(start + (int)index);
                    }
                }
                else
                {
                    var children = ChildrenOf((MapArray)parent);
                    values = children.Values;
                    var keys = (BinaryArray)children.Keys;
                    var sourceKeys = plan.KeyColumn >= 0 ? (BinaryArray)batch.Column(plan.KeyColumn) : null;
                    for (int row = 0; row < rows.Length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        rows[row] = -1;
                        if (parent.IsNull(row) || sourceKeys?.IsNull(row) == true) continue;
                        ReadOnlySpan<byte> key = sourceKeys is null ? plan.LiteralKey : sourceKeys.GetBytes(row);
                        int end = offsets[row + 1];
                        for (int entry = offsets[row]; entry < end; entry++)
                        {
                            if ((entry & 1023) == 0) token.ThrowIfCancellationRequested();
                            if (!keys.IsValid(entry) || !keys.GetBytes(entry).SequenceEqual(key)) continue;
                            rows[row] = entry;
                            break;
                        }
                    }
                }
                return ArrowValues.Gather(values, rows, token);
            }
            finally
            {
                ArrayPool<int>.Shared.Return(rowBuffer);
            }
        };
    }
}
