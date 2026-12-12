using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace QEngine;

// A page range describes the copied values before filtering. The proof is
// usable only for a complete non-null page, regardless of the next predicate.
internal readonly record struct IntegerRange(long Min, long Max)
{
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    internal static IntegerRange Of<T>(ReadOnlySpan<T> values, CancellationToken token)
        where T : unmanaged, IBinaryInteger<T>
    {
        T min = values[0], max = values[0];
        for (int i = 1; i < values.Length; i++)
        {
            if ((i & 8191) == 0) token.ThrowIfCancellationRequested();
            min = T.Min(min, values[i]);
            max = T.Max(max, values[i]);
        }
        return new(long.CreateChecked(min), long.CreateChecked(max));
    }
}

internal sealed class IntegerPageBatch(Schema schema, List<IArrowArray> columns, int length, IntegerRange[] ranges)
    : RecordBatch(schema, columns, length)
{
    internal ReadOnlySpan<IntegerRange> Ranges => ranges;
}
