using System.Numerics;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class FilterKernel
{
    private static EvaluateMask? MembershipMask(JsonElement node, Schema schema)
    {
        if (IntegralPredicate.Bind(node, schema) is not { } term) return null;
        int index = term.Column;
        if (term.Values is null && schema[index].DataType is Date32Type)
        {
            int min = (int)term.Lower, max = (int)term.Upper;
            var low = new Vector<int>(min);
            var high = new Vector<int>(max);
            return (batch, start, length) => CompareDateRange((Date32Array)batch.Column(index), start, length,
                min, max, low, high);
        }

        var set = term.Values?.ToHashSet();
        return (batch, start, length) =>
        {
            var array = batch.Column(index);
            ulong valid = Validity(array, start, length);
            if (valid == 0) return default;
            ulong hits = array switch
            {
                Int32Array ints => Match<int>(ints.Values.Slice(start, length)),
                Int64Array longs => Match<long>(longs.Values.Slice(start, length)),
                Date32Array dates => Match<int>(dates.Values.Slice(start, length)),
                _ => throw new InvalidOperationException("Unexpected integral predicate input.")
            };
            return new(hits & valid, term.HasNull ? 0 : ~hits & valid);
        };

        ulong Match<T>(ReadOnlySpan<T> values) where T : unmanaged, IBinaryInteger<T>
        {
            ulong hits = 0;
            for (int i = 0; i < values.Length; i++)
            {
                long value = long.CreateChecked(values[i]);
                if (value >= term.Lower && value <= term.Upper && (set is null || set.Contains(value))) hits |= 1UL << i;
            }
            return hits;
        }
    }
}
