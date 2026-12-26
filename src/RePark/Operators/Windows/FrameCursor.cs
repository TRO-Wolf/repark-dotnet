using System.Numerics;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // Both endpoints advance monotonically in the sorted partition. Each row
    // enters and leaves once, including when a frame is empty between peers.
    private sealed class FrameCursor(List<object?[]> rows, SortKey[] order, FrameSpec spec, CancellationToken token)
    {
        private readonly Metric metric = spec.Metric;
        private readonly int[] extrema = spec.Metric.Kind is AggregateKind.Min or AggregateKind.Max
            ? new int[rows.Count] : [];
        private int head, tail, start, end, count, nan, positive, negative;
        private BigInteger total;

        internal object? Next(int row)
        {
            int lower = Boundary(row, spec.Lower, start, false);
            int upper = Boundary(row, spec.Upper, end, true);
            while (start < lower)
            {
                if ((start & 1023) == 0) token.ThrowIfCancellationRequested();
                if (start < end) Change(start, -1);
                start++;
            }
            end = Math.Max(start, end);
            while (end < upper)
            {
                if ((end & 1023) == 0) token.ThrowIfCancellationRequested();
                Change(end++, 1);
            }
            if (metric.Kind == AggregateKind.Count) return (long)count;
            if (count == 0) return null;
            if (extrema.Length > 0) return rows[extrema[head]][metric.Input];
            bool average = metric.Kind == AggregateKind.Avg;
            if (metric.DecimalInput is { } input)
            {
                var output = (Decimal128Type)metric.Output.DataType;
                return average ? DecimalMath.FinishAverage(total, input, output, count)
                    : DecimalMath.Finish(total, input.Scale, output, 1);
            }
            if (metric.Output.DataType is Int64Type) return checked((long)total);
            if (nan != 0 || positive != 0 && negative != 0) return double.NaN;
            if (positive != 0) return double.PositiveInfinity;
            if (negative != 0) return double.NegativeInfinity;
            // Integral inputs contribute at unit scale. Binary64 values are stored
            // as exact multiples of 2^-1074, so a departing outlier loses no bits.
            if (!binary) return (double)total / count;
            return RoundedBinary(total, average ? count : 1);
        }

        private bool binary;

        private static double RoundedBinary(BigInteger sum, int divisor)
        {
            var magnitude = BigInteger.Abs(sum);
            int shift = Math.Max(0, (int)(magnitude / divisor).GetBitLength() - 53);
            var denominator = (BigInteger)divisor << shift;
            var bits = BigInteger.DivRem(magnitude, denominator, out var rest);
            int comparison = (rest << 1).CompareTo(denominator);
            if (comparison > 0 || comparison == 0 && !bits.IsEven) bits++;
            return Math.ScaleB((double)bits * sum.Sign, shift - 1074);
        }

        private void Change(int row, int direction)
        {
            if (metric.Input < 0) { count += direction; return; }
            object? value = rows[row][metric.Input];
            if (value is null) return;
            count += direction;
            if (metric.Kind == AggregateKind.Count) return;
            if (extrema.Length > 0)
            {
                if (direction < 0)
                {
                    if (head < tail && extrema[head] == row) head++;
                    return;
                }
                while (tail > head)
                {
                    int cmp = ArrowValues.Compare(value, rows[extrema[tail - 1]][metric.Input]!);
                    if (metric.Kind == AggregateKind.Min ? cmp > 0 : cmp < 0) break;
                    tail--;
                }
                extrema[tail++] = row;
                return;
            }
            if (value is double or float)
            {
                double number = value is float single ? single : (double)value;
                binary = true;
                if (double.IsNaN(number)) nan += direction;
                else if (double.IsPositiveInfinity(number)) positive += direction;
                else if (double.IsNegativeInfinity(number)) negative += direction;
                else
                {
                    ulong bits = BitConverter.DoubleToUInt64Bits(number);
                    int exponent = (int)(bits >> 52) & 2047;
                    ulong mantissa = bits & ((1UL << 52) - 1);
                    if (exponent != 0) mantissa |= 1UL << 52;
                    var term = (BigInteger)mantissa << Math.Max(0, exponent - 1);
                    total += (bits >> 63 == 0 ? direction : -direction) * term;
                }
            }
            else total += direction * (value is Int128 coefficient ? (BigInteger)coefficient : Convert.ToInt64(value));
        }

        private int Boundary(int row, long bound, int position, bool after)
        {
            if (bound == long.MinValue) return 0;
            if (bound == long.MaxValue) return rows.Count;
            if (!spec.Range)
                return (int)Int128.Clamp((Int128)row + bound + (after ? 1 : 0), 0, rows.Count);
            while (position < rows.Count)
            {
                if ((position & 1023) == 0) token.ThrowIfCancellationRequested();
                int cmp = CompareBoundary(rows[position], rows[row], bound);
                if (cmp > 0 || !after && cmp == 0) break;
                position++;
            }
            return position;
        }

        private int CompareBoundary(object?[] candidate, object?[] current, long bound)
        {
            foreach (var key in order)
            {
                object? a = candidate[key.Column], b = current[key.Column];
                if (a is null || b is null)
                {
                    if (a is null && b is null) continue;
                    return (a is null) == (key.NullsFirst ?? !key.Descending) ? -1 : 1;
                }
                if (bound != 0)
                {
                    Int128 difference = (Int128)Convert.ToInt64(a) - Convert.ToInt64(b);
                    return (key.Descending ? -difference : difference).CompareTo((Int128)bound);
                }
                int comparison = ArrowValues.Compare(a, b);
                if (comparison != 0) return key.Descending ? -comparison : comparison;
            }
            return 0;
        }
    }
}
