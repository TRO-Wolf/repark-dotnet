using System.Buffers.Binary;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private enum AggregateKind
    {
        Count, CountDistinct, Sum, Avg, Min, Max, MinBy, MaxBy,
        StddevSamp, StddevPop, VarSamp, VarPop, First, Last,
        CollectList, CollectSet, ApproxCountDistinct, Median
    }
    private sealed record Metric(AggregateKind Kind, int Input, int Order, Field Output, Decimal128Type? DecimalInput);

    private sealed class ArrowScalarEqualityComparer : IEqualityComparer<object>
    {
        internal static readonly ArrowScalarEqualityComparer Instance = new();
        public new bool Equals(object? x, object? y) => ArrowValues.ValueEquals(x, y);
        public int GetHashCode(object obj) => ArrowValues.ValueHashCode(obj);
    }

    private sealed class CollectionState(bool distinct)
    {
        internal readonly List<object?> Items = [];
        internal readonly HashSet<object>? Seen = distinct ? new(ArrowScalarEqualityComparer.Instance) : null;
    }

    private sealed class DistinctCountState
    {
        internal readonly HashSet<object> Seen = new(ArrowScalarEqualityComparer.Instance);
    }

    private sealed class MedianState
    {
        internal readonly List<double> Values = [];
    }

    private static Metric BindMetric(JsonElement metric, Schema input, int index, int order, bool grouped = false,
        bool allowDistinct = false)
    {
        string name = RequiredText(metric.GetProperty("name"));
        string function = RequiredText(metric.GetProperty("fn"));
        if (function == "count_distinct" && !allowDistinct)
            throw new ArgumentException("count_distinct is supported only by ordinary aggregates.");
        // COUNT partials are non-null and every final group has at least one
        // input. Merge by checked Int64 addition while retaining COUNT's schema.
        bool mergeCount = function == "merge_count";
        if (mergeCount && (!grouped || index < 0 || input[index].IsNullable || input[index].DataType is not Int64Type))
            throw new ArgumentException("merge_count requires grouped, non-null Int64 partial counts.");
        var kind = function switch
        {
            "count" => AggregateKind.Count,
            "count_distinct" => AggregateKind.CountDistinct,
            "sum" or "merge_count" => AggregateKind.Sum,
            "avg" => AggregateKind.Avg,
            "min" => AggregateKind.Min,
            "max" => AggregateKind.Max,
            "min_by" => AggregateKind.MinBy,
            "max_by" => AggregateKind.MaxBy,
            "stddev" or "stddev_samp" or "std" => AggregateKind.StddevSamp,
            "stddev_pop" => AggregateKind.StddevPop,
            "variance" or "var_samp" or "var" => AggregateKind.VarSamp,
            "var_pop" => AggregateKind.VarPop,
            "first" => AggregateKind.First,
            "last" => AggregateKind.Last,
            "collect_list" => AggregateKind.CollectList,
            "collect_set" => AggregateKind.CollectSet,
            "approx_count_distinct" => AggregateKind.ApproxCountDistinct,
            "median" => AggregateKind.Median,
            var fn => throw new ArgumentException($"Unknown aggregate '{fn}'.")
        };
        if (index < 0 && kind != AggregateKind.Count)
            throw new ArgumentException($"Aggregate '{kind}' requires an input column.");
        bool ordered = kind is AggregateKind.MinBy or AggregateKind.MaxBy;
        if (ordered != (order >= 0))
            throw new ArgumentException(ordered ? $"Aggregate '{kind}' requires an order argument."
                : $"Aggregate '{kind}' does not accept an order argument.");
        var inputType = index >= 0 ? input[index].DataType : null;
        if (inputType is not null && !ArrowValues.IsKeySupported(inputType) && kind is not (AggregateKind.Count or AggregateKind.CollectList) ||
            order >= 0 && !ArrowValues.IsKeySupported(input[order].DataType))
            throw new NotSupportedException("List/map aggregate operations are not supported.");
        if (kind is AggregateKind.Avg or AggregateKind.Sum or AggregateKind.StddevSamp or AggregateKind.StddevPop
            or AggregateKind.VarSamp or AggregateKind.VarPop or AggregateKind.Median &&
            inputType is not (Int32Type or Int64Type or FloatType or DoubleType or Decimal128Type))
            throw new ArgumentException($"{kind} requires a numeric column.");
        IArrowType outputType = kind switch
        {
            AggregateKind.Count or AggregateKind.CountDistinct or AggregateKind.ApproxCountDistinct => Int64Type.Default,
            AggregateKind.Sum when inputType is Decimal128Type d => new Decimal128Type(Math.Min(38, d.Precision + 10), d.Scale),
            AggregateKind.Avg when inputType is Decimal128Type d => new Decimal128Type(Math.Min(38, d.Precision + 4), Math.Min(38, d.Scale + 4)),
            AggregateKind.Avg or AggregateKind.StddevSamp or AggregateKind.StddevPop
                or AggregateKind.VarSamp or AggregateKind.VarPop or AggregateKind.Median => DoubleType.Default,
            AggregateKind.Sum when inputType is FloatType or DoubleType => DoubleType.Default,
            AggregateKind.Sum => Int64Type.Default,
            AggregateKind.CollectList or AggregateKind.CollectSet => new ListType(new Field("element", inputType!, false)),
            _ => inputType!
        };
        return new Metric(kind, index, order, new Field(name, outputType,
            kind is not (AggregateKind.Count or AggregateKind.CountDistinct or AggregateKind.ApproxCountDistinct
                or AggregateKind.CollectList or AggregateKind.CollectSet) && !mergeCount), inputType as Decimal128Type);
    }

    private struct Accumulator
    {
        public const int DecimalRetainedBytes = 24;
        private long count;
        public readonly long Count => count;
        [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Explicit)]
        private struct NumericSum
        {
            [System.Runtime.InteropServices.FieldOffset(0)] internal long Integer;
            [System.Runtime.InteropServices.FieldOffset(8)] internal double Floating;
            [System.Runtime.InteropServices.FieldOffset(0)] internal Int128 Decimal;
            [System.Runtime.InteropServices.FieldOffset(0)] internal double Mean;
            [System.Runtime.InteropServices.FieldOffset(8)] internal double M2;
        }
        private NumericSum numericSum;
        private long integerSum { readonly get => numericSum.Integer; set => numericSum.Integer = value; }
        private double floatingSum { readonly get => numericSum.Floating; set => numericSum.Floating = value; }
        private double welfordMean { readonly get => numericSum.Mean; set => numericSum.Mean = value; }
        private double welfordM2 { readonly get => numericSum.M2; set => numericSum.M2 = value; }
        private object? extreme;
        private object? orderExtreme;

        // A global aggregate can process one contiguous input column at a time.
        public void AddBatch(Metric metric, RecordBatch batch, CancellationToken ct, ResourceAccount memory)
        {
            ct.ThrowIfCancellationRequested();
            if (metric.Kind == AggregateKind.Count)
            {
                long present = metric.Input < 0 ? batch.Length : batch.Length - batch.Column(metric.Input).NullCount;
                count = checked(count + present);
                return;
            }

            if (metric.Kind is AggregateKind.Sum or AggregateKind.Avg)
            {
                var array = batch.Column(metric.Input);
                count = checked(count + (batch.Length - array.NullCount));
                switch (array)
                {
                    case Decimal128Array decimals:
                        AddDecimals(decimals, 0, decimals.Length, ct, memory);
                        break;
                    case Int32Array ints when metric.Kind == AggregateKind.Sum:
                        integerSum = IntegerReduction.Sum(ints, 0, ints.Length, integerSum, ct);
                        break;
                    case Int64Array longs when metric.Kind == AggregateKind.Sum:
                        integerSum = IntegerReduction.Sum(longs, 0, longs.Length, integerSum, ct);
                        break;
                    case Int32Array ints:
                        floatingSum = IntegerReduction.Sum(ints, 0, ints.Length, floatingSum, ct);
                        break;
                    case Int64Array longs:
                        floatingSum = IntegerReduction.Sum(longs, 0, longs.Length, floatingSum, ct);
                        break;
                    case FloatArray floats:
                        floatingSum = SumValues(floats, floatingSum, ct);
                        break;
                    case DoubleArray doubles:
                        floatingSum = SumValues(doubles, floatingSum, ct);
                        break;
                    default:
                        throw new InvalidOperationException("Expected a numeric aggregate input.");
                }
                return;
            }

            for (int row = 0; row < batch.Length; row++)
            {
                if ((row & 1023) == 0)
                    ct.ThrowIfCancellationRequested();
                Add(metric, batch, row, memory);
            }
        }

        // Continue from the previous batch's accumulator so overflow and floating
        // point rounding occur at the same position as in the scalar implementation.
        private static TSum SumValues<T, TSum>(PrimitiveArray<T> input, TSum sum, CancellationToken ct)
            where T : struct, INumber<T>
            where TSum : struct, INumber<TSum>
            => SumValues(input, 0, input.Length, sum, ct);

        private static TSum SumValues<T, TSum>(PrimitiveArray<T> input, int start, int end, TSum sum, CancellationToken ct)
            where T : struct, INumber<T>
            where TSum : struct, INumber<TSum>
        {
            int nulls = input.NullCount;
            if (nulls == input.Length)
                return sum;
            var values = input.Values;
            var validity = input.NullBitmapBuffer.Span;
            while (start < end)
            {
                ct.ThrowIfCancellationRequested();
                int chunkEnd = start + Math.Min(4096, end - start);
                if (nulls == 0)
                {
                    foreach (var value in values[start..chunkEnd])
                        sum = checked(sum + TSum.CreateChecked(value));
                }
                else
                {
                    for (int i = start; i < chunkEnd; i++)
                        if (BitUtility.GetBit(validity, input.Offset + i))
                            sum = checked(sum + TSum.CreateChecked(values[i]));
                }
                start = chunkEnd;
            }
            return sum;
        }

        // A contiguous run belongs to the same group. Visit each argument's
        // Arrow buffer once, comparing/summing primitive values without boxing
        // each row. Decimal reductions retain an immutable high limb only when
        // the exact total no longer fits the accumulator's inline Int128.
        public void AddRange(Metric metric, RecordBatch batch, int start, int end, CancellationToken ct, ResourceAccount memory)
        {
            ct.ThrowIfCancellationRequested();
            if (metric.Kind == AggregateKind.Count)
            {
                count = checked(count + (metric.Input < 0 ? end - start : CountPresent(batch.Column(metric.Input), start, end, ct)));
                return;
            }
            var payload = batch.Column(metric.Input);
            if (metric.Kind is AggregateKind.Sum or AggregateKind.Avg)
            {
                count = checked(count + CountPresent(payload, start, end, ct));
                switch (payload)
                {
                    case Decimal128Array decimals:
                        AddDecimals(decimals, start, end, ct, memory);
                        break;
                    case Int32Array ints when metric.Kind == AggregateKind.Sum:
                        integerSum = IntegerReduction.Sum(ints, start, end, integerSum, ct);
                        break;
                    case Int64Array longs when metric.Kind == AggregateKind.Sum:
                        integerSum = IntegerReduction.Sum(longs, start, end, integerSum, ct);
                        break;
                    case Int32Array ints:
                        floatingSum = IntegerReduction.Sum(ints, start, end, floatingSum, ct);
                        break;
                    case Int64Array longs:
                        floatingSum = IntegerReduction.Sum(longs, start, end, floatingSum, ct);
                        break;
                    case FloatArray floats:
                        floatingSum = SumValues(floats, start, end, floatingSum, ct);
                        break;
                    case DoubleArray doubles:
                        floatingSum = SumValues(doubles, start, end, floatingSum, ct);
                        break;
                    default:
                        throw new InvalidOperationException("Expected a numeric aggregate input.");
                }
                return;
            }

            if (metric.Kind is AggregateKind.Min or AggregateKind.Max ||
                metric.Order >= 0 && payload is not StringArray)
            {
                bool ordered = metric.Order >= 0;
                var current = ordered ? orderExtreme : extreme;
                var order = ordered ? batch.Column(metric.Order) : payload;
                bool min = metric.Kind is AggregateKind.Min or AggregateKind.MinBy;
                // -1 means no improvement; -2 means fall back to the scalar path.
                int winner = order switch
                {
                    Int32Array a => ExtremeIndex(a, current, min, start, end, ct),
                    Int64Array a => ExtremeIndex(a, current, min, start, end, ct),
                    Date32Array a => ExtremeIndex(a, current, min, start, end, ct),
                    TimestampArray a => ExtremeIndex(a, current, min, start, end, ct),
                    FloatArray a => ExtremeIndex(a, current, min, start, end, ct),
                    DoubleArray a => ExtremeIndex(a, current, min, start, end, ct),
                    _ => -2
                };
                if (winner >= 0)
                {
                    if (ordered) SetOrdered(metric, batch, winner, order, memory);
                    else
                    {
                        SetExtreme(ArrowValues.Get(payload, winner)!, memory);
                        count = 1; // min/max only need to remember presence
                    }
                }
                if (winner != -2) return;
            }

            for (int row = start; row < end; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                Add(metric, batch, row, memory);
            }
        }

        internal static int CountPresent(IArrowArray input, int start, int end, CancellationToken ct)
        {
            int nulls = input.NullCount;
            if (nulls == 0) return end - start;
            if (nulls == input.Length) return 0;
            if (start == 0 && end == input.Length) return end - nulls;
            if (input is Int32Array or Int64Array or Decimal128Array)
                return IntegerReduction.CountPresent(input.Data.Buffers[0].Span, input.Offset + start, input.Offset + end, ct);
            int present = 0;
            for (int row = start; row < end; row++)
            {
                if ((row & 4095) == 0) ct.ThrowIfCancellationRequested();
                if (input.IsValid(row)) present++;
            }
            return present;
        }

        private static int ExtremeIndex<T>(PrimitiveArray<T> input, object? current, bool min, int start, int end,
            CancellationToken ct) where T : struct, IComparable<T>, IEquatable<T>
        {
            int nulls = input.NullCount;
            if (nulls == input.Length) return -1;
            var values = input.Values;
            var validity = input.NullBitmapBuffer.Span;
            T best = current is T value ? value : default;
            bool found = current is not null;
            int winner = -1;
            while (start < end)
            {
                ct.ThrowIfCancellationRequested();
                int chunkEnd = start + Math.Min(4096, end - start);
                for (int row = start; row < chunkEnd; row++)
                {
                    if (nulls != 0 && !BitUtility.GetBit(validity, input.Offset + row)) continue;
                    var candidate = values[row];
                    if (found)
                    {
                        int cmp = typeof(T) == typeof(double)
                            ? ArrowValues.CompareDouble(Unsafe.As<T, double>(ref candidate), Unsafe.As<T, double>(ref best))
                            : typeof(T) == typeof(float)
                                ? ArrowValues.CompareDouble(Unsafe.As<T, float>(ref candidate), Unsafe.As<T, float>(ref best))
                                : candidate.CompareTo(best);
                        if (min ? cmp >= 0 : cmp <= 0) continue;
                    }
                    best = candidate;
                    found = true;
                    winner = row;
                }
                start = chunkEnd;
            }
            return winner;
        }

        public void Add(Metric metric, RecordBatch batch, int row, ResourceAccount memory)
        {
            if (metric.Order >= 0)
            {
                AddOrdered(metric, batch, row, memory);
                return;
            }
            if (metric.Kind == AggregateKind.Count)
            {
                if (metric.Input < 0 || batch.Column(metric.Input).IsValid(row))
                    count = checked(count + 1);
                return;
            }

            // Decimal SUM/AVG use their contiguous coefficient buffer directly;
            // avoid boxing a coefficient or allocating a BigInteger per row.
            if (metric.Kind is AggregateKind.Sum or AggregateKind.Avg &&
                batch.Column(metric.Input) is Decimal128Array decimals)
            {
                if (decimals.NullCount == 0 || decimals.IsValid(row))
                {
                    count = checked(count + 1);
                    Int128 coefficient = BinaryPrimitives.ReadInt128LittleEndian(
                        decimals.Data.Buffers[1].Span.Slice((decimals.Offset + row) * 16, 16));
                    AddDecimal(coefficient, memory);
                }
                return;
            }

            var value = StructColumns.ReadPayload(batch.Column(metric.Input), row);
            if (value is null)
                return;
            count = checked(count + 1);
            switch (metric.Kind)
            {
                case AggregateKind.Avg:
                    floatingSum += Convert.ToDouble(value);
                    break;
                case AggregateKind.Sum when value is double d:
                    floatingSum += d;
                    break;
                case AggregateKind.Sum when value is float f:
                    floatingSum += f;
                    break;
                case AggregateKind.Sum:
                    integerSum = checked(integerSum + Convert.ToInt64(value));
                    break;
                case AggregateKind.Min:
                    if (extreme is null || ArrowValues.Compare(value, extreme) < 0)
                        SetExtreme(value, memory);
                    break;
                case AggregateKind.Max:
                    if (extreme is null || ArrowValues.Compare(value, extreme) > 0)
                        SetExtreme(value, memory);
                    break;
                case AggregateKind.First:
                    if (count == 1) SetExtreme(value, memory);
                    break;
                case AggregateKind.Last:
                    SetExtreme(value, memory);
                    break;
                case AggregateKind.CollectList:
                case AggregateKind.CollectSet:
                {
                    bool distinct = metric.Kind == AggregateKind.CollectSet;
                    if (extreme is not CollectionState state)
                    {
                        memory.Reserve(distinct ? 128L : 64L);
                        state = new CollectionState(distinct);
                        extreme = state;
                    }
                    if (distinct && !state.Seen!.Add(value)) break;
                    QueryResources.Current.ReserveCollectionItem(distinct ? "collect_set" : "collect_list");
                    memory.Reserve(RetainedSize.Scalar(value) + (distinct ? 40L : 8L));
                    state.Items.Add(value);
                    break;
                }
                case AggregateKind.ApproxCountDistinct:
                {
                    if (extreme is not DistinctCountState state)
                    {
                        memory.Reserve(96L);
                        state = new DistinctCountState();
                        extreme = state;
                    }
                    if (state.Seen.Add(value))
                    {
                        QueryResources.Current.ReserveCollectionItem("approx_count_distinct");
                        memory.Reserve(RetainedSize.Scalar(value) + 40L);
                    }
                    break;
                }
                case AggregateKind.Median:
                {
                    if (extreme is not MedianState state)
                    {
                        memory.Reserve(64L);
                        state = new MedianState();
                        extreme = state;
                    }
                    QueryResources.Current.ReserveCollectionItem("median");
                    memory.Reserve(8L);
                    double m = value is Int128 mCoeff
                        ? (double)mCoeff / Math.Pow(10, metric.DecimalInput!.Scale)
                        : Convert.ToDouble(value);
                    state.Values.Add(m);
                    break;
                }
                case AggregateKind.StddevSamp:
                case AggregateKind.StddevPop:
                case AggregateKind.VarSamp:
                case AggregateKind.VarPop:
                    double x = value is Int128 coeff
                        ? (double)coeff / Math.Pow(10, metric.DecimalInput!.Scale)
                        : Convert.ToDouble(value);
                    double delta = x - welfordMean;
                    welfordMean += delta / count;
                    welfordM2 += delta * (x - welfordMean);
                    break;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void AddPresent(ReadOnlySpan<byte> coefficients, int row, ResourceAccount memory)
        {
            count = checked(count + 1);
            if (!coefficients.IsEmpty)
                AddDecimal(BinaryPrimitives.ReadInt128LittleEndian(coefficients.Slice(row * 16, 16)), memory);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void AddPresentCount() => count = checked(count + 1);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void AddPresentValue(Int128 value, ResourceAccount memory)
        {
            count = checked(count + 1);
            AddDecimal(value, memory);
        }

        private void AddOrdered(Metric metric, RecordBatch batch, int row, ResourceAccount memory)
        {
            var order = batch.Column(metric.Order);
            if (order.IsNull(row)) return;
            // Compare first, without materializing the payload or boxing a losing
            // primitive order value. Strict improvement keeps the first tie,
            // including when the winning payload itself is null.
            if (orderExtreme is not null)
            {
                int cmp = order switch
                {
                    Int32Array a => a.Values[row].CompareTo((int)orderExtreme),
                    Int64Array a => a.Values[row].CompareTo((long)orderExtreme),
                    Date32Array a => a.Values[row].CompareTo((int)orderExtreme),
                    TimestampArray a => a.Values[row].CompareTo((long)orderExtreme),
                    FloatArray a => ArrowValues.CompareDouble(a.Values[row], (float)orderExtreme),
                    DoubleArray a => ArrowValues.CompareDouble(a.Values[row], (double)orderExtreme),
                    BooleanArray a => a.GetValue(row)!.Value.CompareTo((bool)orderExtreme),
                    Decimal128Array a => DecimalMath.Read(a, row)!.Value.CompareTo((Int128)orderExtreme),
                    _ => ArrowValues.Compare(StructColumns.ReadPayload(order, row)!, orderExtreme)
                };
                if (metric.Kind == AggregateKind.MinBy ? cmp >= 0 : cmp <= 0) return;
            }
            SetOrdered(metric, batch, row, order, memory);
        }

        private void SetOrdered(Metric metric, RecordBatch batch, int row, IArrowArray order, ResourceAccount memory)
        {
            var next = StructColumns.ReadPayload(order, row)!;
            bool same = metric.Input == metric.Order;
            var payload = same ? next : StructColumns.ReadPayload(batch.Column(metric.Input), row);
            memory.Replace(RetainedSize.Scalar(orderExtreme) + (same ? 0 : RetainedSize.Scalar(extreme)),
                RetainedSize.Scalar(next) + (same ? 0 : RetainedSize.Scalar(payload)));
            orderExtreme = next;
            extreme = payload;
            count = 1;
        }

        private void SetExtreme(object value, ResourceAccount memory)
        {
            memory.Replace(RetainedSize.Scalar(extreme), RetainedSize.Scalar(value));
            extreme = value;
        }

        // SUM/AVG do not use the primitive numeric fields concurrently. Store
        // the low 128 bits there without enlarging every accumulator, including
        // those for nondecimal metrics. The explicit union avoids ever loading
        // a decimal coefficient's bits through a floating-point register.
        private readonly DecimalReduction.Total DecimalTotal()
        {
            Int128 low = numericSum.Decimal;
            return new DecimalReduction.Total(low, extreme is long high ? high : low < 0 ? -1 : 0);
        }

        private void SetDecimalTotal(DecimalReduction.Total total, ResourceAccount memory)
        {
            if (total.IsInt128)
            {
                if (extreme is not null)
                {
                    memory.Release(DecimalRetainedBytes);
                    extreme = null;
                }
            }
            else if (extreme is not long high || high != total.High)
            {
                if (extreme is null) memory.Reserve(DecimalRetainedBytes);
                extreme = total.High;
            }
            numericSum.Decimal = total.Low;
        }

        private void AddDecimals(Decimal128Array input, int start, int end, CancellationToken ct, ResourceAccount memory)
        {
            var current = DecimalTotal();
            // A selective input can produce only a handful of rows per
            // batch. Keep these on the precompiled scalar path. Commit the
            // widened total once, just like the block reducer.
            if (end - start <= 8)
            {
                ct.ThrowIfCancellationRequested();
                for (int row = start; row < end; row++)
                    if (DecimalMath.Read(input, row) is { } value) current.Add(value);
            }
            else current = DecimalReduction.Sum(input, start, end, current.Low, current.High, ct);
            SetDecimalTotal(current, memory);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void AddDecimal(Int128 coefficient, ResourceAccount memory)
        {
            // Almost every analytical group stays inside the inline total.
            // Check signed overflow before constructing or inspecting the
            // widened total; cancellation after a wide prefix still uses the
            // exact 192-bit representation below.
            if (extreme is null)
            {
                Int128 previous = numericSum.Decimal;
                Int128 next = unchecked(previous + coefficient);
                if (((previous ^ next) & (coefficient ^ next)) >= 0)
                {
                    numericSum.Decimal = next;
                    return;
                }
            }
            var total = DecimalTotal();
            total.Add(coefficient);
            SetDecimalTotal(total, memory);
        }

        public readonly long IntegerBasis => integerSum;
        public readonly double AverageBasis => floatingSum;

        public void AddIntegerMetrics(Metric metric, IntegerAggregateResult result, bool narrow, ResourceAccount memory)
        {
            if (metric.Kind is AggregateKind.Count or AggregateKind.Sum or AggregateKind.Avg)
                count = checked(count + result.Count);
            switch (metric.Kind)
            {
                case AggregateKind.Sum: integerSum = result.Sum; break;
                case AggregateKind.Avg: floatingSum = result.Average; break;
                case AggregateKind.Min:
                case AggregateKind.Max:
                    if (result.Count == 0) break;
                    long next = metric.Kind == AggregateKind.Min ? result.Minimum : result.Maximum;
                    if (extreme is null || (metric.Kind == AggregateKind.Min
                        ? next < Convert.ToInt64(extreme) : next > Convert.ToInt64(extreme)))
                        SetExtreme(narrow ? (object)(int)next : next, memory);
                    count = 1;
                    break;
            }
        }

        public readonly DecimalReduction.Total SelectedDecimalBasis() => DecimalTotal();

        public void AddSelectedCount(int present) => count = checked(count + present);

        public void AddSelectedDecimal(SelectedDecimal selected, ResourceAccount memory)
        {
            count = checked(count + selected.Count);
            SetDecimalTotal(selected.Total, memory);
        }

        public void AddDecimalReduction(DecimalReduction.Total increment, int present, ResourceAccount memory)
        {
            count = checked(count + present);
            var total = DecimalTotal();
            total.Add(increment);
            SetDecimalTotal(total, memory);
        }

        public readonly long RetainedBytes(Metric metric) => RetainedSize.Scalar(extreme) +
            (metric.Order >= 0 && metric.Order != metric.Input ? RetainedSize.Scalar(orderExtreme) : 0);

        public readonly long CollectionItemCount() => extreme switch
        {
            CollectionState s => s.Items.Count,
            DistinctCountState s => s.Seen.Count,
            MedianState s => s.Values.Count,
            _ => 0
        };

        public readonly object? Finish(Metric metric) => metric.Kind switch
        {
            AggregateKind.Count => count,
            AggregateKind.ApproxCountDistinct => extreme is DistinctCountState dcs ? (long)dcs.Seen.Count : 0L,
            AggregateKind.CollectList or AggregateKind.CollectSet => extreme is CollectionState cs
                ? cs.Items.ToArray()
                : System.Array.Empty<object?>(),
            _ when count == 0 => null,
            AggregateKind.Median => FinishMedian((MedianState)extreme!),
            AggregateKind.Avg when metric.DecimalInput is { } d =>
                DecimalMath.FinishAverage(DecimalTotal().ToBigInteger(), d, (Decimal128Type)metric.Output.DataType, count),
            AggregateKind.Sum when metric.DecimalInput is { } d =>
                FinishDecimalSum(d, (Decimal128Type)metric.Output.DataType),
            AggregateKind.Avg => floatingSum / count,
            AggregateKind.Sum when metric.Output.DataType.TypeId == ArrowTypeId.Double => floatingSum,
            AggregateKind.Sum => integerSum,
            AggregateKind.VarPop => welfordM2 / count,
            AggregateKind.StddevPop => Math.Sqrt(Math.Max(0.0, welfordM2 / count)),
            AggregateKind.VarSamp => count < 2 ? null : welfordM2 / (count - 1),
            AggregateKind.StddevSamp => count < 2 ? null : Math.Sqrt(Math.Max(0.0, welfordM2 / (count - 1))),
            _ => extreme
        };

        private static double FinishMedian(MedianState state)
        {
            var values = state.Values;
            values.Sort(ArrowValues.CompareDouble);
            int n = values.Count;
            int mid = n / 2;
            return (n & 1) == 1 ? values[mid] : 0.5 * (values[mid - 1] + values[mid]);
        }

        public readonly void AppendDecimalSum(Metric metric, Decimal128Array.Builder output)
        {
            if (count == 0) output.AppendNull();
            else DecimalMath.Append(output, FinishDecimalSum(metric.DecimalInput!, (Decimal128Type)metric.Output.DataType));
        }

        private readonly Int128 FinishDecimalSum(Decimal128Type input, Decimal128Type output) =>
            DecimalTotal().FinishSum(input, output);
    }

    internal static Relation Aggregate(JsonElement node, Relation input, EngineOptions options) =>
        Aggregate(node, input, options, null);

    internal static Relation Aggregate(JsonElement node, Relation input, EngineOptions options,
        Func<Relation, string, Relation>? stage)
    {
        var keys = KeyColumns(input.Schema, node.GetProperty("keys"));
        var definitions = node.GetProperty("metrics").EnumerateArray().ToArray();
        var indexes = new int[definitions.Length];
        var orders = new int[definitions.Length];
        List<(JsonElement Node, ScalarExpression Value)> arguments = [];
        for (int i = 0; i < definitions.Length; i++)
        {
            var metric = definitions[i];
            string fn = RequiredText(metric.GetProperty("fn"));
            if (fn == "count_distinct" &&
                (metric.TryGetProperty("expr", out _) || metric.TryGetProperty("orderExpr", out _)))
                throw new ArgumentException("count_distinct requires one named input column.");
            bool allowStructInput = fn is "collect_list" or "collect_set" or "count" or "min" or "max"
                or "min_by" or "max_by" or "first" or "last" or "approx_count_distinct";
            indexes[i] = BindArgument(metric, "column", "expr", allowStruct: allowStructInput);
            orders[i] = BindArgument(metric, "orderBy", "orderExpr", allowStruct: fn is "min_by" or "max_by");
        }
        if (arguments.Count != 0)
        {
            input = QueryEngine.ProjectAggregateArguments(input, arguments, options.BatchDecimalExpressions);
            if (stage is not null) input = stage(input, "aggregateArguments");
        }
        var metrics = definitions.Select((m, i) => BindMetric(m, input.Schema, indexes[i], orders[i], keys.Length != 0,
            allowDistinct: true)).ToArray();
        // Fuse only a direct left join followed by COUNT(right payload).
        // Expressions, projections, COUNT(*) and counts of left fields
        // still need their ordinary row semantics.
        if (input.LeftCount is { } join && arguments.Count == 0 && keys is [var key] && key == join.LeftKey &&
            metrics is [{ Kind: AggregateKind.Count, Order: < 0 } count] && count.Input == join.Left.Schema.FieldsList.Count &&
            node.TryGetProperty("input", out var source) && source.GetProperty("op").GetString() == "join")
        {
            var output = OutputSchema([input.Schema[key], count.Output]);
            return options.SpillDirectory is null
                ? CountLeftMatches(join, metrics, output, options)
                : BoundedLeftJoinCount(input, join, metrics, output, options);
        }
        return Aggregate(input, keys, metrics, options);

        int BindArgument(JsonElement metric, string columnName, string expressionName, bool allowStruct)
        {
            bool named = metric.TryGetProperty(columnName, out var column);
            if (metric.TryGetProperty(expressionName, out var expression))
            {
                if (named) throw new ArgumentException($"An aggregate argument accepts either '{columnName}' or '{expressionName}', not both.");
                int index = input.Schema.FieldsList.Count + arguments.Count;
                arguments.Add((expression, ScalarExpression.BindCore(expression, input.Schema, allowStruct)));
                return index;
            }
            return named ? Resolve(input.Schema, RequiredText(column)) : -1;
        }
    }

    internal static Relation Distinct(Relation input, EngineOptions options) =>
        Aggregate(input, Enumerable.Range(0, input.Schema.FieldsList.Count).ToArray(), [], options)
            .WithSubsetEstimate(input, "distinct");

    // Includes key/index metadata and slack for collection capacity or buffered results.
    private static long GroupStateBytes(int metrics) =>
        192L + (long)System.Runtime.CompilerServices.Unsafe.SizeOf<Accumulator>() * metrics;

    private static Relation Aggregate(Relation input, int[] keys, Metric[] metrics, EngineOptions options)
    {
        if (keys.Any(key => !ArrowValues.IsKeySupported(input.Schema[key].DataType)))
            throw new NotSupportedException("List/map key operations are not supported.");
        if (keys.Length == 0 && metrics.Length == 0)
            throw new ArgumentException("An aggregate needs grouping keys or metrics.");
        var schema = OutputSchema(keys.Select(i => input.Schema[i]).Concat(metrics.Select(m => m.Output)));
        if (metrics.Any(metric => metric.Kind == AggregateKind.CountDistinct))
        {
            if (CanUseCompositeCountDistinct(input.Schema, keys, metrics, options))
                return CompositeGroupAggregate(input, keys, metrics, schema, options)
                    with { UniqueKey = keys.Length == 1 ? 0 : null };
            return CountDistinctAggregate(input, keys, metrics, schema, options)
                with { UniqueKey = keys.Length == 1 ? 0 : null };
        }
        if (keys.Length > 0 && options.SpillDirectory is not null)
            return OrderedAggregate(input, keys, metrics, schema, options) with { UniqueKey = keys.Length == 1 ? 0 : null };
        if (options.BatchDecimalExpressions && keys.Length == 2 &&
            metrics is [{ Kind: AggregateKind.Sum, DecimalInput: not null }] &&
            input.Schema[keys[0]].DataType is Int32Type or Int64Type &&
            input.Schema[keys[1]].DataType is Int32Type or Int64Type)
            return IntegerPairDecimalGroups(input, keys, metrics[0], schema, options);
        if (options.BatchDecimalExpressions && keys.Length == 1 &&
            input.Schema[keys[0]].DataType is Int32Type or Int64Type)
        {
            if (metrics is [{ Kind: AggregateKind.Sum or AggregateKind.Avg or AggregateKind.Min or AggregateKind.Max, DecimalInput: not null }])
                return DecimalGroups(input, keys[0], metrics[0], schema, options);
            // SUM and COUNT of the same decimal have identical validity.
            // COUNT(*) and counts of other columns must keep their own state.
            if (options.FuseMultiAggregate && metrics.Length == 2 && metrics[0].Input == metrics[1].Input)
            {
                int sum = metrics[0].Kind == AggregateKind.Sum ? 0 : 1;
                if (metrics[sum] is { Kind: AggregateKind.Sum, DecimalInput: not null } &&
                    metrics[1 - sum].Kind == AggregateKind.Count)
                    return DecimalGroups(input, keys[0], metrics[sum], schema, options, countColumn: 2 - sum);
            }
        }
        if (options.FuseMultiAggregate && CanGroupIntegers(input.Schema, keys, metrics))
            return IntegerGroups(input, keys[0], metrics, schema, options);
        if (CanUseStringGroupAggregate(input.Schema, keys, metrics))
            return StringGroupAggregate(input, keys, metrics, schema, options);
        if (CanUseCompositeGroupAggregate(input.Schema, keys, metrics, options))
            return CompositeGroupAggregate(input, keys, metrics, schema, options);
        return new Relation(schema, Read) { UniqueKey = keys.Length == 1 ? 0 : null };

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Hash aggregate");
            // Hash entry plus slack for resizing and chunked output, accumulator array header and payload.
            long fixedGroupBytes = GroupStateBytes(metrics.Length);
            var groups = new Dictionary<GroupKey, Accumulator[]>();
            bool cacheStrings = options.CompactStringGroups && keys.Length is 1 or 2 &&
                keys.All(i => input.Schema[i].DataType is StringType) &&
                metrics.All(m => m.Kind is AggregateKind.Count or AggregateKind.Sum or AggregateKind.Avg);
            bool adjacent = CanGroupAdjacent(input.Schema, keys, metrics, options);
            Accumulator[]? total = null;
            if (keys.Length == 0)
            {
                memory.Reserve(fixedGroupBytes);
                total = new Accumulator[metrics.Length];
                groups.Add(default, total);
            }

            foreach (var batch in input.Read(ct))
            {
                using (batch)
                {
                    ct.ThrowIfCancellationRequested();
                    if (total is not null)
                    {
                        if (options.FuseMultiAggregate &&
                            (TryAddMultiDecimalAggregate(total, metrics, batch, 0, batch.Length, true, ct, memory) ||
                             TryAddMultiIntegerAggregate(total, metrics, batch, 0, batch.Length, true, ct, memory)))
                            continue;
                        for (int i = 0; i < metrics.Length; i++)
                            total[i].AddBatch(metrics[i], batch, ct, memory);
                        continue;
                    }
                    if (cacheStrings && batch.Length >= 64)
                    {
                        GroupStrings(batch, keys, metrics, groups, options, memory, ct);
                        continue;
                    }
                    var singleKey = keys.Length == 1 ? batch.Column(keys[0]) : null;
                    for (int row = 0; row < batch.Length;)
                    {
                        if ((row & 1023) == 0)
                            ct.ThrowIfCancellationRequested();
                        int end = GroupRunEnd(singleKey, row, ct);
                        var key = GroupKey.Read(batch, row, keys);
                        if (!groups.TryGetValue(key, out var state))
                        {
                            GuardState("Hash aggregate", groups.Count + 1L, options);
                            memory.Reserve(fixedGroupBytes + key.PayloadBytes);
                            state = new Accumulator[metrics.Length];
                            groups.Add(key, state);
                        }
                        if (adjacent) end = CompositeRunEnd(batch, keys, row);
                        AddGroupRun(state, metrics, batch, row, end, ct, memory, options.FuseMultiAggregate);
                        row = end;
                    }
                }
            }

            foreach (var batch in EmitGroups(groups, keys.Length, metrics, schema, options.BatchSize, ct))
                yield return batch;
        }
    }

    private static IEnumerable<RecordBatch> EmitGroups(Dictionary<GroupKey, Accumulator[]> groups, int keyCount,
        Metric[] metrics, Schema schema, int batchSize, CancellationToken ct, int[]? stateIndexes = null)
    {
        foreach (var chunk in groups.Chunk(batchSize))
        {
            ct.ThrowIfCancellationRequested();
            yield return BuildBatch(schema, chunk.Length, (column, row) =>
            {
                if (column < keyCount) return chunk[row].Key[column];
                int metric = column - keyCount;
                return chunk[row].Value[stateIndexes?[metric] ?? metric].Finish(metrics[metric]);
            });
        }
    }

    private static void AddGroupRun(Accumulator[] state, Metric[] metrics, RecordBatch batch, int start, int end,
        CancellationToken ct, ResourceAccount memory, bool fuseMultiAggregate = false)
    {
        if (fuseMultiAggregate &&
            (TryAddMultiDecimalAggregate(state, metrics, batch, start, end, false, ct, memory) ||
             TryAddMultiIntegerAggregate(state, metrics, batch, start, end, false, ct, memory)))
            return;
        // Small/unsorted runs keep the existing row-major path.
        if (end - start < 8)
        {
            for (int row = start; row < end; row++)
                for (int i = 0; i < metrics.Length; i++)
                    state[i].Add(metrics[i], batch, row, memory);
        }
        else
            for (int i = 0; i < metrics.Length; i++)
                state[i].AddRange(metrics[i], batch, start, end, ct, memory);
    }

    private static bool CanGroupAdjacent(Schema schema, int[] keys, Metric[] metrics, EngineOptions options) =>
        options.CompactStringGroups && keys.Length > 1 && schema[keys[0]].DataType is Int32Type or Int64Type &&
        metrics is [{ Kind: AggregateKind.Sum, DecimalInput: not null }] &&
        keys.Any(i => schema[i].DataType is StringType);

    private static bool SupportsDateRuns(Schema schema, int[] keys)
    {
        bool hasDate = false;
        foreach (int key in keys)
        {
            var type = schema[key].DataType;
            if (type is Date32Type) hasDate = true;
            else if (type is not (Int32Type or Int64Type)) return false;
        }
        return hasDate;
    }

    // Repeated dimension rows can share a single hash lookup. An integer ID
    // alone never proves equality. Check every field against the first row.
    // Unsupported types or unequal raw bytes fall back to ordinary grouping.
    private static int CompositeRunEnd(RecordBatch batch, int[] keys, int start, bool dateRuns = false)
    {
        int limit = start + Math.Min(batch.Length - start, 1024 - (start & 1023));
        for (int row = start + 1; row < limit; row++)
        {
            foreach (int index in keys)
            {
                var column = batch.Column(index);
                if (column.NullCount != 0 && (column.IsNull(start) || column.IsNull(row))) return row;
                bool same = column switch
                {
                    Int32Array a => a.Values[start] == a.Values[row],
                    Int64Array a => a.Values[start] == a.Values[row],
                    Date32Array a when dateRuns => a.Values[start] == a.Values[row],
                    StringArray a => a.GetBytes(start).SequenceEqual(a.GetBytes(row)),
                    Decimal128Array a => a.GetBytes(start).SequenceEqual(a.GetBytes(row)),
                    _ => false
                };
                if (!same) return row;
            }
        }
        return limit;
    }

    private static int GroupRunEnd(IArrowArray? column, int start, CancellationToken ct) => column switch
    {
        Int32Array a => PrimitiveRunEnd(a, start, ct),
        Int64Array a => PrimitiveRunEnd(a, start, ct),
        Date32Array a => PrimitiveRunEnd(a, start, ct),
        TimestampArray a => PrimitiveRunEnd(a, start, ct),
        FloatArray a => PrimitiveRunEnd(a, start, ct),
        DoubleArray a => PrimitiveRunEnd(a, start, ct),
        _ => start + 1
    };

    private static int PrimitiveRunEnd<T>(PrimitiveArray<T> input, int start, CancellationToken ct)
        where T : struct, IEquatable<T>
    {
        var values = input.Values;
        int nulls = input.NullCount;
        if (nulls == input.Length) return input.Length;
        bool isNull = nulls != 0 && input.IsNull(start);
        T first = values[start];
        int end = start + 1;
        while (end < values.Length)
        {
            if ((end & 4095) == 0) ct.ThrowIfCancellationRequested();
            bool nextNull = nulls != 0 && input.IsNull(end);
            if (isNull != nextNull || !isNull && !first.Equals(values[end])) break;
            end++;
        }
        return end;
    }
}
