using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class DecimalGroupRuns
    {
        // Private IPC stores exact unscaled coefficients. A null low limb
        // denotes an all-null group. Avoid declaring an intermediate as a
        // Decimal128: even valid sums can exceed 38 digits before cancellation.
        private readonly Schema compact = PhysicalSchema(input.Schema, countColumn != 0, wide: false, compact: true);
        private readonly Schema compactKeys = PhysicalSchema(input.Schema, countColumn != 0,
            wide: false, compact: true, smallKeys: true);
        private readonly Schema narrow = PhysicalSchema(input.Schema, countColumn != 0, wide: false);
        private readonly Schema wide = PhysicalSchema(input.Schema, countColumn != 0, wide: true);

        private static Schema PhysicalSchema(Schema input, bool withCount, bool wide,
            bool compact = false, bool smallKeys = false)
        {
            IArrowType limb = compact ? Int32Type.Default : Int64Type.Default;
            var fields = new List<Field>
            {
                new("left", smallKeys ? Int32Type.Default : input[0].DataType, true),
                // Single-key runs use the second IPC column for the number of
                // non-null amounts, leaving the coefficient layout unchanged.
                withCount ? new("count", limb, false)
                    : new("right", smallKeys ? Int32Type.Default : input[1].DataType, true),
                new("low", limb, true)
            };
            if (wide)
            {
                fields.Add(new Field("middle", Int64Type.Default, false));
                fields.Add(new Field("high", Int64Type.Default, false));
            }
            return new Schema(fields, null);
        }

        private readonly record struct DecimalRun(SortRun File, Bounds? Range);
        private readonly record struct Bounds(long Minimum, long Maximum, bool KeysFitInt32);

        // One range bounds both the unscaled sum and its non-null count.
        // Include zero for keys absent from a run. No bound means a wide run.
        private Bounds? MeasureBounds(GroupSum[] rows, int count)
        {
            long min = 0, max = 0;
            bool smallKeys = true;
            for (int i = 0; i < count; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                // Nulls have their own validity bits and a zero payload.
                ref readonly var key = ref rows[i].Key;
                smallKeys &= key.Left is >= int.MinValue and <= int.MaxValue &&
                    key.Right is >= int.MinValue and <= int.MaxValue;
                ref var total = ref rows[i].Total;
                if (!total.IsInt128 || total.Low < long.MinValue || total.Low > long.MaxValue) return null;
                min = Math.Min(min, (long)total.Low);
                max = Math.Max(max, Math.Max((long)total.Low, rows[i].Present));
            }
            return new(min, max, smallKeys);
        }

        // A sorted run contributes at most one partial for any given key.
        // Sum its extrema before opening the writer, without rereading any page.
        private static Bounds? MergeBounds(List<DecimalRun> runs)
        {
            Int128 min = 0, max = 0;
            bool smallKeys = true;
            foreach (var run in runs)
            {
                if (run.Range is not { } bounds) return null;
                smallKeys &= bounds.KeysFitInt32;
                min += bounds.Minimum;
                max += bounds.Maximum;
            }
            if (min < long.MinValue || max > long.MaxValue) return null;
            return new((long)min, (long)max, smallKeys);
        }

        private Schema SpillSchema(Bounds? bounds) => bounds switch
        {
            null => wide,
            { Minimum: >= int.MinValue, Maximum: <= int.MaxValue } range =>
                range.KeysFitInt32 ? compactKeys : compact,
            _ => narrow
        };

        private void AddPartial(ref GroupSum group, RecordBatch batch, int index)
        {
            if (batch.Column(2) is Int32Array amounts)
            {
                if (amounts.GetValue(index) is not int amount) return;
                if (WithCount) group.Present = checked(group.Present + ((Int32Array)batch.Column(1)).Values[index]);
                else group.Present = 1;
                group.Total.Add(amount);
                return;
            }
            if (((Int64Array)batch.Column(2)).GetValue(index) is not long low) return;
            if (WithCount) group.Present = checked(group.Present + ((Int64Array)batch.Column(1)).Values[index]);
            else group.Present = 1;
            if (batch.ColumnCount == 3) group.Total.Add(low);
            else
            {
                long middle = ((Int64Array)batch.Column(3)).Values[index];
                long high = ((Int64Array)batch.Column(4)).Values[index];
                group.Total.Add(new DecimalReduction.Total(((Int128)middle << 64) | unchecked((ulong)low), high));
            }
        }

        private IEnumerable<SortPage> Pages(GroupSum[] rows, int count, int pageRows,
            Schema schema, ResourceAccount memory)
        {
            for (int start = 0; start < count; start += pageRows)
            {
                token.ThrowIfCancellationRequested();
                int length = Math.Min(pageRows, count - start);
                // Charge both the builders and the owned Arrow output frame.
                long bytes = 2048L + 96L * length;
                memory.Reserve(bytes);
                try
                {
                    var batch = BatchViews.Build(schema, length, column =>
                        BuildColumn(rows, start, length, schema, column));
                    yield return new SortPage(batch, bytes);
                }
                finally { memory.Release(bytes); }
            }
        }

        private IArrowArray BuildColumn(GroupSum[] rows, int start, int length, Schema schema, int column)
        {
            if (schema[column].DataType is Decimal128Type target)
            {
                int scale = ((Decimal128Type)input.Schema[AmountColumn].DataType).Scale;
                var sums = new Decimal128Array.Builder(target);
                sums.Reserve(length);
                for (int i = start; i < start + length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    ref var group = ref rows[i];
                    if (group.Present == 0) sums.AppendNull();
                    else DecimalMath.Append(sums, group.Total.IsInt128
                        ? DecimalMath.FinishInt128(group.Total.Low, scale, target, 1)
                        : DecimalMath.Finish(group.Total.ToBigInteger(), scale, target, 1));
                }
                return sums.Build();
            }

            bool count = WithCount && column == (ReferenceEquals(schema, output) ? countColumn : 1);
            bool small = schema[column].DataType is Int32Type;
            var ints = small ? new Int32Array.Builder() : null;
            var longs = small ? null : new Int64Array.Builder();
            ints?.Reserve(length);
            longs?.Reserve(length);
            for (int i = start; i < start + length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                ref var group = ref rows[i];
                long? value = count ? group.Present : column switch
                {
                    0 => group.Key.First,
                    1 => group.Key.Second,
                    2 => group.Present != 0 ? unchecked((long)group.Total.Low) : null,
                    3 => unchecked((long)(group.Total.Low >> 64)),
                    _ => group.Total.High
                };
                if (small) ints!.Append(checked((int?)value));
                else longs!.Append(value);
            }
            return small ? ints!.Build() : longs!.Build();
        }
    }
}
