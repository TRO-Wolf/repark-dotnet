using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    // Ordered MIN and MAX can retain just one exact coefficient per run.
    // Sampling only selects the attempt. OrderPartialRuns verifies every
    // emitted key and sorts the partials on any late return to an old key.
    private static bool StartsInOrder(IArrowArray keys, CancellationToken ct)
    {
        if (keys.Length < 2) return false;
        long? previous = null;
        for (int i = 0; i < Math.Min(keys.Length, 1024); i++)
        {
            if ((i & 255) == 0) ct.ThrowIfCancellationRequested();
            long? key = IntegerKey(keys, i);
            if (Nullable.Compare(key, previous) < 0) return false;
            previous = key;
        }
        return true;
    }

    private static Relation DecimalExtremeRuns(Relation input, bool minimum, int capacity)
    {
        return new Relation(input.Schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Decimal extreme runs");
            // Both the builders and the detached Arrow buffers may be live
            // during a flush. Charge for validity maps and builder growth.
            memory.Reserve(4096L + 128L * capacity);
            var narrow = input.Schema[0].DataType is Int32Type ? new Int32Array.Builder() : null;
            var wide = narrow is null ? new Int64Array.Builder() : null;
            var values = new Decimal128Array.Builder((Decimal128Type)input.Schema[1].DataType);
            narrow?.Reserve(capacity);
            wide?.Reserve(capacity);
            values.Reserve(capacity);
            long? current = null;
            Int128? extreme = null;
            long rows = 0, emitted = 0;
            try
            {
                foreach (var batch in input.Read(ct))
                {
                    using (batch)
                    {
                        var keys = batch.Column(0);
                        var amounts = (Decimal128Array)batch.Column(1);
                        for (int row = 0; row < batch.Length; row++)
                        {
                            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                            long? next = IntegerKey(keys, row);
                            if (rows != 0 && next != current)
                            {
                                Append();
                                if (values.Length == capacity) yield return Flush();
                                extreme = null;
                            }
                            current = next;
                            if (DecimalMath.Read(amounts, row) is { } value &&
                                (extreme is null || (minimum ? value < extreme.Value : value > extreme.Value)))
                                extreme = value;
                            rows++;
                        }
                    }
                }
                if (rows > 0)
                {
                    Append();
                    yield return Flush();
                }
            }
            finally { resources.RecordPartialAggregation(rows, emitted); }

            void Append()
            {
                if (narrow is not null) narrow.Append(checked((int?)current));
                else wide!.Append(current);
                if (extreme is { } value) DecimalMath.Append(values, value);
                else values.AppendNull();
            }

            RecordBatch Flush()
            {
                ct.ThrowIfCancellationRequested();
                int size = values.Length;
                var page = BatchViews.Build(input.Schema, size, i =>
                    i == 1 ? values.Build() : narrow is null ? wide!.Build() : narrow.Build());
                narrow?.Clear();
                wide?.Clear();
                values.Clear();
                emitted += size;
                return page;
            }
        }
    }
}
