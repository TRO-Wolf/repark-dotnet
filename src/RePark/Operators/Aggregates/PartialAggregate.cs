using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private const int PartialAggregateRowLimit = 65536;

    private static int PartialAggregateCapacity(Relation input, int[] keys, Metric[] metrics,
        EngineOptions options, long available)
    {
        // Decimal sums are exact until finalization. At most 65536 coefficients
        // of precision <=28 fit a precision-38 partial without rounding or an
        // intermediate precision overflow. Checked integer sums and floating
        // sums retain their original row-by-row evaluation order.
        if (!options.PartialAggregation || keys.Length != 1 || metrics.Length == 0 ||
            input.Schema[keys[0]].DataType is not (Int32Type or Int64Type) ||
            metrics.Any(m => m.Kind != AggregateKind.Count &&
                (m.Kind != AggregateKind.Sum || m.DecimalInput is not { Precision: <= 28 })))
            return 0;
        long allowance = Math.Min(1L << 20, available / 16);
        long header = 256L + 192L * (keys.Length + metrics.Length);
        long perGroup = GroupStateBytes(metrics.Length) + 24 + 64L + 32L * metrics.Length;
        // Long streams of short decimal runs otherwise create thousands of
        // tiny Arrow IPC frames. Grow only the single-SUM page, leaving the
        // same byte allowance and room for the ordered prefix and sorter.
        int pageLimit = (options.BatchDecimalExpressions &&
                metrics is [{ Kind: AggregateKind.Sum, DecimalInput: not null }]) ||
            metrics is [{ Kind: AggregateKind.Count }]
            ? Math.Clamp(options.MaxStateRows / 16, 256, 2048) : 256;
        return (int)Math.Max(0, Math.Min(Math.Min(pageLimit, Math.Min(options.BatchSize, options.MaxStateRows)),
            (allowance - header) / perGroup));
    }

    private static bool HasPartialAggregateRuns(RecordBatch batch, int key, Metric[] metrics, CancellationToken ct)
    {
        int rows = Math.Min(4096, batch.Length);
        if (rows < 2) return false;
        int runs = 0;
        for (int row = 0; row < rows;)
        {
            ct.ThrowIfCancellationRequested();
            runs++;
            row = GroupRunEnd(batch.Column(key), row, ct);
        }
        // Require a useful reduction in the sorter's retained row bytes too:
        // COUNT partials add a column for each metric, including repeated counts
        // over the same source argument. Null payloads consume no scalar space.
        long originalWidth = 72L + 8L * batch.ColumnCount;
        for (int i = 0; i < batch.ColumnCount; i++)
        {
            int scalar = batch.Schema[i].DataType is Decimal128Type ? 32 : 24;
            originalWidth += scalar * (long)(batch.Length - batch.Column(i).NullCount) / batch.Length;
        }
        long partialWidth = 72L + 8L * (1 + metrics.Length) + 24 +
            metrics.Sum(m => m.Kind == AggregateKind.Count ? 24L : 32L);
        // Sampling consumes no extra batches. Predominantly singleton input
        // retains the existing projection and goes directly to the sorter.
        return runs * partialWidth * 4 <= rows * originalWidth * 3;
    }

    private static Relation PartialAggregateRuns(Relation input, int[] keys, Metric[] metrics,
        int capacity, bool batchDecimals, out Metric[] reductions)
    {
        var partials = metrics.Select(m => m.Kind == AggregateKind.Sum && m.DecimalInput is { } d
            ? m with { Output = new Field(m.Output.Name, new Decimal128Type(38, d.Scale), true) }
            : m).ToArray();
        var schema = new Schema(keys.Select(i => input.Schema[i]).Concat(partials.Select(m => m.Output)), null);
        reductions = metrics.Select((m, i) => m with
        {
            Kind = m.Kind == AggregateKind.Count ? AggregateKind.Sum : m.Kind,
            Input = keys.Length + i,
            DecimalInput = m.Kind == AggregateKind.Count ? null : m.DecimalInput
        }).ToArray();
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Partial aggregate");
            // Keep the same conservative allowance for the pending run, the
            // completed states and their Arrow page while the consumer owns it.
            memory.Reserve(256L + 192L * schema.FieldsList.Count + capacity *
                (GroupStateBytes(metrics.Length) + 24 + 64L + 32L * metrics.Length));
            var groupKeys = new long?[capacity];
            var totals = new Accumulator[checked(capacity * metrics.Length)];
            // Full pages share one scratch buffer. The existing
            // page allowance includes scratch and the completed Arrow arrays.
            var buffer = batchDecimals && BitConverter.IsLittleEndian && capacity >= 256 && capacity % 16 == 0 &&
                metrics is [{ Kind: AggregateKind.Sum, DecimalInput: not null }]
                ? new ArrowBuffer.Builder<byte>(capacity * 16) : null;
            int completed = 0, partialRows = 0;
            long inputRows = 0, outputRows = 0;
            try
            {
                foreach (var batch in input.Read(ct))
                {
                    using (batch)
                    {
                        ct.ThrowIfCancellationRequested();
                        var column = batch.Column(keys[0]);
                        if (batchDecimals && column.NullCount == 0 && metrics is [{ Kind: AggregateKind.Sum } sum] &&
                            batch.Column(sum.Input) is Decimal128Array { NullCount: 0 } amounts)
                        {
                            // Stay on the same partial even when a run crosses from a
                            // nullable batch to a complete page, or back again.
                            int row = 0;
                            while (row < batch.Length)
                            {
                                row = AddDecimalPartials(column, amounts, row, groupKeys, totals,
                                    ref completed, ref partialRows, memory, ct);
                                if (completed == capacity) yield return Flush();
                            }
                            inputRows += batch.Length;
                            continue;
                        }
                        int runEnd = 0;
                        for (int row = 0; row < batch.Length;)
                        {
                            ct.ThrowIfCancellationRequested();
                            // The capacity check admits one Int32 or Int64 key.
                            // A null can itself be the current group, including
                            // across a batch boundary. Only zero rows means idle.
                            long? key = column is Int32Array ints
                                ? ints.GetValue(row) : ((Int64Array)column).GetValue(row);
                            if (partialRows != 0 && groupKeys[completed] != key)
                            {
                                partialRows = 0;
                                if (++completed == capacity) yield return Flush();
                            }
                            groupKeys[completed] = key;
                            if (row >= runEnd) runEnd = GroupRunEnd(column, row, ct);
                            int end = Math.Min(runEnd,
                                row + Math.Min(PartialAggregateRowLimit - partialRows, batch.Length - row));
                            int offset = completed * metrics.Length;
                            for (int i = 0; i < metrics.Length; i++)
                                totals[offset + i].AddRange(metrics[i], batch, row, end, ct, memory);
                            inputRows += end - row;
                            partialRows += end - row;
                            row = end;
                            if (partialRows == PartialAggregateRowLimit)
                            {
                                partialRows = 0;
                                if (++completed == capacity) yield return Flush();
                            }
                        }
                    }
                }
                if (partialRows != 0) completed++;
                if (completed > 0) yield return Flush();
            }
            finally { resources.RecordPartialAggregation(inputRows, outputRows); }

            RecordBatch Flush()
            {
                ct.ThrowIfCancellationRequested();
                bool direct = completed == capacity && buffer is not null;
                for (int i = 0; direct && i < completed; i++)
                    direct = groupKeys[i].HasValue && totals[i].Count != 0;
                var result = direct
                    ? BatchViews.Build(schema, completed, BuildFullColumn)
                    : BatchViews.Build(schema, completed, BuildColumn);
                outputRows += completed;
                System.Array.Clear(totals, 0, completed * metrics.Length);
                completed = 0;
                return result;
            }

            [MethodImpl(MethodImplOptions.AggressiveOptimization)]
            IArrowArray BuildFullColumn(int column)
            {
                var type = schema[column].DataType;
                if (type is Int32Type)
                {
                    buffer!.Resize(completed * sizeof(int));
                    var values = MemoryMarshal.Cast<byte, int>(buffer.Span);
                    for (int i = 0; i < completed; i++) values[i] = checked((int)groupKeys[i]!.Value);
                }
                else if (type is Int64Type)
                {
                    buffer!.Resize(completed * sizeof(long));
                    var values = MemoryMarshal.Cast<byte, long>(buffer.Span);
                    for (int i = 0; i < completed; i++) values[i] = groupKeys[i]!.Value;
                }
                else
                {
                    buffer!.Resize(completed * 16);
                    var values = MemoryMarshal.Cast<byte, Int128>(buffer.Span);
                    for (int i = 0; i < completed; i++)
                        values[i] = totals[i].SelectedDecimalBasis().FinishSum(metrics[0].DecimalInput!, (Decimal128Type)type);
                }
                // For intermediate capacities the pool would round up past
                // the retained size charged by the ordered page reader.
                var data = System.Numerics.BitOperations.IsPow2(completed)
                    ? buffer.Build(PooledArrowAllocator.Shared)
                    : buffer.Build();
                try
                {
                    return type switch
                    {
                        Int32Type => new Int32Array(data, ArrowBuffer.Empty, completed, 0, 0),
                        Int64Type => new Int64Array(data, ArrowBuffer.Empty, completed, 0, 0),
                        _ => new Decimal128Array(new ArrayData(type, completed, 0, 0, [ArrowBuffer.Empty, data]))
                    };
                }
                catch { data.Dispose(); throw; }
            }

            IArrowArray BuildColumn(int column)
            {
                ct.ThrowIfCancellationRequested();
                if (column == 0)
                {
                    if (schema[0].DataType is Int32Type)
                    {
                        var ints = new Int32Array.Builder();
                        ints.Reserve(completed);
                        for (int i = 0; i < completed; i++) ints.Append(checked((int?)groupKeys[i]));
                        return ints.Build();
                    }
                    var longs = new Int64Array.Builder();
                    longs.Reserve(completed);
                    for (int i = 0; i < completed; i++) longs.Append(groupKeys[i]);
                    return longs.Build();
                }

                var metric = partials[column - 1];
                int stop = completed * metrics.Length;
                if (metric.Kind == AggregateKind.Count)
                {
                    var counts = new Int64Array.Builder();
                    counts.Reserve(completed);
                    for (int i = column - 1; i < stop; i += metrics.Length) counts.Append(totals[i].Count);
                    return counts.Build();
                }
                var sums = new Decimal128Array.Builder((Decimal128Type)metric.Output.DataType);
                sums.Reserve(completed);
                for (int i = column - 1; i < stop; i += metrics.Length) totals[i].AppendDecimalSum(metric, sums);
                return sums.Build();
            }
        }
    }

    // Consume consecutive integer keys and their coefficients together. Keep the
    // ordinary accumulator for exact widening and the same 65,536-row split.
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static int AddDecimalPartials(IArrowArray keys, Decimal128Array amounts, int row,
        long?[] groupKeys, Accumulator[] totals, ref int completed, ref int partialRows,
        ResourceAccount memory, CancellationToken ct)
    {
        var narrow = keys is Int32Array ints ? ints.Values : default;
        var wide = keys is Int64Array longs ? longs.Values : default;
        var values = amounts.Data.Buffers[1].Span.Slice(amounts.Offset * 16, amounts.Length * 16);
        for (; row < amounts.Length; row++)
        {
            if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
            long key = narrow.IsEmpty ? wide[row] : narrow[row];
            if (partialRows != 0 && groupKeys[completed] != key)
            {
                partialRows = 0;
                if (++completed == totals.Length) return row;
            }
            if (partialRows == 0) groupKeys[completed] = key;
            totals[completed].AddPresent(values, row, memory);
            if (++partialRows == PartialAggregateRowLimit)
            {
                partialRows = 0;
                if (++completed == totals.Length) return row + 1;
            }
        }
        return row;
    }

    // The sample is replayed exactly once, keeping upstream adaptive counters
    // and scan accounting on original rows and retaining ordinary batch ownership.
    private sealed class AggregateInputSample : IDisposable
    {
        private readonly IEnumerator<RecordBatch> reader;
        private RecordBatch? first;
        internal RecordBatch? First => first;
        internal Relation Input { get; }

        internal AggregateInputSample(Relation input, CancellationToken ct)
        {
            reader = input.Read(ct).GetEnumerator();
            try { if (reader.MoveNext()) first = reader.Current; }
            catch { reader.Dispose(); throw; }
            Input = new Relation(input.Schema, Read);
        }

        private IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            if (first is { } batch)
            {
                first = null;
                yield return batch;
            }
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                if (!reader.MoveNext()) yield break;
                yield return reader.Current;
            }
        }

        public void Dispose()
        {
            try { first?.Dispose(); }
            finally { first = null; reader.Dispose(); }
        }
    }
}
