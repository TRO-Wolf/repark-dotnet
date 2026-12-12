using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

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
        return (int)Math.Max(0, Math.Min(Math.Min(256, Math.Min(options.BatchSize, options.MaxStateRows)),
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
        int capacity, out Metric[] reductions)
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
            // Account for the pending accumulators, boxed primitive keys,
            // collection capacity and the Arrow output frame held during yield.
            memory.Reserve(256L + 192L * schema.FieldsList.Count + capacity *
                (GroupStateBytes(metrics.Length) + 24 + 64L + 32L * metrics.Length));
            var completed = new List<FinishedGroup>(capacity);
            GroupKey current = default;
            Accumulator[]? totals = null;
            int partialRows = 0;
            long inputRows = 0, outputRows = 0;
            try
            {
                foreach (var batch in input.Read(ct))
                {
                    using (batch)
                    {
                        ct.ThrowIfCancellationRequested();
                        int runEnd = 0;
                        for (int row = 0; row < batch.Length;)
                        {
                            ct.ThrowIfCancellationRequested();
                            var key = GroupKey.Read(batch, row, keys);
                            if (totals is not null && !current.Equals(key))
                            {
                                Complete();
                                if (completed.Count == capacity) yield return Flush();
                            }
                            if (totals is null)
                            {
                                current = key;
                                totals = new Accumulator[metrics.Length];
                            }
                            if (row >= runEnd) runEnd = GroupRunEnd(batch.Column(keys[0]), row, ct);
                            int end = Math.Min(runEnd,
                                row + Math.Min(PartialAggregateRowLimit - partialRows, batch.Length - row));
                            for (int i = 0; i < metrics.Length; i++)
                                totals[i].AddRange(metrics[i], batch, row, end, ct, memory);
                            inputRows += end - row;
                            partialRows += end - row;
                            row = end;
                            if (partialRows == PartialAggregateRowLimit)
                            {
                                Complete();
                                if (completed.Count == capacity) yield return Flush();
                            }
                        }
                    }
                }
                if (totals is not null) Complete();
                if (completed.Count > 0) yield return Flush();
            }
            finally { resources.RecordPartialAggregation(inputRows, outputRows); }

            void Complete()
            {
                completed.Add(new FinishedGroup(current, totals!));
                totals = null;
                current = default;
                partialRows = 0;
            }

            RecordBatch Flush()
            {
                ct.ThrowIfCancellationRequested();
                var result = BuildBatch(schema, completed.Count, (column, row) => column < keys.Length
                    ? completed[row].Key[column]
                    : completed[row].Totals[column - keys.Length].Finish(partials[column - keys.Length]));
                outputRows += completed.Count;
                completed.Clear();
                return result;
            }
        }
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
