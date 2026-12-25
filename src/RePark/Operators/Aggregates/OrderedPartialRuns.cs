using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    private readonly record struct ReductionPage(RecordBatch Batch, bool Final);

    // PartialAggregateRuns owns its Arrow pages, has one ascending, nulls-first
    // integer key, and never splits a partial across pages. Verify every key
    // before exposing output. Later pages can still revisit the first group.
    private static IEnumerable<ReductionPage> OrderPartialRuns(Relation input, SortKey[] ordering,
        EngineOptions options, CancellationToken ct, bool allowPairFallback = false)
    {
        var resources = QueryResources.Current;
        using var memory = resources.MemoryAccount("Ordered partial pages");
        using var files = new SpillWorkspace(options.SpillDirectory!, input.Schema, resources);
        using var reader = input.Read(ct).GetEnumerator();
        var pages = new Queue<SortPage>();
        RecordBatch? current = null;
        long? previous = null;
        bool distinct = true;
        long rows = 0;
        SortRun? prefix = null;
        try
        {
            SpillWorkspace.RunWriter? writer = null;
            try
            {
                while (reader.MoveNext())
                {
                    current = reader.Current;
                    ct.ThrowIfCancellationRequested();
                    if (!InOrder(current.Column(0), ref previous)) break;

                    long bytes = PageBytes(current);
                    long target = (memory.AvailableBytes + memory.HeldBytes) / 3;
                    if (writer is null && (rows + current.Length > options.MaxStateRows ||
                        bytes > target - memory.HeldBytes))
                    {
                        writer = files.BeginRun();
                        while (pages.TryDequeue(out var page))
                        {
                            using (page.Batch)
                            {
                                ct.ThrowIfCancellationRequested();
                                writer.Append(page);
                            }
                            memory.Release(page.FrameBytes);
                        }
                        pages.TrimExcess();
                    }

                    rows += current.Length;
                    memory.Reserve(bytes);
                    if (writer is null) pages.Enqueue(new SortPage(current, bytes));
                    else
                    {
                        writer.Append(new SortPage(current, bytes));
                        current.Dispose();
                        memory.Release(bytes);
                    }
                    current = null;
                }
                prefix = writer?.Complete();
            }
            finally { writer?.Dispose(); }

            if (current is not null)
            {
                // The whole offending page belongs to the suffix. Before a
                // spill the buffered pages rejoin the ordinary sorter in order.
                resources.RecordPartialOrder(prefix is null ? 0 : rows, fallback: true);
                var tail = new Relation(input.Schema, Remainder);
                var fallback = prefix is null && allowPairFallback && input.Schema.FieldsList.Count == 2 &&
                    input.Schema[0].DataType is Int32Type or Int64Type &&
                    input.Schema[1].DataType is Int64Type && !input.Schema[1].IsNullable &&
                    NaturalOrder(ordering) && HasPairSortBudget(options)
                    ? new IntegerPairSort(tail, 0, options, ct).Read()
                    : ExternalSort(tail, ordering, options, ct, prefix: prefix);
                foreach (var batch in fallback)
                    yield return new ReductionPage(batch, false);
                yield break;
            }

            resources.RecordPartialOrder(rows, fallback: false, distinct);
            if (prefix is null)
            {
                foreach (var batch in Buffered()) yield return new ReductionPage(batch, distinct);
                yield break;
            }

            memory.Reserve(prefix.MaxFrameBytes);
            using var stream = OpenRun(prefix);
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                if (stream.ReadNextRecordBatch() is not { } batch) yield break;
                yield return new ReductionPage(batch, distinct);
            }
        }
        finally
        {
            current?.Dispose();
            foreach (var page in pages) page.Batch.Dispose();
        }

        IEnumerable<RecordBatch> Buffered()
        {
            while (pages.Count != 0)
            {
                ct.ThrowIfCancellationRequested();
                var page = pages.Dequeue();
                yield return page.Batch;
                memory.Release(page.FrameBytes);
            }
            pages.TrimExcess();
        }

        IEnumerable<RecordBatch> Remainder(CancellationToken token)
        {
            foreach (var batch in Buffered()) yield return batch;
            var first = current!;
            current = null;
            yield return first;
            while (true)
            {
                token.ThrowIfCancellationRequested();
                if (!reader.MoveNext()) yield break;
                yield return reader.Current;
            }
        }

        bool InOrder(IArrowArray keys, ref long? last)
        {
            for (int i = 0; i < keys.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                long? key = IntegerGroup.Read(keys, i).Value;
                int order = Nullable.Compare(key, last);
                if (order < 0) return false;
                // A run exceeding 65,536 source rows has multiple partials.
                // Equality within or across pages requires the ordinary reducer.
                if (order == 0 && (rows != 0 || i != 0)) distinct = false;
                last = key;
            }
            return true;
        }

        // Only freshly built, flat integer and Decimal128 arrays enter here.
        // Charge the actual backing buffers, page metadata and queue slot.
        static long PageBytes(RecordBatch batch)
        {
            long bytes = 320L + 192L * batch.ColumnCount;
            foreach (var column in batch.Arrays)
                foreach (var buffer in column.Data.Buffers)
                    bytes += 64L + ((buffer.Length + 7L) & ~7L);
            return bytes;
        }
    }

    // A strictly increasing stream has exactly one partial per group. Counts
    // and keys have their final types. Sums still need their declared bounds.
    private static RecordBatch FinishPartialPage(RecordBatch batch, Schema output, CancellationToken ct)
    {
        using var owner = new BatchOwner(batch);
        ct.ThrowIfCancellationRequested();
        return BatchViews.Build(output, batch.Length, column =>
        {
            if (batch.Column(column) is not Decimal128Array sums)
                return ArrowArrayFactory.SliceShared(batch.Column(column), 0, batch.Length);
            var target = (Decimal128Type)output[column].DataType;
            int scale = ((Decimal128Type)sums.Data.DataType).Scale;
            if (scale == target.Scale && sums.NullCount == 0 && BitConverter.IsLittleEndian)
                return CheckedPartialView(sums, target);
            var values = new Decimal128Array.Builder(target);
            for (int i = 0; i < batch.Length; i++)
            {
                if (DecimalMath.Read(sums, i) is { } value)
                    DecimalMath.Append(values, DecimalMath.FinishInt128(value, scale, target, 1));
                else values.AppendNull();
            }
            return values.Build();
        }, owner);
    }

    // Distinct partials already contain the final coefficients. The precision
    // can narrow, so validate the complete page before sharing its buffers.
    private static Decimal128Array CheckedPartialView(Decimal128Array sums, Decimal128Type target)
    {
        var data = sums.Data;
        var values = MemoryMarshal.Cast<byte, Int128>(data.Buffers[1].Span).Slice(sums.Offset, sums.Length);
        Int128 limit = DecimalMath.PowerOfTen(target.Precision);
        foreach (var value in values)
            if (value <= -limit || value >= limit)
                throw new OverflowException($"Value exceeds decimal({target.Precision},{target.Scale}).");

        var buffer = data.Buffers[1].Retain();
        try
        {
            return new Decimal128Array(new ArrayData(target, sums.Length, 0, sums.Offset, [ArrowBuffer.Empty, buffer]));
        }
        catch
        {
            buffer.Dispose();
            throw;
        }
    }
}
