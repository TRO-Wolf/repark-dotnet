using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    private static bool CanSortIntegerDecimal(Schema schema, SortKey[] keys) =>
        keys.Length is 1 or 2 && schema.FieldsList.Count == 2 &&
        schema[keys[0].Column].DataType is Decimal128Type &&
        schema[1 - keys[0].Column].DataType is Int32Type or Int64Type &&
        (keys.Length == 1 || keys[1].Column == 1 - keys[0].Column);

    // The ordinal makes ties stable across batches without retaining Arrow input
    // or boxing decimal coefficients during comparisons and output construction.
    private readonly record struct IntegerDecimalSortRow(Int128 Amount, long Integer, int Ordinal, byte Valid);

    private static IEnumerable<RecordBatch> SortIntegerDecimal(Relation input, SortKey[] keys,
        EngineOptions options, CancellationToken token)
    {
        using var memory = QueryResources.Current.MemoryAccount("Sort");
        var key = keys[0];
        IntegerDecimalSortRow[] rows = [];
        int count = 0, integerColumn = 1 - key.Column;
        foreach (var batch in input.Read(token))
        {
            using (batch)
            {
                token.ThrowIfCancellationRequested();
                GuardState("Sort", (long)count + batch.Length, options);
                if (batch.Length == 0) continue;
                // Input is retained only while its typed values are copied.
                long inputBytes = new RetainedSize.BatchTracker().Add(batch);
                memory.Reserve(inputBytes);
                try
                {
                    int needed = checked(count + batch.Length);
                    if (needed > rows.Length)
                    {
                        int capacity = (int)Math.Min(options.MaxStateRows, Math.Max((long)needed, rows.Length * 2L));
                        long bytes = 32L + 32L * capacity;
                        memory.Reserve(bytes);
                        int previous = rows.Length;
                        System.Array.Resize(ref rows, capacity);
                        if (previous > 0) memory.Release(32L + 32L * previous);
                    }
                    var amounts = (Decimal128Array)batch.Column(key.Column);
                    var integers = batch.Column(integerColumn);
                    for (int i = 0; i < batch.Length; i++)
                    {
                        if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                        var amount = DecimalMath.Read(amounts, i);
                        long? integer = integers is Int32Array ints ? ints.GetValue(i) : ((Int64Array)integers).GetValue(i);
                        rows[count] = new(amount.GetValueOrDefault(), integer.GetValueOrDefault(), count,
                            (byte)((amount.HasValue ? 1 : 0) | (integer.HasValue ? 2 : 0)));
                        count++;
                    }
                }
                finally { memory.Release(inputBytes); }
            }
        }

        token.ThrowIfCancellationRequested();
        int comparisons = 0;
        try
        {
            rows.AsSpan(0, count).Sort((left, right) =>
            {
                if ((++comparisons & 2047) == 0) token.ThrowIfCancellationRequested();
                bool leftNull = (left.Valid & 1) == 0, rightNull = (right.Valid & 1) == 0;
                int order = leftNull || rightNull ? CompareSortNulls(leftNull, rightNull, key)
                    : key.Descending ? right.Amount.CompareTo(left.Amount) : left.Amount.CompareTo(right.Amount);
                if (order == 0 && keys.Length == 2)
                {
                    var second = keys[1];
                    leftNull = (left.Valid & 2) == 0; rightNull = (right.Valid & 2) == 0;
                    order = leftNull || rightNull ? CompareSortNulls(leftNull, rightNull, second)
                        : second.Descending ? right.Integer.CompareTo(left.Integer) : left.Integer.CompareTo(right.Integer);
                }
                return order != 0 ? order : left.Ordinal.CompareTo(right.Ordinal);
            });
        }
        catch (InvalidOperationException ex) when (ex.InnerException is OperationCanceledException)
        {
            throw new OperationCanceledException(token);
        }

        for (int start = 0; start < count;)
        {
            token.ThrowIfCancellationRequested();
            int length = Math.Min(options.BatchSize, count - start);
            long outputBytes = 1024L + 25L * length;
            memory.Reserve(outputBytes);
            try
            {
                yield return BatchViews.Build(input.Schema, length, column =>
                    IntegerDecimalSortColumn(rows, start, length, input.Schema[column].DataType, column == key.Column, token));
            }
            finally { memory.Release(outputBytes); }
            start += length;
        }
    }

    private static IArrowArray IntegerDecimalSortColumn(IntegerDecimalSortRow[] rows, int start, int length,
        IArrowType type, bool amount, CancellationToken token)
    {
        int width = amount ? 16 : type is Int32Type ? 4 : 8;
        byte[] data = new byte[checked(length * width)], mask = new byte[(length + 7) / 8];
        int nulls = 0;
        for (int i = 0; i < length; i++)
        {
            if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
            ref readonly var row = ref rows[start + i];
            if ((row.Valid & (amount ? 1 : 2)) == 0) { nulls++; continue; }
            mask[i >> 3] |= (byte)(1 << (i & 7));
            var target = data.AsSpan(i * width, width);
            if (amount) BinaryPrimitives.WriteInt128LittleEndian(target, row.Amount);
            else if (width == 4) BinaryPrimitives.WriteInt32LittleEndian(target, checked((int)row.Integer));
            else BinaryPrimitives.WriteInt64LittleEndian(target, row.Integer);
        }
        var validity = nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(mask);
        var values = new ArrowBuffer(data);
        return amount ? new Decimal128Array(new ArrayData(type, length, nulls, 0, [validity, values]))
            : width == 4 ? new Int32Array(values, validity, length, nulls, 0)
            : new Int64Array(values, validity, length, nulls, 0);
    }
}
