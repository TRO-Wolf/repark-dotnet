using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    private sealed partial class IntegerPairSort
    {
        // Dispatch once per window. The caller owns growth and spilling, so a
        // window can end mid-batch and resume after a retained trailing group.
        private (bool Clustered, bool MultipleKeys) AppendPairs(RecordBatch batch, int start,
            Pair[] buffer, int count, int length, bool clustered, bool multipleKeys)
        {
            var keys = batch.Column(first);
            var values = batch.Column(1 - first);
            if (keys is Int32Array narrow)
            {
                if (values is Int32Array small) Append(narrow, small);
                else Append(narrow, (Int64Array)values);
            }
            else if (values is Int32Array ints) Append((Int64Array)keys, ints);
            else Append((Int64Array)keys, (Int64Array)values);
            return (clustered, multipleKeys);

            [MethodImpl(MethodImplOptions.AggressiveOptimization)]
            void Append<TKey, TValue>(PrimitiveArray<TKey> keyColumn, PrimitiveArray<TValue> valueColumn)
                where TKey : unmanaged, IBinaryInteger<TKey>
                where TValue : unmanaged, IBinaryInteger<TValue>
            {
                var keyData = keyColumn.Values.Slice(start, length);
                var valueData = valueColumn.Values.Slice(start, length);
                bool keyNulls = keyColumn.NullCount != 0, valueNulls = valueColumn.NullCount != 0;
                long? previous = count == 0 ? null : buffer[count - 1].Key;
                if (!keyNulls && !valueNulls && length > 0)
                {
                    // A retained null prefix sorts before every non-null key,
                    // including the minimum signed value. An empty prefix does
                    // not establish a second group.
                    long last = previous ?? long.CreateChecked(keyData[0]);
                    if (count != 0 && !previous.HasValue) multipleKeys = true;
                    for (int row = 0; row < length; row++)
                    {
                        if ((row & 1023) == 0) token.ThrowIfCancellationRequested();
                        long key = long.CreateChecked(keyData[row]);
                        clustered &= last <= key;
                        multipleKeys |= last < key;
                        buffer[count + row] = new Pair(key, long.CreateChecked(valueData[row]));
                        last = key;
                    }
                    return;
                }
                for (int row = 0; row < length; row++)
                {
                    if ((row & 1023) == 0 && row > 0) token.ThrowIfCancellationRequested();
                    long? key = keyNulls && !keyColumn.IsValid(start + row) ? null : long.CreateChecked(keyData[row]);
                    long? value = valueNulls && !valueColumn.IsValid(start + row)
                        ? null : long.CreateChecked(valueData[row]);
                    if (clustered && count + row > 0)
                    {
                        int order = Nullable.Compare(previous, key);
                        if (order > 0) clustered = false;
                        else if (order < 0) multipleKeys = true;
                    }
                    buffer[count + row] = new Pair(key, value);
                    previous = key;
                }
            }
        }
    }
}
