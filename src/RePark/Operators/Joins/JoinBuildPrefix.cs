using System.Numerics;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    // Each admitted page starts above every prior leading key. A split
    // group, null, repeat or reversal ends the prefix without losing rows.
    private static bool DistinctJoinPage(RecordBatch batch, int[] keys, bool hasLast,
        ref long last, CancellationToken ct)
    {
        if (keys.Length == 2)
        {
            // Small groups can have unordered secondary keys. Cap both the
            // scratch space and comparison cost for skewed input.
            var pairs = new IntegerJoinPairColumns(batch, keys);
            Span<long> seen = stackalloc long[8];
            int count = 0;
            for (int i = 0; i < batch.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (!pairs.TryRead(i, out var pair)) return false;
                if (i == 0 && hasLast && pair.First <= last) return false;
                if (i != 0 && pair.First < last) return false;
                if (pair.First != last) count = 0;
                if (count == seen.Length || seen[..count].Contains(pair.Second)) return false;
                seen[count++] = pair.Second;
                last = pair.First;
            }
            return true;
        }

        var column = batch.Column(keys[0]);
        if (column.NullCount != 0) return false;
        return column switch
        {
            Int32Array a => Increasing(a.Values[..batch.Length], hasLast, ref last, ct),
            Int64Array a => Increasing(a.Values[..batch.Length], hasLast, ref last, ct),
            _ => false
        };

        static bool Increasing<T>(ReadOnlySpan<T> values, bool hasLast, ref long last, CancellationToken ct)
            where T : IBinaryInteger<T>
        {
            for (int i = 0; i < values.Length; i++)
            {
                if ((i & 4095) == 0) ct.ThrowIfCancellationRequested();
                long value = long.CreateChecked(values[i]);
                if ((i != 0 || hasLast) && value <= last) return false;
                last = value;
            }
            return true;
        }
    }

    private static void IndexJoinPrefix<TKey>(Dictionary<TKey, int> lookup,
        PooledPages<BuildRowEntry> buildEntries, List<RecordBatch> batches, int[] keys, int rows, CancellationToken ct)
        where TKey : struct, IEquatable<TKey>
    {
        if (rows == 0) return;
        ct.ThrowIfCancellationRequested();
        lookup.EnsureCapacity(rows);
        for (int b = 0; b < batches.Count; b++)
        {
            var page = batches[b];
            if (lookup.Count == rows) break;
            var reader = new JoinKeyBatch<TKey>(page, keys, null);
            for (int row = 0; row < page.Length; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (!reader.TryRead(row, out var key))
                    throw new InvalidDataException("Unexpected null in a distinct join prefix.");
                int id = buildEntries.Append(new BuildRowEntry(b, row, -1));
                lookup.Add(key, id);
            }
        }
    }
}
