using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    // A hash partition can preserve an ordered integer sequence with a wider
    // stride. Prove the entire sequence before opening the probe. The verified
    // prefix is reversible, so a late mismatch needs neither keys nor a reread.
    private sealed class StridedJoinProbe<TKey>(int count) : JoinBatchProbe<int>
        where TKey : struct, IEquatable<TKey>
    {
        private long origin;
        private int shift;
        private PrimitiveArray<TKey>? input;
        private int end;

        private static long Integer(TKey value) => typeof(TKey) == typeof(int)
            ? Unsafe.BitCast<TKey, int>(value) : Unsafe.BitCast<TKey, long>(value);

        internal bool Matches(ReadOnlySpan<TKey> keys, int position, CancellationToken ct)
        {
            if (keys.IsEmpty) return true;
            if (position == 0)
            {
                if (keys.Length < 2) return false;
                origin = Integer(keys[0]);
                ulong stride = unchecked((ulong)Integer(keys[1]) - (ulong)origin);
                if (!BitOperations.IsPow2(stride)) return false;
                shift = BitOperations.TrailingZeroCount(stride);
                // The last key must fit the original signed type, including
                // progressions starting below zero or crossing zero.
                long limit = typeof(TKey) == typeof(int) ? int.MaxValue : long.MaxValue;
                if ((ulong)(count - 1) > (unchecked((ulong)limit - (ulong)origin) >> shift)) return false;
            }
            for (int i = 0; i < keys.Length; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                if (Integer(keys[i]) != KeyAt(position + i)) return false;
            }
            return true;
        }

        private long KeyAt(int index) => unchecked(origin + ((long)index << shift));

        internal void RestorePrefix(Dictionary<TKey, int> tails, int position, CancellationToken ct)
        {
            for (int i = 0; i < position; i++)
            {
                if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                long key = KeyAt(i);
                int narrow = unchecked((int)key);
                tails.Add(typeof(TKey) == typeof(int)
                    ? Unsafe.BitCast<int, TKey>(narrow) : Unsafe.BitCast<long, TKey>(key), i);
            }
        }

        internal override void Read(RecordBatch batch, int column, int first)
        {
            input = (PrimitiveArray<TKey>)batch.Column(column);
            end = first + Math.Min(256, batch.Length - first);
            QueryResources.Current.RecordBatchJoinProbe(end - first);
        }

        internal override bool TryGetValue(int row, out int match)
        {
            var keys = input!;
            ulong delta = unchecked((ulong)Integer(keys.Values[row]) - (ulong)origin);
            ulong index = delta >> shift;
            match = unchecked((int)index);
            return index < (ulong)count && (index << shift) == delta &&
                (keys.NullCount == 0 || keys.IsValid(row));
        }

        internal override int End => end;
        internal override bool AllMisses => false;
        public override void Dispose() => input = null;
    }
}
