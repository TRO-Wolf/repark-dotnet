using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace QEngine;

internal static partial class RelationalOps
{
    // Retain one copy of each non-null build key. Probe with the same Arrow
    // selection kernel as a filter, so contiguous matches can share buffers.
    private static Relation ExistenceJoin(Relation left, Relation right, int[] leftKeys,
        JoinMode mode, EngineOptions options, SelectionOutput output)
    {
        // The binder has already moved the shared keys to the front of each
        // batch. Keep single integer keys unboxed throughout the hot loop.
        if (leftKeys.Length == 1)
        {
            if (left.Schema[0].DataType is Int64Type)
                return IntegerExistenceJoin<long>(left, right, mode, options, output);
            if (left.Schema[0].DataType is Int32Type)
                return IntegerExistenceJoin<int>(left, right, mode, options, output);
        }
        return new Relation(output.Schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Existence join");
            var keys = new HashSet<GroupKey>();
            foreach (var batch in right.Read(ct))
            {
                using (batch)
                    for (int i = 0; i < batch.Length; i++)
                    {
                        if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                        var key = GroupKey.Read(batch, i, leftKeys);
                        if (!key.HasNull && !keys.Contains(key))
                        {
                            GuardState("Existence join build", keys.Count + 1L, options);
                            memory.Reserve(128L + key.PayloadBytes);
                            keys.Add(key);
                        }
                    }
            }

            foreach (var batch in ProbeExistence(left, mode, keys.Count == 0, Select, output, ct))
                yield return batch;

            int Select(RecordBatch batch, int[] indices, CancellationToken token)
            {
                int count = 0;
                bool semi = mode == JoinMode.Semi;
                for (int i = 0; i < batch.Length; i++)
                {
                    if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                    var key = GroupKey.Read(batch, i, leftKeys);
                    bool found = !key.HasNull && keys.Contains(key);
                    if (found == semi) indices[count++] = i;
                }
                return count;
            }
        }
    }

    private static Relation IntegerExistenceJoin<TKey>(Relation left, Relation right,
        JoinMode mode, EngineOptions options, SelectionOutput output) where TKey : unmanaged, IBinaryInteger<TKey>
    {
        return new Relation(output.Schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Existence join");
            var keys = new IntegerMembership(options, memory);
            foreach (var batch in right.Read(ct))
            {
                using (batch)
                    Build(batch, keys, ct);
            }
            keys.Compact(ct);
            bool semi = mode == JoinMode.Semi;
            foreach (var batch in ProbeExistence(left, mode, keys.Count == 0, Select, output, ct))
                yield return batch;

            int Select(RecordBatch batch, int[] indices, CancellationToken token) =>
                SelectIntegers((PrimitiveArray<TKey>)batch.Column(0), keys, indices, semi, token);
        }

        static void Build(RecordBatch batch, IntegerMembership keys, CancellationToken token)
        {
            var array = (PrimitiveArray<TKey>)batch.Column(0);
            var values = array.Values;
            bool nullable = array.NullCount != 0;
            var validity = array.NullBitmapBuffer.Span;
            int offset = array.Offset;
            for (int i = 0; i < values.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                if (!nullable || BitUtility.GetBit(validity, offset + i))
                    keys.Add(long.CreateChecked(values[i]));
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static int SelectIntegers<TKey>(PrimitiveArray<TKey> array, IntegerMembership keys,
        int[] indices, bool semi, CancellationToken token) where TKey : unmanaged, IBinaryInteger<TKey>
    {
        int count = 0;
        var values = array.Values;
        bool nullable = array.NullCount != 0;
        // Values already respects the slice offset; the validity bitmap does not.
        var validity = array.NullBitmapBuffer.Span;
        int offset = array.Offset;
        // Choose dense or sparse lookup once per batch, not once per key.
        if (keys.Dense is { } dense)
        {
            long firstWord = keys.FirstWord;
            for (int i = 0; i < values.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                long key = long.CreateChecked(values[i]);
                ulong word = unchecked((ulong)((key >> 6) - firstWord));
                bool found = word < (ulong)dense.Length &&
                    (dense[(int)word] & (1UL << (int)key)) != 0 &&
                    (!nullable || BitUtility.GetBit(validity, offset + i));
                if (found == semi) indices[count++] = i;
            }
        }
        else
        {
            for (int i = 0; i < values.Length; i++)
            {
                if ((i & 1023) == 0) token.ThrowIfCancellationRequested();
                bool found = (!nullable || BitUtility.GetBit(validity, offset + i)) &&
                    keys.ContainsSparse(long.CreateChecked(values[i]));
                if (found == semi) indices[count++] = i;
            }
        }
        return count;
    }

    private static IEnumerable<RecordBatch> ProbeExistence(Relation left, JoinMode mode,
        bool empty, SelectIndices select, SelectionOutput output, CancellationToken ct)
    {
        if (empty)
        {
            if (mode == JoinMode.Anti)
                foreach (var batch in left.Read(ct))
                {
                    if (batch.Length == 0) batch.Dispose();
                    else if (ReferenceEquals(output.Schema, left.Schema)) yield return batch;
                    else
                    {
                        using var owner = new BatchOwner(batch);
                        yield return output.Slice(owner, 0, batch.Length);
                    }
                }
            yield break;
        }
        foreach (var batch in left.Read(ct))
        {
            using var owner = new BatchOwner(batch);
            if (QueryEngine.SelectRows(owner, select, ct, output) is { } selected) yield return selected;
        }
    }
}
