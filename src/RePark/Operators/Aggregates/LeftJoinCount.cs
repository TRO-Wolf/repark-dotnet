using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    // One integer USING key and one right payload. Bind the join and
    // aggregate normally before replacing their physical enumeration.
    internal sealed record LeftCountSource(Relation Left, int LeftKey, Relation Right, int RightKey);

    private static Relation CountLeftMatches(LeftCountSource join, Metric[] metrics, Schema schema, EngineOptions options)
    {
        return new Relation(schema, Read) { UniqueKey = 0, IsLeftJoinCount = true };

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Hash aggregate");
            var states = new IntegerReductionStates(memory, options, 1, compact: true);
            Accumulate(states, ct);
            foreach (var batch in EmitIntegerGroups(states, schema, metrics, options, ct))
                yield return batch;
        }

        void Accumulate(IntegerReductionStates states, CancellationToken ct)
        {
            using var memory = QueryResources.Current.MemoryAccount("Hash join");
            var counts = new Dictionary<long, long>();
            long rows = 0;
            foreach (var batch in join.Right.Read(ct))
            {
                using (batch)
                {
                    // Apply the ordinary build limit to all rows, even those
                    // with a null key or payload that cannot increase COUNT.
                    rows += batch.Length;
                    GuardState("Hash join build", rows, options);
                    var keys = batch.Column(join.RightKey);
                    var values = batch.Column(1 - join.RightKey);
                    bool nullable = values.NullCount != 0;
                    for (int i = 0; i < batch.Length; i++)
                    {
                        if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                        if (IntegerKey(keys, i) is not long key || nullable && values.IsNull(i)) continue;
                        ref long count = ref CollectionsMarshal.GetValueRefOrNullRef(counts, key);
                        if (Unsafe.IsNullRef(ref count))
                        {
                            memory.Reserve(HashKeyBytes<long>());
                            counts.Add(key, 1);
                        }
                        else count++;
                    }
                }
            }
            foreach (var batch in join.Left.Read(ct))
            {
                using (batch)
                {
                    var keys = batch.Column(join.LeftKey);
                    for (int i = 0; i < batch.Length; i++)
                    {
                        if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                        long? key = IntegerKey(keys, i);
                        // Every left key creates a group in first-seen order,
                        // even if null or unmatched. Each repeat contributes
                        // its complete right-side multiplicity.
                        int slot = states.Find(key.GetValueOrDefault(), !key.HasValue);
                        if (key is long value && counts.TryGetValue(value, out long matches))
                        {
                            ref var group = ref states.Groups[slot];
                            group.Rows = checked(group.Rows + matches);
                        }
                    }
                }
            }
        }
    }
}
