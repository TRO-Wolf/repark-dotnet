using Apache.Arrow;

namespace QEngine;

internal static partial class RelationalOps
{
    // The planner has chosen a right build. Keep the Arrow prefix within
    // the staging allowance while checking hash admission or proving spill.
    // On fallback partitioning consumes the prefix and the live iterator.
    private static Relation BufferedJoin<TKey>(Relation left, Relation right, int[] leftKeys,
        int[] rightKeys, int[] rightColumns, Schema schema, JoinMode mode, EngineOptions options, Action<long, bool>? onBuild = null)
        where TKey : struct, IEquatable<TKey>
    {
        return new Relation(schema, Read);

        IEnumerable<RecordBatch> Read(CancellationToken ct)
        {
            var resources = QueryResources.Current;
            using var memory = resources.MemoryAccount("Join build prefix");
            var prefix = new LinkedList<(RecordBatch Batch, long Charge)>();
            IEnumerator<RecordBatch>? source = right.Read(ct).GetEnumerator();
            RecordBatch? pending = null;
            long rows = 0, spillPrefixRows = 0;
            bool stageBuild = false;
            bool canProveSpill = mode == JoinMode.Inner && rightColumns.Length == 1;
            bool measuringRange = false;
            long lower = long.MaxValue, upper = long.MinValue;
            try
            {
                while (source.MoveNext())
                {
                    pending = source.Current;
                    ct.ThrowIfCancellationRequested();
                    if (pending.Length == 0)
                    {
                        pending.Dispose();
                        pending = null;
                        continue;
                    }
                    // Spill planning counts only matching-capable rows. Let
                    // staging handle null keys and preserve its row counts.
                    if (mode == JoinMode.Inner && rightKeys.Any(i => pending.Column(i).NullCount != 0)) break;
                    long total = rows + pending.Length;
                    // Direct writes can produce eight IPC pages per batch.
                    // Keep small pages on the existing scalar packing path.
                    if (pending.Length < 512) canProveSpill = false;
                    if (total > options.MaxStateRows)
                    {
                        if (canProveSpill) spillPrefixRows = total;
                        break;
                    }
                    // Count a shared owner again per batch so its reservation
                    // can move to the next operator independently on replay.
                    long charge = checked(new RetainedSize.BatchTracker().Add(pending) + 96);
                    // A narrow projection can keep a much wider parent alive.
                    // Do not pin more bytes than ordinary staging would own.
                    var key = pending.Column(rightKeys[0]);
                    int width = rightColumns.Length == 0 ? 1 : 2;
                    long minimumRow = RetainedSize.ReferenceArray(width) + (long)width * RetainedSize.BoxedPrimitiveBytes + 96;
                    if (charge > minimumRow * (pending.Length - key.NullCount)) break;
                    long budget = (memory.AvailableBytes + memory.HeldBytes) / 5;
                    if (32L * options.BatchSize + 48 > budget) break;
                    long room = budget - memory.HeldBytes - charge;
                    long index = checked(total * (JoinPlanner.KeyBytes + JoinPlanner.RowBytes));
                    // The single integer left-join build can have many matches
                    // per key. Only scan the buffered keys when the all-distinct
                    // bound first fails. Never discount a row or an Arrow owner.
                    if (mode == JoinMode.Left && rightKeys.Length == 1 && (measuringRange || index > room))
                    {
                        if (total * JoinPlanner.RowBytes > room) break;
                        if (!measuringRange)
                        {
                            foreach (var page in prefix) Include(page.Batch.Column(rightKeys[0]));
                            measuringRange = true;
                        }
                        Include(key);
                        // The full signed Int64 domain has 2^64 possible keys.
                        long distinct = upper < lower ? 0 : (long)Int128.Min(total, (Int128)upper - lower + 1);
                        index = checked(total * JoinPlanner.RowBytes + distinct * JoinPlanner.KeyBytes);
                    }
                    if (index > room)
                    {
                        if (!canProveSpill) break;
                        // The resident index no longer fits. Keep the Arrow
                        // prefix within the same allowance until even ordinary
                        // staging has to spill, or fall back on any uncertainty.
                        stageBuild = true;
                        if (ExceedsStagingLimit(pending, total))
                        {
                            spillPrefixRows = total;
                            break;
                        }
                        if (room < 0) break;
                    }
                    if (!memory.TryReserve(charge)) break;
                    prefix.AddLast((pending, charge));
                    rows += pending.Length;
                    pending = null;
                }
                var input = new Relation(right.Schema, Replay);
                if (!stageBuild && pending is null && rows != 0)
                {
                    if (mode == JoinMode.Left) resources.RecordBufferedLeftJoin(rows);
                    else resources.RecordBufferedInnerJoin(rows);
                    var resident = HashJoin<TKey>(left, input, leftKeys, rightKeys, rightColumns,
                        schema, mode, options, null, static _ => 0, onBuild);
                    foreach (var output in resident.Read(ct)) yield return output;
                }
                else
                {
                    foreach (var output in PartitionedJoin(left, input, leftKeys, rightKeys,
                        rightColumns, schema, mode, options, ct, onBuild, spillPrefixRows: spillPrefixRows))
                        yield return output;
                }
            }
            finally
            {
                try { CloseSource(); }
                finally
                {
                    pending?.Dispose();
                    foreach (var entry in prefix) entry.Batch.Dispose();
                }
            }

            bool ExceedsStagingLimit(RecordBatch batch, long total)
            {
                // Every key so far is an integer with no nulls. Count the
                // key twice, once in the row and once in the GroupKey. The
                // payload could be null. Use the largest possible allowance,
                // independent of any other active operator. Staging always
                // accepts a first row before deciding whether to spill.
                long row = RetainedSize.ReferenceArray(batch.ColumnCount) +
                    (batch.ColumnCount - rightColumns.Length) * RetainedSize.BoxedPrimitiveBytes;
                long minimum = row + GroupKey.Read(batch, 0, rightKeys).PayloadBytes + 96;
                return total > 1 && total > options.MaxMemoryBytes / 5 / minimum;
            }

            void Include(IArrowArray keys)
            {
                if (keys is Int32Array ints) IncludeValues(ints);
                else IncludeValues((Int64Array)keys);
            }

            void IncludeValues<T>(PrimitiveArray<T> keys) where T : unmanaged, System.Numerics.IBinaryInteger<T>
            {
                var values = keys.Values;
                bool nullable = keys.NullCount != 0;
                for (int i = 0; i < keys.Length; i++)
                {
                    if ((i & 1023) == 0) ct.ThrowIfCancellationRequested();
                    if (nullable && keys.IsNull(i)) continue;
                    long value = long.CreateChecked(values[i]);
                    lower = Math.Min(lower, value);
                    upper = Math.Max(upper, value);
                }
            }

            void CloseSource()
            {
                var reader = source;
                source = null;
                reader?.Dispose();
            }

            IEnumerable<RecordBatch> Replay(CancellationToken token)
            {
                while (prefix.First is { } node)
                {
                    token.ThrowIfCancellationRequested();
                    var (batch, charge) = node.Value;
                    prefix.RemoveFirst();
                    memory.Release(charge);
                    yield return batch;
                }
                if (pending is { } next)
                {
                    token.ThrowIfCancellationRequested();
                    pending = null;
                    yield return next;
                    while (source!.MoveNext()) yield return source.Current;
                }
                CloseSource();
            }
        }
    }
}
