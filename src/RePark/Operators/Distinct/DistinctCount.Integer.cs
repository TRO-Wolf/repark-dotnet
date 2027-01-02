using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace RePark;

internal static partial class RelationalOps
{
    private static Relation OrderedIntegerDistinctCount(Relation input, int[] groupKeys, Schema output,
        SortKey[] ordering, EngineOptions options) =>
        new(output, ct => ReadIntegerDistinctCount(input, groupKeys, output, ordering, options, ct));

    // Keep the iterator outside the span-based reducer. Both integer widths are
    // dispatched once per page, and the hot loop never constructs object keys.
    private static IEnumerable<RecordBatch> ReadIntegerDistinctCount(Relation input, int[] groupKeys,
        Schema output, SortKey[] ordering, EngineOptions options, CancellationToken ct,
        CountCondition? condition = null, int[]? outputKeys = null, Func<long, bool>? contains = null)
    {
        var resources = QueryResources.Current;
        using var memory = resources.MemoryAccount("Typed distinct count");
        using var resident = options.RangeDistinctCount && input.KeyRanges is not null
            ? new IntegerPairSort.ResidentBuffer(resources) : null;
        IntegerDistinctCountReducer? reducer = null;
        long inputRows = 0;
        try
        {
            foreach (var range in DistinctRanges(input, ordering[0].Column, options, ct))
            {
                resident?.Prepare(options);
                var counted = new Relation(range.Schema, token => CountInput(range, token));
                bool pairSort = CanSortIntegerPairs(counted, ordering, options);
                if (!pairSort) resident?.Clear();
                if (options.DirectPairReduction && pairSort)
                {
                    var sort = new IntegerPairSort(counted, ordering[0].Column, options, ct);
                    foreach (var batch in sort.ReadDistinctCount(GetReducer, resident)) yield return batch;
                }
                else
                {
                    var sorted = pairSort && resident is not null
                        ? new IntegerPairSort(counted, ordering[0].Column, options, ct).ReadWithBuffer(resident)
                        : SortDistinctTuples(counted, ordering, options, ct);
                    foreach (var batch in sorted)
                    {
                        using (batch)
                        {
                            if (batch.Length == 0) continue;
                            foreach (var result in GetReducer().ReadSortedBatch(batch, ct)) yield return result;
                        }
                    }
                }
                if (reducer is not null)
                {
                    reducer.Complete();
                    if (reducer.Completed > 0) yield return reducer.Flush(ct);
                }
            }
        }
        finally
        {
            reducer?.ReleaseStaging();
            resources.RecordDistinctCount(inputRows, reducer?.UniqueRows ?? 0);
            resources.RecordFilteredDistinctCount(reducer?.FilteredGroups ?? 0, reducer?.RejectedGroups ?? 0,
                reducer?.ProbeRejectedGroups ?? 0);
        }

        IntegerDistinctCountReducer GetReducer() =>
            reducer ??= new IntegerDistinctCountReducer(groupKeys, output, options, memory, condition,
                outputKeys ?? groupKeys, contains);

        IEnumerable<RecordBatch> CountInput(Relation range, CancellationToken token)
        {
            foreach (var batch in range.Read(token))
            {
                inputRows = checked(inputRows + batch.Length);
                yield return batch;
            }
        }
    }

    private sealed class IntegerDistinctCountReducer
    {
        private const int GroupBytes = 40; // two Nullable<Int64> keys and Int64 count
        private const int MinPooledGroups = 1024, MaxPooledGroups = 8192;
        // One idle staging array per exact capacity, shared by concurrent queries.
        private static readonly Group[]?[] IdleGroups = new Group[4][];
        private readonly int[] outputKeys;
        private readonly Schema output;
        private readonly int groupLimit;
        private readonly ResourceAccount memory;
        private readonly CountCondition? condition;
        private readonly Func<long, bool>? contains;
        internal long ProbeRejectedGroups { get; private set; }
        private readonly bool groupFirst, groupSecond;
        private readonly record struct Group(long? First, long? Second, long Count);
        private Group[] groups = [];
        private long count, filteredGroups, rejectedGroups;
        private long? previousFirst, previousSecond;
        private bool havePrevious;
        internal int Completed { get; private set; }
        internal long UniqueRows { get; private set; }
        internal long FilteredGroups => filteredGroups;
        internal long RejectedGroups => rejectedGroups;
        internal bool Full => groups.Length > 0 && Completed == groups.Length;

        // Repeated aliases of the same key are eligible. If the other field is
        // itself grouped, tuple ordering remains observable and must be sorted.
        internal bool CanReduceClustered(int first) =>
            first == 0 ? groupFirst && !groupSecond : groupSecond && !groupFirst;

        internal IntegerDistinctCountReducer(int[] groupKeys, Schema output, EngineOptions options,
            ResourceAccount memory)
            : this(groupKeys, output, options, memory, null, groupKeys) { }

        internal IntegerDistinctCountReducer(int[] groupKeys, Schema output, EngineOptions options,
            ResourceAccount memory, CountCondition? condition, int[] outputKeys, Func<long, bool>? contains = null)
        {
            memory.Reserve(128);
            this.outputKeys = outputKeys;
            this.output = output;
            groupLimit = Math.Min(options.BatchSize, options.MaxStateRows);
            this.memory = memory;
            this.condition = condition;
            this.contains = contains;
            groupFirst = groupKeys.Contains(0);
            groupSecond = groupKeys.Contains(1);
        }

        internal IEnumerable<RecordBatch> ReadSortedBatch(RecordBatch batch, CancellationToken ct,
            bool flushCompleted = true)
        {
            QueryResources.Current.RecordTypedDistinctCount(batch.Length);
            int row = 0;
            while (row < batch.Length)
            {
                row = Reduce(batch, row, ct);
                if (Full) yield return Flush(ct);
            }
            // Multi-way merges need the space before advancing their readers.
            if (flushCompleted && Completed > 0) yield return Flush(ct);
        }

        internal int Reduce(RecordBatch batch, int start, CancellationToken ct)
        {
            if (batch.Column(0) is Int32Array first)
                return batch.Column(1) is Int32Array second
                    ? Reduce(first, second, start, ct)
                    : Reduce(first, (Int64Array)batch.Column(1), start, ct);
            return batch.Column(1) is Int32Array narrow
                ? Reduce((Int64Array)batch.Column(0), narrow, start, ct)
                : Reduce((Int64Array)batch.Column(0), (Int64Array)batch.Column(1), start, ct);
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private int Reduce<TFirst, TSecond>(PrimitiveArray<TFirst> first, PrimitiveArray<TSecond> second,
            int start, CancellationToken ct)
            where TFirst : unmanaged, IBinaryInteger<TFirst>
            where TSecond : unmanaged, IBinaryInteger<TSecond>
        {
            var firstValues = first.Values;
            var secondValues = second.Values;
            bool firstNulls = first.NullCount != 0, secondNulls = second.NullCount != 0;
            if (!firstNulls && !secondNulls && groupFirst != groupSecond)
                return groupFirst
                    ? ReduceGroups(firstValues, secondValues, start, true, ct)
                    : ReduceGroups(secondValues, firstValues, start, false, ct);
            for (int row = start; row < first.Length; row++)
            {
                if ((row & 1023) == 0 || row == start) ct.ThrowIfCancellationRequested();
                long? a = firstNulls && !first.IsValid(row) ? null : Widen(firstValues[row]);
                long? b = secondNulls && !second.IsValid(row) ? null : Widen(secondValues[row]);
                if (!ReducePair(a, b)) return row;
            }
            return first.Length;
        }

        // Let the ordinary reducer handle the first tuple of each run, including
        // page overlap and retry after a full output batch. Within a non-null
        // run, only changes in the sorted second value add a distinct pair.
        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private int ReduceGroups<TKey, TValue>(ReadOnlySpan<TKey> keys, ReadOnlySpan<TValue> values,
            int row, bool first, CancellationToken ct)
            where TKey : unmanaged, IBinaryInteger<TKey>
            where TValue : unmanaged, IBinaryInteger<TValue>
        {
            ct.ThrowIfCancellationRequested();
            while (row < keys.Length)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                var key = keys[row];
                var last = values[row];
                if (!(first ? ReducePair(Widen(key), Widen(last)) : ReducePair(Widen(last), Widen(key))))
                    return row;
                int changes = 0;
                while (++row < keys.Length && keys[row] == key)
                {
                    if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                    var value = values[row];
                    if (last != value) changes++;
                    last = value;
                }
                count = checked(count + changes);
                UniqueRows = checked(UniqueRows + changes);
                if (first) previousSecond = Widen(last);
                else previousFirst = Widen(last);
            }
            return row;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool ReducePair(long? first, long? second)
        {
            if (havePrevious && first == previousFirst && second == previousSecond) return true;
            if (count > 0 && (groupFirst && first != previousFirst || groupSecond && second != previousSecond))
            {
                Complete();
                // Retry this new tuple after flushing. Its preceding tuple
                // remains available for duplicate detection across pages.
                if (Full) return false;
            }
            count = checked(count + 1);
            UniqueRows = checked(UniqueRows + 1);
            previousFirst = first;
            previousSecond = second;
            havePrevious = true;
            return true;
        }

        internal bool ReduceClusteredGroup(int first, long? key, long unique)
        {
            if (count > 0)
            {
                Complete();
                // The caller retries this entire prefix after flushing. No
                // rows or distinct counts have been consumed on this attempt.
                if (Full) return false;
            }
            count = unique;
            UniqueRows = checked(UniqueRows + unique);
            previousFirst = first == 0 ? key : null;
            previousSecond = first == 0 ? null : key;
            havePrevious = true;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static long Widen<T>(T value) where T : unmanaged, IBinaryInteger<T> =>
            typeof(T) == typeof(int) ? Unsafe.As<T, int>(ref value) : Unsafe.As<T, long>(ref value);

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal void Complete()
        {
            if (count == 0) return;
            if (condition is not null)
            {
                bool rejected = !condition.Matches(count);
                // Publish once from the reader's finally, including cancellation
                // and early disposal, instead of looking up resources per group.
                filteredGroups++;
                if (rejected)
                {
                    rejectedGroups++;
                    count = 0;
                    return;
                }
            }
            // Only a single projected integer group can receive this probe.
            // Finish the full count and its predicate first, including null
            // groups. The join still checks every emitted key for a match.
            if (contains is not null)
            {
                long? key = groupFirst ? previousFirst : previousSecond;
                if (!key.HasValue || !contains(key.Value))
                {
                    ProbeRejectedGroups++;
                    count = 0;
                    return;
                }
            }
            if (groups.Length == 0)
            {
                long target = Math.Max(1, memory.AvailableBytes / 16 / GroupBytes);
                int capacity = (int)Math.Min(groupLimit, target);
                memory.Reserve(StagingBytes(capacity));
                int slot = StagingSlot(capacity);
                var idle = slot >= 0 ? Interlocked.Exchange(ref IdleGroups[slot], null) : null;
                groups = idle ?? new Group[capacity];
            }
            groups[Completed++] = new(previousFirst, previousSecond, count);
            count = 0;
        }

        internal RecordBatch Flush(CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            long bytes = 64L + output.FieldsList.Count * 256L;
            for (int column = 0; column < output.FieldsList.Count; column++)
                bytes = checked(bytes + Completed * (output[column].DataType is Int32Type ? 4L : 8L) +
                    (column < outputKeys.Length ? (Completed + 7L) / 8 : 0));
            memory.Reserve(bytes);
            var columns = new IArrowArray[output.FieldsList.Count];
            try
            {
                for (int column = 0; column < columns.Length; column++)
                {
                    ct.ThrowIfCancellationRequested();
                    columns[column] = column < outputKeys.Length
                        ? KeyColumn(outputKeys[column], output[column].DataType is Int64Type, ct)
                        : CountColumn(ct);
                }
                return new RecordBatch(output, columns, Completed);
            }
            catch
            {
                foreach (var column in columns) column?.Dispose();
                throw;
            }
            finally
            {
                memory.Release(bytes);
                ReleaseStaging();
            }
        }

        // Derive both values from the exact array capacity, leaving the original
        // reducer budget available for the two local counters.
        private static long StagingBytes(int capacity) => 32L + capacity * (long)GroupBytes;
        private static int StagingSlot(int capacity) =>
            capacity is >= MinPooledGroups and <= MaxPooledGroups && BitOperations.IsPow2(capacity)
                ? BitOperations.Log2((uint)(capacity / MinPooledGroups)) : -1;

        internal void ReleaseStaging()
        {
            if (groups.Length == 0) return;
            int slot = StagingSlot(groups.Length);
            if (slot >= 0) Interlocked.CompareExchange(ref IdleGroups[slot], groups, null);
            memory.Release(StagingBytes(groups.Length));
            groups = [];
            Completed = 0;
        }

        private IArrowArray KeyColumn(int source, bool wide, CancellationToken ct)
        {
            var data = new byte[checked(Completed * (wide ? sizeof(long) : sizeof(int)))];
            var mask = new byte[(Completed + 7) / 8];
            var longs = MemoryMarshal.Cast<byte, long>(data);
            var ints = MemoryMarshal.Cast<byte, int>(data);
            int nulls = 0;
            for (int row = 0; row < Completed; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                if ((source == 0 ? groups[row].First : groups[row].Second) is not long value)
                {
                    nulls++;
                    continue;
                }
                mask[row >> 3] |= (byte)(1 << (row & 7));
                if (wide) longs[row] = value;
                else ints[row] = checked((int)value);
            }
            var validity = nulls == 0 ? ArrowBuffer.Empty : new ArrowBuffer(mask);
            return wide ? new Int64Array(new ArrowBuffer(data), validity, Completed, nulls, 0)
                : new Int32Array(new ArrowBuffer(data), validity, Completed, nulls, 0);
        }

        private IArrowArray CountColumn(CancellationToken ct)
        {
            var data = new byte[checked(Completed * sizeof(long))];
            var values = MemoryMarshal.Cast<byte, long>(data);
            for (int row = 0; row < Completed; row++)
            {
                if ((row & 1023) == 0) ct.ThrowIfCancellationRequested();
                values[row] = groups[row].Count;
            }
            return new Int64Array(new ArrowBuffer(data), ArrowBuffer.Empty, Completed, 0, 0);
        }
    }
}
