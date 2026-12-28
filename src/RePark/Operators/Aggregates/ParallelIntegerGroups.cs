using System.Buffers;
using System.Numerics;
using System.Runtime.CompilerServices;
using Apache.Arrow;

namespace RePark;

internal static partial class RelationalOps
{
    // Parallelism pays for scheduling only on large dense batches. Workers
    // borrow Arrow buffers, own bounded tables, and never mutate query state.
    private sealed class ParallelIntegerGroupReduction(ResourceAccount memory, int maximumWorkers) : IDisposable
    {
        private const int Width = 1024, MinimumRows = 32768;
        private struct Partial
        {
            internal long Sum;
            internal int Count;
        }

        private struct Staged
        {
            internal IntegerReductionGroup Group;
            internal int Slot;
            internal bool Present;
        }

        private Partial[][]? partials;
        private int[][]? orders;
        private int[]? lengths;
        private ulong[]? magnitudes;
        private Staged[]? staged;
        private int[]? order;
        private long reserved;
        private bool disabled;

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        internal bool TryReduce<TKey, TValue>(PrimitiveArray<TKey> keys, PrimitiveArray<TValue>? values,
            IntegerReductionStates states, int[]? positions, int count, CancellationToken token)
            where TKey : struct, IBinaryInteger<TKey> where TValue : struct, IBinaryInteger<TValue>
        {
            if (disabled || count < MinimumRows) return false;
            if (keys.NullCount != 0 || values is not null && values.NullCount != 0) return Disable();

            var inputKeys = keys.Values;
            long origin = long.CreateChecked(inputKeys[positions is null ? 0 : positions[0]]);
            long high = origin;
            // Reject obviously sparse batches before reserving any scratch or
            // scheduling workers. A late outlier is caught by its worker.
            for (int i = 1; i < Math.Min(256, count); i++)
            {
                long key = long.CreateChecked(inputKeys[positions is null ? i : positions[i]]);
                origin = Math.Min(origin, key);
                high = Math.Max(high, key);
                if (unchecked((ulong)(high - origin)) >= Width) return Disable();
            }

            int workers = Math.Min(maximumWorkers, count / 8192);
            if (!Allocate(workers)) return Disable();
            var localPartials = partials!;
            var localOrders = orders!;
            var localLengths = lengths!;
            var localMagnitudes = magnitudes!;
            int failed = 0;
            var parallel = new ParallelOptions { MaxDegreeOfParallelism = workers, CancellationToken = token };
            Parallel.For(0, workers, parallel, worker =>
            {
                int used = ReduceWorker(keys, values, positions, count, origin, worker, workers,
                    localPartials[worker], localOrders[worker], token, out ulong magnitude);
                if (used < 0) Interlocked.Exchange(ref failed, 1);
                else
                {
                    localLengths[worker] = used;
                    localMagnitudes[worker] = magnitude;
                }
            });
            if (failed != 0) return Disable();

            var pending = staged!;
            System.Array.Clear(pending);
            int touched = 0, added = 0;
            // Row slices are merged in source order; within each slice, orders
            // stores first occurrences. This retains the serial output order.
            for (int worker = 0; worker < workers; worker++)
                for (int i = 0; i < localLengths[worker]; i++)
                {
                    token.ThrowIfCancellationRequested();
                    int at = localOrders[worker][i];
                    ref var next = ref pending[at];
                    if (!next.Present)
                    {
                        next.Present = true;
                        order![touched++] = at;
                        long key = unchecked(origin + at);
                        if (states.TryFind(key, out int slot))
                        {
                            next.Slot = slot;
                            next.Group = states.Groups[slot];
                        }
                        else
                        {
                            next.Slot = -1;
                            next.Group.Key = key;
                            added++;
                        }
                    }
                    ref var part = ref localPartials[worker][at];
                    long basis = next.Group.Sum;
                    // A worker-wide magnitude bound covers every possible
                    // per-key prefix. Provisional sums may wrap, but a passing
                    // bound proves the merged result and all prefixes fit.
                    Int128 extent = (Int128)localMagnitudes[worker] * part.Count;
                    if (next.Group.Rows > long.MaxValue - part.Count ||
                        (Int128)basis - extent < long.MinValue || (Int128)basis + extent > long.MaxValue)
                        return Disable();
                    next.Group.Rows += part.Count;
                    next.Group.Sum = unchecked(basis + part.Sum);
                    next.Group.HasSum |= values is not null;
                }
            if (!states.CanAddGroups(added)) return Disable();

            // Admission and arithmetic have both been proved safe. Find can now
            // append new keys in exactly their original first-occurrence order.
            for (int i = 0; i < touched; i++)
            {
                ref var next = ref pending[order![i]];
                int slot = next.Slot >= 0 ? next.Slot : states.Find(next.Group.Key, false);
                states.Groups[slot] = next.Group;
            }
            // Return optional scratch before pulling the next upstream batch.
            Dispose();
            QueryResources.Current.RecordParallelAggregate(count, workers);
            return true;
        }

        private bool Allocate(int workers)
        {
            long bytes = (long)workers * (Width * (Unsafe.SizeOf<Partial>() + sizeof(int)) + 4096) +
                Width * (Unsafe.SizeOf<Staged>() + sizeof(int)) + 1024;
            // Leave the bulk of the quota for mandatory group state and any
            // upstream buffers; scratch never causes a new quota failure.
            if (bytes > memory.AvailableBytes / 4 || !memory.TryReserve(bytes)) return false;
            reserved = bytes;
            partials = new Partial[workers][];
            orders = new int[workers][];
            for (int worker = 0; worker < workers; worker++)
            {
                partials[worker] = ArrayPool<Partial>.Shared.Rent(Width);
                orders[worker] = ArrayPool<int>.Shared.Rent(Width);
            }
            lengths = ArrayPool<int>.Shared.Rent(workers);
            magnitudes = ArrayPool<ulong>.Shared.Rent(workers);
            staged = ArrayPool<Staged>.Shared.Rent(Width);
            order = ArrayPool<int>.Shared.Rent(Width);
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        private static int ReduceWorker<TKey, TValue>(PrimitiveArray<TKey> keys, PrimitiveArray<TValue>? values,
            int[]? positions, int count, long origin, int worker, int workers, Partial[] table, int[] seen,
            CancellationToken token, out ulong magnitude)
            where TKey : struct, IBinaryInteger<TKey> where TValue : struct, IBinaryInteger<TValue>
        {
            System.Array.Clear(table);
            int used = 0;
            int start = (int)((long)count * worker / workers);
            int end = (int)((long)count * (worker + 1) / workers);
            var keyInput = keys.Values;
            var valueInput = values is null ? default : values.Values;
            long bits = 0;
            magnitude = 0;
            for (int n = start; n < end; n++)
            {
                if ((n & 1023) == 0) token.ThrowIfCancellationRequested();
                int row = positions is null ? n : positions[n];
                ulong at = unchecked((ulong)(long.CreateChecked(keyInput[row]) - origin));
                if (at >= Width) return -1;
                ref var item = ref table[(int)at];
                if (item.Count++ == 0) seen[used++] = (int)at;
                if (values is null) continue;
                long value = long.CreateChecked(valueInput[row]);
                item.Sum = unchecked(item.Sum + value);
                // x ^ sign(x) bounds |x|-1, even for Int64.MinValue.
                // OR is an upper bound for every term without per-key writes.
                bits |= value ^ (value >> 63);
            }
            magnitude = values is null ? 0 : (ulong)bits + 1;
            return used;
        }

        private bool Disable()
        {
            disabled = true;
            Dispose();
            return false;
        }

        public void Dispose()
        {
            if (reserved == 0) return;
            if (partials is not null)
                foreach (var table in partials)
                    if (table is not null) ArrayPool<Partial>.Shared.Return(table);
            if (orders is not null)
                foreach (var rows in orders)
                    if (rows is not null) ArrayPool<int>.Shared.Return(rows);
            if (lengths is not null) ArrayPool<int>.Shared.Return(lengths);
            if (magnitudes is not null) ArrayPool<ulong>.Shared.Return(magnitudes);
            if (staged is not null) ArrayPool<Staged>.Shared.Return(staged);
            if (order is not null) ArrayPool<int>.Shared.Return(order);
            partials = null;
            orders = null;
            lengths = null;
            magnitudes = null;
            staged = null;
            order = null;
            memory.Release(reserved);
            reserved = 0;
        }
    }
}
